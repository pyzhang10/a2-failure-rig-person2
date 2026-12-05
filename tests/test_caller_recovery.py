import asyncio
import json
import sqlite3
import time
from copy import deepcopy

import httpx
import pytest
from caller.assistant import (Assistant, Budgets, Evidence, Outcome, RequestStore,
                              _last_http, _current_ref, validate_gateway)
from rig.kitpaths import load_tasks

TASK = load_tasks()['T-000002']


def snapshot(tid='remote', state='TASK_STATE_COMPLETED', answer=None):
    return {'id': tid, 'contextId': 'context', 'status': {'state': state, 'timestamp': '2026-01-01T00:00:00Z'},
            'artifacts': [{'parts': [{'data': deepcopy(TASK['gold']) if answer is None else answer}],
                           'metadata': {'sources': TASK['supporting_doc_ids'], 'asOf': TASK['params']['as_of']}}]}


class Fake(Assistant):
    def __init__(self, folder, store=None, hard=2, scale=.05):
        self.messages, self.cancelled, self.gets = [], [], []
        super().__init__(gateway_url='http://127.0.0.1:9998/', mode='contract',
                         evidence=Evidence(folder, scale), time_scale=scale,
                         budgets=Budgets(hard_s=hard, soft_s=hard/2, poll_s=.1, rpc_s=.5, cancel_s=.2),
                         store=store)
    async def a2a_send(self, msg, blocking=False):
        self.messages.append(msg.message_id)
        return snapshot(tid=msg.message_id)
    async def a2a_get(self, tid):
        self.gets.append(tid)
        return snapshot(tid)
    async def a2a_cancel(self, tid):
        self.cancelled.append(tid)
        return snapshot(tid, 'TASK_STATE_CANCELED')
    async def a2a_find_request(self, row):
        return None


def records(a):
    return [json.loads(s) for s in (a.ev.folder/'customer_view.jsonl').read_text().splitlines()]


@pytest.mark.asyncio
async def test_same_dataset_task_creates_independent_requests_and_history(tmp_path):
    a = Fake(tmp_path)
    first, second = await asyncio.gather(a.ask(TASK), a.ask(TASK))
    assert first.ref != second.ref
    assert len(a.store.history()) == 2
    assert len(set(a.messages)) == 2
    assert (await a.resume_request(first.ref)).answer == TASK['gold']
    assert a.store.open_requests() == []


@pytest.mark.asyncio
async def test_retry_preserves_message_id_payload_and_deadline(tmp_path):
    a = Fake(tmp_path, hard=15)
    seen = []
    async def send(msg, blocking=False):
        seen.append(msg.SerializeToString())
        if len(seen)<3:
            raise httpx.ReadTimeout('response lost')
        return snapshot()
    a.a2a_send = send
    out = await a.ask(TASK)
    assert out.final_state == 'TASK_STATE_COMPLETED'
    assert len(seen)==3 and len(set(seen))==1
    assert a.store.get(out.ref)['attempts']==3
    assert sum(r['kind']=='retry' for r in records(a))==2


@pytest.mark.asyncio
async def test_resume_uses_original_deadline_and_cancels_without_reset(tmp_path):
    db = RequestStore(tmp_path/'requests.sqlite')
    a = Fake(tmp_path/'first', db, hard=10)
    gate = asyncio.Event()
    async def get(tid):
        await gate.wait()
    a.a2a_get = get
    work = asyncio.create_task(a.ask(TASK))
    await asyncio.sleep(.03)
    work.cancel()
    with pytest.raises(asyncio.CancelledError):
        await work
    row = db.open_requests()[0]
    original = row['deadline_at']
    db.update(row['ref'], deadline_at=time.time()+.04)
    b = Fake(tmp_path/'second', db, hard=999)
    async def slow_get(tid):
        await asyncio.sleep(10)
    b.a2a_get = slow_get
    start = time.monotonic()
    out = (await b.resume_open_requests())[0]
    assert time.monotonic()-start < .2
    assert out.final_state=='TASK_STATE_CANCELED'
    assert b.messages == [] and b.cancelled
    assert db.get(out.ref)['deadline_at'] < original
    assert db.open_requests()==[]


@pytest.mark.asyncio
async def test_lost_submit_response_can_be_found_without_another_submit(tmp_path):
    a = Fake(tmp_path, hard=15)
    async def send(msg, blocking=False):
        raise httpx.ReadTimeout('lost acknowledgement')
    a.a2a_send = send
    out = await a.ask(TASK)
    row = a.store.get(out.ref)
    assert row['attempts']==3 and row['task_id'] is None
    async def find(row): return snapshot('recovered-task')
    a.a2a_find_request = find
    out = await a.resume_request(out.ref)
    assert out.task_id=='recovered-task' and out.answer==TASK['gold']
    assert a.store.get(out.ref)['attempts']==3


@pytest.mark.asyncio
async def test_stream_heartbeats_do_not_extend_hard_limit(tmp_path):
    a = Fake(tmp_path, hard=1)
    async def stream(msg):
        yield {'task': snapshot('remote', 'TASK_STATE_WORKING')}
        while True:
            await asyncio.sleep(.003)
            yield {'statusUpdate': {'taskId': 'remote', 'status': {'state': 'TASK_STATE_WORKING'}}}
    a.a2a_stream = stream
    start = time.monotonic()
    out = await a.ask(TASK, transport='stream')
    assert time.monotonic()-start < .2
    assert out.final_state=='TASK_STATE_CANCELED'
    assert any(r['kind']=='wait_limit' for r in records(a))


@pytest.mark.asyncio
async def test_stream_break_reports_unknown_before_querying_existing_task(tmp_path):
    a = Fake(tmp_path)
    async def stream(msg):
        yield {'task': snapshot('same', 'TASK_STATE_WORKING')}
        raise httpx.RemoteProtocolError('cut')
    a.a2a_stream = stream
    out = await a.ask(TASK, transport='stream')
    assert out.task_id=='same'
    text = next(r['text'] for r in records(a) if r['kind']=='reconnecting')
    assert 'unknown' in text and 'still running' not in text
    assert not a.messages and a.gets==['same']


@pytest.mark.asyncio
async def test_invalid_schema_is_withheld_and_cancel_without_confirmation_is_honest(tmp_path):
    a = Fake(tmp_path)
    async def get(tid):return snapshot(tid, answer={'status':'active','orderable':'WRONG TYPE','successor':None})
    a.a2a_get = get
    out = await a.ask(TASK)
    assert out.final_state=='RESULT_INVALID'
    assert not any(r['kind']=='answer' for r in records(a))
    b = Fake(tmp_path/'cancel')
    async def stuck(tid):await asyncio.sleep(10)
    b.a2a_get = stuck
    b.a2a_cancel = stuck
    out = await b.ask(TASK)
    assert out.final_state=='CANCEL_UNCONFIRMED'
    assert b.store.open_requests()==[]
    assert not any('confirmed it stopped' in r['text'] for r in records(b))


@pytest.mark.asyncio
async def test_input_and_auth_have_distinct_actions_and_continuation_keeps_task(tmp_path):
    a = Fake(tmp_path, hard=15)
    state = ['TASK_STATE_INPUT_REQUIRED']
    async def get(tid):return snapshot(tid, state[0])
    async def send(msg, blocking=False):
        a.messages.append(msg)
        if msg.task_id:
            state[0]='TASK_STATE_COMPLETED'
        return snapshot(msg.task_id or 'input-task', state[0])
    a.a2a_get, a.a2a_send = get, send
    out = await a.ask(TASK)
    assert out.final_state=='TASK_STATE_INPUT_REQUIRED'
    assert records(a)[-1]['actions']==['reply','cancel']
    deadline = a.store.get(out.ref)['deadline_at']
    done = await a.continue_request(out.ref, reply='Use the requested product and date')
    assert done.task_id=='input-task'
    assert a.messages[0].message_id != a.messages[1].message_id
    assert a.store.get(out.ref)['deadline_at']==deadline


def test_legacy_database_is_preserved_for_review_not_given_a_fresh_budget(tmp_path):
    p=tmp_path/'old.sqlite'
    c=sqlite3.connect(p)
    c.execute('CREATE TABLE requests (ref TEXT PRIMARY KEY, message_id TEXT, task_id TEXT, context_id TEXT, skill TEXT, created REAL, soft_s REAL, hard_s REAL, state TEXT, acted_states TEXT)')
    c.execute("INSERT INTO requests (ref,state) VALUES ('old','TASK_STATE_WORKING')")
    c.commit();c.close()
    store=RequestStore(p)
    assert store.get('old')['state']=='LEGACY_REVIEW_REQUIRED'
    assert store.open_requests()==[]


@pytest.mark.parametrize('url', ['https://example.com/', 'http://127.0.0.1@example.com/', 'ftp://127.0.0.1/'])
def test_external_or_misleading_gateway_urls_rejected(url):
    with pytest.raises(ValueError):validate_gateway(url)


@pytest.mark.asyncio
async def test_request_error_metadata_is_cleared_before_a_new_attempt(tmp_path):
    a=Fake(tmp_path)
    async def send(msg,blocking=False):
        raise httpx.ReadTimeout('no response for this call')
    ref=await a.begin_request(TASK)
    token=_current_ref.set(ref)
    try:
        _last_http.set({'status':503,'fault_code':'ServiceUnavailable'})
        with pytest.raises(httpx.ReadTimeout):
            await a._bounded(lambda:send(None))
        assert a._classify(httpx.ReadTimeout('new timeout'))=='CLIENT_TIMEOUT'
    finally:
        _current_ref.reset(token)


@pytest.mark.asyncio
async def test_auth_wait_requires_explicit_approval_and_out_of_order_state_is_ignored(tmp_path):
    a=Fake(tmp_path,hard=15)
    state=['TASK_STATE_AUTH_REQUIRED']
    async def get(tid):return snapshot(tid,state[0])
    async def send(msg,blocking=False):
        if msg.task_id:state[0]='TASK_STATE_COMPLETED'
        return snapshot(msg.task_id or 'auth-task',state[0])
    a.a2a_get,a.a2a_send=get,send
    out=await a.ask(TASK)
    assert records(a)[-1]['actions']==['authorize','cancel']
    with pytest.raises(ValueError,match='approval'):
        await a.continue_request(out.ref)
    done=await a.continue_request(out.ref,authorized=True)
    assert done.final_state=='TASK_STATE_COMPLETED'
    state[0]='TASK_STATE_WORKING'
    again=await a.check_request(out.ref)
    assert again.final_state=='TASK_STATE_COMPLETED'
    assert a.store.result(out.ref)['answer']==TASK['gold']
