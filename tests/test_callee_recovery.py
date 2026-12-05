import asyncio
from copy import deepcopy
from pathlib import Path

import pytest
from google.protobuf.struct_pb2 import Struct
from a2a.types import (Message, Part, Role, SendMessageRequest, SendMessageConfiguration,
                       CancelTaskRequest, GetTaskRequest, TaskState)
from a2a.server.context import ServerCallContext
from a2a.utils.errors import InvalidParamsError
from callee import server
from callee.idempotency import ClaimStore


def request(mid='m-1', prompt=None):
    task = server.TASKS['T-000002']
    return SendMessageRequest(message=Message(
        message_id=mid, context_id='original-context', role=Role.ROLE_USER,
        parts=[Part(text=prompt or task['prompt'])],
        metadata= {'kitTaskRef': task['task_id'], 'skill': task['skill']}),
        configuration=SendMessageConfiguration(return_immediately=True))


@pytest.fixture
def app_factory(tmp_path, monkeypatch):
    monkeypatch.setattr(server, 'DB_PATH', str(tmp_path/'tasks.sqlite'))
    server.STATE.update(faults={'fixed_ms': 10000}, time_scale=.01, events=[],
                        tasks_started=[], send_count=0, seen_messages={})
    return lambda: server.build_app('http://127.0.0.1:9998/')


@pytest.mark.asyncio
async def test_concurrent_same_message_starts_one_task(app_factory):
    app = app_factory()
    async with app.router.lifespan_context(app):
        h, ctx = app.state.handler, ServerCallContext()
        results = await asyncio.gather(*(h.on_message_send(request(), ctx) for _ in range(20)))
        assert len({t.id for t in results}) == 1
        assert len(server.STATE['tasks_started']) == 1


@pytest.mark.asyncio
async def test_stream_and_poll_share_admission_and_conflict_is_rejected(app_factory):
    app = app_factory()
    async with app.router.lifespan_context(app):
        h, ctx = app.state.handler, ServerCallContext()
        async def stream():
            return [ev async for ev in h.on_message_send_stream(request(), ctx)]
        first, events, more = await asyncio.gather(h.on_message_send(request(), ctx), stream(), stream())
        assert events and more
        assert len(server.STATE['tasks_started']) == 1
        with pytest.raises(InvalidParamsError, match='IDEMPOTENCY_CONFLICT'):
            await h.on_message_send(request(prompt='changed payload'), ctx)
        again = await h.on_message_send(request(), ctx)
        assert again.id == first.id


@pytest.mark.asyncio
async def test_restart_closes_orphan_and_does_not_reexecute_same_id(app_factory):
    server.STATE['faults'] = {'hang': True}
    app = app_factory()
    ctx = ServerCallContext()
    async with app.router.lifespan_context(app):
        first = await app.state.handler.on_message_send(request(), ctx)
    app = app_factory()
    async with app.router.lifespan_context(app):
        again = await app.state.handler.on_message_send(request(), ctx)
        assert again.id == first.id
        assert again.status.state == TaskState.TASK_STATE_FAILED
        assert again.metadata['retryable'] is True
        assert len(server.STATE['tasks_started']) == 1


@pytest.mark.asyncio
async def test_crash_between_claim_and_task_creation_is_reconciled(app_factory):
    claims = ClaimStore(Path(server.DB_PATH).with_suffix('.dedup.sqlite'))
    row, owned = claims.reserve(request().message)
    claims.close()
    app = app_factory()
    async with app.router.lifespan_context(app):
        task = await app.state.handler.on_message_send(request(), ServerCallContext())
        assert task.id == row['task_id']
        assert task.status.state == TaskState.TASK_STATE_FAILED
        assert task.metadata['failureClass'] == 'ACCEPTANCE_INTERRUPTED'
        assert not server.STATE['tasks_started']


@pytest.mark.asyncio
async def test_cancel_stops_work_and_removes_scheduled_crash(app_factory, monkeypatch):
    fired = []
    monkeypatch.setattr(server, '_crash', lambda tid: fired.append(tid))
    server.STATE['faults'] = {'hang': True, 'crash_after_s': 15}
    app = app_factory()
    async with app.router.lifespan_context(app):
        h, ctx = app.state.handler, ServerCallContext()
        task = await h.on_message_send(request(), ctx)
        cancelled = await h.on_cancel_task(CancelTaskRequest(id=task.id), ctx)
        assert cancelled.status.state == TaskState.TASK_STATE_CANCELED
        await asyncio.sleep(.2)
        saved = await h.on_get_task(GetTaskRequest(id=task.id), ctx)
        assert saved.status.state == TaskState.TASK_STATE_CANCELED
        assert fired == []
        assert not any(e['kind']=='task_completed' for e in server.STATE['events'])


def test_answers_derive_from_truth_even_if_stored_gold_is_corrupted():
    task = deepcopy(server.TASKS['T-000002'])
    expected = task['gold']
    task['gold'] = {'injected': 'must not be used'}
    server.STATE['faults'] = {}
    answer, meta = server.build_answer(task)
    assert answer == expected
    assert meta['asOf'] == task['params']['as_of']


@pytest.mark.parametrize('url', ['https://example.com/hooks/a2a', 'http://127.0.0.1:9001/admin',
                                'http://127.0.0.1:9001/hooks/a2a?target=external'])
def test_callback_destination_must_be_exact_local_webhook(url, monkeypatch):
    monkeypatch.setenv('A2_ALLOWED_CALLBACK_URL', 'http://127.0.0.1:9001/hooks/a2a')
    with pytest.raises(InvalidParamsError):
        server.validate_push_url(url)


@pytest.mark.asyncio
@pytest.mark.parametrize('fault,flag,state', [
    ('require_input','inputProvided',TaskState.TASK_STATE_INPUT_REQUIRED),
    ('require_auth','authorizationGranted',TaskState.TASK_STATE_AUTH_REQUIRED)])
async def test_sdk_continuation_uses_existing_task_and_is_deduplicated(app_factory,fault,flag,state):
    server.STATE['faults'] = {fault:True,'fixed_ms':100}
    app=app_factory()
    async with app.router.lifespan_context(app):
        h,ctx=app.state.handler,ServerCallContext()
        paused=await h.on_message_send(request(),ctx)
        assert paused.status.state==state
        followup=request('continuation')
        followup.message.task_id=paused.id
        followup.message.context_id=paused.context_id
        followup.message.metadata.update({flag:True})
        continued=await h.on_message_send(followup,ctx)
        await asyncio.sleep(.1)
        again=await h.on_message_send(followup,ctx)
        assert continued.id==paused.id==again.id
        assert again.status.state==TaskState.TASK_STATE_COMPLETED
        assert len(server.STATE['tasks_started'])==2
        assert len({x['task_id'] for x in server.STATE['tasks_started']})==1
