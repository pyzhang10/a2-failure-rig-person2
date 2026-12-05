import asyncio
from starlette.testclient import TestClient
from caller.app import build_app
from caller.assistant import Assistant
from rig.kitpaths import load_tasks


def test_local_interface_submits_and_restores_history(tmp_path, monkeypatch):
    task = load_tasks()['T-000002']
    async def enter(self):return self
    async def leave(self,*args):pass
    async def send(self,msg,blocking=False):
        return {'id':'ui-task','contextId':msg.context_id,'status':{'state':'TASK_STATE_WORKING'}}
    async def get(self,tid):
        return {'id':tid,'contextId':'ctx','status':{'state':'TASK_STATE_COMPLETED'},
                'artifacts':[{'parts':[{'data':task['gold']}],
                              'metadata':{'sources':task['supporting_doc_ids'],'asOf':task['params']['as_of']}}]}
    monkeypatch.setattr(Assistant,'__aenter__',enter)
    monkeypatch.setattr(Assistant,'__aexit__',leave)
    monkeypatch.setattr(Assistant,'a2a_send',send)
    monkeypatch.setattr(Assistant,'a2a_get',get)
    app=build_app('http://127.0.0.1:9998/',tmp_path)
    with TestClient(app) as client:
        assert client.get('/').status_code==200
        assert client.post('/api/requests',content='{}').status_code==415
        assert client.post('/api/requests',json={},headers={'Origin':'https://untrusted.example'}).status_code==403
        response=client.post('/api/requests',json={'task_ref':'T-000002'})
        assert response.status_code==202
        ref=response.json()['ref']
        rows=client.get('/api/requests').json()['requests']
        assert rows[0]['ref']==ref
        assert rows[0]['result']['answer']==task['gold']
        assert 'push_token' not in rows[0]
    # A new web-app instance reads the same completed answer; it does not submit again.
    with TestClient(build_app('http://127.0.0.1:9998/',tmp_path)) as client:
        rows=client.get('/api/requests').json()['requests']
        assert rows[0]['ref']==ref and rows[0]['result']['answer']==task['gold']
