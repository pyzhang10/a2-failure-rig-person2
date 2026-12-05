"""Loopback UI/API adapter for Person 2's submit, cancel, resume and history operations.

Person 3 can replace this small view while keeping these operations and Evidence events.
Run the complete local integration with: python -m rig.demo
"""
from __future__ import annotations
import asyncio
import json
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse
from starlette.routing import Route
from starlette.middleware.trustedhost import TrustedHostMiddleware
from caller.assistant import Assistant, Budgets, Evidence, RequestStore
from rig.kitpaths import load_tasks, skill_budgets


def build_app(gateway_url, folder: Path, time_scale=1.0):
    folder.mkdir(parents=True, exist_ok=True)
    store = RequestStore(folder/'requests.sqlite')
    events, jobs = [], {}
    evidence = Evidence(folder, time_scale, event_sink=events.append)
    assistant = Assistant(gateway_url=gateway_url, mode='contract', evidence=evidence,
                          time_scale=time_scale, budgets=Budgets(), store=store)

    def launch(ref, operation):
        async def run():
            try:
                await operation()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                evidence.call('driver_error', ref=ref, error=str(exc))
                evidence.say('failed', f'I could not finish checking ref {ref}. Its record is saved. '
                             'You can check its status or resume it; no replacement was created.', ref=ref)
        task = asyncio.create_task(run())
        jobs.setdefault(ref, set()).add(task)
        task.add_done_callback(lambda t: jobs[ref].discard(t))

    @asynccontextmanager
    async def lifespan(app):
        async with assistant:
            for row in store.open_requests():
                launch(row['ref'], lambda ref=row['ref']: assistant.resume_request(ref))
            try:
                yield
            finally:
                pending = [t for group in jobs.values() for t in group]
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                store.close()
                evidence.caller.close(); evidence.customer.close()

    async def home(request):
        return HTMLResponse((Path(__file__).with_name('view.html')).read_text(encoding='utf-8'))

    async def history(request):
        return JSONResponse({'requests': assistant.request_history(), 'events': events[-500:]})

    async def mutate(request: Request):
        # Only same-origin JSON actions can mutate this local demonstration.
        if request.headers.get('origin') not in (None, str(request.base_url).rstrip('/')):
            return JSONResponse({'error':'Origin is not this local application'}, status_code=403)
        if not request.headers.get('content-type','').startswith('application/json'):
            return JSONResponse({'error':'Send application/json'}, status_code=415)
        try:
            body = await request.json()
            ref = request.path_params.get('ref')
            if ref is None:
                task = load_tasks().get(body.get('task_ref','T-000002'))
                if not task:
                    raise ValueError('Unknown synthetic task reference')
                bud = skill_budgets()[task['skill']]
                ref = await assistant.begin_request(task, body.get('transport','poll'),
                                                    Budgets(soft_s=bud['soft'], hard_s=bud['hard']))
                launch(ref, lambda: assistant.resume_request(ref, announce=False))
            else:
                if not store.get(ref):
                    return JSONResponse({'error':'Unknown request reference'}, status_code=404)
                action = body.get('action')
                if action == 'cancel':
                    launch(ref, lambda: assistant.cancel_request(ref))
                elif action == 'check':
                    launch(ref, lambda: assistant.check_request(ref))
                elif action == 'resume':
                    if not jobs.get(ref):
                        launch(ref, lambda: assistant.resume_request(ref))
                elif action in ('reply', 'authorize'):
                    launch(ref, lambda: assistant.continue_request(ref, reply=body.get('reply'),
                                                                   authorized=action=='authorize'))
                else:
                    raise ValueError('Unknown action')
            return JSONResponse({'ref':ref}, status_code=202)
        except (ValueError, TypeError) as exc:
            return JSONResponse({'error':str(exc)}, status_code=400)

    app = Starlette(routes=[Route('/',home), Route('/api/requests',history),
                            Route('/api/requests',mutate,methods=['POST']),
                            Route('/api/requests/{ref}',mutate,methods=['POST'])], lifespan=lifespan)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=['127.0.0.1','localhost','[::1]','testserver'])
    app.state.assistant = assistant
    return app
