"""partner-marketing-agent: an A2A v1.0 callee you can drive into failure on demand.

Built on the official a2a-sdk (1.1.2). It answers the kit's synthetic tasks (tasks.jsonl),
takes as long as the timing profile says (latency_schedule.py), and misbehaves when the rig
asks it to through a side admin API (`/_rig/*`, called directly, never through the gateway).

Run:
    python -m callee.server --port 9500 --time-scale 0.02

Faults (PUT /_rig/faults; dedup is on by default, failure injections are off):
    hang                 work enters WORKING and never finishes, no heartbeats      FM-08
    crash_after_s        process exits N (scaled) seconds into the work            FM-09
    no_heartbeat         progress only at phase boundaries (long silent gaps)      FM-15
    silent_gap_s         force one silent gap of N seconds mid-work                FM-15
    status_503_once      accept + start work, then answer the first send with 503  FM-02/FM-28
    partial              drop a required key from the answer, still COMPLETED      FM-22
    malformed            answer as TextPart junk instead of the promised DataPart  FM-23
    wrong                answer from a superseded/draft source (plausible, wrong)  FM-24
    dedup                true by default; false only for the naive control       FM-02
    heartbeat_s          heartbeat interval in real seconds before scaling (default 20)
    fixed_ms             override schedule: total work time in ms (before scaling)
    label_partial        callee-side mitigation for FM-22: mark partial artifacts
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import sys
import time
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import uvicorn
from google.protobuf.json_format import MessageToDict
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from a2a.helpers.proto_helpers import (
    new_data_part,
    new_task_from_user_message,
    new_text_message,
    new_text_part,
)
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.context import ServerCallContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.server.tasks.database_task_store import DatabaseTaskStore
from a2a.server.tasks.base_push_notification_sender import BasePushNotificationSender
from a2a.server.tasks.inmemory_push_notification_config_store import (
    InMemoryPushNotificationConfigStore,
)
from a2a.types import (
    AgentCapabilities,
    AgentCard,
    AgentInterface,
    AgentSkill,
    Role,
    TaskState,
    TaskPushNotificationConfig,
)
from a2a.utils.proto_utils import to_stream_response

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from rig.kitpaths import KIT, load_tasks, load_schedule, play  # noqa: E402
from callee.idempotency import ClaimStore, IdempotentHandler  # noqa: E402
from callee.synthetic import resolve  # noqa: E402
from a2a.utils.errors import InvalidParamsError  # noqa: E402

SKILLS = ["product_lookup", "pricing_context", "competitive_brief",
          "content_recommendation", "campaign_summary"]

# ---------------------------------------------------------------- shared state

STATE: dict[str, Any] = {
    "faults": {},
    "time_scale": 1.0,
    "events": [],          # callee-side evidence: every notable thing, timestamped
    "seen_messages": {},   # messageId -> task_id (dedup table)
    "tasks_started": [],   # (messageId, task_id, kit task ref) per execute() call
    "send_count": 0,
    "callback_secret": os.environ.get("A2_CALLBACK_SECRET", "rig-shared-secret"),
}
TASKS = load_tasks()
DB_PATH: str | None = None     # set by --db; None = in-memory (nothing survives a restart)


def log(kind: str, **kw: Any) -> None:
    STATE["events"].append({"t": time.time(), "kind": kind, **kw})


def fault(name: str, default: Any = None) -> Any:
    return STATE["faults"].get(name, default)


def scaled(seconds: float) -> float:
    return seconds * STATE["time_scale"]


# ---------------------------------------------------------------- answers


def find_task(prompt: str, metadata: dict) -> dict | None:
    ref = (metadata or {}).get("kitTaskRef")
    if ref and ref in TASKS:
        return TASKS[ref]
    for t in TASKS.values():
        if t["prompt"] == prompt:
            return t
    return None


def build_answer(kit_task: dict | None) -> tuple[Any, dict]:
    """Derive from synthetic truth, then apply only the explicitly requested fault."""
    meta: dict[str, Any] = {}
    if kit_task is None:
        return {"error": "unknown task"}, meta
    answer, meta = resolve(kit_task)
    if fault("wrong") and isinstance(answer, dict):
        # FM-24: retriever ignored document status; one numeric value comes from a superseded doc
        answer = dict(answer)
        for k, v in answer.items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                answer[k] = round(v * 1.07, 2)
                break
        from rig.detectors import stale_alternative
        meta["sources"] = [stale_alternative(s) for s in meta["sources"]]
        if "doc_id" in answer:
            answer["doc_id"] = stale_alternative(answer["doc_id"])
        log("fault_wrong_answer", task=kit_task["task_id"])
    if fault("partial") and isinstance(answer, dict):
        required = kit_task.get("expected_answer_schema", {}).get("required", [])
        if required:
            answer = {k: v for k, v in answer.items() if k != required[-1]}
            log("fault_partial_answer", task=kit_task["task_id"], dropped=required[-1])
            if fault("label_partial"):
                meta["partial"] = True
                meta["missing"] = [required[-1]]
    return answer, meta


# ---------------------------------------------------------------- executor


class PartnerMarketingExecutor(AgentExecutor):
    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        msg = context.message
        msg_meta = MessageToDict(msg.metadata) if msg.HasField("metadata") else {}
        prompt = " ".join(p.text for p in msg.parts if p.HasField("text"))
        kit_task = find_task(prompt, msg_meta)
        task_id, ctx_id = context.task_id, context.context_id
        if context.current_task is None:
            task = new_task_from_user_message(msg)
            task.id, task.context_id = task_id, ctx_id
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task_id, ctx_id)
        STATE["tasks_started"].append(
            {"t": time.time(), "message_id": msg.message_id, "task_id": task_id,
             "kit_ref": kit_task["task_id"] if kit_task else None}
        )
        log("task_started", task_id=task_id, message_id=msg.message_id)

        if kit_task is None or kit_task["skill"] not in SKILLS:
            await updater.update_status(TaskState.TASK_STATE_REJECTED, new_text_message(
                "This synthetic task is not supported. Choose a task from the supplied corpus.",
                role=Role.ROLE_AGENT, task_id=task_id, context_id=ctx_id))
            return
        # Local simulation only: no external sign-in and no real credentials.
        if fault("require_input") and not msg_meta.get("inputProvided"):
            await updater.update_status(TaskState.TASK_STATE_INPUT_REQUIRED, new_text_message(
                "Confirm the product and date for this synthetic lookup.", role=Role.ROLE_AGENT,
                task_id=task_id, context_id=ctx_id))
            return
        if fault("require_auth") and not msg_meta.get("authorizationGranted"):
            await updater.update_status(TaskState.TASK_STATE_AUTH_REQUIRED, new_text_message(
                "Approve this local synthetic lookup to continue; no credentials are requested.",
                role=Role.ROLE_AGENT, task_id=task_id, context_id=ctx_id))
            return

        # Deadline propagation (FM-27 contract): fail fast if the work cannot fit.
        deadline = msg_meta.get("deadline")
        if deadline:
            remaining = float(deadline) - time.time()
            if remaining <= 0:
                await updater.failed(new_text_message(
                    "Deadline already passed when the request arrived; not starting work.",
                    role=Role.ROLE_AGENT, task_id=task_id, context_id=ctx_id))
                return

        await updater.start_work(new_text_message(
            "Queued; starting work.", role=Role.ROLE_AGENT, task_id=task_id, context_id=ctx_id))

        entry = self._schedule_entry(kit_task)
        hb_real = float(fault("heartbeat_s", 20))
        last_beat = {"t": time.time()}

        async def on_phase(name: str, ms: int) -> None:
            log("phase", task_id=task_id, phase=name, ms=ms)
            await updater.update_status(
                _working(),
                new_text_message(PHASE_WORDS.get(name, name), role=Role.ROLE_AGENT,
                                 task_id=task_id, context_id=ctx_id),
                metadata={"phase": name, "phaseMs": ms},
            )
            last_beat["t"] = time.time()

        async def on_progress(name: str, i: int, n: int) -> None:
            if fault("no_heartbeat"):
                return
            await updater.update_status(
                _working(),
                new_text_message(f"{PHASE_WORDS.get(name, name)} ({i}/{n})",
                                 role=Role.ROLE_AGENT, task_id=task_id, context_id=ctx_id),
                metadata={"phase": name, "progress": f"{i}/{n}"},
            )
            last_beat["t"] = time.time()

        async def heartbeat() -> None:
            while True:
                await asyncio.sleep(scaled(hb_real) / 2)
                if time.time() - last_beat["t"] >= scaled(hb_real):
                    await updater.update_status(_working(), metadata={"heartbeat": True})
                    last_beat["t"] = time.time()

        crash = fault("crash_after_s")
        crash_timer = (asyncio.get_running_loop().call_later(scaled(float(crash)), _crash, task_id)
                       if crash is not None else None)

        hb_task = None
        if not fault("hang") and not fault("no_heartbeat"):
            hb_task = asyncio.create_task(heartbeat())
        try:
            if fault("hang"):
                log("fault_hang", task_id=task_id)
                await asyncio.Event().wait()
            if fault("silent_gap_s"):
                await on_phase("retrieval", int(float(fault("silent_gap_s")) * 1000))
                log("fault_silent_gap", task_id=task_id, seconds=fault("silent_gap_s"))
                await asyncio.sleep(scaled(float(fault("silent_gap_s"))))
            await play(entry, on_phase=on_phase, on_progress=on_progress,
                       time_scale=STATE["time_scale"])
        finally:
            if crash_timer:
                crash_timer.cancel()
            if hb_task:
                hb_task.cancel()
                with suppress(asyncio.CancelledError):
                    await hb_task

        answer, art_meta = build_answer(kit_task)
        if fault("malformed"):
            log("fault_malformed", task_id=task_id)
            parts = [new_text_part('{"status": "active", "orderable": tr')]  # FM-23
        elif answer is None:
            art_meta["abstained"] = True
            parts = [new_text_part("The synthetic truth does not contain an answer to this request.")]
        else:
            parts = [new_data_part(answer)]
        await updater.add_artifact(parts, name="answer", metadata=art_meta, last_chunk=True)
        done_text = "Done."
        if art_meta.get("partial"):
            done_text = f"Done, but partial: missing {', '.join(art_meta['missing'])}."
        await updater.complete(new_text_message(done_text, role=Role.ROLE_AGENT,
                                                task_id=task_id, context_id=ctx_id))
        log("task_completed", task_id=task_id)

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        updater = TaskUpdater(event_queue, context.task_id, context.context_id)
        log("task_canceled", task_id=context.task_id)
        await updater.cancel()

    @staticmethod
    def _schedule_entry(kit_task: dict | None) -> dict:
        fixed = fault("fixed_ms")
        if fixed is not None:
            ms = int(fixed)
            return {"outcome": "success", "phases": [
                {"name": "queue", "ms": int(ms * 0.05), "progress_events": 0},
                {"name": "retrieval", "ms": int(ms * 0.55), "progress_events": max(1, ms // 15000)},
                {"name": "reasoning", "ms": int(ms * 0.35), "progress_events": max(1, ms // 20000)},
                {"name": "postprocess", "ms": int(ms * 0.05), "progress_events": 0}]}
        sched = load_schedule()
        key = kit_task["task_id"] if kit_task else "unknown"
        entry = sched.for_task(key)
        if entry["outcome"] == "hang" and not fault("hang"):
            # Only hang when the rig asks for it; keep the other runs deterministic.
            entry = sched.filter(outcome="success").for_task(key)
        return entry


PHASE_WORDS = {
    "queue": "Waiting for a worker",
    "retrieval": "Searching current datasheets and price lists",
    "reasoning": "Working out the answer",
    "postprocess": "Formatting the answer",
}


def _working():
    from a2a.types import TaskState
    return TaskState.TASK_STATE_WORKING


def _crash(task_id: str) -> None:
    log("fault_crash", task_id=task_id)
    _dump_events()
    os._exit(17)


# ---------------------------------------------------------------- push notifications


class SignedPushSender(BasePushNotificationSender):
    """Adds what the bare SDK sender lacks: HMAC signature, delivery id, timestamp."""

    async def _dispatch_notification(self, event, push_info: TaskPushNotificationConfig,
                                     task_id: str) -> bool:
        body = json.dumps(MessageToDict(to_stream_response(event))).encode()
        ts = str(int(time.time()))
        delivery_id = uuid.uuid4().hex
        sig = hmac.new(STATE["callback_secret"].encode(),
                       f"{ts}.{delivery_id}.".encode() + body, hashlib.sha256).hexdigest()
        headers = {"Content-Type": "application/json", "X-A2A-Timestamp": ts,
                   "X-A2A-Delivery-Id": delivery_id, "X-Signature": f"sha256={sig}"}
        if push_info.token:
            headers["X-A2A-Notification-Token"] = push_info.token
        try:
            r = await self._client.post(push_info.url, content=body, headers=headers)
            log("callback_sent", task_id=task_id, url=push_info.url, status=r.status_code,
                delivery_id=delivery_id)
            return r.status_code < 300
        except Exception as e:  # noqa: BLE001
            log("callback_failed", task_id=task_id, url=push_info.url, error=repr(e))
            return False


# ---------------------------------------------------------------- middleware (dedup, 503)


class SendMessageMiddleware(BaseHTTPMiddleware):
    """Sits in front of the SDK's JSON-RPC route.

    * dedup: a repeated messageId returns the existing task instead of starting a new one.
    * status_503_once: let the first SendMessage start work, then answer it with 503 so a
      retrying layer (gateway retrying-lb, or a naive caller) sends it again.
    """

    async def dispatch(self, request: Request, call_next):
        if request.method != "POST" or request.url.path != "/":
            return await call_next(request)
        body = await request.body()
        try:
            rpc = json.loads(body)
        except ValueError:
            return await call_next(request)
        method = rpc.get("method")
        if method not in ("SendMessage", "SendStreamingMessage"):
            return await call_next(request)
        STATE["send_count"] += 1
        mid = rpc.get("params", {}).get("message", {}).get("messageId")
        log("send_arrived", message_id=mid, method=method, n=STATE["send_count"],
            request_id=request.headers.get("x-request-id"))
        STATE.setdefault("_first_send", time.time())
        over = fault("overloaded_s")
        if over is not None and time.time() - STATE["_first_send"] < scaled(float(over)):
            log("fault_overloaded_503", message_id=mid)   # FM-28: refuse before any work
            return JSONResponse({"error": "overloaded"}, status_code=503)
        response = await call_next(request)
        if method == "SendMessage" and response.status_code == 200:
            raw = b"".join([chunk async for chunk in response.body_iterator])
            if fault("status_503_once") and not STATE.get("_503_done"):
                STATE["_503_done"] = True
                log("fault_503", message_id=mid)
                return JSONResponse({"error": "service unavailable"}, status_code=503)
            return Response(raw, status_code=200, headers={
                k: v for k, v in response.headers.items() if k.lower() != "content-length"},
                media_type=response.media_type)
        return response


# ---------------------------------------------------------------- admin API (rig only)


async def put_faults(request: Request) -> JSONResponse:
    STATE["faults"] = await request.json()
    STATE.pop("_503_done", None)
    STATE.pop("_first_send", None)
    log("faults_set", faults=STATE["faults"])
    return JSONResponse({"faults": STATE["faults"]})


async def get_state(request: Request) -> JSONResponse:
    return JSONResponse({"faults": STATE["faults"], "send_count": STATE["send_count"],
                         "tasks_started": STATE["tasks_started"], "events": STATE["events"]})


async def reset(request: Request) -> JSONResponse:
    STATE.update(faults={}, events=[], seen_messages={}, tasks_started=[], send_count=0)
    STATE.pop("_503_done", None)
    STATE.pop("_first_send", None)
    return JSONResponse({"ok": True})


def _dump_events() -> None:
    path = os.environ.get("A2_CALLEE_EVENTS")
    if path:
        Path(path).write_text(json.dumps({"events": STATE["events"],
                                          "tasks_started": STATE["tasks_started"]}, indent=1))


# ---------------------------------------------------------------- app


def make_card(public_url: str) -> AgentCard:
    return AgentCard(
        name="partner-marketing-agent",
        description="Synthetic QIS product, pricing and competitive answers (A2 rig callee).",
        version="0.1.0",
        supported_interfaces=[AgentInterface(protocol_binding="JSONRPC", url=public_url,
                                             protocol_version="1.0")],
        capabilities=AgentCapabilities(streaming=True, push_notifications=True),
        default_input_modes=["text/plain"],
        default_output_modes=["application/json"],
        skills=[AgentSkill(id=s, name=s, description=s, tags=[s]) for s in SKILLS],
    )


HANDLER: DefaultRequestHandler

NON_TERMINAL = ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING")


async def recover_orphans() -> None:
    """Server-side contract, rule 'restart': a task that was SUBMITTED or WORKING when the
    process died has no worker any more. Leaving it WORKING would make every poller wait until
    its hard budget (a lie about progress). Mark it FAILED, say why, and say it is safe to send
    again (every skill here is read-only)."""
    from a2a.types import ListTasksRequest, TaskState
    from google.protobuf.timestamp_pb2 import Timestamp
    ctx = ServerCallContext()
    token, fixed = "", 0
    while True:
        page = await HANDLER.task_store.list(ListTasksRequest(page_size=100, page_token=token),
                                             ctx)
        for t in page.tasks:
            if TaskState.Name(t.status.state) not in NON_TERMINAL:
                continue
            was = TaskState.Name(t.status.state)
            t.status.state = TaskState.TASK_STATE_FAILED
            t.status.message.CopyFrom(new_text_message(
                "Interrupted: the product agent restarted before this task finished. No partial "
                "answer was kept. Safe to send again.", role=Role.ROLE_AGENT, task_id=t.id,
                context_id=t.context_id))
            ts = Timestamp()
            ts.GetCurrentTime()
            t.status.timestamp.CopyFrom(ts)
            skill = next((MessageToDict(m.metadata).get("skill") for m in t.history
                          if m.HasField("metadata") and MessageToDict(m.metadata).get("skill")), None)
            safe = skill in SKILLS
            t.metadata.update({"failureClass": "INTERRUPTED_BY_RESTART", "retryable": safe,
                               "sideEffects": "none" if safe else "unknown"})
            if not safe:
                t.status.message.CopyFrom(new_text_message(
                    "Interrupted by a server restart; effects are unknown. Check before resubmitting.",
                    role=Role.ROLE_AGENT, task_id=t.id, context_id=t.context_id))
            await HANDLER.task_store.save(t, ctx)
            fixed += 1
            log("orphan_marked_failed", task_id=t.id, was=was)
        token = page.next_page_token
        if not token:
            break
    log("startup_recovery_done", orphans=fixed, store="sqlite" if DB_PATH else "memory")


def validate_push_url(url: str) -> None:
    allowed = os.environ.get("A2_ALLOWED_CALLBACK_URL", "")
    parts = urlsplit(url)
    if (not allowed or url != allowed or parts.hostname not in ("127.0.0.1", "localhost", "::1")
            or parts.scheme != "http" or parts.username or parts.password
            or parts.path != "/hooks/a2a" or parts.query or parts.fragment):
        raise InvalidParamsError(message="Callback URL is not the configured local webhook")


def build_app(public_url: str) -> Starlette:
    global HANDLER
    from contextlib import asynccontextmanager
    card = make_card(public_url)
    store = InMemoryPushNotificationConfigStore()
    engine = None
    if DB_PATH:
        from sqlalchemy.ext.asyncio import create_async_engine
        Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
        engine = create_async_engine(f"sqlite+aiosqlite:///{Path(DB_PATH).resolve().as_posix()}")
        task_store = DatabaseTaskStore(engine)
    else:
        task_store = InMemoryTaskStore()
    claims = ClaimStore(Path(DB_PATH).with_suffix(".dedup.sqlite") if DB_PATH else None)
    push_http = httpx.AsyncClient(timeout=10, follow_redirects=False, trust_env=False)
    HANDLER = IdempotentHandler(
        claims=claims, enabled=lambda: fault("dedup", True), log=log,
        validate_push=validate_push_url,
        agent_executor=PartnerMarketingExecutor(),
        task_store=task_store,
        agent_card=card,
        push_config_store=store,
        push_sender=SignedPushSender(push_http, store),
    )

    @asynccontextmanager
    async def lifespan(app):
        if DB_PATH:
            await task_store.initialize()
            await HANDLER.reconcile_claims()
            await recover_orphans()
        else:
            log("startup_recovery_done", orphans=0, store="memory")
        try:
            yield
        finally:
            await HANDLER.aclose()
            await push_http.aclose()
            claims.close()
            if engine:
                await engine.dispose()

    routes = [
        *create_agent_card_routes(card),
        *create_jsonrpc_routes(HANDLER, rpc_url="/"),
        Route("/_rig/faults", put_faults, methods=["PUT"]),
        Route("/_rig/state", get_state, methods=["GET"]),
        Route("/_rig/reset", reset, methods=["POST"]),
    ]
    app = Starlette(routes=routes, lifespan=lifespan)
    app.state.handler = HANDLER
    app.add_middleware(SendMessageMiddleware)
    return app


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9500)
    ap.add_argument("--public-url", default=None,
                    help="URL the agent card advertises (point it at the gateway)")
    ap.add_argument("--time-scale", type=float, default=1.0)
    ap.add_argument("--faults", default="{}", help="initial faults as JSON")
    ap.add_argument("--db", default="runtime/callee_tasks.sqlite",
                    help="SQLite file for tasks and a separate durable admission table")
    ap.add_argument("--in-memory", action="store_true", help="Naive baseline only; disables persistence")
    args = ap.parse_args()
    global DB_PATH
    DB_PATH = None if args.in_memory else args.db
    STATE["time_scale"] = args.time_scale
    STATE["faults"] = json.loads(args.faults)
    url = args.public_url or f"http://127.0.0.1:{args.port}/"
    uvicorn.run(build_app(url), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
