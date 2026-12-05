"""rockstar-seller: the A2A caller plus the customer-facing assistant a seller sees.

Two behaviours, chosen per run:

* ``naive``    the "before": blocking calls, trusts end-of-stream, trusts callback payloads,
               retries with a fresh messageId, renders whatever comes back as the answer.
* ``contract`` the "after": the failure contract in report/failure-contract.md.

Everything the caller receives is written to ``caller_view.jsonl``; everything the seller is
shown is written to ``customer_view.jsonl``. Those are two of the four evidence records.

All waiting is in *model seconds* (what the seller would experience at real speed). The rig's
``time_scale`` turns them into wall-clock seconds, the same way the stand-in scales its timeouts.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import random
import time
import uuid
from dataclasses import dataclass, field, asdict
from contextlib import suppress
from urllib.parse import urlsplit
from pathlib import Path
from typing import Any

import httpx
import jsonschema
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.struct_pb2 import Struct

from a2a.client import ClientConfig, ClientFactory
from a2a.client.errors import A2AClientError, A2AClientTimeoutError
from a2a.utils.errors import TaskNotFoundError, TaskNotCancelableError, InvalidParamsError
from a2a.types import (
    CancelTaskRequest,
    GetTaskRequest,
    ListTasksRequest,
    Message,
    Part,
    Role,
    SendMessageConfiguration,
    SendMessageRequest,
    SubscribeToTaskRequest,
    TaskPushNotificationConfig,
    TaskState,
)

TERMINAL = {"TASK_STATE_COMPLETED", "TASK_STATE_FAILED", "TASK_STATE_CANCELED",
            "TASK_STATE_REJECTED"}
INTERRUPTED = {"TASK_STATE_INPUT_REQUIRED", "TASK_STATE_AUTH_REQUIRED"}

# Last HTTP response seen on this asyncio task (status + Apigee fault code), for classification.
_last_http: contextvars.ContextVar[dict] = contextvars.ContextVar("_last_http", default={})
_current_ref = contextvars.ContextVar("customer_request_ref", default=None)
READ_ONLY_SKILLS = {"product_lookup", "pricing_context", "competitive_brief",
                    "content_recommendation", "campaign_summary"}


class BudgetExpired(Exception):
    pass


# ---------------------------------------------------------------- evidence logs


class Evidence:
    def __init__(self, folder: Path, time_scale: float, event_sink=None):
        self.folder = folder
        self.event_sink = event_sink
        folder.mkdir(parents=True, exist_ok=True)
        self.caller = (folder / "caller_view.jsonl").open("a", encoding="utf-8")
        self.customer = (folder / "customer_view.jsonl").open("a", encoding="utf-8")
        self.t0 = time.time()
        self.scale = time_scale
        self.request_times = {}

    def _stamp(self, ref=None) -> dict:
        real = time.time() - self.t0
        stamp = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + f".{int(time.time()*1000)%1000:03d}Z",
                "t_real_s": round(real, 3), "t_model_s": round(real / self.scale, 2)}
        ref = ref or _current_ref.get()
        if ref in self.request_times:
            created, scale = self.request_times[ref]
            stamp.update(ref=ref, request_elapsed_s=round((time.time()-created)/scale, 3))
        return stamp

    def call(self, kind: str, **kw: Any) -> None:
        self.caller.write(json.dumps({**self._stamp(kw.get('ref')), "kind": kind, **kw}, default=str) + "\n")
        self.caller.flush()

    def say(self, kind: str, text: str, **kw: Any) -> None:
        rec = {**self._stamp(kw.get('ref')), "kind": kind, "text": text, **kw}
        self.customer.write(json.dumps(rec, default=str) + "\n")
        self.customer.flush()
        if self.event_sink:
            self.event_sink(dict(rec))
        print(f"  [seller sees @{rec['t_model_s']:>7.1f}s] {text}")


# ---------------------------------------------------------------- request store (durability)


from caller.store import RequestStore


# ---------------------------------------------------------------- assistant


@dataclass
class Budgets:
    ack_s: float = 2.0
    first_progress_s: float = 15.0
    heartbeat_s: float = 30.0
    stale_s: float = 60.0          # no status.timestamp change for this long = suspected hang
    soft_s: float = 100.0          # skill p90
    hard_s: float = 300.0          # min(2 x skill p95, 8 min)
    poll_s: float = 5.0
    max_retries: int = 2
    rpc_s: float = 10.0
    cancel_s: float = 5.0


@dataclass
class Outcome:
    ref: str
    final_state: str
    answer: Any = None
    labels: list[str] = field(default_factory=list)
    task_id: str | None = None


class Assistant:
    def __init__(self, *, gateway_url: str, mode: str, evidence: Evidence, time_scale: float,
                 budgets: Budgets, store: RequestStore | None = None,
                 webhook_url: str | None = None, seed: int | None = None):
        assert mode in ("naive", "contract")
        if time_scale <= 0:
            raise ValueError("time_scale must be positive")
        self.mode, self.ev, self.scale, self.b = mode, evidence, time_scale, budgets
        self.gateway_url = gateway_url.rstrip("/") + "/"
        self.store = store or RequestStore()
        self.webhook_url = webhook_url
        self.webhook = None            # caller.webhook.Webhook, set by the rig when used
        self._push_token = None
        self.last_task_id: str | None = None
        self.side_effect_on_complete = False   # e.g. "save a CRM note" once per answer
        self.client = None
        self._http: httpx.AsyncClient | None = None
        self.callback_signal: dict[str, asyncio.Event] = {}
        self.rng = random.Random(seed)
        self._request_locks: dict[str, asyncio.Lock] = {}
        self.stream_client = None

    # -------------------------------------------------- plumbing

    async def __aenter__(self) -> Assistant:
        validate_gateway(self.gateway_url)
        async def on_request(req: httpx.Request) -> None:
            _last_http.set({})
            req.headers.setdefault("X-Request-Id", uuid.uuid4().hex)
            req.headers["X-Agent-Name"] = "rockstar-seller"
            method = None
            try:
                method = json.loads(req.content or b"{}").get("method")
            except ValueError:
                pass
            self.ev.call("http_request", request_id=req.headers["X-Request-Id"], method=method,
                         http_method=req.method, url=str(req.url))

        async def on_response(resp: httpx.Response) -> None:
            info: dict[str, Any] = {"status": resp.status_code,
                                    "request_id": resp.request.headers.get("X-Request-Id")}
            ctype = resp.headers.get("content-type", "")
            if "event-stream" not in ctype:
                _last_http.set(info)
                await resp.aread()
                try:
                    body = resp.json()
                    info["body"] = body
                    fault = body.get("fault", {}).get("detail", {}).get("errorcode") \
                        if isinstance(body, dict) else None
                    if fault:
                        info["fault_code"] = fault
                except ValueError:
                    info["body_text"] = resp.text[:300]
            else:
                info["streaming"] = True
            _last_http.set(info)
            self.ev.call("http_response", **info)

        # Contract: the HTTP client never retries on its own (one retrying layer, FM-28).
        transport = httpx.AsyncHTTPTransport(retries=0, trust_env=False)
        self._http = httpx.AsyncClient(
            transport=transport, trust_env=False, timeout=httpx.Timeout(self._real(400), connect=self._real(3)),
            event_hooks={"request": [on_request], "response": [on_response]})
        factory = ClientFactory(ClientConfig(httpx_client=self._http, streaming=False, polling=False))
        try:
            # Discovery is setup, before the customer's clock; do not scale process-start overhead.
            self.client = await factory.create_from_url(self.gateway_url,
                resolver_http_kwargs={"timeout": httpx.Timeout(10, connect=3)})
        except BaseException:
            await self._http.aclose()
            raise
        interfaces = self.client._card.supported_interfaces
        if not interfaces or any(i.url.rstrip("/") != self.gateway_url.rstrip("/") for i in interfaces):
            await self._http.aclose()
            raise ValueError("Agent card must advertise the configured loopback gateway, not a direct callee URL")
        self.stream_client = ClientFactory(ClientConfig(httpx_client=self._http, streaming=True,
                                                        polling=False)).create(self.client._card)
        self.ev.call("agent_card", url=self.gateway_url,
                     advertised=[i.url for i in self.client._card.supported_interfaces])
        return self

    async def __aexit__(self, *exc: Any) -> None:
        if self._http:
            await self._http.aclose()

    def _real(self, model_s: float) -> float:
        return model_s * self.scale

    async def sleep(self, model_s: float) -> None:
        await asyncio.sleep(self._real(model_s))

    def now(self) -> float:
        return (time.time() - self.ev.t0) / self.scale

    def _message(self, kit_task: dict, message_id: str, deadline: float | None) -> Message:
        meta = Struct()
        meta.update({"kitTaskRef": kit_task["task_id"], "skill": kit_task["skill"],
                     **({"deadline": deadline} if deadline else {})})
        return Message(message_id=message_id, role=Role.ROLE_USER,
                       parts=[Part(text=kit_task["prompt"])], metadata=meta)

    def _classify(self, err: Exception) -> str:
        if isinstance(err, TaskNotFoundError):
            return "TASK_NOT_FOUND"
        if isinstance(err, InvalidParamsError):
            return "INVALID_REQUEST"
        info = _last_http.get()
        status, code = info.get("status"), info.get("fault_code") or ""
        if "GatewayTimeout" in code or status == 504:
            return "GATEWAY_TIMEOUT"
        if "ServiceUnavailable" in code:
            return "NOT_DELIVERED"
        if status == 503:
            return "UNAVAILABLE"
        if status == 413 or "TooBig" in code:
            return "TOO_LARGE"
        causes = []
        cause = err
        while cause and cause not in causes:
            causes.append(cause)
            cause = cause.__cause__ or cause.__context__
        if any(isinstance(e, (TimeoutError, httpx.TimeoutException, A2AClientTimeoutError)) for e in causes):
            return "CLIENT_TIMEOUT"
        if any(isinstance(e, httpx.TransportError) for e in causes) or "UnexpectedEOF" in code:
            return "CONNECTION_LOST"
        return "UNKNOWN"

    # -------------------------------------------------- A2A calls (each one logged)

    async def a2a_send(self, msg: Message, *, blocking: bool) -> dict:
        cfg = SendMessageConfiguration(return_immediately=not blocking)
        if self.webhook_url and self.mode == "contract":
            cfg.task_push_notification_config.CopyFrom(TaskPushNotificationConfig(
                url=self.webhook_url, token=(self.store.get(_current_ref.get()) or {}).get("push_token")
                or uuid.uuid4().hex))
            self._push_token = cfg.task_push_notification_config.token
            if self.webhook is not None:
                self.webhook.expect_token(self._push_token)
        elif self.webhook_url:
            cfg.task_push_notification_config.CopyFrom(TaskPushNotificationConfig(
                url=self.webhook_url))
        req = SendMessageRequest(message=msg, configuration=cfg)
        async for ev in self.client.send_message(req):
            d = MessageToDict(ev)
            self.ev.call("a2a_event", method="SendMessage", event=_slim(d))
            if "task" in d:
                self.last_task_id = d["task"]["id"]
            return d.get("task") or {"message": d.get("message")}
        raise A2AClientError("empty response")

    async def a2a_get(self, task_id: str) -> dict:
        t = await self.client.get_task(GetTaskRequest(id=task_id, history_length=1))
        d = MessageToDict(t)
        self.ev.call("a2a_event", method="GetTask", event=_slim(d))
        return d

    async def a2a_cancel(self, task_id: str) -> dict:
        t = await self.client.cancel_task(CancelTaskRequest(id=task_id))
        d = MessageToDict(t)
        self.ev.call("a2a_event", method="CancelTask", event=_slim(d))
        return d

    async def a2a_find_request(self, row):
        """Resolve a lost acknowledgement through the original context, without a new submit."""
        if not row["context_id"]:
            return None
        page_token = ""
        for _ in range(3):
            page = await self._bounded(lambda: self.client.list_tasks(ListTasksRequest(
                context_id=row["context_id"], page_size=100, page_token=page_token,
                history_length=1, include_artifacts=True)))
            self.ev.call("a2a_event", method="ListTasks", ref=row["ref"], event=_slim(MessageToDict(page)))
            for task in page.tasks:
                d = MessageToDict(task)
                if ((d.get("metadata") or {}).get("messageId") == row["message_id"]
                        or any(m.message_id == row["message_id"] for m in task.history)):
                    return d
            page_token = page.next_page_token
            if not page_token:
                return None
        return None

    async def a2a_stream(self, msg: Message):
        req = SendMessageRequest(message=msg, configuration=SendMessageConfiguration())
        async for ev in self.stream_client.send_message(req):
            d = MessageToDict(ev)
            self.ev.call("a2a_event", method="SendStreamingMessage", event=_slim(d))
            yield d

    async def a2a_resubscribe(self, task_id: str):
        async for ev in self.stream_client.subscribe(SubscribeToTaskRequest(id=task_id)):
            d = MessageToDict(ev)
            self.ev.call("a2a_event", method="SubscribeToTask", event=_slim(d))
            yield d

    # -------------------------------------------------- the seller-facing flows

    async def ask(self, kit_task: dict, *, transport: str = "poll") -> Outcome:
        """One customer request, end to end. The seller's clock starts here."""
        if self.mode == "naive":
            return await self._ask_naive(kit_task, transport)
        return await self._ask_contract(kit_task, transport)

    # ---- naive (the "before")

    async def _ask_naive(self, kit_task: dict, transport: str) -> Outcome:
        ref = kit_task["task_id"]
        self.ev.say("spinner", "…")  # a spinner, no words (CX-1 scores 1 at best)
        attempts = 0
        while True:
            attempts += 1
            msg = self._message(kit_task, uuid.uuid4().hex, None)  # fresh id every try (FM-02)
            try:
                if transport == "stream":
                    last = None
                    async for ev in self.a2a_stream(msg):
                        last = ev
                        st = _state_of(ev)
                        if st:
                            self.ev.say("status", _status_text(ev) or "Working…")
                    # end-of-stream treated as "finished" (FM-15)
                    self.ev.say("done", "Done.")
                    return Outcome(ref, "ASSUMED_DONE", answer=None)
                task = await self.a2a_send(msg, blocking=True)
                ans = _answer(task)
                self.ev.say("answer", f"Answer: {json.dumps(ans)}")
                return Outcome(ref, task.get("status", {}).get("state", "?"), answer=ans,
                               task_id=task.get("id"))
            except Exception as e:  # noqa: BLE001
                cls = self._classify(e)
                self.ev.call("error", error_class=cls, error=str(e)[:300])
                if attempts <= 3:  # immediate retry, no backoff, no budget (FM-28)
                    continue
                self.ev.say("error", f"Something went wrong ({_last_http.get().get('status')}).")
                return Outcome(ref, "ERROR")

    # ---- contract: one durable identity and one absolute deadline per request

    def _row(self, ref=None):
        row = self.store.get(ref or _current_ref.get())
        if not row:
            raise KeyError("Unknown customer request")
        return row

    def _remaining(self, ref=None):
        row = self._row(ref)
        return max(0.0, (row["deadline_at"] - time.time()) / row["time_scale"])

    async def _bounded(self, operation, *, rpc_s=None):
        remaining = self._remaining()
        if remaining <= 0:
            raise BudgetExpired()
        _last_http.set({})
        limit = min(remaining, self.b.rpc_s if rpc_s is None else rpc_s)
        try:
            async with asyncio.timeout(self._real(limit)):
                return await operation()
        except TimeoutError:
            if self._remaining() <= 0:
                raise BudgetExpired() from None
            raise

    async def _wait(self, seconds):
        remaining = self._remaining()
        if remaining <= 0:
            raise BudgetExpired()
        await self.sleep(min(seconds, remaining))
        if self._remaining() <= 0:
            raise BudgetExpired()

    def _finish(self, outcome, *, closed=True):
        self.store.update(outcome.ref, state=outcome.final_state, closed=int(closed),
                          result_json=json.dumps(asdict(outcome)))
        return outcome

    def request_history(self):
        """Safe projection for Person 3's history UI; tokens and message bodies stay private."""
        return [{k: r[k] for k in ("ref", "source_task_id", "created", "deadline_at", "state",
                                   "a2a_state", "task_id", "closed", "ack_text")} |
                {"result": self.store.result(r["ref"])} for r in self.store.history()]

    async def begin_request(self, kit_task: dict, transport: str = "poll", budgets: Budgets | None = None) -> str:
        b = budgets or self.b
        if transport not in {"poll", "stream"}:
            raise ValueError("transport must be poll or stream")
        ref = "R-" + uuid.uuid4().hex[:12]
        created = time.time()
        self.ev.request_times[ref] = (created, self.scale)
        deadline = created + self._real(b.hard_s)
        message_id = str(uuid.uuid4())
        msg = self._message(kit_task, message_id, deadline)
        msg.context_id = str(uuid.uuid4())
        msg.metadata.update({"requestRef": ref})
        ack = (f"Got it. I'm on it: {_short(kit_task['prompt'])} This usually takes under "
               f"{b.soft_s:.0f} s. I'll update you within {b.heartbeat_s:.0f} s and stop "
               f"waiting at {b.hard_s:.0f} s. Ref {ref}.")
        self.store.save(ref=ref, source_task_id=kit_task["task_id"], message_id=message_id,
                        message_payload=json.dumps(MessageToDict(msg)), transport=transport,
                        task_id=None, context_id=msg.context_id, skill=kit_task["skill"], created=created,
                        soft_s=b.soft_s, hard_s=b.hard_s, time_scale=self.scale,
                        deadline_at=deadline, soft_deadline_at=created+self._real(b.soft_s),
                        attempts=0, resubmits=0, closed=0, state="SUBMITTING",
                        push_token=uuid.uuid4().hex, ack_text=ack)
        self.ev.say("ack", ack, ref=ref, state="SUBMITTING", actions=["cancel", "history"])
        return ref

    async def _ask_contract(self, kit_task: dict, transport: str) -> Outcome:
        ref = await self.begin_request(kit_task, transport)
        return await self.resume_request(ref, announce=False)

    async def resume_request(self, ref, *, announce=True):
        """Retry/recover the same request. Never mint an identity just because a call failed."""
        async with self._request_locks.setdefault(ref, asyncio.Lock()):
            row = self._row(ref)
            self.ev.request_times[ref] = (row["created"], row["time_scale"])
            if row["closed"]:
                saved = self.store.result(ref)
                return Outcome(**saved) if saved else Outcome(ref, row["state"], task_id=row["task_id"])
            if abs(row["time_scale"] - self.scale) > 1e-9:
                raise ValueError("Resume with the original request time_scale")
            token = _current_ref.set(ref)
            try:
                if announce:
                    self.ev.say("resumed", f"Welcome back. Checking ref {ref}; "
                                f"{self._remaining():.0f} s remain in its original waiting limit.",
                                ref=ref, actions=["cancel", "history"])
                return await self._drive(ref)
            finally:
                _current_ref.reset(token)

    async def _drive(self, ref):
        while True:
            row = self._row(ref)
            if self._remaining() <= 0:
                return await self._give_up(ref, row["task_id"])
            if not row["task_id"] and row["attempts"]:
                try:
                    found = await self.a2a_find_request(row)
                    if found:
                        self._accept_task(ref, found)
                        row = self._row(ref)
                except BudgetExpired:
                    return await self._give_up(ref, row["task_id"])
                except Exception as e:
                    self.ev.call("error", error_class=self._classify(e), ref=ref, error=str(e)[:300])
            out = (await self.follow(ref, row["task_id"], row["skill"]) if row["task_id"]
                   else await self._submit(ref))
            if "resubmit" not in out.labels:
                return out
            row = self._row(ref)
            self.ev.say("retry", f"The product agent stopped after a restart and confirmed no changes "
                        f"were made. I'll retry this read-only lookup once within the original "
                        f"waiting limit. Ref {ref}.", ref=ref)
            msg = ParseDict(json.loads(row["message_payload"]), Message())
            msg.message_id = str(uuid.uuid4())
            msg.ClearField("task_id")
            msg.context_id = str(uuid.uuid4())
            self.store.update(ref, message_id=msg.message_id, message_payload=json.dumps(MessageToDict(msg)),
                              task_id=None, context_id=msg.context_id, attempts=0, retry_at=0,
                              resubmits=row["resubmits"]+1, state="SUBMITTING", a2a_state=None,
                              push_token=uuid.uuid4().hex)

    def _accept_task(self, ref, task):
        row = self._row(ref)
        tid = task["id"]
        self.last_task_id = tid
        chain = json.loads(row["task_chain"])
        if not any(x["task_id"] == tid for x in chain):
            chain.append({"task_id": tid, "message_id": row["message_id"], "attempts": row["attempts"]})
        self.store.update(ref, task_id=tid, context_id=task.get("contextId") or row["context_id"],
                          state=task.get("status", {}).get("state", "TASK_STATE_SUBMITTED"),
                          a2a_state=task.get("status", {}).get("state", "TASK_STATE_SUBMITTED"),
                          task_chain=json.dumps(chain))
        if self.webhook is not None:
            self.webhook.expect(tid, row["push_token"], self.callback_signal.setdefault(tid, asyncio.Event()))
        self.ev.call("contract", step="task_acknowledged", ref=ref, task_id=tid,
                     message_id=row["message_id"], deadline_at=row["deadline_at"])

    async def _submit(self, ref):
        retryable = {"UNAVAILABLE", "NOT_DELIVERED", "CONNECTION_LOST", "GATEWAY_TIMEOUT", "CLIENT_TIMEOUT"}
        while True:
            row = self._row(ref)
            if row["closed"]:
                saved = self.store.result(ref)
                return Outcome(**saved) if saved else Outcome(ref, row["state"], task_id=row["task_id"])
            try:
                if self._remaining() <= 0:
                    raise BudgetExpired()
                if row["attempts"] >= self.b.max_retries + 1:
                    return self._unconfirmed(ref, "Automatic retries are exhausted")
                if row["retry_at"] > time.time():
                    await self._wait((row["retry_at"] - time.time()) / self.scale)
                self.store.update(ref, attempts=row["attempts"]+1, retry_at=0)
                msg = ParseDict(json.loads(row["message_payload"]), Message())
                if row["transport"] == "stream":
                    return await self._stream_contract(msg, ref)
                task = await self._bounded(lambda: self.a2a_send(msg, blocking=False))
                if "id" not in task:
                    # This callee's contract promises durable tasks, not message-only replies.
                    return self._unconfirmed(ref, "The product agent did not return a task reference")
                self._accept_task(ref, task)
                return await self.follow(ref, task["id"], row["skill"])
            except BudgetExpired:
                return await self._give_up(ref, self._row(ref)["task_id"])
            except Exception as e:
                cls = self._classify(e)
                current = self._row(ref)
                self.ev.call("error", error_class=cls, error=str(e)[:300], attempt=current["attempts"], ref=ref)
                if cls in retryable and current["attempts"] <= self.b.max_retries:
                    back = min(8.0, 2.0 * 2 ** (current["attempts"]-1)) * (0.5+self.rng.random())
                    back = min(back, self._remaining())
                    self.store.update(ref, retry_at=time.time()+self._real(back))
                    self.ev.say("retry", f"The product agent did not confirm the request. I'll check again "
                                f"in about {back:.0f} s (attempt {current['attempts']+1} of "
                                f"{self.b.max_retries+1}), reusing the same request identity. "
                                f"Ref {ref}.", ref=ref)
                    continue
                if cls in {"TOO_LARGE", "INVALID_REQUEST"}:
                    self.ev.say("failed", f"The product agent rejected this request (permanent: {cls}). "
                                f"I don't have an answer. Ref {ref}. You can change the question; "
                                f"I won't retry it automatically.", ref=ref, actions=["history", "new_request"])
                    return self._finish(Outcome(ref, "REQUEST_REJECTED"))
                return self._unconfirmed(ref, f"Confirmation failed ({cls})")

    def _unconfirmed(self, ref, reason):
        self.ev.say("failed", f"{reason} (temporary or unknown delivery problem). I don't have an answer "
                    f"and cannot confirm whether work started. Ref {ref}. You can check this request's "
                    f"status; I won't create a replacement automatically.", ref=ref,
                    actions=["check_status", "cancel", "history"])
        return self._finish(Outcome(ref, "NOT_CONFIRMED", task_id=self._row(ref)["task_id"]), closed=False)

    def _soft_notice(self, ref):
        row = self._row(ref)
        if time.time() >= row["soft_deadline_at"] and not row["soft_notified"]:
            self.ev.say("soft_budget", f"This is taking longer than usual. I'll keep checking for up to "
                        f"{self._remaining():.0f} s more, then stop waiting. You can cancel now. Ref {ref}.",
                        ref=ref, actions=["cancel", "history"])
            self.store.update(ref, soft_notified=1)

    async def follow(self, ref, task_id, skill, *, resumed=False):
        last_ts, last_change, last_said = None, self.now(), self.now()
        last_phase, last_state, stale_said = None, None, False
        signal = self.callback_signal.setdefault(task_id, asyncio.Event())
        while True:
            row = self._row(ref)
            if row["closed"]:
                saved = self.store.result(ref)
                return Outcome(**saved) if saved else Outcome(ref, row["state"], task_id=task_id)
            try:
                if self._remaining() <= 0:
                    raise BudgetExpired()
                t = await self._bounded(lambda: self.a2a_get(task_id))
            except BudgetExpired:
                return await self._give_up(ref, task_id)
            except Exception as e:
                cls = self._classify(e)
                self.ev.call("error", error_class=cls, error=str(e)[:300], ref=ref)
                if cls == "TASK_NOT_FOUND":
                    self.ev.say("lost", f"I lost track of ref {ref}: the product agent no longer knows "
                                f"this task. I don't have an answer or proof of what happened. You can "
                                f"review it before starting again; I won't resubmit automatically.",
                                ref=ref, actions=["history"])
                    return self._finish(Outcome(ref, "LOST", task_id=task_id))
                if self.now()-last_said >= min(10, self.b.heartbeat_s/2):
                    self.ev.say("status", f"I can't reach the product agent to check ref {ref}. "
                                f"Its current state is unknown. I'll check again within the remaining "
                                f"{self._remaining():.0f} s.", ref=ref)
                    last_said = self.now()
                self._soft_notice(ref)
                try:
                    await self._wait(self.b.poll_s)
                except BudgetExpired:
                    return await self._give_up(ref, task_id)
                continue
            # A manual cancellation can finish while GetTask is in flight.
            if self._row(ref)["closed"]:
                saved = self.store.result(ref)
                return Outcome(**saved) if saved else Outcome(ref, self._row(ref)["state"], task_id=task_id)
            st = t["status"]["state"]
            self.store.update(ref, state=st, a2a_state=st, context_id=t.get("contextId") or row["context_id"])
            if st in TERMINAL:
                return self._render_terminal(ref, t, skill)
            if st in INTERRUPTED:
                kind = "input_required" if st == "TASK_STATE_INPUT_REQUIRED" else "auth_required"
                action = "reply" if kind == "input_required" else "authorize"
                self.ev.say(kind, f"{_status_text(t) or 'Your action is required.'} Ref {ref}.",
                            ref=ref, state=st, actions=[action, "cancel"])
                return Outcome(ref, st, task_id=task_id)
            ts = t["status"].get("timestamp")
            if ts != last_ts:
                last_ts, last_change, stale_said = ts, self.now(), False
            phase = (t.get("metadata") or {}).get("phase")
            if phase != last_phase and phase:
                self.ev.say("progress", f"{_PHASE.get(phase, phase)}. Ref {ref}.", ref=ref, state=st)
                last_phase, last_said = phase, self.now()
            elif st != last_state:
                text = "The product agent has started the lookup" if st == "TASK_STATE_WORKING" else "The request is queued"
                self.ev.say("progress", f"{text}. Ref {ref}.", ref=ref, state=st)
                last_said = self.now()
            elif self.now()-last_said >= self.b.heartbeat_s-5:
                self.ev.say("progress", f"Still waiting for ref {ref}. Last confirmed state: {st.removeprefix('TASK_STATE_').lower()}; "
                            f"no new status for {self.now()-last_change:.0f} s.", ref=ref, state=st)
                last_said = self.now()
            last_state = st
            self._soft_notice(ref)
            if self.now()-last_change >= self.b.stale_s and not stale_said:
                self.ev.say("suspected_hang", f"No new status for {self.now()-last_change:.0f} s. It may be stuck. "
                            f"I'll stop waiting after the remaining {self._remaining():.0f} s. "
                            f"You can cancel now. Ref {ref}.", ref=ref, actions=["cancel", "history"])
                self.ev.call("contract", step="suspected_hang", ref=ref, task_id=task_id)
                stale_said, last_said = True, self.now()
            try:
                async with asyncio.timeout(self._real(min(self.b.poll_s, self._remaining()))):
                    await signal.wait()
                    signal.clear()
                    self.ev.call("contract", step="woken_by_verified_callback", ref=ref, task_id=task_id)
            except TimeoutError:
                pass

    async def _give_up(self, ref, task_id):
        row = self._row(ref)
        self.ev.call("contract", step="hard_budget_exceeded", ref=ref, task_id=task_id)
        # Tell the seller at expiry; a cancellation round trip cannot extend visible waiting.
        self.ev.say("wait_limit", f"The {row['hard_s']:.0f} s waiting limit has been reached (temporary problem). "
                    f"I don't have an answer. Ref {ref}. I've stopped waiting and will ask it to stop. "
                    f"You can check the saved request in history.", ref=ref, actions=["history", "check_status"])
        return await self.cancel_request(ref, reason="hard_limit")

    async def cancel_request(self, ref, *, reason="user"):
        row = self._row(ref)
        if row["a2a_state"] in TERMINAL and self.store.result(ref):
            return Outcome(**self.store.result(ref))
        task_id = row["task_id"]
        self.store.update(ref, cancel_requested=1, closed=1, state="CANCEL_PENDING")
        task = None
        try:
            if task_id:
                _last_http.set({})
                async with asyncio.timeout(self._real(self.b.cancel_s)):
                    try:
                        task = await self.a2a_cancel(task_id)
                    except TaskNotCancelableError:
                        task = await self.a2a_get(task_id)
        except Exception as e:
            self.ev.call("error", error_class=self._classify(e), error=str(e)[:300], ref=ref)
        st = (task or {}).get("status", {}).get("state")
        if st == "TASK_STATE_CANCELED":
            self.store.update(ref, a2a_state=st)
            self.ev.say("failed", f"The request did not finish, so I cancelled it and confirmed it stopped. "
                        f"You don't have an answer. Ref {ref}. You can start a new lookup or change the "
                        f"question; I won't retry this one.", ref=ref, state=st, actions=["history", "new_request"])
            return self._finish(Outcome(ref, st, task_id=task_id, labels=[reason]))
        if st in TERMINAL:
            # It may have completed just before cancellation. Preserve, do not overwrite, that truth.
            out = self._render_terminal(ref, task, row["skill"], allow_resubmit=False)
            self.ev.say("status", f"Ref {ref} had already reached {st.removeprefix('TASK_STATE_').lower()} "
                        f"when cancellation was checked. Its result is saved in history.", ref=ref)
            return out
        self.ev.say("failed", f"I stopped waiting, but couldn't confirm the request stopped (temporary problem). "
                    f"I don't have an answer. Ref {ref}. You can check its status from history; "
                    f"I won't start a replacement or promise a background notification.",
                    ref=ref, actions=["history", "check_status"])
        return self._finish(Outcome(ref, "CANCEL_UNCONFIRMED", task_id=task_id, labels=[reason]))

    async def check_request(self, ref):
        """One explicit history refresh, even after the foreground deadline; never resubmits."""
        row = self._row(ref)
        token = _current_ref.set(ref)
        try:
            if not row["task_id"]:
                return Outcome(ref, row["state"], labels=["delivery_unknown"])
            _last_http.set({})
            async with asyncio.timeout(self._real(self.b.rpc_s)):
                task = await self.a2a_get(row["task_id"])
            st = task["status"]["state"]
            if st in TERMINAL:
                return self._render_terminal(ref, task, row["skill"], allow_resubmit=False)
            if row["a2a_state"] in TERMINAL:
                self.ev.call("contract", step="backwards_state_rejected", ref=ref, observed=st)
                return Outcome(**self.store.result(ref))
            self.store.update(ref, a2a_state=st)
            self.ev.say("status", f"Ref {ref}: the latest confirmed state is "
                        f"{st.removeprefix('TASK_STATE_').lower()}. No replacement was submitted.", ref=ref, state=st)
            return Outcome(ref, st, task_id=row["task_id"])
        except Exception as e:
            self.ev.say("status", f"I couldn't confirm the current state of ref {ref}. "
                        f"Its saved record is unchanged; no new work was submitted.", ref=ref)
            self.ev.call("error", error_class=self._classify(e), error=str(e)[:300], ref=ref)
            return Outcome(ref, "STATUS_UNKNOWN", task_id=row["task_id"])
        finally:
            _current_ref.reset(token)

    async def continue_request(self, ref, *, reply=None, authorized=False):
        row = self._row(ref)
        token = _current_ref.set(ref)
        try:
            if row["closed"] or self._remaining() <= 0:
                raise ValueError("This request's original waiting limit has ended; review before creating a new request")
            task = await self._bounded(lambda: self.a2a_get(row["task_id"]))
            st = task["status"]["state"]
            if st == "TASK_STATE_INPUT_REQUIRED" and not (reply and reply.strip()):
                raise ValueError("A reply is required")
            if st == "TASK_STATE_AUTH_REQUIRED" and not authorized:
                raise ValueError("Explicit approval is required")
            if st not in INTERRUPTED:
                raise ValueError("The task is not waiting for input or approval")
            msg = ParseDict(json.loads(row["message_payload"]), Message())
            msg.message_id = str(uuid.uuid4())
            msg.task_id, msg.context_id = row["task_id"], task["contextId"]
            if reply:
                msg.metadata.update({"inputProvided": True})
            if authorized:
                msg.metadata.update({"authorizationGranted": True})
            if reply:
                msg.parts.append(Part(text=reply))
            self.store.update(ref, message_id=msg.message_id, message_payload=json.dumps(MessageToDict(msg)),
                              attempts=0, retry_at=0, result_json=None)
            return await self._submit(ref)
        finally:
            _current_ref.reset(token)

    def _render_terminal(self, ref, task, skill, *, allow_resubmit=True):
        row = self._row(ref)
        st, tid = task["status"]["state"], task["id"]
        if row["a2a_state"] in TERMINAL and row["task_id"] == tid and row["result_json"]:
            saved = self.store.result(ref)
            if saved["final_state"] in TERMINAL or saved["final_state"].startswith("RESULT_"):
                return Outcome(**saved)
        self.store.update(ref, a2a_state=st)
        meta = task.get("metadata") or {}
        if (allow_resubmit and st == "TASK_STATE_FAILED" and meta.get("retryable")
                and meta.get("sideEffects") == "none" and skill in READ_ONLY_SKILLS
                and meta.get("failureClass") in {"INTERRUPTED_BY_RESTART", "ACCEPTANCE_INTERRUPTED"}
                and row["resubmits"] < 1 and self._remaining(ref) > 0 and not row["cancel_requested"]):
            self.ev.call("contract", step="retryable_failure", ref=ref, failure=meta["failureClass"])
            return Outcome(ref, st, task_id=tid, labels=["resubmit"])
        if st != "TASK_STATE_COMPLETED":
            kind = {"TASK_STATE_CANCELED": "cancelled", "TASK_STATE_REJECTED": "rejected",
                    "TASK_STATE_FAILED": "failed"}.get(st, "stopped")
            self.ev.say("failed", f"The request {kind}: {_status_text(task) or 'no reason was supplied'}. "
                        f"I don't have an answer. Ref {ref}. You can review the saved request or change "
                        f"the question; I won't retry it automatically.", ref=ref, state=st,
                        actions=["history", "new_request"])
            return self._finish(Outcome(ref, st, task_id=tid))
        from rig.kitpaths import load_tasks
        kit = load_tasks().get(row["source_task_id"], {})
        schema = kit.get("expected_answer_schema")
        art = (task.get("artifacts") or [{}])[0]
        artmeta = art.get("metadata") or {}
        if artmeta.get("abstained"):
            self.ev.say("answer_uncertain", f"No answer was found in the synthetic data for ref {ref}. "
                        f"I have not guessed an answer. You can check the product or date.", ref=ref, labels=["abstained"])
            return self._finish(Outcome(ref, st, answer=None, task_id=tid, labels=["abstained"]))
        data = [p["data"] for p in art.get("parts", []) if "data" in p]
        if not data:
            self.ev.say("failed", f"The product agent returned an unreadable result (permanent format error). "
                        f"I don't have a usable answer. Ref {ref}. You can report this or start a new lookup; "
                        f"I won't display or retry the malformed result.", ref=ref, actions=["history"])
            return self._finish(Outcome(ref, "RESULT_UNREADABLE", task_id=tid))
        answer, labels = data[0], []
        missing = [k for k in (schema or {}).get("required", []) if not isinstance(answer, dict) or k not in answer]
        errors = list(jsonschema.Draft202012Validator(schema).iter_errors(answer)) if schema else []
        # Only absent required fields can be exposed as a partial result. Wrong types/enums are withheld.
        if any(e.validator != "required" for e in errors):
            self.ev.call("contract", step="result_rejected", ref=ref, reasons=[e.message for e in errors])
            self.ev.say("failed", f"The result has invalid field values (permanent format error). I don't have "
                        f"a usable answer. Ref {ref}. You can report it or start another lookup; "
                        f"I won't show invalid values as a completed answer.", ref=ref)
            return self._finish(Outcome(ref, "RESULT_INVALID", task_id=tid))
        if missing or artmeta.get("partial") or errors:
            labels.append("partial")
        from rig.detectors import check_provenance
        provenance = check_provenance(artmeta.get("sources", []))
        if provenance:
            labels.append("uncertain")
            self.ev.call("contract", step="provenance_check_failed", ref=ref, problems=provenance)
        as_of, sources = artmeta.get("asOf", "unknown"), ", ".join(artmeta.get("sources", [])) or "no source given"
        if "partial" in labels:
            self.ev.say("answer_partial", f"Partial answer for ref {ref}: {_fmt(answer)}. Missing: "
                        f"{', '.join(missing or artmeta.get('missing', []))}. "
                        f"{'Unverified sources: '+ '; '.join(provenance)+'. ' if provenance else ''}"
                        f"Sources: {sources}; as of {as_of}. Check before using the missing or uncertain parts.",
                        ref=ref, labels=labels, actions=["new_request", "history"])
        elif "uncertain" in labels:
            self.ev.say("answer_uncertain", f"Unverified answer for ref {ref}: {_fmt(answer)}. "
                        f"{'; '.join(provenance)}. Sources: {sources}; as of {as_of}. Check before quoting.",
                        ref=ref, labels=labels, actions=["new_request", "history"])
        else:
            self.ev.say("answer", f"Answer for ref {ref}: {_fmt(answer)}. Sources: {sources}, as of {as_of}.",
                        ref=ref, state=st, actions=["history"])
        outcome = self._finish(Outcome(ref, st, answer=answer, labels=labels, task_id=tid))
        if self.side_effect_on_complete:
            # Persist the local synthetic note once. This is not an external CRM write.
            self.store.db.execute("CREATE TABLE IF NOT EXISTS crm_notes (ref TEXT PRIMARY KEY, answer TEXT)")
            cur = self.store.db.execute("INSERT OR IGNORE INTO crm_notes VALUES (?,?)", (ref, json.dumps(answer)))
            self.store.db.commit()
            if cur.rowcount:
                self.ev.say("side_effect", f"Saved a local synthetic CRM note for ref {ref} (once per request).", ref=ref)
        return outcome

    async def _stream_contract(self, msg, ref):
        task_id = None
        clock = {"event": self.now(), "said": self.now(), "phase": None}
        async def watchdog():
            while True:
                await self.sleep(1)
                self._soft_notice(ref)
                if self.now()-clock["said"] >= self.b.heartbeat_s-5:
                    self.ev.say("progress", f"Still waiting for ref {ref}. The last reported phase was "
                                f"{_PHASE.get(clock['phase'], 'not yet confirmed').lower()}; "
                                f"no new event for {self.now()-clock['event']:.0f} s. "
                                f"I'll keep checking within the original limit.", ref=ref)
                    clock["said"] = self.now()
        wd = asyncio.create_task(watchdog())
        try:
            # An outer timeout also fires when the stream sends keep-alives forever.
            async with asyncio.timeout(self._real(self._remaining())):
                async for event in self.a2a_stream(msg):
                    if self._row(ref)["closed"]:
                        saved = self.store.result(ref)
                        return Outcome(**saved) if saved else Outcome(ref, self._row(ref)["state"], task_id=task_id)
                    clock["event"] = self.now()
                    tid = _task_id_of(event)
                    if tid and not task_id:
                        task_id = tid
                        task = event.get("task") or {"id": tid, "contextId": (event.get("statusUpdate") or {}).get("contextId"),
                                                       "status": {"state": "TASK_STATE_SUBMITTED"}}
                        self._accept_task(ref, task)
                    st, phase = _state_of(event), _phase_of(event)
                    if st in TERMINAL | INTERRUPTED:
                        return await self.follow(ref, task_id, self._row(ref)["skill"])
                    if phase and phase != clock["phase"]:
                        self.ev.say("progress", f"{_PHASE.get(phase, phase)}. Ref {ref}.", ref=ref, state=st)
                        clock.update(phase=phase, said=self.now())
                    elif st == "TASK_STATE_WORKING" and clock["phase"] is None:
                        self.ev.say("progress", f"The product agent has started the lookup. Ref {ref}.", ref=ref, state=st)
                        clock.update(phase="working", said=self.now())
                self.ev.call("contract", step="stream_ended_without_final", ref=ref, task_id=task_id)
                if asyncio.current_task().cancelling():
                    raise asyncio.CancelledError()
        except TimeoutError:
            if self._remaining() <= 0:
                return await self._give_up(ref, task_id)
            raise
        except Exception as e:
            self.ev.call("error", error_class=self._classify(e), error=str(e)[:300], ref=ref)
            self.ev.call("contract", step="stream_broken", ref=ref, task_id=task_id)
            if not task_id:
                raise
        finally:
            wd.cancel()
            with suppress(asyncio.CancelledError):
                await wd
        if not task_id:
            # Recover admission using the same persisted message; do not create a new logical request.
            self.store.update(ref, transport="poll")
            return await self._submit(ref)
        self.ev.say("reconnecting", f"The live connection dropped. The current task state is unknown; "
                    f"I'm checking the existing request now. Ref {ref}.", ref=ref)
        return await self.follow(ref, task_id, self._row(ref)["skill"])

    async def resume_open_requests(self):
        return await asyncio.gather(*(self.resume_request(r["ref"]) for r in self.store.open_requests()))


# ---------------------------------------------------------------- helpers

_PHASE = {"queue": "Waiting for a worker at the product agent",
          "retrieval": "Searching current datasheets and price lists",
          "reasoning": "Working out the answer",
          "postprocess": "Formatting the answer", "working": "working"}


def _slim(d: dict) -> dict:
    d = json.loads(json.dumps(d))
    t = d.get("task") or d
    if isinstance(t, dict) and "history" in t:
        t["history"] = t["history"][-1:]
    return d


def _state_of(ev: dict) -> str | None:
    for k in ("task", "statusUpdate"):
        if k in ev:
            return ev[k].get("status", {}).get("state")
    return ev.get("status", {}).get("state")


def _task_id_of(ev: dict) -> str | None:
    if "task" in ev:
        return ev["task"].get("id")
    for k in ("statusUpdate", "artifactUpdate"):
        if k in ev:
            return ev[k].get("taskId")
    return None


def _phase_of(ev: dict) -> str | None:
    for k in ("statusUpdate", "task"):
        if k in ev:
            return (ev[k].get("metadata") or {}).get("phase")
    return None


def _status_text(ev: dict) -> str | None:
    s = (ev.get("statusUpdate") or ev.get("task") or ev).get("status", {})
    parts = s.get("message", {}).get("parts", [])
    return " ".join(p.get("text", "") for p in parts if "text" in p) or None


def _answer(task: dict) -> Any:
    for a in task.get("artifacts", []) or []:
        for p in a.get("parts", []):
            if "data" in p:
                return p["data"]
            if "text" in p:
                return p["text"]
    return None


def _fmt(answer: Any) -> str:
    if isinstance(answer, dict):
        return "; ".join(f"{k} = {'none' if v is None else v}" for k, v in answer.items())
    return json.dumps(answer)


def _short(prompt: str) -> str:
    return prompt if len(prompt) < 90 else prompt[:87] + "…"


def _eta(b: Budgets) -> str:
    return f"under {b.soft_s:.0f} s" if b.soft_s < 120 else f"a few minutes"


def validate_gateway(url):
    parts = urlsplit(url)
    if (parts.scheme != "http" or parts.hostname not in ("127.0.0.1", "localhost", "::1")
            or parts.username or parts.password or parts.query or parts.fragment):
        raise ValueError("Use an HTTP loopback gateway URL for this synthetic project")
