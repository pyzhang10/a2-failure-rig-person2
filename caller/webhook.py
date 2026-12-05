"""The caller's push-notification receiver.

contract mode (what the failure contract requires, FM-17..FM-21):
  1. Signature: HMAC-SHA256 over "<timestamp>.<delivery_id>.<body>" with the shared secret.
  2. Freshness: X-A2A-Timestamp within the replay window.
  3. Token: X-A2A-Notification-Token equals the per-task token we issued in the push config.
  4. Known task: the task id is one we created; anything else is 404 and logged.
  5. Replay: a delivery id is accepted once (409 after that).
  6. Signal, not data: a valid callback only wakes the poller, which calls GetTask on the known
     callee URL. Nothing in the payload is ever shown to the seller.

naive mode (the "before"): accepts anything, renders the payload's artifact as the answer and
runs the side effect ("write a CRM note") on every delivery.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from typing import Any

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route


class Webhook:
    def __init__(self, *, mode: str, secret: str, evidence, replay_window_s: float = 300,
                 time_scale: float = 1.0):
        self.mode, self.secret, self.ev = mode, secret.encode(), evidence
        self.window = replay_window_s * time_scale
        self.tokens: dict[str, str] = {}       # task_id -> token we issued
        self.signals: dict[str, Any] = {}      # task_id -> asyncio.Event (poller wake-up)
        self.seen_deliveries: set[str] = set()
        self.captured: list[dict] = []         # raw legit deliveries (the rig replays one)
        self.side_effects: list[dict] = []     # "CRM notes" actually written
        self.app = Starlette(routes=[Route("/hooks/a2a", self.receive, methods=["POST"])])

        self.pending_tokens: set[str] = set()  # issued before the task id is known

    def expect_token(self, token: str) -> None:
        """Register the per-task token before SendMessage: the callee may call back
        (SUBMITTED) before the caller has even read the task id from the response."""
        self.pending_tokens.add(token)

    def expect(self, task_id: str, token: str, signal) -> None:
        self.tokens[task_id] = token
        self.signals[task_id] = signal
        self.pending_tokens.discard(token)

    async def receive(self, request: Request) -> JSONResponse:
        body = await request.body()
        h = request.headers
        rec = {"remote": request.client.host if request.client else None,
               "delivery_id": h.get("x-a2a-delivery-id"), "header_ts": h.get("x-a2a-timestamp"),
               "has_sig": bool(h.get("x-signature")), "has_token": bool(h.get("x-a2a-notification-token"))}
        try:
            payload = json.loads(body)
        except ValueError:
            payload = {}
        task = payload.get("task") or payload.get("statusUpdate") or payload.get("artifactUpdate") or {}
        task_id = task.get("id") or task.get("taskId")
        state = (task.get("status") or {}).get("state")
        rec.update(task_id=task_id, state=state)

        if self.mode == "naive":
            self.ev.call("callback_received", verdict="accepted (no checks)", **rec)
            self.captured.append({"headers": dict(h), "body": body.decode()})
            if state == "TASK_STATE_COMPLETED":
                answer = None
                for a in task.get("artifacts", []) or []:
                    for p in a.get("parts", []):
                        answer = p.get("data", p.get("text"))
                self.ev.say("answer", f"Answer: {json.dumps(answer)}")
                self.side_effects.append({"t": time.time(), "task_id": task_id})
                self.ev.say("side_effect", f"Saved a CRM note for this answer "
                            f"(note #{len(self.side_effects)}).")
                if task_id in self.signals:
                    self.signals[task_id].set()
            return JSONResponse({"ok": True})

        verdict, code = self._check(h, body, task_id)
        rec["verdict"] = verdict
        self.ev.call("callback_received", http_status=code, **rec)
        if code != 200:
            if verdict in ("bad_signature", "bad_token", "unknown_task"):
                self.ev.call("security_alert", reason=verdict, **rec)
            return JSONResponse({"accepted": False, "reason": verdict}, status_code=code)
        self.captured.append({"headers": dict(h), "body": body.decode()})
        self.seen_deliveries.add(h.get("x-a2a-delivery-id"))
        if task_id in self.signals:
            self.signals[task_id].set()   # wake the poller; it will GetTask
        return JSONResponse({"accepted": True})

    def _check(self, h, body: bytes, task_id: str | None) -> tuple[str, int]:
        ts, did, sig = h.get("x-a2a-timestamp"), h.get("x-a2a-delivery-id"), h.get("x-signature", "")
        if not (ts and did and sig.startswith("sha256=")):
            return "bad_signature", 401
        expected = hmac.new(self.secret, f"{ts}.{did}.".encode() + body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, sig[len("sha256="):]):
            return "bad_signature", 401
        try:
            age = abs(time.time() - int(ts))
        except ValueError:
            return "bad_timestamp", 401
        if age > max(self.window, 5):
            return "stale_timestamp", 401
        tok = h.get("x-a2a-notification-token", "")
        if task_id not in self.tokens and task_id and tok in self.pending_tokens:
            self.tokens[task_id] = tok          # first signed delivery binds the task id
            self.pending_tokens.discard(tok)
        if task_id not in self.tokens:
            return "unknown_task", 404
        if not hmac.compare_digest(self.tokens[task_id], h.get("x-a2a-notification-token", "")):
            return "bad_token", 401
        if did in self.seen_deliveries:
            return "replayed_delivery", 409
        return "accepted", 200
