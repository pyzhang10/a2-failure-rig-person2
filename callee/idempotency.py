"""Durable admission before SDK execution, shared by JSON-RPC and SSE.

The claim and SDK task databases are deliberately separate. A committed claim is
never stolen or expired: startup reconciles the claim-to-task crash window into a
FAILED task. This favours an explicit, safe retry over duplicate execution.
Supported deployment: one local server process per task database.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import time
import uuid
from pathlib import Path

from google.protobuf.json_format import MessageToDict, ParseDict
from a2a.helpers.proto_helpers import new_task_from_user_message, new_text_message
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.types import Message, Role, SendMessageRequest, SubscribeToTaskRequest, Task, TaskState
from a2a.utils.errors import InvalidParamsError, TaskNotFoundError

TERMINAL = {TaskState.TASK_STATE_COMPLETED, TaskState.TASK_STATE_FAILED,
            TaskState.TASK_STATE_CANCELED, TaskState.TASK_STATE_REJECTED}
WAITING = {TaskState.TASK_STATE_INPUT_REQUIRED, TaskState.TASK_STATE_AUTH_REQUIRED}


class ClaimStore:
    def __init__(self, path: str | Path | None):
        if path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path) if path else ":memory:", timeout=5,
                                  isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS request_claims (
            message_id TEXT PRIMARY KEY, payload_hash TEXT NOT NULL,
            task_id TEXT NOT NULL, context_id TEXT NOT NULL,
            message_json TEXT NOT NULL, created REAL NOT NULL)""")

    def reserve(self, message: Message) -> tuple[dict, bool]:
        if not message.message_id:
            raise InvalidParamsError(message="messageId is required for idempotent admission")
        payload = json.dumps(MessageToDict(message), sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(payload.encode()).hexdigest()
        self.db.execute("BEGIN IMMEDIATE")
        try:
            found = self.db.execute("SELECT * FROM request_claims WHERE message_id=?",
                                    (message.message_id,)).fetchone()
            if found:
                if found["payload_hash"] != digest:
                    raise InvalidParamsError(message="IDEMPOTENCY_CONFLICT: messageId has different content")
                self.db.execute("COMMIT")
                return dict(found), False
            row = dict(message_id=message.message_id, payload_hash=digest,
                       task_id=message.task_id or str(uuid.uuid4()),
                       context_id=message.context_id or str(uuid.uuid4()),
                       message_json=payload, created=time.time())
            self.db.execute("INSERT INTO request_claims VALUES (?,?,?,?,?,?)", tuple(row.values()))
            self.db.execute("COMMIT")
            return row, True
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def all(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM request_claims")]

    def close(self):
        self.db.close()


class IdempotentHandler(DefaultRequestHandler):
    def __init__(self, *args, claims: ClaimStore, enabled, log, validate_push, **kwargs):
        super().__init__(*args, **kwargs)
        self.claims, self.enabled, self.log = claims, enabled, log
        self.validate_push = validate_push
        self.admissions: dict[str, asyncio.Task] = {}

    async def reconcile_claims(self):
        """A crash after reservation must never make the same message execute anew."""
        ctx = ServerCallContext()
        for row in self.claims.all():
            if await self.task_store.get(row["task_id"], ctx):
                continue
            msg = ParseDict(json.loads(row["message_json"]), Message())
            task = new_task_from_user_message(msg)
            task.id, task.context_id = row["task_id"], row["context_id"]
            task.status.state = TaskState.TASK_STATE_FAILED
            task.status.timestamp.GetCurrentTime()
            task.status.message.CopyFrom(new_text_message(
                "Interrupted during admission; no executor was started.", role=Role.ROLE_AGENT,
                task_id=task.id, context_id=task.context_id))
            task.metadata.update({"failureClass": "ACCEPTANCE_INTERRUPTED",
                                  "retryable": True, "sideEffects": "none"})
            await self.task_store.save(task, ctx)
            self.log("claim_reconciled", task_id=task.id, message_id=row["message_id"])

    async def _start(self, params, context, row):
        original = params.message
        if not original.task_id:
            task = new_task_from_user_message(original)
            task.id, task.context_id = row["task_id"], row["context_id"]
            task.metadata.update({"messageId": original.message_id,
                                  "admission": "durably_reserved"})
            await self.task_store.save(task, context)
        request = SendMessageRequest()
        request.CopyFrom(params)
        request.message.task_id, request.message.context_id = row["task_id"], row["context_id"]
        request.configuration.return_immediately = True
        result = await super().on_message_send(request, context)
        self.log("admission_started", message_id=original.message_id, task_id=row["task_id"])
        return result

    async def _accept(self, params, context):
        if params.configuration.HasField("task_push_notification_config"):
            self.validate_push(params.configuration.task_push_notification_config.url)
        if params.message.task_id:
            old = await self.task_store.get(params.message.task_id, context)
            if not old:
                raise TaskNotFoundError()
            if params.message.context_id and params.message.context_id != old.context_id:
                raise InvalidParamsError(message="contextId does not match the existing task")
            # A duplicate continuation is answered below, without enqueuing it again.
        row, owner = self.claims.reserve(params.message)
        mid = params.message.message_id
        if owner:
            if params.message.task_id and old.status.state not in WAITING:
                raise InvalidParamsError(message="A new continuation requires INPUT_REQUIRED or AUTH_REQUIRED")
            job = asyncio.create_task(self._start(params, context, row))
            self.admissions[mid] = job
            # Shield admission from an HTTP/SSE disconnect; the SDK then owns execution.
            try:
                return await asyncio.shield(job)
            finally:
                if job.done():
                    self.admissions.pop(mid, None)
        self.log("dedup_hit", message_id=mid, task_id=row["task_id"])
        job = self.admissions.get(mid)
        if job:
            return await asyncio.shield(job)
        task = await self.task_store.get(row["task_id"], context)
        if task is None:
            # Never execute an ambiguous claim. Restart reconciliation closes this window.
            raise InvalidParamsError(message="ADMISSION_UNCONFIRMED: retain messageId and check again")
        return task

    async def _watch(self, task, context):
        yield task
        if task.status.state in TERMINAL | WAITING:
            return
        try:
            async for event in super().on_subscribe_to_task(SubscribeToTaskRequest(id=task.id), context):
                yield event
        except InvalidParamsError:
            # Completion can race with attaching the subscriber.
            latest = await self.task_store.get(task.id, context)
            if latest and latest.status.state in TERMINAL | WAITING:
                yield latest
            else:
                raise

    async def on_message_send(self, params, context):
        if params.configuration.HasField("task_push_notification_config"):
            self.validate_push(params.configuration.task_push_notification_config.url)
        if not self.enabled():
            return await super().on_message_send(params, context)
        task = await self._accept(params, context)
        if params.configuration.return_immediately or task.status.state in TERMINAL | WAITING:
            return task
        async for _ in self._watch(task, context):
            pass
        return await self.task_store.get(task.id, context)

    async def on_message_send_stream(self, params, context):
        if params.configuration.HasField("task_push_notification_config"):
            self.validate_push(params.configuration.task_push_notification_config.url)
        if not self.enabled():
            async for event in super().on_message_send_stream(params, context):
                yield event
            return
        task = await self._accept(params, context)
        async for event in self._watch(task, context):
            yield event

    async def on_create_task_push_notification_config(self, params, context):
        self.validate_push(params.url)
        return await super().on_create_task_push_notification_config(params, context)

    async def aclose(self):
        if self.admissions:
            await asyncio.gather(*self.admissions.values(), return_exceptions=True)
        await super().aclose()
