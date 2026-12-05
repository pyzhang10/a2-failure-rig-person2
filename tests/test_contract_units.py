"""Fast unit checks for the pieces of the contract that don't need a running chain.
Run: python -m pytest tests -q"""

import hashlib
import hmac
import json
import time

import pytest
from starlette.testclient import TestClient

from caller.webhook import Webhook
from rig.detectors import check_provenance, eval_snapshots


class _Ev:
    def __init__(self):
        self.calls, self.said = [], []

    def call(self, kind, **kw):
        self.calls.append((kind, kw))

    def say(self, kind, text, **kw):
        self.said.append((kind, text))


def _signed(secret: str, body: bytes, did: str, token: str, ts: int | None = None) -> dict:
    ts = str(ts or int(time.time()))
    sig = hmac.new(secret.encode(), f"{ts}.{did}.".encode() + body, hashlib.sha256).hexdigest()
    return {"X-A2A-Timestamp": ts, "X-A2A-Delivery-Id": did, "X-Signature": f"sha256={sig}",
            "X-A2A-Notification-Token": token, "Content-Type": "application/json"}


@pytest.fixture
def hook():
    import asyncio
    h = Webhook(mode="contract", secret="s3cret", evidence=_Ev())
    h.expect("task-1", "tok-1", asyncio.Event())
    return h


BODY = json.dumps({"statusUpdate": {"taskId": "task-1",
                                    "status": {"state": "TASK_STATE_COMPLETED"}}}).encode()


def test_valid_callback_accepted_once_then_replay_rejected(hook):
    c = TestClient(hook.app)
    hdr = _signed("s3cret", BODY, "d-1", "tok-1")
    assert c.post("/hooks/a2a", content=BODY, headers=hdr).status_code == 200
    assert c.post("/hooks/a2a", content=BODY, headers=hdr).status_code == 409


def test_forged_signature_rejected(hook):
    hdr = _signed("wrong-secret", BODY, "d-2", "tok-1")
    assert TestClient(hook.app).post("/hooks/a2a", content=BODY, headers=hdr).status_code == 401


def test_wrong_token_rejected(hook):
    hdr = _signed("s3cret", BODY, "d-3", "guessed")
    assert TestClient(hook.app).post("/hooks/a2a", content=BODY, headers=hdr).status_code == 401


def test_stale_timestamp_rejected(hook):
    hdr = _signed("s3cret", BODY, "d-4", "tok-1", ts=int(time.time()) - 3600)
    assert TestClient(hook.app).post("/hooks/a2a", content=BODY, headers=hdr).status_code == 401


def test_unknown_task_rejected(hook):
    body = BODY.replace(b"task-1", b"task-999")
    hdr = _signed("s3cret", body, "d-5", "tok-1")
    assert TestClient(hook.app).post("/hooks/a2a", content=body, headers=hdr).status_code == 404


def test_snapshot_detector_matches_kit_flags():
    r = eval_snapshots()
    assert r["fn"] == 0 and r["fp"] == 0


def test_provenance_flags_superseded_and_draft():
    assert check_provenance(["PL-QX-S250-r1"])          # superseded in the kit's catalog
    assert not check_provenance(["PL-QX-S250-r2"])      # current
