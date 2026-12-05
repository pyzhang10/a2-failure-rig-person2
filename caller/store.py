"""Durable customer requests; a dataset task is not a customer request identity."""
from __future__ import annotations
import json
import sqlite3
from pathlib import Path


class RequestStore:
    def __init__(self, path: Path | None = None):
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path) if path else ":memory:", check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS requests (
            ref TEXT PRIMARY KEY, message_id TEXT, task_id TEXT, context_id TEXT,
            skill TEXT, created REAL, soft_s REAL, hard_s REAL, state TEXT,
            acted_states TEXT DEFAULT '[]')""")
        extra = {"source_task_id": "TEXT", "message_payload": "TEXT", "transport": "TEXT DEFAULT 'poll'",
                 "deadline_at": "REAL", "soft_deadline_at": "REAL", "time_scale": "REAL DEFAULT 1",
                 "attempts": "INTEGER DEFAULT 0", "resubmits": "INTEGER DEFAULT 0",
                 "retry_at": "REAL DEFAULT 0", "closed": "INTEGER DEFAULT 0",
                 "result_json": "TEXT", "a2a_state": "TEXT", "push_token": "TEXT",
                 "soft_notified": "INTEGER DEFAULT 0", "task_chain": "TEXT DEFAULT '[]'",
                 "cancel_requested": "INTEGER DEFAULT 0", "ack_text": "TEXT"}
        old = {r[1] for r in self.db.execute("PRAGMA table_info(requests)")}
        for name, definition in extra.items():
            if name not in old:
                self.db.execute(f"ALTER TABLE requests ADD COLUMN {name} {definition}")
        # An older DB has no reliable time scale/payload. Preserve it for history,
        # but never manufacture a new deadline or silently replay its requests.
        self.db.execute("UPDATE requests SET closed=1, state='LEGACY_REVIEW_REQUIRED' "
                        "WHERE deadline_at IS NULL AND state NOT IN "
                        "('TASK_STATE_COMPLETED','TASK_STATE_FAILED','TASK_STATE_CANCELED','TASK_STATE_REJECTED')")
        self.db.execute("UPDATE requests SET closed=1 WHERE deadline_at IS NULL")
        self.db.commit()
        self.columns = {r[1] for r in self.db.execute("PRAGMA table_info(requests)")}

    def save(self, **row):
        if not set(row) <= self.columns:
            raise ValueError("Unknown request field")
        cols = list(row)
        updates = ",".join(f"{c}=excluded.{c}" for c in cols if c != "ref")
        self.db.execute(f"INSERT INTO requests ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)}) "
                        f"ON CONFLICT(ref) DO UPDATE SET {updates}", tuple(row.values()))
        self.db.commit()

    def update(self, ref, **fields):
        if not fields or not set(fields) <= self.columns - {"ref"}:
            raise ValueError("Invalid request fields")
        self.db.execute("UPDATE requests SET " + ",".join(f"{k}=?" for k in fields) + " WHERE ref=?",
                        (*fields.values(), ref))
        self.db.commit()

    def get(self, ref):
        row = self.db.execute("SELECT * FROM requests WHERE ref=?", (ref,)).fetchone()
        return dict(row) if row else None

    def open_requests(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM requests WHERE closed=0 ORDER BY created")]

    def history(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM requests ORDER BY created DESC")]

    def result(self, ref):
        row = self.get(ref)
        return json.loads(row["result_json"]) if row and row["result_json"] else None

    def close(self):
        self.db.close()
