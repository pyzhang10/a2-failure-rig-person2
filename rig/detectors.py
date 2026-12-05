"""Bonus: detectors that let the assistant say "I'm not sure" instead of guessing.

1. Inconsistent task-state detector (the 5 flagged snapshots in the kit).
   Written from the A2A state rules, without reading the kit's `_inconsistency` flag; the flag
   is used only afterwards, to score the detector.

       python -m rig.detectors snapshots          # precision / recall on all 50 snapshots

2. Provenance check for "on-time but wrong" answers (FM-24).
   A plausible answer is labelled UNCERTAIN when any source it cites is not the current
   version in the catalog's document index (superseded or draft). This catches the
   "retriever ignored document status" family of FM-24 without needing the gold answer.
   The kit's graded test set for FM-24 is a post-handoff item (gen_test_set.py is a stub), so
   here it is scored on the synthetic tasks whose template is a trap (trap_superseded,
   trap_draft) with the callee's `wrong` fault:

       python -m rig.detectors fm24
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from functools import lru_cache

from rig.kitpaths import SNAPSHOTS_FILE, T1, load_tasks

TERMINAL = {"TASK_STATE_COMPLETED", "TASK_STATE_FAILED", "TASK_STATE_CANCELED",
            "TASK_STATE_REJECTED"}
STALE_MINUTES = 20   # > 2 x the 8-minute hard budget: nobody should still be "working"


def _t(s: str | None) -> datetime | None:
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def check_snapshot(task: dict, taken_at: str | None = None) -> list[dict]:
    """Return a list of problems ({rule, detail, safe_response}); empty = consistent."""
    probs: list[dict] = []
    st = task.get("status", {}).get("state")
    ts = _t(task.get("status", {}).get("timestamp"))
    meta = task.get("metadata") or {}
    arts = task.get("artifacts") or []
    deliveries = meta.get("callbackDeliveries") or []

    def add(rule: str, detail: str, safe: str) -> None:
        probs.append({"rule": rule, "detail": detail, "safe_response": safe})

    # R1: a non-terminal task whose status has not moved for far longer than any budget
    if st == "TASK_STATE_WORKING" and ts and taken_at:
        age = (_t(taken_at) - ts).total_seconds() / 60
        last_hist = max((_t((h.get("metadata") or {}).get("timestamp")) for h in
                         task.get("history", []) if (h.get("metadata") or {}).get("timestamp")),
                        default=None)
        if age > STALE_MINUTES and (last_hist is None or last_hist <= ts):
            add("stale-working", f"working, but no change for {age:.0f} min",
                "Show 'no update for N min, may be stuck'; offer cancel or resubmit.")

    # R2: completed, but an artifact was never fully assembled
    if st == "TASK_STATE_COMPLETED":
        for a in arts:
            asm = (a.get("metadata") or {}).get("assembly") or {}
            if asm and asm.get("lastChunkSeen") is False:
                add("completed-with-incomplete-artifact",
                    f"artifact {a.get('artifactId')} missing its last chunk",
                    "Label the answer partial; do not present it as complete.")

    # R3: a task that never started cannot have produced output
    if st == "TASK_STATE_REJECTED" and arts:
        add("artifact-on-rejected", "rejected task carries an artifact",
            "Show the rejection reason only; ignore the artifact.")

    # R4: the same delivery recorded twice (a side effect keyed on deliveries runs twice)
    ids = [d.get("deliveryId") for d in deliveries if d.get("deliveryId")]
    dups = {i for i in ids if ids.count(i) > 1}
    if dups:
        add("duplicate-delivery", f"delivery id(s) recorded twice: {sorted(dups)}",
            "Act once per state transition; check whether the side effect already ran.")

    # R5: terminal states are final; nothing may be delivered after them
    if st in TERMINAL and ts:
        for d in deliveries:
            dst, dts = d.get("state"), _t(d.get("at") or d.get("deliveredAt"))
            if dst and dst != st and dst in TERMINAL and dts and dts >= ts:
                add("delivery-after-terminal",
                    f"{dst} delivered after the task ended {st}",
                    "Show the last state from GetTask; flag the contradiction; ask the seller "
                    "before acting.")
            elif dst and dst != st and dst in TERMINAL:
                add("terminal-disagreement", f"delivery says {dst}, task says {st}",
                    "Show the last state from GetTask; flag the contradiction.")
    return probs


def eval_snapshots() -> dict:
    rows = [json.loads(x) for x in SNAPSHOTS_FILE.read_text().splitlines() if x.strip()]
    tp = fp = fn = tn = 0
    detail = []
    for r in rows:
        flagged = r.get("_inconsistency") is not None          # used only for scoring
        task = {k: v for k, v in r.items() if not k.startswith("_")}
        probs = check_snapshot(task, r.get("_snapshot_taken_at"))
        found = bool(probs)
        tp += found and flagged
        fp += found and not flagged
        fn += (not found) and flagged
        tn += (not found) and (not flagged)
        if found or flagged:
            detail.append({"id": r["id"], "state": r["status"]["state"],
                           "kit_flag": (r.get("_inconsistency") or {}).get("code"),
                           "detected": [p["rule"] for p in probs]})
    return {"n": len(rows), "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": tp / (tp + fp) if tp + fp else None,
            "recall": tp / (tp + fn) if tp + fn else None, "cases": detail}


# ---------------------------------------------------------------- FM-24 provenance


@lru_cache
def doc_status() -> dict[str, str]:
    cat = json.loads((T1 / "synthetic-data" / "truth" / "catalog.json").read_text())
    return {d["doc_id"]: d["status"] for d in cat["documents"]}


@lru_cache
def _docs() -> list[dict]:
    return json.loads((T1 / "synthetic-data" / "truth" / "catalog.json").read_text())["documents"]


def stale_alternative(doc_id: str) -> str:
    """What a retriever that ignores document status would cite instead of doc_id: a draft or
    superseded document of the same type for the same SKU (doc_id itself if none exists)."""
    me = next((d for d in _docs() if d["doc_id"] == doc_id), None)
    if not me:
        return doc_id
    for d in _docs():
        if d.get("sku") == me.get("sku") and d["type"] == me["type"] and \
                d["status"] in ("draft", "superseded"):
            return d["doc_id"]
    return doc_id


def check_provenance(sources: list[str]) -> list[str]:
    """Return the problems with the cited sources (empty = all current)."""
    st = doc_status()
    out = []
    if not sources:
        out.append("no sources cited")
    for s in sources:
        status = st.get(s)
        if status is None and s.startswith(("DS-", "PL-")):
            out.append(f"{s} is not in the document index")
        elif status in ("superseded", "draft"):
            out.append(f"{s} ({status})")
    return out


def eval_fm24() -> dict:
    """Simulate the callee's `wrong` fault (cites v1 / a stale revision) on the trap tasks and
    on an equal number of ordinary tasks; count how often the provenance check fires."""
    tasks = [t for t in load_tasks().values() if t["gold"] is not None]
    traps = [t for t in tasks if t["template"] in ("trap_superseded", "trap_draft")]
    plain = [t for t in tasks if t["template"] in ("spec_lookup", "price_by_region_tier")]
    plain = plain[: len(traps)]

    def wrong_sources(t):  # same as callee/server.py build_answer(wrong=True)
        return [stale_alternative(s) for s in t.get("supporting_doc_ids", [])]

    res = {"wrong_flagged": 0, "wrong_total": 0, "right_flagged": 0, "right_total": 0}
    for t in traps + plain:
        bad = wrong_sources(t)
        truly_wrong = bad != t.get("supporting_doc_ids", [])
        if truly_wrong:
            res["wrong_total"] += 1
            res["wrong_flagged"] += bool(check_provenance(bad))
        res["right_total"] += 1
        res["right_flagged"] += bool(check_provenance(t.get("supporting_doc_ids", [])))
    res["recall_on_wrong"] = res["wrong_flagged"] / max(1, res["wrong_total"])
    res["false_alarm_rate_on_correct"] = res["right_flagged"] / max(1, res["right_total"])
    res["limits"] = ("Only catches wrong answers that cite a non-current document. A wrong "
                     "number with a current citation, or no citation, needs the post-handoff "
                     "graded set (gen_test_set.py / grade.py) to measure.")
    return res


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "snapshots"
    out = eval_snapshots() if which == "snapshots" else eval_fm24()
    print(json.dumps(out, indent=1))
