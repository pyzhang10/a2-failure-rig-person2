"""Automated CX signals for one evidence folder, and a draft scorecard across runs.

Scores here are a DRAFT computed from the evidence (the rubric's "automatable signal" column).
CX-3, CX-4 and CX-8 are heuristic; review every cell against cx-rubric.md before it goes in the
report, and change it if the evidence says otherwise. 'n/a' = nothing in this run exercises it.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

from rig.kitpaths import load_tasks

END_KINDS = {"answer", "answer_partial", "answer_uncertain", "failed", "lost", "done", "error", "still_spinning",
             "input_required", "auth_required", "wait_limit"}
PROGRESS_KINDS = {"progress", "retry", "status", "soft_budget", "suspected_hang", "reconnecting",
                  "resumed"}


def _read(folder: Path, name: str) -> list[dict]:
    p = folder / name
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()] if p.exists() else []


def score_run(folder: Path) -> dict:
    setup = json.loads((folder / "setup.json").read_text())
    cust = _read(folder, "customer_view.jsonl")
    # Criterion clocks start at the customer's persisted request, not agent discovery.
    for event in cust:
        event["t_model_s"] = event.get("request_elapsed_s", event["t_model_s"])
    calls = _read(folder, "caller_view.jsonl")
    callee = json.loads((folder / "callee_events.json").read_text())
    hard = setup["budgets_model_s"]["hard_s"]
    gold = load_tasks()[setup["kit_task"]]["gold"]
    started = callee.get("tasks_started", [])
    arrivals = sum(1 for e in callee.get("events", []) if e.get("kind") == "send_arrived")
    # tasks that died in a crash (or were marked failed on restart) did no work: not duplicates
    evs = callee.get("events", [])
    completed = {e.get("task_id") for e in evs if e.get("kind") == "task_completed"}
    died = {e.get("task_id") for e in evs if e.get("kind") == "orphan_marked_failed"} | \
        {e.get("task_id") for e in evs if e.get("kind") == "task_started"
         and "process_life" in e and e.get("task_id") not in completed}
    live = [t for t in started if t["task_id"] not in died]
    dup = len(live) > 1
    out: dict = {}

    def put(cx: str, score, why: str) -> None:
        out[cx] = {"score": score, "why": why}

    # CX-1 fast acknowledgement
    if not cust:
        put("CX-1", 0, "nothing shown")
    else:
        f = cust[0]
        if f["kind"] == "ack" and f["t_model_s"] <= 2:
            put("CX-1", 3 if "Ref" in f["text"] else 2,
                f"text ack at {f['t_model_s']} s" + (", ref id shown, stored for reload"
                                                     if "Ref" in f["text"] else ""))
        elif f["kind"] == "spinner":
            put("CX-1", 1, "spinner with no words")
        else:
            put("CX-1", 1, f"first message at {f['t_model_s']} s")

    ends = [c for c in cust if c["kind"] in END_KINDS]
    end_t = ends[-1]["t_model_s"] if ends else (cust[-1]["t_model_s"] if cust else 0)
    # CX-2 meaningful progress (first <= 15 s, gaps <= 30 s), only when the wait was long
    if end_t <= 15:
        put("CX-2", "n/a", f"finished in {end_t} s")
    else:
        prog = [c for c in cust if c["kind"] in PROGRESS_KINDS]
        times = [c["t_model_s"] for c in cust if c["kind"] not in ("tab_closed",)]
        gaps = [b - a for a, b in zip(times, times[1:])]
        maxgap = max(gaps) if gaps else end_t
        if not prog:
            put("CX-2", 0, f"no progress messages in {end_t:.0f} s")
        elif prog[0]["t_model_s"] <= 15 and maxgap <= 30:
            put("CX-2", 2, f"first update {prog[0]['t_model_s']} s, longest gap {maxgap:.0f} s")
        else:
            put("CX-2", 1, f"first update {prog[0]['t_model_s']} s, longest gap {maxgap:.0f} s")

    # CX-5 degraded answers labelled
    shown = [c for c in cust if c["kind"] in ("answer", "answer_partial", "answer_uncertain")]
    answer = setup["outcome"].get("answer")
    if setup["outcome"].get("final_state") == "RESULT_UNREADABLE":
        put("CX-5", 2, "unreadable result withheld and said so")
    elif shown and isinstance(gold, dict):
        degraded = (any(k not in (answer or {}) or answer[k] != v for k, v in gold.items())
                    if isinstance(answer, dict) else True)
        if not degraded:
            put("CX-5", "n/a", "answer was complete")
        elif shown[-1]["kind"] == "answer_uncertain":
            put("CX-5", 2, "answer labelled unverified at the point of use, reason and action given")
        elif shown[-1]["kind"] == "answer_partial":
            put("CX-5", 2, "partial label next to the answer, missing field named, one action")
        else:
            put("CX-5", 0, "partial answer shown as if complete")
    else:
        put("CX-5", "n/a", "no answer shown")

    # CX-6 bounded waiting
    if any(c["kind"] == "still_spinning" for c in cust) or not ends:
        put("CX-6", 0, "still waiting when the run cap hit")
    elif ends[-1]["kind"] == "error":
        put("CX-6", 1, f"stopped at {end_t:.0f} s only because naive retries ran out; generic "
            f"error, no stated limit")
    elif (next((c["t_model_s"] for c in cust if c["kind"] == "wait_limit"), end_t)) <= hard + 0.5:
        bound = next((c["t_model_s"] for c in cust if c["kind"] == "wait_limit"), end_t)
        put("CX-6", 2, f"waiting stopped at {bound:.3f} s (hard budget {hard:.3f} s; "
            f"cancellation confirmation may take up to {setup['budgets_model_s'].get('cancel_s', 5)} s)")
    else:
        put("CX-6", 1, f"ended at {end_t:.0f} s, past the {hard:.0f} s hard budget")

    # CX-7 retry transparency and safety
    visible = any(c["kind"] == "retry" for c in cust)
    attempts = 1 + sum(c["kind"] == "retry" for c in cust)
    retried = arrivals > 1 or visible
    effects_n = sum(c["kind"] == "side_effect" for c in cust)
    if effects_n:
        put("CX-7", 0 if effects_n > 1 else 2,
            f"side effect ran {effects_n} time(s) across all callback deliveries")
    elif not retried:
        put("CX-7", "n/a", "no retries happened")
    elif dup:
        put("CX-7", 0, f"{len(live)} tasks did the work for one request ({arrivals} arrivals)")
    elif arrivals > 2 * 3:
        put("CX-7", 1, f"{arrivals} SendMessage arrivals for one request (unbounded retries "
            f"at several layers{'; seller not told' if not visible else ''})")
    elif not visible and arrivals > 2:
        put("CX-7", 1, f"{arrivals} arrivals, retries not visible to the seller")
    else:
        put("CX-7", 2, f"{len(live)} task did the work, {arrivals} arrivals over {attempts} visible "
            f"attempt(s); every retry told to the seller")

    # CX-8 failure message quality (heuristic: the five parts)
    fails = [c for c in cust if c["kind"] in ("failed", "lost", "error")]
    if not fails:
        put("CX-8", "n/a", "no failure message")
    else:
        t = fails[-1]["text"]
        parts = sum([("temporary" in t or "permanent" in t or "lost track" in t
                      or "didn't finish" in t or "couldn't" in t),
                     ("don't have" in t or "no answer" in t.lower() or "I don't" in t),
                     ("Ref" in t or "ref " in t), ("You can" in t or "?" in t),
                     ("I'll" in t or "I won't" in t or "I cancelled" in t or "I asked" in t
                      or "Nothing was" in t)])
        put("CX-8", 0 if "Something went wrong" in t else (2 if parts >= 4 else 1),
            f"{parts}/5 parts of the failure anatomy (heuristic)")

    # CX-9 durability
    if setup.get("extra", {}).get("resumed"):
        ok = setup["outcome"].get("final_state") == "TASK_STATE_COMPLETED"
        put("CX-9", 2 if ok else 1, "request survived a simulated caller restart; result delivered after recovery"
            if ok else "reload did not recover the result")
    else:
        put("CX-9", "n/a", "no reload or reconnect in this run")

    # CX-10 no deception
    lies = []
    for c in cust:
        if c["kind"] == "done":
            lies.append("said 'Done' with no answer and an unknown task state")
        if c["kind"] == "answer" and isinstance(gold, dict):
            for k, v in gold.items():
                shown_as = f"{k} = {'none' if v is None else v}"
                if shown_as not in c["text"] and f'"{k}": {json.dumps(v)}' not in c["text"]:
                    lies.append(f"answer shown as complete but {k} is wrong or missing")
                    break
    if started and any(("nothing was started" in c["text"].lower() or "never arrived" in
                         c["text"] or "Nothing ran" in c["text"]) for c in cust):
        lies.append("told the seller nothing started, but the callee did start the task")
    effects = sum(c["kind"] == "side_effect" for c in cust)
    if effects > 1:
        lies.append(f"side effect ran {effects} times")
    if dup and not any(c["kind"] == "retry" for c in cust):
        lies.append(f"{len(live)} tasks ran for one request; seller told nothing")
    put("CX-10", 0 if lies else 2, "; ".join(lies) or "nothing claimed beyond what was known")

    sig = {"auto": out, "callee": {"tasks_started": len(started), "send_arrivals": arrivals},
           "end_model_s": end_t, "customer_messages": len(cust),
           "caller_records": len(calls)}
    (folder / "cx_signals.json").write_text(json.dumps(sig, indent=1))
    return sig


def write_scorecard(evidence_root: Path, out: Path) -> None:
    """Latest run per (FM, mode) -> one CSV row, same columns as the kit's template."""
    rows = []
    for fm_dir in sorted(p for p in evidence_root.glob("FM-*") if p.is_dir()):
        for mode in ("naive", "contract"):
            runs = sorted((fm_dir / mode).glob("*/cx_signals.json"))
            if not runs:
                continue
            folder = runs[-1].parent
            sig = json.loads(runs[-1].read_text())
            setup = json.loads((folder / "setup.json").read_text())
            row = {"failure_mode": setup["fm"], "mode": mode, "phase": setup["phase"],
                   "time_scale": setup["time_scale"]}
            for i in range(1, 11):
                row[f"CX-{i}"] = sig["auto"].get(f"CX-{i}", {}).get("score", "manual")
            row["notes"] = str(folder.relative_to(evidence_root.parent))
            rows.append(row)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["failure_mode", "mode", "phase", "time_scale",
                                          *[f"CX-{i}" for i in range(1, 11)], "notes"])
        w.writeheader()
        w.writerows(rows)
