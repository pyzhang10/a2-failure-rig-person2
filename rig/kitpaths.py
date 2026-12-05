"""Where the Honeywell kit lives, and thin loaders for its data. The kit is a dependency: we read
it, never edit it. Set A2_KIT to the kit's root folder (the one with HANDOFF.md)."""

from __future__ import annotations

import importlib.util
import json
import os
from functools import lru_cache
from pathlib import Path

def _find_kit() -> Path:
    if os.environ.get("A2_KIT"):
        return Path(os.environ["A2_KIT"])
    here = Path(__file__).resolve().parents[1]
    for c in (here.parent / "Project A2", here.parent / "kit" / "Project A2", here.parent / "kit",
              here.parent):
        if (c / "HANDOFF.md").exists():
            return c
    raise SystemExit("Can't find the Honeywell kit. Set A2_KIT to the folder with HANDOFF.md.")


KIT = _find_kit()
T1 = KIT / "track1-a2a"
GATEWAY_DIR = T1 / "gateway"
TASKS_FILE = T1 / "synthetic-data" / "tasks" / "tasks.jsonl"
SNAPSHOTS_FILE = T1 / "synthetic-data" / "tasks" / "task_state_snapshots.jsonl"
SUMMARY_FILE = T1 / "timing-profile" / "out" / "summary.json"
SCHEDULE_FILE = T1 / "timing-profile" / "out" / "latency_schedule.jsonl"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_ls = _load_module("latency_schedule", T1 / "timing-profile" / "latency_schedule.py")
play = _ls.play
LatencySchedule = _ls.LatencySchedule


@lru_cache
def load_schedule():
    return LatencySchedule.load(SCHEDULE_FILE)


@lru_cache
def load_tasks() -> dict[str, dict]:
    with open(TASKS_FILE, encoding="utf-8") as f:
        return {t["task_id"]: t for t in (json.loads(line) for line in f if line.strip())}


@lru_cache
def skill_budgets() -> dict[str, dict[str, float]]:
    """Per-skill soft/hard budgets in seconds, from the timing profile (cx-during-recovery.md)."""
    d = json.loads(SUMMARY_FILE.read_text())
    out = {}
    for skill, v in d["percentiles"]["by_skill"].items():
        p90 = v["total_ms"]["p90"] / 1000
        p95 = v["total_ms"]["p95"] / 1000
        out[skill] = {"p50": v["total_ms"]["p50"] / 1000, "soft": p90,
                      "hard": min(2 * p95, 480.0)}
    return out


def kit_version() -> str:
    h = KIT / "HANDOFF.md"
    if h.exists():
        import re
        m = re.search(r"`(week3-handoff-[0-9a-f]+)`", h.read_text())
        if m:
            return f"A2 bundle split from {m.group(1)}"
    return "unknown"
