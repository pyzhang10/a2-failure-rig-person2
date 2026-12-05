# A2 failure rig: Person 1 and Person 2 revision

The supplied Project A2 teacher kit is an external dependency. Its source is unchanged. This package includes the revised implementation, test source and setup/run scripts. Generated test results, scenario logs and the Chinese running guide are not included. The edited English DOCX report is delivered separately.

## Main changes

| Scope | Files |
|---|---|
| Durable server state, cancellation and recovery | `callee/server.py` |
| Atomic message admission shared by polling and streaming | `callee/idempotency.py` |
| Answers computed from the supplied truth rules | `callee/synthetic.py` |
| Original deadline, bounded retries and persistent requests | `caller/assistant.py`, `caller/store.py` |
| Local submit/cancel/check/resume/input/authorization interface | `caller/app.py`, `caller/view.html` |
| Experiment runner and honest diagnostic scoring | `rig/run.py`, `rig/score.py` |
| Browser demonstration | `rig/demo.py` |
| Setup and Person 1/2 scenario commands | `scripts/setup_env.py`, `scripts/run_person12.py` |

Assigned scenarios are FM-01, FM-08, FM-09 and FM-15; FM-02 adds a duplicate-submission regression. Existing Callback, Result, Cross-cutting and bonus recipes remain available for their owners.

## Setup and entry points

Use Python 3.12 or newer. Put `Project A2` and `a2-failure-rig` in parallel folders. `A2_KIT` must point to the teacher-kit directory containing `HANDOFF.md`. Create a new virtual environment on each operating system.

macOS, from this project directory:

```bash
python3 scripts/setup_env.py --kit "../Project A2"
export A2_KIT="$(cd '../Project A2' && pwd)"
source .venv/bin/activate
python scripts/run_person12.py --fast
python scripts/run_person12.py
python -m rig.demo
```

Windows VDI PowerShell, assuming extraction under `C:\A2`:

```powershell
cd C:\A2\a2-failure-rig
python scripts\setup_env.py --kit "C:\A2\Project A2"
$env:A2_KIT = "C:\A2\Project A2"
.\.venv\Scripts\python.exe scripts\run_person12.py --fast
.\.venv\Scripts\python.exe scripts\run_person12.py
.\.venv\Scripts\python.exe -m rig.demo
```

`--fast` uses time scale 0.02; omit it for real-speed experiments. The runner creates new evidence and test-result files locally. The demo is a separate command: open `http://127.0.0.1:9200/` after it starts. Options include `--hang`, `--require-input`, `--require-auth` and `--folder`. Preserve the same folder and time scale when restarting an existing demonstration.

## Validation scope and handoff

Development verification was performed on Linux. Windows VDI and a real browser refresh/reopen demonstration remain to be run there. The DOCX identifies the measured real-speed runs and explains the assigned scores; raw records are intentionally omitted from this delivery.

FM-15 simulates restarting the Assistant object using its original request database. It is not an automated browser-close recording. The included UI test checks API/history restoration. Re-run the scenarios in VDI and update the report's run identifiers and CX review before final submission.

This is a single-process loopback synthetic deployment. The local authorization control is not a real identity-provider login, and the unique SQLite CRM note is not an external CRM transaction. Unknown effects, unsupported tasks and missing legacy request metadata require explicit action. A timeout alone never proves cancellation or non-execution. Person 3 may replace `caller/view.html` while retaining the request operations.
