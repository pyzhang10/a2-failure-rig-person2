# When not to recover automatically (report section 4, draft)

Five cases where the chain should stop and hand the decision to the seller. Each one points to
a run in this repo where the automatic choice would have done harm.

| # | Situation | Better response | Why (evidence) |
|---|---|---|---|
| 1 | The callee answered 503 or 504 after it may already have started (side-effect skill) | Check state with `GetTask` or rely on `messageId` dedup; if the callee can't dedup, ask the seller before resending | FM-02 naive: the gateway's retry started a second task for one request. With a side effect that is a second email or quote |
| 2 | A callback fails the signature, token or delivery-id check | Reject (401/404/409), log a security alert, keep polling the known callee | FM-18 naive: a forged "completed" put a fake phone number and price in front of the seller; FM-19 naive: the replay wrote 3 CRM notes |
| 3 | The answer is well-formed but cites a superseded or draft document (FM-24) | Show it as "unverified", say which document, offer to re-ask from current documents; never as a plain answer | FM-24 naive: a price 7% off shown with full confidence. CX-10: one false statement scores 0 |
| 4 | Task state is inconsistent after a reload (e.g. completed with a missing chunk, a completed callback after canceled) | Show the last state from `GetTask`, flag the contradiction, ask the seller before acting | `python -m rig.detectors snapshots`: 5 of 5 flagged snapshots caught, 0 false alarms in 50 |
| 5 | The hard wait budget runs out | Stop waiting, cancel, say whether the cancel was confirmed, give the ref id and one next step | FM-08 naive: four hung tasks and "Something went wrong (504)" after 221 s; contract: one task, cancelled at 306 s with a clear message |
