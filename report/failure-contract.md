# Person 1 and Person 2 failure contract

Scope: synthetic, loopback-only A2A protocol v1.0 using official `a2a-sdk==1.1.2`.
The caller, gateway and callee remain separate components. The teacher kit is unmodified.
This contract describes the revised implementation; old imported evidence is not evidence
for the revision. The editable report identifies the measured development runs and the VDI gap.

## Server-side contract

1. **Admission precedes execution.** `callee/idempotency.py` commits a unique messageId,
   SHA-256 of the original message, taskId and contextId before starting an SDK worker.
   Concurrent sends and streaming sends share admission. Same ID/different content is
   `IDEMPOTENCY_CONFLICT`; same ID/same content returns or follows the original task.
   A connection closing does not revoke an accepted request.
2. **Persistence.** The SDK task SQLite database and the admission SQLite database are
   separate to avoid synchronous/async write-lock deadlock. A committed claim is never stolen
   on a timeout. At startup, a claim without a task is materialized as FAILED with
   `ACCEPTANCE_INTERRUPTED`. SUBMITTED/WORKING tasks left by a dead process become FAILED
   with `INTERRUPTED_BY_RESTART`. No old worker is invented and no old message is rerun.
3. **Safe restart is limited.** Retryable/no-effects metadata is only issued for the five
   explicitly supported read-only synthetic skills. Unknown effects require review.
4. **States and cancellation.** SDK transitions are authoritative. INPUT_REQUIRED and
   AUTH_REQUIRED expose distinct actions. A continuation uses the same task/context and a
   new message identity. SDK cancellation interrupts execution; heartbeat tasks are awaited
   on cleanup and the deliberate crash timer is removed. Terminal tasks are not restarted.
5. **Timing.** Expired messages are rejected before useful work. Progress follows the
   supplied latency phases; normal heartbeats occur every 20 model seconds. Deliberate hang
   and silence faults suspend heartbeats. Total foreground waiting is enforced by the caller;
   a failed cancellation does not prove remote work stopped.
6. **Data and routes.** Answers are computed from the kit truth through its pure resolution
   rules, never from the stored task gold field. Artifact asOf refers to the request date, or
   explicitly says no snapshot date was specified. All business calls use the gateway URL
   advertised by the AgentCard. Callback destinations must exactly match the configured
   local webhook; redirects are not followed.

## Client-side contract and recovery algorithm

A customer request has its own `R-...` reference, separate from the corpus task reference,
messageId and remote taskId. `caller/store.py` saves the original message, context, absolute
deadline, retry counters, retry time, push token, remote task chain, final result and local state.
Rows are updated, never replaced in a way that erases earlier durable fields.

- A textual acknowledgement is saved with the reference. The estimate is the skill p90;
  the hard limit is min(2*p95,480 s). For product_lookup these are 100 s and 306.49 s.
- Each network operation and backoff is bounded by the original remaining time. Foreground
  RPCs additionally have a 10-model-second cap. The SSE loop has an outer absolute timeout,
  so keep-alives cannot prolong it. Reopening the caller never resets its clock or counters.
- The HTTP transport has retries=0. The assistant permits three send attempts per message
  (initial plus two retries). Backoff is 2,4 s multiplied by seeded jitter in [0.5,1.5], and
  capped by remaining time. A retry retains identical message bytes and the push token.
- A known task is queried before any replacement. A lost acknowledgement is resolved using
  ListTasks for the original context and matching messageId, without creating new work.
  If delivery remains unknown and attempts are exhausted, retain the record and stop;
  do not silently allocate a new message identity.
- Stream closure is not a task state. Say the current state is unknown, call GetTask and
  continue polling the same task. The implementation deliberately uses polling fallback;
  it does not claim replay of missing SSE events.
- After a terminal restart failure with known no effects, one visible replacement is allowed
  for a supported read-only skill. It has a new messageId/taskId and the original deadline.
  INPUT_REQUIRED, AUTH_REQUIRED, unknown effects, invalid requests and unknown lost tasks
  are never handled by automatic replacement.
- On hard expiry, a waiting-limit message is emitted immediately and the foreground request
  is parked. CancelTask gets at most 5 additional model seconds to confirm cleanup; this is
  not extra answer-waiting time. Say cancelled only after CANCELED is observed. If completion
  raced cancellation, query and preserve the terminal result. Otherwise say cancellation is
  unconfirmed. A later explicit history check is bounded and never resubmits.
- Error classification uses this exchange's status/fault and typed exceptions. Stale HTTP
  metadata is cleared before every attempt. Even a failed connection on one retry does not
  prove that an earlier attempt was never accepted.
- State and result are durable on both polling and streaming paths. Confirmed terminal rows
  are excluded from automatic recovery; old results can still be displayed. Backwards
  transitions do not replace saved terminal results. Independent open requests resume together.

## Result presentation and interface boundary

`caller/app.py` exposes POST /api/requests, GET /api/requests and POST /api/requests/{ref}
with cancel/check/resume/reply/authorize actions. The minimal `caller/view.html` uses these
operations; Person 3 can replace it. Only same-origin JSON actions are accepted by the local UI.
Synthetic approval is not an identity provider. UI events and caller events remain separate.

COMPLETED means the remote task ended, not that its artifact is automatically usable.
Missing fields are labelled partial. Invalid types/enums and unreadable artifacts are withheld.
Provenance problems are shown beside the answer. A saved result is returned again without
repeating the synthetic local CRM note. There is no external CRM integration and no promise
of exactly-once side effects in a remote business system.

## Reproduction and evidence

`python scripts/run_person12.py --fast` checks the implementation at scale 0.02.
`python scripts/run_person12.py` uses scale 1.0 and runs FM-01/02/08/09/15 in both modes.
Each complete run includes setup, gateway, caller and customer records. Timestamps in setup
are UTC; request_elapsed_s is measured from the original customer request, including time
away from the caller. FM-15 truncates at 40 s and simulates caller restart at 55 s.

The package supplies development evidence and executable Windows VDI steps. Windows VDI
execution, final manual CX review and the team's remaining report sections must be completed
in the actual course environment. Automatic CX signals are diagnostics, not final grades.
