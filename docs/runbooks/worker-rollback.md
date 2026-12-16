# Worker rollback

Use only a worker you administer. Record the worker identity, current policy digest, active work, terminal delivery and the reviewed replacement revision. Keep the old image and state available until verification succeeds.

For a worker in terminal or error state, do NOT drain it. Require evidence of last_terminal.delivered=true. An undelivered terminal is a hard stop. Recover the result and verify delivery first.

In every other state, ensure a drain intent is in effect. Verify the acknowledgement and the absence of active or pending work. Do not require that timestamp to be the intent you just set. An existing, acknowledged intent can already cover the worker.

## FINAL PRE-STOP READ

Immediately before stopping, re-read the candidate's CURRENT state and apply the applicable check above. If the state changed, do not repeat the branch it followed when approved. Cancel the operation on a changed identity, digest, new work or lost delivery evidence. The digest and acknowledgement cover the final read. They say nothing about the interval between that read and the stop.

## ACCEPTED LIMITATION

The check and stop are not atomic. Repeated checks reduce the window, but they do not eliminate it. Treat the final read as time sensitive and treat each stop as best-effort. If work arrives or a result is lost, record it as an incident. Recover from the durable queue and reconcile delivery before readmission. Verify the restored worker revision, registration, readiness, inbox and a signed round trip before resuming work.
