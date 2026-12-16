# Worker lifecycle `error`: automatic recovery (ticket 13184)

No operator clear is needed. From release 01.10.30b a worker never stays unable to accept work
because of a past fault. The `A2A_WORKER_CLEAR_LATCHED_ERROR` setting is removed. The code ignores
it. Remove it from any unit or env file at the next edit.

## What the worker does by itself

| Former latch | Behaviour now | Log event |
| --- | --- | --- |
| `restart-active-work-lost` | The lost job is recorded as `last_terminal.outcome=restart-recovery`. The requester gets a failure reply. The worker restarts clean. | `a2a_worker_lifecycle_recovery`, `a2a_worker_reply_route_settled` |
| `restart-error` (re-latch on restart) | A reusable worker restarts clean from any `error`. The evidence stays in the record. | `a2a_worker_lifecycle_recovery` |
| `restart-state-invalid` | An unreadable record is reset. The worker starts clean. | `a2a_worker_lifecycle_recovery recovery=invalid` |
| `terminal-delivery-failed`, `rejection-delivery-failed`, `delivery_debt` | The worker stays open. It sends the reply again in the background, with a capped delay. `delivery_retry_at` shows the next try. | `a2a_worker_delivery_retry_scheduled`, `a2a_worker_reply_route_settled` |
| `failed` outcome, runtime fault | The worker closes until `retry_at`, then reopens. The delay doubles on each failure, up to a cap. A Codex gateway reopens only after its app-server health check passes; a failed check extends the backoff to the cap. Checks that keep failing for `runtime_health_failing_max_ms` with no work running restart the gateway (`a2a_worker_runtime_wedged reason=runtime-health-failing`). | `a2a_worker_lifecycle_backoff_extended`, `a2a_worker_lifecycle_reopened` |
| `failed` outcome, credential fault | The worker closes until `retry_at`, then reopens. A newer signed `credentialRevision` ends the backoff at once. A health check is not used: it cannot prove a credential repaired. | `a2a_worker_lifecycle_reopened` |
| `failed` outcome, policy refusal (`job` fault) | Only the job fails. The worker reopens at once. | none |
| Process exit with work (`failWorker`: app-server exited, SIGTERM, wedged runtime) | Every job dies with the process. Each requester gets one interruption reply before the exit (bounded by `probe_timeout_ms`; a reply that does not land is resent by the next process from its route). The record ends `terminal`. | `a2a_worker_interruption_notice` |
| Interrupt failed after a realtime turn started | The requester gets one `codex.turn.failed` reply. The slot is held until Codex reports no active turn. `retry_at` shows the next check. | `a2a_worker_job_held`, `a2a_worker_held_job_released` |
| A job runs past its budget (live or not reported) | The requester gets one `job_budget_exceeded` terminal (`status: timeout`). The gateway interrupts the turn. If the runtime still reports it live after `job_budget_grace_ms`, the gateway exits non-zero and the service manager restarts the gateway and its app-server. Without hooks the slot is released at once. | `a2a_worker_job_budget_exceeded`, `a2a_worker_runtime_wedged`, `a2a_worker_job_budget_released` |
| Malformed drain intent key | A control fault: admission closes, the running job stays tracked, the next valid read heals it. | `a2a_worker_drain_intent_invalid` |
| `failed` outcome, usage limit | The worker closes until `retry_at`. It then reads the Codex rate limits. It reopens when no window is exhausted. Otherwise it waits until the window resets, up to the cap. | `a2a_worker_lifecycle_backoff_extended`, `a2a_worker_lifecycle_reopened` |
| `presence-ownership-lost` | The heartbeat claims presence again. A running job is not stopped. | `a2a_presence_reclaimed` |
| `running` with no live job | The job is resolved when the runtime reports it not live after `stale_job_probe_after_ms`. A job the runtime reports live is never resolved. A job of unknown liveness is resolved only after the larger of `stale_job_max_ms` and the job budget of the runtime (Codex: two turn timeouts and the late-inbox wait). The requester gets a failure reply. | `a2a_worker_stale_job_resolved` |
| Own NATS connection closed while Redis works | Admission closes (`nats-connection-closed`). The gateway exits non-zero once no work runs. | `a2a_bus_unrecoverable reason=nats-connection-closed` |
| Bus client dead in this process | The gateway exits non-zero. systemd or Docker starts a clean process. | `a2a_bus_unrecoverable` |

A worker can refuse a job only while a live condition holds. The record then says when it will try
again: `retry_at` for a backoff or the next check of a held job, `delivery_retry_at` for a reply
that it sends again.

Each request gets exactly one terminal reply. The worker remembers each (requester, corr) that
received a terminal for `stale_job_probe_after_ms`. A later terminal or recovery notice for the same
pair is suppressed (`a2a_worker_duplicate_terminal_suppressed`). A resend of the exact failed reply
goes only to the requester that is owed it.

Two states survive a restart by design. They are decisions, not faults:

- An operator or launcher drain (`state=draining`, reason other than `shutdown`). Release it with
  `src/workers/worker_drain_release.ts` or remove the drain intent key.
- A non-reusable (ephemeral) worker that finished its one job. The launcher reaper retires it.

## The restart rule

The gateway exits only when a restart can help:

- a fresh Redis connection works, but the client of the process fails for longer than
  `worker.recovery.bus_unrecoverable_ms`;
- the own NATS connection is closed (also when Redis works);
- another live instance holds the presence of the agent for longer than that window.

When the bus itself is down, the gateway stays up and retries. A restart cannot help, and it would
use up the start limit of the unit. While any work runs, the restart waits
(`a2a_bus_restart_deferred_active_work`). Work means a queued or running tracked job, or anything the
gateway reports busy: batch jobs, heartbeat turns, realtime sessions with an active turn (also on a
session-only gateway such as `codex-rt-gw`), and realtime terminals in delivery. A session-only
worker without a busy hook is assumed busy.

## Tunables

All tunables come from the signed runtime configuration plane. A change takes effect within
`worker.recovery.policy_refresh_ms`, with no restart. An absent or invalid value uses the default. An
invalid value is logged in `a2a_worker_recovery_policy rejected=<keys>`.

| Key | Default | Bounds |
| --- | --- | --- |
| `worker.recovery.error_backoff_base_ms` | 15000 | 1000 .. 3600000 |
| `worker.recovery.error_backoff_max_ms` | 900000 | 1000 .. 86400000, not below the base |
| `worker.recovery.delivery_retry_base_ms` | 5000 | 100 .. 600000 |
| `worker.recovery.delivery_retry_max_ms` | 300000 | 100 .. 3600000, not below the base |
| `worker.recovery.delivery_retry_max_attempts` | 40 | 1 .. 1000 |
| `worker.recovery.delivery_debt_retention_ms` | 604800000 | 3600000 .. 2592000000 |
| `worker.recovery.stale_job_probe_after_ms` | 600000 | 10000 .. 86400000 |
| `worker.recovery.stale_job_max_ms` | 43200000 | 3600000 .. 604800000, not below the probe age |
| `worker.recovery.job_budget_ms` | 57600000 | 3600000 .. 604800000; the effective budget is never below the runtime budget |
| `worker.recovery.job_budget_grace_ms` | 120000 | 10000 .. 3600000 |
| `worker.recovery.bus_unrecoverable_ms` | 300000 | 30000 .. 86400000 |
| `worker.recovery.probe_timeout_ms` | 5000 | 100 .. 60000 |
| `worker.recovery.policy_refresh_ms` | 60000 | 5000 .. 3600000 |

Use subject `*` and target `agent:*` for a fleet value. Use the agent id and `agent:<id>` for one
agent. The procedure is the same as for `codex.default.model` in
`docs/runtime-config-codex-startup.md`. Only the Codex gateway reads the plane. The Claude gateway is
not an enrolled runtime-config consumer, so it uses the defaults.

`stale_job_max_ms` applies only to a job whose runtime cannot report liveness, and the code never
uses less than the job budget the runtime declares. The Codex gateway reports liveness for every
running job, so a running Codex job is never resolved on a timer.

## Reply routes

The public lifecycle record has no requester data. For each admitted job, the worker keeps one
private route in `alloyium:a2a:launcher:reply-routes:<agent-id>` (a hash keyed by `job_ref`). The
route is written under the same presence-token guard as the lifecycle record. It is removed when the
outcome reaches the requester. A restarted process reads the hash and sends each open route one
failure reply. Codex jobs get `codex.job.failed.v1`, realtime turns get `codex.turn.failed.v1` and
Claude jobs get `claude.job.failed.v1`. The `error` field is `worker_restart_interrupted`,
`worker_job_stale`, `worker_job_interrupted` or `terminal_undelivered`.

The launcher reaper deletes the routes hash together with the lifecycle record. It never reaps a
running worker while `delivery_retry_at` is less than the orphan grace old, in any branch, nor a
running worker in `terminal` or `error` that still holds a `delivery_debt`. An EXITED container is
never deferred forever: past the orphan grace, a frozen `running` record or an undelivered terminal
is retired with the alert `exited-reaped-unconfirmed` or `exited-reaped-undelivered`.

## When to look at a record

Read a record to learn what happened, not to clear it:

```bash
redis-cli -h <bus-host> -p <bus-port> GET "alloyium:a2a:launcher:lifecycle:<agent-id>" | jq .
```

- `state=error` with `retry_at` in the future: the backoff runs. Find the cause in the gateway log
  (`FAIL <job_id>`, `fault=`, `codex_error_info=`).
- `delivery_debt` present: a past reply did not arrive. `delivery_retry_at` present means the worker
  still retries it. Absent means it stopped after `delivery_retry_max_attempts`. The debt stays as
  data until `delivery_debt_retention_ms` passes (`a2a_worker_delivery_debt_written_off`).

## Do not delete the key

`redis-cli del` on the lifecycle key destroys `last_terminal` and `delivery_debt`. It is not needed
for recovery. A record that cannot be read is reset by the next restart.
