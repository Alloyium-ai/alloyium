# Subagent extension (with background jobs)

Delegates tasks to specialized agents (`~/.pi/agent/agents/*.md`, or `.pi/agents/*.md`
with `agentScope: "project" | "both"`), each in its own `pi --mode json -p` child
process with an isolated context window.

This is the upstream pi `examples/extensions/subagent` (0.84.2) plus a
**background mode** and three job-management tools. Everything upstream still
works unchanged: single / parallel / chain modes, streaming tool-call display,
usage stats, abort on Esc, project-agent confirmation.

## Why background mode exists

pi's agent loop awaits every tool result before it calls the model again. A
foreground `subagent` call therefore blocks the parent model's turn until the
child exits (the TUI stays responsive; the model does not). Background mode
returns immediately and hands the result back later through pi's message queue.

## Tools

| Tool | Parameters | What it does |
|------|------------|--------------|
| `subagent` | upstream params + `background?: boolean`, `label?: string` | `background: true` starts the job and returns `job-xxxxxx` at once. Works for single, parallel and chain. |
| `subagent_status` | `job?: string` | No arg: list every job (newest first) with status and elapsed time. With a job id: progress so far (running) or the final result (finished). |
| `subagent_wait` | `job: string`, `timeout?: number` (seconds) | Cooperative, bounded wait. One call never blocks the turn for more than 5 s (`PI_SUBAGENT_WAIT_SLICE_SECONDS`). It yields on queued session traffic, on slice expiry, or on the caller's timeout, and returns `terminate` so the turn ends. The child keeps running untouched. `timeout: 0` inspects once. Esc stops waiting; the job keeps running. |
| `subagent_cancel` | `job: string` | Aborts the job: SIGTERM to the child pi, SIGKILL after 5 s. |

## The mixed-batch guard

pi ends a tool batch early only when **every** finalized result in it sets
`terminate` (`shouldTerminateToolBatch`, `pi-agent-core/dist/agent-loop.js:377`).
A `subagent_wait` that shares a batch with other tools can never end that batch, so
its yield would be dropped. The extension therefore blocks the whole batch before
any of it runs:

- A batch that contains `subagent_wait` and has other members: **every call in it
  is blocked**, the wait and each sibling. Each gets an error result that names the
  rule. Re-issue the calls in separate batches.
- A `subagent_wait` the extension cannot attribute to a recorded assistant
  message: **blocked (fail closed)**. It cannot be proven to be alone, and a silent
  pass is the starvation this rule stops. An unattributable non-wait call is left
  alone.
- Batches are recorded in a ledger keyed by tool call id, so a later
  `message_end` cannot change an earlier call's attribution. The last 32 batches
  stay attributed (`BATCH_LEDGER_LIMIT`).

**A blocked batch ends the turn on the runtime core.** `ToolCallEventResult` carries
`block`, `reason` and `terminate`. What the core does with `terminate` on the block
path depends on the build:

| `pi-agent-core` | block path in `agent-loop.js` | Blocked batch ends the turn? |
|---|---|---|
| `1.8.0` | `513-523`: copies `beforeResult.terminate === true` onto the error result | **Yes**: two model turns, no third |
| `0.84.2` | `419-428`: copies `beforeResult.terminate === true` onto the error result | **Yes**: two model turns, no third |
| `0.81.1` — stale copy in the primary checkout | `419-424`: builds `createErrorToolResult(reason)` and drops `terminate` | **No**: the model runs one more turn |

The guard sends `terminate: true` on every block. On `0.84.2` the turn ends with
the siblings' side effects suppressed and the queued traffic intact. On `0.81.1`
the block still stops the side effects, but the model runs one more call and sees
the rejections. Non-termination is a property of the stale core only. It is not a
supported behaviour and no test asserts it.

Scenario `mixed_batch_terminates_turn` asserts termination on the runtime core.
The harness reads the expected Pi and core versions from the repository
lockfile and checks the recorded `agent-loop.js` hash before the first
scenario. The `runtime_core_version` scenario verifies these checks.
See `tests/subagent-wait/runtime.mjs` for the supported hashes and overrides.

## How a finished background job comes back

When the job settles, the extension calls

```ts
pi.sendMessage(
  { customType: "subagent-job", content: "[subagent job job-xxxxxx completed] ...\n\n<output>", display: true, details },
  { deliverAs: "followUp", triggerTurn: true },
);
```

- **Agent idle**: a new turn starts immediately with the result.
- **Agent busy**: the message is queued and delivered once the agent has no more
  tool calls. It never interrupts the running task.
- `PI_SUBAGENT_BACKGROUND_LANE=steer` switches to the `steer` lane, which
  delivers after the current assistant turn's tool calls instead (interrupts).

No follow-up is sent when a `subagent_wait` call already reserved the job (the
waiter returns the result) or when the job was cancelled. Each wait parks one
completion listener on its job and removes it on every exit path, so a long-lived
job holds one listener per live waiter, not one per wait ever issued. The wait
result reports the parked count in `details.wait.activeWaiters`.

The custom message renders like a tool result (same collapsed/expanded views,
Ctrl+O), prefixed with a status line `✓ subagent job job-xxxxxx completed · ...`.

## Early stops, report markers, and `incomplete`

A child can end its turn with an intermediate assistant message and no tool call.
`pi --mode json -p` then exits 0, so a clean exit code does not prove the task
finished. A role declares what a finished report looks like:

```yaml
---
name: local-coder
description: Review changes to the selected project.
report_marker: "STATUS:"          # or: [STATUS:, HEAD_SHA:]
---
```

- `report_marker` is optional and parsed like `tools`: a string, a comma string,
  or a YAML list. A value of any other shape yields no markers and falls back to
  the default.
- When a role declares none, the default is `STATUS:` or `HEAD_SHA:`, the report
  contract every delegated job role in the fleet ships. An empty declaration
  falls back to the same default, so the check is never silently disabled.
- A child that exits 0 with no declared marker in its final assistant text is
  resumed with the fixed continuation prompt
  `You stopped before finishing. Continue the task; end with the required report.`
  plus the accumulated transcript. The child still runs with `--no-session`:
  one less session file per job, and the isolation is unchanged. The tradeoff is
  that the transcript travels in the prompt instead of a session file.
- At most N resumes happen. N is `PI_SUBAGENT_INCOMPLETE_RESUMES` (default 2).
  After the budget the status is `incomplete`, `details.results[].incomplete` is
  true, and the delivered text starts `INCOMPLETE: ... Treat this as unfinished
  work, not a result.` An `incomplete` job is never `completed`, and a
  `subagent_wait` on it reports `wait.outcome: "incomplete"`.
- A failed child (non-zero exit) is never resumed: the exit code already says so.

## Per-job event logs

Every raw child stdout line is appended, as it arrives, to
`<agent dir>/subagent-jobs/<job-id>.jsonl`. A background job uses its job id;
a foreground call uses `run-xxxxxx`. The directory is 0700 and every log file is
0600. The file also carries `subagent.child_start` and `subagent.child_exit`
records, so a tail shows the exact last message and the exit code beside it.

- `PI_SUBAGENT_LOG_MAX_BYTES` (default 8 MiB) caps one file. On overflow it
  rotates to `<job-id>.jsonl.1` before the next line is written.
- `PI_SUBAGENT_LOG_GENERATIONS` (default 2) bounds the kept generations
  (`.jsonl.1`, `.jsonl.2`); the oldest is deleted at rotation.
- A write that fails (a full disk, a removed directory) drops the line. Logging
  never breaks a job.

## Prompt temp files

Assistant system prompts are written to
`<agent dir>/subagent-prompts/pi-subagent-XXXX/prompt-<name>.md` (0700 directory,
0600 file) and removed when the child exits. They never go to the OS temp dir.
`PI_SUBAGENT_PROMPT_DIR` overrides the base directory.

## Limits and behaviour

- Max 8 running background jobs per session (`MAX_BACKGROUND_JOBS`). A parallel
  job still runs at most 4 children concurrently.
- The last 50 finished jobs stay listable via `subagent_status`.
- `session_shutdown` aborts every running job so no child `pi` is orphaned.
- **Print / JSON mode** (`pi -p`, `--mode json`, and therefore any subagent that
  is itself a child): the process exits when the prompt is answered, so
  `background: true` is ignored and the job runs inline. The tool output says
  so. Background mode needs a long-lived session (interactive TUI or
  `--mode rpc`).
- Model-facing text is identical to the foreground result, prefixed with
  `[subagent job <id> <status>] <mode>: <agents> · <elapsed>`.

## Files

```
subagent/
├── README.md   # this file
├── index.ts    # extension: subagent + subagent_status/_wait/_cancel
└── agents.ts   # user and project agent discovery
```

Use one copy of the extension at a time. Pi discovers subdirectories containing `index.ts` automatically under its user extensions directory. Duplicate tool registrations stop startup.
