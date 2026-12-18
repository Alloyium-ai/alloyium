import { z } from "zod"
import {
  conflict,
  digest,
  key,
  must,
  type Actor,
  type Run,
  type Space,
} from "./model.ts"
import { canRead, executable, has, human, teammate } from "./policy.ts"

export const historyQuery = z.strictObject({
  task_id: key.optional(),
  run_id: key.optional(),
  limit: z.int().min(1).max(25).default(10),
  cursor: z
    .string()
    .regex(/^[a-f0-9]{64}$/)
    .optional(),
})

// Check the human's current access, including after the delegated task ends.
// Reading past work never restores the agent's delegation or its execution lease.
function visibleTask(s: Space, a: Actor, id: string) {
  const task = s.tasks.find((t) => t.id === id)
  if (!task || task.owner !== a.member || !teammate(s, a, task.unit)) return
  if (task.release) {
    const release = s.releases.find((r) => r.id === task.release)
    if (
      !release ||
      !canRead(s, a, release) ||
      !canRead(s, a, release, "knowledge.discover")
    )
      return
  }
  return task
}

function visibleReport(s: Space, a: Actor, r: Run) {
  if (r.actor.member !== a.member) return false
  const d = r.actor.delegation
  if (
    d &&
    (d.owner !== a.member ||
      d.recipient !== a.member ||
      visibleTask(s, a, d.task)?.agent !== d.agent)
  )
    return false
  const release = s.releases.find((x) => x.id === r.revision)
  const board = s.boards.find(
    (b) => b.project === r.inputs.project_id && b.epic === r.inputs.epic_id,
  )
  return (
    !!release &&
    !!board &&
    release.project === board.project &&
    executable(s, a, release) &&
    canRead(s, a, release, "knowledge.discover") &&
    has(s, a, "compute.read", board.unit, release.id)
  )
}

const failures = new Set([
  "claim",
  "projection",
  "execution",
  "commit",
  "lease_expired",
])
const root = (r: Run) => r.actor.delegation?.id ?? r.id

// A report can be queued, claimed once, and closed once. These facts are
// committed with the run by access(). Project them in lifecycle order even
// when the wall clock moves backwards. Never serialize the underlying row.
function report(s: Space, r: Run) {
  const state = r.state === "completed" ? "succeeded" : r.state
  const terminal = state !== "queued" && state !== "running"
  const d = r.actor.delegation
  const event = (kind: string, time?: number) => ({
    event_id: digest([s.id, r.id, kind]),
    kind,
    occurred_at: time == null ? null : new Date(time).toISOString(),
  })
  const events = [event("queued", r.time)]
  if (r.started != null) events.push(event("started", r.started))
  if (terminal) events.push(event(state, r.finished))
  const reads =
    state === "succeeded" &&
    r.reads != null &&
    Number.isSafeInteger(r.reads) &&
    r.reads >= 0
      ? r.reads
      : null
  const evidence =
    state === "succeeded" && r.digest && /^[0-9a-f]{64}$/.test(r.digest)
      ? r.digest
      : null
  const incomplete =
    events.some((event) => event.occurred_at == null) ||
    (state === "succeeded" && (reads == null || !evidence)) ||
    ((r.started != null || state === "succeeded" || state === "running") &&
      (!r.attempt || r.started == null))
  return {
    run_id: root(r),
    task_id: r.id,
    parent_task_id: d?.task ?? null,
    compute_run_id: r.id,
    attempt_id: r.attempt ?? null,
    agent_id: d?.agent ?? null,
    revision_ref: r.revision,
    harness_digest: null,
    state,
    coverage: incomplete ? "partial" : "recorded",
    reason:
      state === "failed" && r.failure && failures.has(r.failure)
        ? r.failure
        : state === "cancelled"
          ? (r.cancellation ?? null)
          : null,
    reads,
    evidence_ref: evidence,
    events,
  }
}

export function swarmHistory(
  s: Space,
  a: Actor,
  q: z.infer<typeof historyQuery>,
) {
  human(s, a)
  if (q.task_id) must(visibleTask(s, a, q.task_id))
  const cursor = (r: Run) =>
    digest([s.id, a.member, s.epoch, q.task_id, q.run_id, r.id])
  const items = []
  let after = !q.cursor
  // Append order is stable under the tenant row lock. New reports don't
  // shift older pages. Authorize before matching a cursor or counting rows.
  for (let i = s.runs.length - 1; i >= 0; i--) {
    const r = s.runs[i]
    if (q.task_id && q.task_id !== r.actor.delegation?.task) continue
    if (q.run_id && q.run_id !== root(r)) continue
    if (!visibleReport(s, a, r)) continue
    if (!after) {
      after = q.cursor === cursor(r)
      continue
    }
    items.push(r)
    if (items.length > q.limit) break
  }
  conflict(after)
  if (q.run_id && !q.cursor) must(items.length)
  return {
    items: items.slice(0, q.limit).map((r) => report(s, r)),
    next_cursor: items.length > q.limit ? cursor(items[q.limit - 1]) : null,
  }
}
