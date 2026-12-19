import {
  digest,
  Fault,
  get,
  id,
  must,
  safeBody,
  type Actor,
  type Space,
} from "./model.ts"
import { canRead, live } from "./policy.ts"
import type { Epic, Project } from "./project-types.ts"

export interface ProjectNote {
  id: string
  revision?: number
  kind: "progress" | "decision" | "blocker" | "handoff" | "lesson" | "event"
  body: string
  time: number
  actor: string
  agent?: string
  release?: string
  digest?: string
}

// A note can outlive a release, an audience grant, or a delegation. Resolve
// the pinned revision under today's permissions, never a cached excerpt.
function citation(s: Space, a: Actor, ref: string) {
  const r = s.releases.find((x) => x.id === ref)
  if (
    r &&
    canRead(s, a, r) &&
    canRead(s, a, r, "knowledge.discover") &&
    canRead(s, a, r, "knowledge.cite")
  )
    return r.digest
}

// Display labels come from the authenticated identities, never the update.
// A legacy identity can predate safeBody checks. Avoid propagating such a
// label into team records or prompts, without preventing lifecycle updates.
function attribution(name: string, fallback: string) {
  try {
    safeBody(name)
    return name
  } catch (error) {
    if (error instanceof Fault) return fallback
    throw error
  }
}

// The registry checks project permissions and owns versioning and audit.
// System events may record a lifecycle transition, never a library citation.
export function appendProjectNote(
  s: Space,
  a: Actor | null,
  p: Project,
  input: Pick<ProjectNote, "kind" | "body" | "release">,
  now = Date.now(),
) {
  const body = input.body.trim()
  must(
    body.length && body.length <= 2000,
    "Provide a project update of up to 2000 characters",
    422,
  )
  safeBody(body)
  must(a || input.kind === "event")
  const note: ProjectNote = {
    id: id(),
    kind: input.kind,
    body,
    time: now,
    actor: a
      ? attribution(get(s.members, a.member).name, "Member")
      : "Alloyium",
  }
  if (a?.delegation)
    note.agent = attribution(get(s.agents, a.delegation.agent).name, "Agent")
  if (input.release !== undefined) {
    must(a && input.kind !== "event")
    const pin = citation(s, a, input.release)
    must(pin)
    note.release = input.release
    note.digest = pin
  }
  p.notes.push(note)
}

// Called only after project admission. Filter *before* limiting or summarizing
// history so a hidden note cannot occupy a slot in another reader's brief.
export function visibleNotes(s: Space, a: Actor, p: Project): ProjectNote[] {
  must(live(s, a))
  const checked = new Map<string, string | undefined>()
  return p.notes
    .filter((note) => {
      if (note.release === undefined) return note.digest === undefined
      if (!checked.has(note.release))
        checked.set(note.release, citation(s, a, note.release))
      return !!note.digest && checked.get(note.release) === note.digest
    })
    .sort((x, y) => x.time - y.time)
}

export interface ProjectReview {
  day: number
  epicDigest: string
  flags: string[]
}

const dayMs = 86_400_000
const changed = "Epic changes since the previous nightly review"
const closed = /^(done|closed|completed|cancelled|canceled|resolved|archived)$/i

// Use only project-visible signals. Never turn the existence, timestamp or
// kind of a restricted citation into a shared indicator. Import events are
// timestamped at the source, preserving old work across the initial sync.
function health(p: Project, epics: Epic[], now: number) {
  // Imported records may have an epic date but no project date. Their
  // local creation time is the sync, so use it only as a last resort.
  let last =
    p.sourceUpdated ??
    (p.source === "local" || p.source === "workspace" ? p.created : undefined)
  let latest: ProjectNote | undefined
  for (const note of p.notes) {
    if (note.release !== undefined || note.digest !== undefined) continue
    last = Math.max(last ?? 0, note.time)
    if (note.kind !== "event" && (!latest || note.time >= latest.time))
      latest = note
  }
  let open = 0
  for (const epic of epics) {
    if (epic.updated !== undefined) last = Math.max(last ?? 0, epic.updated)
    if (!closed.test(epic.state.trim())) open++
  }
  const active = p.state === "active"
  const stale =
    active &&
    (p.checkIn !== undefined
      ? now >= p.checkIn
      : now - (last ?? p.created) >= 7 * dayMs)
  const flags: string[] = []
  if (stale)
    flags.push(
      p.checkIn !== undefined ? "Missed check-in" : "No update in seven days",
    )
  if (active) {
    // A routine sync may update the board without answering a handoff.
    if (
      latest?.kind === "handoff" &&
      now - latest.time >= 7 * dayMs &&
      (p.checkIn === undefined || now >= p.checkIn)
    )
      flags.push("Stale handoff")
    if (!p.next.trim()) flags.push("No next action")
    else if (!p.nextOwner.trim()) flags.push("No next owner")
    if (epics.length && !open) flags.push("All epics closed, review project")
  }
  if (p.state === "completed" && open)
    flags.push("Closed project has unfinished epics")
  return { stale, flags }
}

function fingerprintEpics(epics: Epic[]) {
  return digest(
    epics
      .toSorted((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
      .map((e) => [e.id, e.title, e.state, e.blocked, e.updated]),
  )
}

// Human actions take effect immediately. Only the day-over-day delta needs
// the nightly snapshot. Never keep a resolved warning until the next pass.
export function projectHealth(p: Project, epics: Epic[], now = Date.now()) {
  const current = health(p, epics, now)
  if (
    p.review?.day === Math.floor(now / dayMs) &&
    p.review.flags.includes(changed) &&
    // A member may only see some of the linked epics. Avoid exposing an
    // aggregate change indicator for a different view.
    p.review.epicDigest === fingerprintEpics(epics)
  )
    current.flags.push(changed)
  return current
}

// Run inside the tenant transaction. The review is metadata, not activity.
// It must never reopen a project, bless a result or advance a seen marker.
export function nightlyReview(s: Space, now = Date.now()) {
  if (!s.portfolio) return
  const day = Math.floor(now / dayMs)
  const due = s.portfolio.projects.filter(
    (p) => !p.review || p.review.day < day,
  )
  if (!due.length) return
  const linked = new Map<string, Epic[]>()
  for (const epic of s.portfolio.epics) {
    if (!epic.projectId) continue
    const list = linked.get(epic.projectId) ?? []
    list.push(epic)
    linked.set(epic.projectId, list)
  }
  for (const p of due) {
    const epics = (linked.get(p.id) ?? []).filter((e) => e.unit === p.unit)
    const epicDigest = fingerprintEpics(epics)
    const { flags } = health(p, epics, now)
    if (p.review && p.review.epicDigest !== epicDigest) flags.push(changed)
    p.review = { day, epicDigest, flags }
  }
}
