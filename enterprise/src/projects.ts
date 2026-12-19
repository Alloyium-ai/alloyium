import { z } from "zod"
import {
  audit,
  conflict,
  digest,
  get,
  key,
  label,
  must,
  safeBody,
  type Space,
  type Actor,
} from "./model.ts"
import { ceiling, has, human, teammate } from "./policy.ts"
import {
  appendProjectNote,
  visibleNotes,
  projectHealth,
  type ProjectNote,
} from "./project-memory.ts"
import {
  portfolio,
  enrolled,
  readerScope,
  newProject,
  refreshWorkspaceBoards,
} from "./project-catalog.ts"
import type {
  Project,
  ProjectView,
  Epic,
  ProjectPortfolio,
} from "./project-types.ts"
export type * from "./project-types.ts"
export { reconcileProjects } from "./project-catalog.ts"

const name = z.string().trim().min(1).max(200)
const text = z.string().trim().max(2000)
const fields = {
  name,
  goal: text,
  owner: label,
  agents: z.array(label).max(32),
  priority: z.enum(["high", "normal", "low"]),
  next: text,
  nextOwner: z.string().trim().max(120),
  checkIn: z.int().positive().max(8640000000000000),
}
const guard = { id: key, version: z.int().positive() }
const edit = z.strictObject(fields).partial()
export const projectActions = {
  projectCreate: edit.extend({ unit: key, name, epicId: key.optional() }),
  projectEdit: edit.extend({
    ...guard,
    checkIn: fields.checkIn.nullable().optional(),
    state: z.enum(["active", "paused", "completed", "archived"]).optional(),
    needsDecision: z.boolean().optional(),
    blocker: text.optional(),
    dependsOn: z.array(key).max(64).optional(),
  }),
  projectLink: z.strictObject({ ...guard, epicId: key }),
  projectSeen: z.strictObject({
    items: z.array(z.strictObject(guard)).min(1).max(500),
  }),
  projectNote: z.strictObject({
    ...guard,
    kind: z.enum(["progress", "decision", "blocker", "handoff", "lesson"]),
    body: text.min(1),
    release: key.optional(),
  }),
  projectHistory: z.strictObject({ id: key, before: key.optional() }),
}

export function projectRecord(s: Space, id: string) {
  const stored = s.portfolio?.projects.find((p) => p.id === id)
  if (stored && stored.source !== "workspace") return stored
  refreshWorkspaceBoards(s)
  return stored ?? s.portfolio?.projects.find((p) => p.id === id)
}

// A board may move to another unit or disappear while a sibling epic stays.
// Keep its historical identity, but require an exact current match to read it.
export function workspaceIndex(s: Space) {
  const boards = new Map<string, Set<number>>()
  for (const b of s.boards) {
    const key = b.unit + ":" + b.project
    const existing = boards.get(key) ?? new Set<number>()
    existing.add(b.epic)
    boards.set(key, existing)
  }
  return boards
}
type Boards = ReturnType<typeof workspaceIndex>

// Project grants never expand the underlying workspace or board audience.
// Board access is checked against the owner even after delegating a task.
export function canReadProject(
  s: Space,
  a: Actor,
  p: Project,
  boards?: Boards,
) {
  const owner = { member: a.member }
  const d = a.delegation
  return (
    teammate(s, owner, p.unit) &&
    ceiling(s, a, "project.read", p.unit, p.id) &&
    (!d ||
      (d.units.includes(p.unit) &&
        s.tasks.some(
          (t) => t.id === d.task && t.projectId === p.id && t.unit === p.unit,
        ))) &&
    (p.source !== "forgejo" || enrolled(s, owner, p)) &&
    (p.source !== "workspace" ||
      (has(s, owner, "compute.read", p.unit, p.id) &&
        (boards ?? workspaceIndex(s)).has(p.unit + ":" + p.externalId)))
  )
}

function canCreate(s: Space, a: Actor, unit: string) {
  return (
    teammate(s, a, unit) &&
    ceiling(s, a, "project.read", unit) &&
    has(s, a, "project.manage", unit)
  )
}
export function canEditProject(s: Space, a: Actor, p: Project) {
  return (
    !a.delegation &&
    canReadProject(s, a, p) &&
    has(s, a, "project.manage", p.unit, p.id)
  )
}

const visibleEpic = (s: Space, a: Actor, e: Epic, boards?: Boards) =>
  teammate(s, a, e.unit) &&
  ceiling(s, a, "project.read", e.unit, e.id) &&
  (e.source !== "workspace" ||
    !!(boards ?? workspaceIndex(s))
      .get(e.unit + ":" + e.externalProject)
      ?.has(e.externalId))
const batch = 40
function view(
  s: Space,
  a: Actor,
  p: Project,
  epics: Epic[],
  permitted: Map<string, Project>,
): ProjectView {
  const {
    notes: _,
    review: _review,
    customName: _custom,
    sourceUpdated: _upstream,
    ...record
  } = p
  const notes = visibleNotes(s, a, p)
  const dependsOn = a.delegation
    ? []
    : p.dependsOn.filter((id) => permitted.has(id))
  const blockedBy = dependsOn.some(
    (id) => permitted.get(id)!.state !== "completed",
  )
  const latest = notes.findLast((n) => n.kind !== "event")
  const latestBlocker = latest?.kind === "blocker" ? latest : undefined
  const blocked =
    !!latestBlocker ||
    !!p.blocker ||
    blockedBy ||
    epics.some((e) => /^blocked$/i.test(e.state) || (e.blocked ?? 0) > 0)
  // Revision protects writes. The change indicator and latest activity
  // reflect only updates the current reader can see, even after revocation.
  const visibleRevision = notes.reduce(
    (n, row) => Math.max(n, row.revision ?? 1),
    1,
  )
  const canEdit = !a.delegation && has(s, a, "project.manage", p.unit, p.id)
  return {
    ...record,
    updated: notes.at(-1)?.time ?? p.created,
    dependsOn,
    notes: notes.slice(-batch),
    latestBlocker,
    latestUpdate: latest,
    latestDecision: notes.findLast((n) => n.kind === "decision"),
    latestHandoff: notes.findLast((n) => n.kind === "handoff"),
    epics,
    canEdit,
    canCheckpoint: canEdit && ceiling(s, a, "project.checkpoint", p.unit, p.id),
    changed:
      !a.delegation &&
      (s.portfolio?.seen[a.member]?.[p.id] ?? 0) < visibleRevision,
    blocked,
    ...projectHealth(p, epics),
  }
}
function visibleEpics(s: Space, a: Actor, p: Project) {
  const boards = workspaceIndex(s)
  return (s.portfolio?.epics ?? []).filter(
    (e) =>
      e.projectId === p.id &&
      e.unit === p.unit &&
      visibleEpic(s, { member: a.member }, e, boards),
  )
}
export function projectView(s: Space, a: Actor, id: string) {
  const p = projectRecord(s, id)
  must(p && canReadProject(s, a, p))
  const permitted = new Map<string, Project>()
  if (!a.delegation) {
    const deps = new Set(p.dependsOn)
    for (const t of s.portfolio!.projects)
      if (deps.has(t.id) && canReadProject(s, a, t)) permitted.set(t.id, t)
  }
  return view(s, a, p, visibleEpics(s, a, p), permitted)
}

export function projectPortfolio(s: Space, a: Actor): ProjectPortfolio {
  const member = human(s, a)
  refreshWorkspaceBoards(s)
  s = readerScope(s, member)
  const boards = workspaceIndex(s)
  const units = s.units
    .filter((u) => canCreate(s, a, u.id))
    .map(({ id, name }) => ({ id, name }))
  const permitted = new Map(
    (s.portfolio?.projects ?? [])
      .filter((p) => canReadProject(s, a, p, boards))
      .map((p) => [p.id, p]),
  )
  const unlinked: Epic[] = []
  const grouped = new Map<string, Epic[]>()
  for (const e of s.portfolio?.epics ?? []) {
    if (!visibleEpic(s, a, e, boards)) continue
    if (!e.projectId) {
      if (e.source !== "workspace") unlinked.push(e)
      continue
    }
    if (permitted.get(e.projectId)?.unit !== e.unit) continue
    const group = grouped.get(e.projectId) ?? []
    group.push(e)
    grouped.set(e.projectId, group)
  }
  const projects = [...permitted.values()].map((p) =>
    view(s, a, p, grouped.get(p.id) ?? [], permitted),
  )
  return { projects, unlinked, units }
}

function write(s: Space, a: Actor, id: string, version: number) {
  const p = projectRecord(s, id)
  must(p && canEditProject(s, a, p))
  conflict(p.version === version)
  return p
}
type NoteInput = Pick<ProjectNote, "kind" | "body" | "release">
function record(
  s: Space,
  a: Actor,
  p: Project,
  note: NoteInput,
  action: string,
) {
  const now = Date.now()
  appendProjectNote(s, a, p, note, now)
  p.version++
  p.notes.at(-1)!.revision = p.version
  p.updated = now
  audit(s, a, "project." + action, p.id, p.unit)
  return { id: p.id }
}
export function addProjectMilestone(
  s: Space,
  a: Actor,
  projectId: string,
  body: string,
) {
  const p = projectRecord(s, projectId)
  must(
    p &&
      canReadProject(s, a, p) &&
      canEditProject(s, { member: a.member }, p) &&
      ceiling(s, a, "project.checkpoint", p.unit, p.id),
  )
  record(s, a, p, { kind: "event", body }, "task")
}
export function projectCheckpoint(
  s: Space,
  a: Actor,
  projectId: string,
  version: number,
  input: NoteInput,
) {
  const p = projectRecord(s, projectId)
  must(
    p &&
      canReadProject(s, a, p) &&
      canEditProject(s, { member: a.member }, p) &&
      ceiling(s, a, "project.checkpoint", p.unit, p.id),
  )
  if (a.delegation)
    must(
      p.state === "active" &&
        ["progress", "handoff", "lesson", "blocker"].includes(input.kind),
    )
  conflict(p.version === version)
  return record(s, a, p, input, "note")
}

function linkable(s: Space, a: Actor, unit: string, epicId: string) {
  const e = get(portfolio(s).epics, epicId)
  must(e.unit === unit && visibleEpic(s, a, e) && e.source !== "workspace")
  conflict(!e.projectId)
  return e
}
function dependencies(s: Space, a: Actor, p: Project, ids: string[]) {
  const byId = new Map(portfolio(s).projects.map((x) => [x.id, x]))
  must(new Set(ids).size === ids.length, "Duplicate dependency", 422)
  // A partial edit must never erase a dependency the editor cannot see.
  for (const id of [...ids, ...p.dependsOn]) {
    const other = byId.get(id)
    must(other && other.unit === p.unit && canReadProject(s, a, other))
  }
  const pending = [...ids],
    seen = new Set<string>()
  while (pending.length) {
    const id = pending.pop()!
    if (seen.has(id)) continue
    must(id !== p.id, "Projects cannot depend on themselves", 422)
    seen.add(id)
    pending.push(...(byId.get(id)?.dependsOn ?? []))
  }
}
function validateFields(input: Record<string, unknown>) {
  for (const v of Object.values(input)) {
    if (typeof v === "string") safeBody(v)
    if (Array.isArray(v))
      for (const t of v) if (typeof t === "string") safeBody(t)
  }
}
export function operateProject(
  s: Space,
  a: Actor,
  op: keyof typeof projectActions,
  body: unknown,
) {
  const who = human(s, a)
  switch (op) {
    case "projectCreate": {
      const { unit, epicId, ...data } = projectActions.projectCreate.parse(body)
      get(s.units, unit)
      must(canCreate(s, a, unit))
      validateFields({ owner: who.name, ...data })
      const e = epicId ? linkable(s, a, unit, epicId) : undefined
      const records = portfolio(s)
      conflict(
        !records.projects.some(
          (x) =>
            x.unit === unit &&
            x.source === "local" &&
            x.name.toLowerCase() === data.name.toLowerCase(),
        ),
      )
      const p = {
        ...newProject(unit, data.name, Date.now()),
        owner: who.name,
        ...data,
      }
      appendProjectNote(s, a, p, {
        kind: "event",
        body: e ? "Created project from a Taskboard epic." : "Created project.",
      })
      if (e) {
        e.projectId = p.id
        e.manual = true
      }
      records.projects.push(p)
      audit(s, a, "project.created", p.id, unit)
      return { id: p.id }
    }
    case "projectEdit": {
      const { id, version, ...data } = projectActions.projectEdit.parse(body)
      const p = write(s, a, id, version)
      validateFields(data)
      if (data.dependsOn) dependencies(s, a, p, data.dependsOn)
      if (data.name && p.source === "local")
        conflict(
          !portfolio(s).projects.some(
            (x) =>
              x.id !== id &&
              x.unit === p.unit &&
              x.source === "local" &&
              x.name.toLowerCase() === data.name!.toLowerCase(),
          ),
        )
      const changed = (Object.keys(data) as Array<keyof typeof data>).filter(
        (k) => digest(data[k] ?? null) !== digest(p[k] ?? null),
      )
      if (!changed.length) return { id }
      const note = changed.includes("state")
        ? "Changed project from " + p.state + " to " + data.state + "."
        : "Updated " +
          changed
            .map((k) => k.replace(/[A-Z]/g, (c) => " " + c.toLowerCase()))
            .join(", ") +
          "."
      if (changed.includes("name")) p.customName = true
      Object.assign(p, data)
      if (data.checkIn === null) delete p.checkIn
      return record(s, a, p, { kind: "event", body: note }, "edited")
    }
    case "projectLink": {
      const { id, version, epicId } = projectActions.projectLink.parse(body)
      const p = write(s, a, id, version)
      must(p.source !== "workspace" && p.source !== "forgejo")
      const e = linkable(s, a, p.unit, epicId)
      e.projectId = p.id
      e.manual = true
      return record(
        s,
        a,
        p,
        { kind: "event", body: "Linked a Taskboard epic." },
        "linked",
      )
    }
    case "projectNote": {
      const { id, version, ...note } = projectActions.projectNote.parse(body)
      return projectCheckpoint(s, a, id, version, note)
    }
    case "projectHistory": {
      const { id, before } = projectActions.projectHistory.parse(body)
      const p = projectRecord(s, id)
      must(p && canReadProject(s, a, p))
      const rows = visibleNotes(s, a, p)
      const end = before ? rows.findIndex((n) => n.id === before) : rows.length
      conflict(end >= 0)
      const notes = rows.slice(Math.max(0, end - batch), end)
      return { notes, before: end > batch ? notes[0].id : undefined }
    }
    case "projectSeen": {
      const { items } = projectActions.projectSeen.parse(body)
      refreshWorkspaceBoards(s)
      const reg = portfolio(s)
      const byId = new Map(reg.projects.map((p) => [p.id, p]))
      for (const { id, version } of items) {
        const p = byId.get(id)
        must(p && canReadProject(s, a, p))
        conflict(p.version === version)
      }
      const seen = (reg.seen[a.member] ??= {})
      for (const { id, version } of items) seen[id] = version
      return { ok: true }
    }
  }
}
