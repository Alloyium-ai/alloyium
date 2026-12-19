// A project is an identity, not a search result. Keep it when the board is
// quiet, a feed goes away, a project changes name, or the lead is replaced.
import {
  digest,
  get,
  id,
  must,
  safeBody,
  type Actor,
  type Space,
} from "./model.ts"
import { canSeeProject, type Installation } from "./sdlc.ts"
import { appendProjectNote } from "./project-memory.ts"
import type { Epic, Portfolio, Project, ProjectFeed } from "./project-types.ts"

export function portfolio(s: Space): Portfolio {
  return (s.portfolio ??= { projects: [], epics: [], seen: {} })
}

export function newProject(
  unit: string,
  name: string,
  now: number,
  source = "local",
  key = id(),
): Project {
  return {
    id: key,
    unit,
    name,
    goal: "",
    owner: "Unassigned",
    agents: [],
    priority: "normal",
    state: "active",
    next: "",
    nextOwner: "",
    needsDecision: false,
    blocker: "",
    dependsOn: [],
    created: now,
    updated: now,
    version: 1,
    source,
    notes: [],
  }
}

// Source + unit + upstream id are immutable. Separate kinds permit e.g.
// project 1 and epic 1 to coexist. Never use a display name for matching.
const identity = (
  s: Space,
  source: string,
  unit: string,
  kind: string,
  n: number,
) => digest([s.id, source, unit, kind, n])

// Bind only this transaction's Space to the live installation. Enrollment
// and subject IDs must not be inherited via an import or backup restore.
const installations = new WeakMap<Space, Installation>()
export function bindRepository(s: Space, cfg?: Installation) {
  installations.delete(s)
  if (!cfg || s.id !== cfg.tenant || !s.units.some((u) => u.id === cfg.unit))
    return
  installations.set(s, cfg)
  const records = portfolio(s)
  const key = identity(s, "forgejo", cfg.unit, "project", 1)
  if (!records.projects.some((p) => p.id === key))
    records.projects.push(
      newProject(
        cfg.unit,
        "alloyium/hello-alloyium",
        Date.now(),
        "forgejo",
        key,
      ),
    )
}
// A portfolio can span thousands of rows. Restrict policy lookups to this
// reader for the current projection without caching any access decision.
export function readerScope(s: Space, member: Space["members"][number]): Space {
  const current = {
    ...s,
    members: [member],
    grants: s.grants.filter((g) => g.member === member.id),
  }
  const cfg = installations.get(s)
  if (cfg) installations.set(current, cfg)
  return current
}
export function enrolled(s: Space, owner: Actor, p: Project) {
  const cfg = installations.get(s)
  return !!cfg && cfg.unit === p.unit && canSeeProject(s, owner, cfg)
}

export function refreshWorkspaceBoards(s: Space, now = Date.now()) {
  if (!s.boards.length) return
  const data = portfolio(s)
  const projects = new Map(data.projects.map((p) => [p.id, p]))
  const epics = new Map(data.epics.map((e) => [e.id, e]))
  const changed = new Set<Project>()
  const born = new Set<Project>()
  for (const b of s.boards) {
    const pid = identity(s, "workspace", b.unit, "project", b.project)
    const eid = identity(s, "workspace", b.unit, "epic:" + b.project, b.epic)
    let p = projects.get(pid)
    if (!p) {
      p = newProject(
        b.unit,
        "Taskboard project " + b.project,
        now,
        "workspace",
        pid,
      )
      p.externalId = b.project
      data.projects.push(p)
      projects.set(pid, p)
      born.add(p)
    }
    const pending = new Set(
      b.tasks
        .filter((t) => !["Done", "Cancelled"].includes(t.status))
        .map((t) => t.id),
    )
    const blocked = b.tasks.filter(
      (t) =>
        pending.has(t.id) &&
        (t.status === "Blocked" || t.blockedBy.some((x) => pending.has(x))),
    ).length
    const state = blocked
      ? "Blocked"
      : pending.size || !b.tasks.length
        ? "Open"
        : "Done"
    const current = epics.get(eid)
    if (!current) {
      const epic: Epic = {
        id: eid,
        unit: b.unit,
        source: "workspace",
        externalId: b.epic,
        externalProject: b.project,
        projectId: pid,
        title: "Epic " + b.epic,
        state,
        blocked,
      }
      data.epics.push(epic)
      epics.set(eid, epic)
      // The initial projection must have the same identity on concurrent reads.
      if (!born.has(p)) changed.add(p)
    } else if (current.blocked !== blocked || current.state !== state) {
      Object.assign(current, { blocked, state, updated: now })
      changed.add(p)
    }
  }
  for (const p of changed) {
    p.version++
    p.updated = now
    appendProjectNote(
      s,
      null,
      p,
      { kind: "event", body: "Workspace epic status or membership changed." },
      now,
    )
    p.notes.at(-1)!.revision = p.version
  }
}

// Accept a complete, validated inventory from the operator-only adapter. No
// request path from an end user or an agent can call this entry point.
export function reconcileProjects(
  s: Space,
  feed: ProjectFeed,
  now = Date.now(),
) {
  const { source, unit } = feed
  get(s.units, unit)
  must(
    /^[a-z][a-z0-9_-]{0,47}$/.test(source) &&
      !["local", "workspace", "forgejo"].includes(source),
  )
  const data = portfolio(s)
  const projects = new Map<number, Project>()
  const epics = new Map<number, Epic>()
  for (const p of data.projects)
    if (p.source === source) {
      must(p.unit === unit && p.externalId !== undefined)
      projects.set(p.externalId, p)
    }
  for (const e of data.epics)
    if (e.source === source) {
      must(e.unit === unit)
      epics.set(e.externalId, e)
    }
  const ids = new Set(feed.projects.map((p) => p.id))
  must(
    ids.size === feed.projects.length &&
      new Set(feed.epics.map((e) => e.id)).size === feed.epics.length,
  )
  for (const p of feed.projects) {
    must(
      Number.isSafeInteger(p.id) &&
        p.id > 0 &&
        p.name.trim().length > 0 &&
        p.name.length <= 200,
    )
    safeBody(p.name)
    if (p.description) safeBody(p.description)
  }
  for (const e of feed.epics) {
    must(
      Number.isSafeInteger(e.id) &&
        e.id > 0 &&
        (e.projectId === null || ids.has(e.projectId)),
    )
    safeBody(e.title)
    safeBody(e.state)
  }
  const counts = { created: 0, updated: 0, linked: 0, unlinked: 0 }
  const created = new Set<Project>()
  const changes = new Map<Project, number | undefined>()
  function touch(p: Project, time?: number) {
    // A page missing its date does not make the entire project fresh.
    if (created.has(p) && time === undefined) {
      if (!changes.has(p)) changes.set(p, undefined)
      return
    }
    changes.set(p, Math.max(changes.get(p) ?? 0, Math.min(time ?? now, now)))
  }
  const stale = (stored?: number, incoming?: number) =>
    stored !== undefined && (incoming === undefined || incoming < stored)
  for (const row of feed.projects) {
    let p = projects.get(row.id)
    if (!p) {
      p = newProject(
        unit,
        row.name,
        now,
        source,
        identity(s, source, unit, "project", row.id),
      )
      p.goal = row.description ?? ""
      p.externalId = row.id
      p.sourceUpdated = row.updated
      projects.set(row.id, p)
      data.projects.push(p)
      counts.created++
      created.add(p)
      touch(p, row.updated)
    } else if (!stale(p.sourceUpdated, row.updated)) {
      if (
        (!p.customName && p.name !== row.name) ||
        p.sourceUpdated !== row.updated
      ) {
        if (!p.customName) p.name = row.name
        p.sourceUpdated = row.updated
        touch(p, row.updated)
      }
    }
  }
  const byId = new Map(data.projects.map((p) => [p.id, p]))
  for (const row of feed.epics) {
    const prior = epics.get(row.id)
    if (prior && stale(prior.updated, row.updated)) continue
    const projectId = prior?.manual
      ? prior.projectId
      : row.projectId === null
        ? undefined
        : projects.get(row.projectId)!.id
    const next: Epic = {
      id: identity(s, source, unit, "epic", row.id),
      source,
      unit,
      externalId: row.id,
      externalProject: row.projectId,
      title: row.title,
      state: row.state,
      projectId,
      updated: row.updated,
      blocked: row.blocked,
      ...(prior?.manual ? { manual: true } : {}),
    }
    if (prior && digest(prior) === digest(next)) continue
    if (prior?.projectId && prior.projectId !== projectId)
      touch(getById(prior.projectId), row.updated)
    if (projectId) {
      touch(getById(projectId), row.updated)
      if (prior?.projectId !== projectId) counts.linked++
    } else counts.unlinked++
    if (prior) Object.assign(prior, next)
    else data.epics.push(next)
  }
  function getById(pid: string) {
    const target = byId.get(pid)
    must(target && target.unit === unit)
    return target
  }
  for (const [p, stamp] of changes) {
    const time = stamp ?? now
    const isNew = created.has(p)
    if (!isNew) {
      counts.updated++
      p.version++
    }
    p.updated = isNew ? time : Math.max(p.updated, time)
    appendProjectNote(
      s,
      null,
      p,
      {
        kind: "event",
        body: isNew
          ? "Imported project and linked epics from Taskboard."
          : "Taskboard project or linked epics changed.",
      },
      time,
    )
    p.notes.at(-1)!.revision = p.version
  }
  return counts
}
