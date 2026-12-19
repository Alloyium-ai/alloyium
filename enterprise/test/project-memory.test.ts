import assert from "node:assert/strict"
import test from "node:test"
import { review, save, submit, withdraw } from "../src/knowledge.ts"
import { get, id } from "../src/model.ts"
import { fingerprint } from "../src/policy.ts"
import { example } from "../src/seed.ts"
import { reconcileProjects } from "../src/project-catalog.ts"
import {
  operateProject,
  projectPortfolio,
  projectView,
} from "../src/projects.ts"
import type { Epic, Project } from "../src/project-types.ts"
import {
  appendProjectNote,
  nightlyReview,
  projectHealth,
  visibleNotes,
} from "../src/project-memory.ts"

function fixture() {
  const s = example(
    "https://identity.example",
    ["alex", "reviewer", "finance"].map((username) => ({ username, id: id() })),
  )
  const [author, reviewer, other] = s.members.map((member) => ({
    member: member.id,
  }))
  const unit = s.members[0].seats[0].unit
  const draft = s.drafts.find((d) => d.kind === "concept")!
  const candidate = submit(s, author, {
    draft: draft.id,
    etag: draft.etag,
    reviewer: reviewer.member,
    scope: {
      unit,
      responsible: unit,
      descendants: true,
      groups: ["oncall"],
      jobs: [],
      visibility: "restricted",
    },
    evidence: "Checked against the current dependency graph",
  })
  review(s, reviewer, {
    ...candidate,
    approve: true,
    reason: "Reproduced on an independent fixture",
  })
  const release = get(s.releases, candidate.id)
  return { s, author, reviewer, other, unit, release }
}

const day = 86_400_000
const now = Date.UTC(2026, 11, 20)
function project(unit: string): Project {
  return {
    id: id(),
    name: "Project trial",
    goal: "Check the isolated trial",
    unit,
    owner: "alex",
    agents: [],
    priority: "normal",
    state: "active",
    next: "Run checks",
    nextOwner: "Atlas",
    needsDecision: false,
    blocker: "",
    dependsOn: [],
    created: now - 14 * day,
    updated: now - 14 * day,
    version: 1,
    source: "local",
    notes: [],
  }
}

function epic(p: Project, n: number): Epic {
  return {
    id: id(),
    projectId: p.id,
    unit: p.unit,
    source: "taskboard",
    externalId: n,
    externalProject: 5,
    state: "Open",
    title: "Review imports",
  }
}

test("project memory pins the exact released revision and checks discovery, reading and citation on every read", () => {
  const { s, author, reviewer, other, unit, release } = fixture()
  const p = project(unit)
  const entry = {
    kind: "decision" as const,
    body: "Use the restricted dependency.",
    release: release.id,
  }
  appendProjectNote(s, author, p, entry)
  const [note] = visibleNotes(s, reviewer, p)
  assert.equal(note.actor, "alex")
  assert.equal(note.digest, release.digest)
  assert.equal(note.release, release.id)
  assert.ok(!JSON.stringify(note).includes(release.title))
  assert.ok(!JSON.stringify(note).includes(release.body))
  for (const right of [
    "knowledge.discover",
    "knowledge.read",
    "knowledge.cite",
    release.id,
  ]) {
    s.members[1].denies = [right]
    assert.deepEqual(visibleNotes(s, reviewer, p), [])
    assert.throws(() => appendProjectNote(s, reviewer, p, entry))
  }
  s.members[1].denies = []
  s.members[1].seats[0].groups = []
  assert.deepEqual(visibleNotes(s, reviewer, p), [])
  s.members[1].seats[0].groups = ["oncall"]
  assert.deepEqual(visibleNotes(s, reviewer, p), [note])
  assert.throws(() => appendProjectNote(s, other, p, entry))
  assert.throws(() =>
    appendProjectNote(s, author, p, { ...entry, release: s.drafts[0].id }),
  )
  assert.equal(p.notes.length, 1)
  withdraw(s, author, {
    id: release.id,
    digest: release.digest,
    reason: "Replace source",
  })
  assert.deepEqual(visibleNotes(s, author, p), [])
  assert.deepEqual(visibleNotes(s, reviewer, p), [])
})

test("revoking access to a dependency hides the linked update", () => {
  const { s, author, reviewer, unit, release } = fixture()
  const p = project(unit)
  const draft = save(s, author, {
    title: "Replay order",
    kind: "concept",
    body: "Replay pending dependencies first.",
    refs: [release.id],
  })
  const candidate = submit(s, author, {
    draft: draft.id,
    etag: draft.etag,
    reviewer: reviewer.member,
    scope: release.scope,
    evidence: "Replay tested against open dependencies",
  })
  review(s, reviewer, {
    ...candidate,
    approve: true,
    reason: "Checked every replay",
  })
  const note = {
    kind: "lesson" as const,
    body: "Check replay order.",
    release: candidate.id,
  }
  appendProjectNote(s, author, p, note)
  assert.equal(visibleNotes(s, reviewer, p).length, 1)
  s.members[1].denies.push(release.id)
  assert.deepEqual(visibleNotes(s, reviewer, p), [])
  assert.throws(() => appendProjectNote(s, reviewer, p, note))
  assert.equal(visibleNotes(s, author, p).length, 1)
})

test("memory drops missing, modified and replaced revisions even after a workspace reload", () => {
  const { s, author, reviewer, unit, release } = fixture()
  const p = project(unit)
  appendProjectNote(s, author, p, {
    kind: "lesson",
    body: "Check order.",
    release: release.id,
  })
  appendProjectNote(s, author, p, {
    kind: "progress",
    body: "Public checkpoint.",
  })
  s.portfolio = { projects: [p], epics: [], seen: {} }
  const copy = JSON.parse(JSON.stringify(s)) as typeof s
  const loaded = copy.portfolio!.projects[0]
  const read = () => visibleNotes(copy, reviewer, loaded).map((n) => n.body)
  assert.deepEqual(read(), ["Check order.", "Public checkpoint."])
  const r = get(copy.releases, release.id)
  r.body = "Changed"
  assert.deepEqual(read(), ["Public checkpoint."])
  r.digest = fingerprint(r)
  assert.deepEqual(read(), ["Public checkpoint."])
  copy.releases = []
  assert.deepEqual(read(), ["Public checkpoint."])
  copy.members[1].disabled = true
  assert.throws(() => read())
})

test("revocation filters the brief and earlier history before pagination", () => {
  const { s, author, reviewer, unit, release } = fixture()
  const p = project(unit)
  s.portfolio = { projects: [p], epics: [], seen: {} }
  const add = (kind: string, body: string, ref?: string) =>
    operateProject(s, author, "projectNote", {
      id: p.id,
      version: p.version,
      kind,
      body,
      release: ref,
    })
  add("decision", "Visible decision")
  add("decision", "Restricted decision", release.id)
  for (let i = 0; i < 40; i++) add("progress", "Update " + i)
  add("handoff", "Restricted handoff", release.id)
  const original = projectView(s, reviewer, p.id)
  assert.equal(original.latestDecision?.body, "Restricted decision")
  assert.equal(original.latestHandoff?.body, "Restricted handoff")

  s.members[1].denies.push(release.id)
  const view = projectView(s, reviewer, p.id)
  assert.deepEqual(get(projectPortfolio(s, reviewer).projects, p.id), view)
  assert.equal(view.notes.length, 40)
  assert.equal(view.notes[0].body, "Update 0")
  assert.equal(view.latestDecision?.body, "Visible decision")
  assert.equal(view.latestHandoff, undefined)
  const history = operateProject(s, reviewer, "projectHistory", {
    id: p.id,
    before: view.notes[0].id,
  })
  assert.ok("notes" in history)
  assert.deepEqual(history.notes, [view.latestDecision])
  const output = JSON.stringify([view, history])
  for (const hidden of [
    "Restricted",
    release.id,
    release.digest,
    original.latestDecision!.id,
    original.latestHandoff!.id,
  ])
    assert.ok(!output.includes(hidden))
})

test("a hidden update cannot move a reader's activity date or unread marker", () => {
  const { s, author, reviewer, unit, release } = fixture()
  const p = project(unit)
  p.created = p.updated = Date.now() - 10 * day
  s.portfolio = { projects: [p], epics: [], seen: {} }
  s.members[1].denies.push(release.id)
  const view = () => projectView(s, reviewer, p.id)
  const before = view()
  operateProject(s, reviewer, "projectSeen", {
    items: [{ id: p.id, version: before.version }],
  })
  assert.equal(view().changed, false)
  operateProject(s, author, "projectNote", {
    id: p.id,
    version: p.version,
    kind: "blocker",
    body: "Restricted review pending.",
    release: release.id,
  })
  const hidden = view()
  assert.equal(hidden.updated, before.updated)
  assert.equal(hidden.changed, false)
  assert.equal(hidden.blocked, false)
  assert.deepEqual(hidden.notes, before.notes)
  const writer = projectView(s, author, p.id)
  assert.ok(writer.updated > before.updated)
  assert.equal(writer.latestBlocker?.revision, p.version)
  operateProject(s, author, "projectNote", {
    id: p.id,
    version: p.version,
    kind: "progress",
    body: "Team checkpoint.",
  })
  const visible = view()
  assert.equal(visible.changed, true)
  assert.ok(visible.updated > before.updated)
  assert.deepEqual(
    visible.notes.map((n) => n.body),
    ["Team checkpoint."],
  )
})

test("a blocker checkpoint lasts until that reader sees a newer substantive update", () => {
  const { s, author, reviewer, unit, release } = fixture()
  const p = project(unit)
  s.portfolio = { projects: [p], epics: [], seen: {} }
  s.members[1].denies.push(release.id)
  const blocked = () =>
    [author, reviewer].map((a) => projectView(s, a, p.id).blocked)
  appendProjectNote(s, author, p, {
    kind: "blocker",
    body: "Waiting on restricted review",
    release: release.id,
  })
  // Routine events can fill an entire page without resolving the blocker.
  for (let i = 0; i < 40; i++)
    appendProjectNote(s, null, p, { kind: "event", body: "Synced." })
  assert.deepEqual(blocked(), [true, false])
  assert.equal(
    projectView(s, author, p.id).latestBlocker?.body,
    "Waiting on restricted review",
  )
  assert.equal(projectView(s, reviewer, p.id).latestBlocker, undefined)
  appendProjectNote(s, author, p, {
    kind: "blocker",
    body: "Waiting for sign-off",
  })
  assert.deepEqual(blocked(), [true, true])
  appendProjectNote(s, author, p, {
    kind: "progress",
    body: "Restricted approval",
    release: release.id,
  })
  assert.deepEqual(blocked(), [false, true])
  assert.equal(
    projectView(s, reviewer, p.id).latestBlocker?.body,
    "Waiting for sign-off",
  )
  appendProjectNote(s, author, p, {
    kind: "handoff",
    body: "Ready for deployment",
  })
  assert.deepEqual(blocked(), [false, false])
  p.blocker = "Waiting on another team"
  appendProjectNote(s, author, p, { kind: "progress", body: "Working." })
  assert.deepEqual(blocked(), [true, true])
})

test("notes take their identity from the caller, reject private material and preserve event order on late arrivals", () => {
  const { s, author, unit, release } = fixture()
  const p = project(unit)
  for (const body of [
    "  ",
    "x".repeat(2001),
    "authorization: abcdefghijklmnop",
  ]) {
    assert.throws(() =>
      appendProjectNote(s, author, p, { kind: "progress", body }),
    )
  }
  assert.throws(() =>
    appendProjectNote(s, null, p, { kind: "decision", body: "Bad actor" }),
  )
  assert.throws(() =>
    appendProjectNote(s, null, p, {
      kind: "event",
      body: "System citation",
      release: release.id,
    }),
  )
  assert.equal(p.notes.length, 0)
  appendProjectNote(
    s,
    author,
    p,
    { kind: "progress", body: "  Published.  " },
    now,
  )
  appendProjectNote(s, null, p, { kind: "event", body: "Linked." }, now - day)
  appendProjectNote(s, author, p, { kind: "handoff", body: "Check." }, now)
  assert.deepEqual(
    visibleNotes(s, author, p).map((n) => [n.actor, n.body]),
    [
      ["Alloyium", "Linked."],
      ["alex", "Published."],
      ["alex", "Check."],
    ],
  )
  assert.deepEqual(
    p.notes.map((n) => n.body),
    ["Published.", "Linked.", "Check."],
  )
})

test("old member labels cannot propagate credentials through an otherwise safe update", () => {
  const { s, author, unit } = fixture()
  s.members[0].name = "password: " + "x".repeat(15)
  const p = project(unit)
  appendProjectNote(s, author, p, { kind: "progress", body: "Approved." })
  assert.equal(p.notes[0].actor, "Member")
})

test("explicit check-ins override inactivity, and stale handoffs do not disappear with restricted updates", () => {
  const { s, author, unit, release } = fixture()
  const p = project(unit)
  appendProjectNote(
    s,
    author,
    p,
    { kind: "handoff", body: "Check results." },
    now - 7 * day,
  )
  const state = () => projectHealth(p, [], now)
  assert.deepEqual(state(), {
    stale: true,
    flags: ["No update in seven days", "Stale handoff"],
  })
  appendProjectNote(
    s,
    author,
    p,
    { kind: "blocker", body: "Restricted result", release: release.id },
    now,
  )
  p.updated = now
  assert.deepEqual(state(), {
    stale: true,
    flags: ["No update in seven days", "Stale handoff"],
  })
  appendProjectNote(s, null, p, { kind: "event", body: "Synced." }, now)
  assert.deepEqual(state(), { stale: false, flags: ["Stale handoff"] })
  p.checkIn = now + 1
  assert.deepEqual(state(), { stale: false, flags: [] })
  p.checkIn = now
  appendProjectNote(s, author, p, { kind: "progress", body: "Checked." }, now)
  assert.deepEqual(state(), { stale: true, flags: ["Missed check-in"] })
  p.state = "paused"
  assert.deepEqual(state(), { stale: false, flags: [] })
  p.state = "active"
  delete p.checkIn
  assert.deepEqual(state(), { stale: false, flags: [] })
})

test("an initial historical import preserves staleness and flags conflicting lifecycle states without taking action", () => {
  const { s, unit } = fixture()
  const p = project(unit)
  p.source = "taskboard"
  p.created = now
  p.sourceUpdated = now - 10 * day
  appendProjectNote(
    s,
    null,
    p,
    { kind: "event", body: "Imported" },
    p.sourceUpdated,
  )
  const e = epic(p, 1)
  assert.equal(projectHealth(p, [e], now).stale, true)
  e.updated = now
  assert.equal(projectHealth(p, [e], now).stale, false)
  p.state = "completed"
  assert.deepEqual(projectHealth(p, [e], now).flags, [
    "Closed project has unfinished epics",
  ])
  p.state = "active"
  p.next = ""
  e.state = "Done"
  assert.deepEqual(projectHealth(p, [e], now).flags, [
    "No next action",
    "All epics closed, review project",
  ])
  assert.equal(p.state, "active")
})

test("nightly review is day-idempotent, scope-safe, order-independent and does not manufacture activity", () => {
  const { s, unit } = fixture()
  nightlyReview(s, now)
  const p = project(unit)
  const first = epic(p, 1),
    second = epic(p, 2),
    foreign = epic(p, 3)
  foreign.unit = id()
  s.portfolio = { projects: [p], epics: [first, second, foreign], seen: {} }
  const original = structuredClone(p)
  const previousAudit = s.events.length
  const changed = "Epic changes since the previous nightly review"
  nightlyReview(s, now)
  const baseline = structuredClone(p.review)
  assert.ok(baseline)
  assert.ok(!baseline.flags.includes(changed))
  s.portfolio.epics.reverse()
  foreign.state = "Done"
  nightlyReview(s, now + day)
  assert.equal(p.review?.epicDigest, baseline.epicDigest)
  assert.ok(!p.review?.flags.includes(changed))
  const before = structuredClone(p.review)
  first.state = "Done"
  nightlyReview(s, now + day + 600)
  assert.deepEqual(p.review, before)
  nightlyReview(s, now + day * 2)
  assert.ok(
    projectHealth(p, [first, second], now + day * 2).flags.includes(changed),
  )
  assert.ok(!projectHealth(p, [second], now + day * 2).flags.includes(changed))
  nightlyReview(s, now - day)
  assert.equal(p.review?.day, (now + day * 2) / day)
  nightlyReview(s, now + day * 3)
  assert.ok(
    !projectHealth(p, [first, second], now + day * 3).flags.includes(changed),
  )
  assert.equal(s.events.length, previousAudit)
  assert.deepEqual(s.portfolio.seen, {})
  const { review: _, ...data } = p
  assert.deepEqual(data, original)
})

test("an undated imported project or epic preserves other source dates on first sync", () => {
  const { s, unit } = fixture()
  const source = "planning",
    old = now - 30 * day
  reconcileProjects(
    s,
    {
      source,
      unit,
      projects: [
        { id: 1, name: "History", updated: old },
        { id: 2, name: "Reference" },
        { id: 3, name: "New" },
      ],
      epics: [
        { id: 10, title: "Undated", projectId: 1, state: "Open" },
        {
          id: 20,
          title: "Historical",
          projectId: 2,
          state: "Blocked",
          updated: old,
        },
        {
          id: 30,
          title: "No source activity date",
          projectId: 3,
          state: "Open",
        },
      ],
    },
    now,
  )
  const portfolio = s.portfolio!
  const state = (n: number) => {
    const p = portfolio.projects.find(
      (p) => p.externalId === n && p.source === source,
    )!
    return projectHealth(
      p,
      portfolio.epics.filter((e) => e.projectId === p.id),
      now,
    )
  }
  assert.ok(state(1).stale)
  assert.ok(state(2).stale)
  assert.ok(!state(3).stale)
})
