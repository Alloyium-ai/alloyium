import assert from "node:assert/strict"
import test from "node:test"
import { dispatch, type Action } from "../src/actions.ts"
import { ground } from "../src/assistant.ts"
import { id, type Space } from "../src/model.ts"
import { bindRepository } from "../src/project-catalog.ts"
import {
  addProjectMilestone,
  operateProject,
  projectPortfolio,
  projectView,
  reconcileProjects,
  type ProjectFeed,
  type ProjectPortfolio,
} from "../src/projects.ts"
import { issuer } from "../src/sdlc.ts"
import { example } from "../src/seed.ts"

function setup() {
  const users = ["alex", "reviewer", "finance"].map((username) => ({
    username,
    id: id(),
  }))
  const s = example(issuer, users)
  const [a, b, c] = s.members.map((m) => ({ member: m.id }))
  const unit = s.members[0].seats[0].unit
  const act = (op: Action, data: object) => dispatch(s, a, op, data)
  const create = (name: string, fields: object = {}) =>
    (act("projectCreate", { name, unit, ...fields }) as { id: string }).id
  const query = (portfolioVersion?: string) =>
    act("query", { portfolioVersion }) as {
      portfolio?: ProjectPortfolio
      portfolioVersion: string
    }
  return { s, users, a, b, c, unit, act, create, query }
}

test("native discovery groups epics and drops lost board access on every surface", () => {
  const { s, a, b, c, unit, query } = setup()
  s.boards.push({ unit, project: 1, epic: 8, tasks: [] })
  const result = query()
  const [p] = result.portfolio!.projects
  assert.deepEqual(
    p.epics.map((e) => e.externalId),
    [1, 8],
  )
  assert.equal(p.blocked, true)
  assert.equal(query(result.portfolioVersion).portfolio, undefined)
  assert.equal(projectView(s, b, p.id).canEdit, false)
  assert.throws(() => projectView(s, c, p.id))
  s.boards[0].tasks[1].status = "Done"
  const changed = projectView(s, a, p.id)
  assert.equal(changed.blocked, false)
  assert.equal(changed.version, p.version + 1)
  s.boards.pop()
  assert.equal(projectView(s, a, p.id).epics.length, 1)
  assert.equal(projectPortfolio(s, a).projects[0].epics.length, 1)
  assert.equal(
    ground(s, a, "Show epic #8").context.portfolio?.sources.length,
    0,
  )
  const token = query().portfolioVersion
  s.grants.find(
    (g) => g.member === a.member && g.role === "compute_reader",
  )!.expires = 1
  assert.deepEqual(query(token).portfolio?.projects, [])
  assert.throws(() => projectView(s, a, p.id))
  assert.deepEqual(
    projectPortfolio(s, b).projects.map((p) => p.id),
    [p.id],
  )
})

test("integrated installation picks up just its enrolled repository and rechecks the current login scope", () => {
  const { s, a, b, users, unit, query } = setup()
  s.boards = []
  const cfg = { tenant: s.id, unit, subjects: [users[0].id, users[2].id] }
  bindRepository(s, cfg)
  const [p] = query().portfolio!.projects
  assert.equal(p.name, "alloyium/hello-alloyium")
  assert.equal(p.source, "forgejo")
  assert.deepEqual(p.epics, [])
  assert.deepEqual(projectPortfolio(s, b).projects, [])
  assert.throws(() => projectView(s, b, p.id))
  assert.equal(
    ground(s, a, "Resume", { project: p.id, fresh: true }).context.portfolio
      ?.sources[0].id,
    p.id,
  )
  const restored: Space = JSON.parse(JSON.stringify(s))
  assert.deepEqual(projectPortfolio(restored, a).projects, [])
  bindRepository(restored, cfg)
  assert.deepEqual(
    projectPortfolio(restored, a).projects.map((x) => x.id),
    [p.id],
  )
  bindRepository(restored, { ...cfg, tenant: id() })
  assert.throws(() => projectView(restored, a, p.id))
  assert.throws(() =>
    reconcileProjects(s, { source: "forgejo", unit, projects: [], epics: [] }),
  )
})

test("inventory uses stable source IDs, keeps dormant and empty projects and preserves human decisions", () => {
  const { s, a, unit, act } = setup()
  const old = Date.UTC(2016, 2, 21)
  const feed: ProjectFeed = {
    source: "import",
    unit,
    projects: [
      { id: 1, name: "Repeat", updated: old },
      { id: 2, name: "Repeat", updated: old },
    ],
    epics: [
      { id: 1, title: "Older work", projectId: 1, state: "Done", updated: old },
    ],
  }
  assert.equal(reconcileProjects(s, feed).created, 2)
  const p = projectPortfolio(s, a).projects.find(
    (x) => x.source === feed.source && x.externalId === 1,
  )!
  assert.equal(p.stale, true)
  assert.notEqual(p.id, p.epics[0].id)
  act("projectEdit", {
    id: p.id,
    version: p.version,
    name: "Curated",
    goal: "Maintain legacy imports",
    state: "paused",
    owner: "Robin",
    next: "Review in May",
  })
  const restored: Space = JSON.parse(JSON.stringify(s))
  assert.deepEqual(reconcileProjects(restored, feed), {
    created: 0,
    updated: 0,
    linked: 0,
    unlinked: 0,
  })
  const newer = structuredClone(feed)
  newer.projects[0] = {
    id: 1,
    name: "Renamed",
    updated: old + 10,
    description: "Source description",
  }
  newer.epics[0] = {
    ...feed.epics[0],
    state: "Open",
    projectId: 2,
    updated: old + 10,
  }
  assert.equal(reconcileProjects(restored, newer).updated, 2)
  assert.equal(reconcileProjects(restored, feed).updated, 0)
  reconcileProjects(restored, { ...feed, projects: [], epics: [] })
  const r = projectView(restored, a, p.id)
  assert.deepEqual(
    [r.name, r.goal, r.state, r.owner, r.next, r.epics.length],
    [
      "Curated",
      "Maintain legacy imports",
      "paused",
      "Robin",
      "Review in May",
      0,
    ],
  )
  assert.equal(
    reconcileProjects(restored, { ...feed, source: "alternate" }).created,
    2,
  )
  const all = projectPortfolio(restored, a).projects.filter(
    (x) => x.source !== "workspace",
  )
  assert.equal(new Set(all.map((x) => x.id)).size, 4)
  assert.equal(
    all.find((x) => x.source === feed.source && x.externalId === 2)?.epics[0]
      .state,
    "Open",
  )
})

test("unassigned epics can be claimed once or start a new project, surviving the next upstream change", () => {
  const { s, a, b, c, unit, act, create } = setup()
  const feed: ProjectFeed = {
    source: "backlog",
    unit,
    projects: [{ id: 10, name: "First" }],
    epics: [1, 2].map((id) => ({
      id,
      title: "Unassigned " + id,
      state: "Open",
      projectId: null,
    })),
  }
  reconcileProjects(s, feed)
  const [first, second] = projectPortfolio(s, a).unlinked
  assert.equal(projectPortfolio(s, c).unlinked.length, 0)
  const local = create("Intake")
  const body = { id: local, version: 1, epicId: first.id }
  assert.throws(() => dispatch(s, b, "projectLink", body))
  assert.throws(() =>
    dispatch(s, c, "projectCreate", {
      unit: s.members[2].seats[0].unit,
      epicId: first.id,
      name: "Other",
    }),
  )
  act("projectLink", body)
  assert.throws(() => create("Duplicate", { epicId: first.id }), {
    status: 409,
  })
  const fromEpic = create("New stream", { epicId: second.id })
  assert.equal(projectPortfolio(s, a).unlinked.length, 0)
  feed.epics[0].projectId = 10
  reconcileProjects(s, feed)
  assert.equal(projectView(s, a, local).epics[0].id, first.id)
  assert.equal(projectView(s, a, fromEpic).epics[0].id, second.id)
})

test("independent markers, atomic stale checks and dependency boundaries survive a reload", () => {
  const { s, a, b, c, create, act, query } = setup()
  const one = create("Core"),
    two = create("Release"),
    three = create("Test")
  assert.throws(() => create(" CORE "), { status: 409 })
  act("projectEdit", { id: one, version: 1, dependsOn: [two] })
  act("projectEdit", { id: two, version: 1, dependsOn: [three] })
  assert.throws(
    () => act("projectEdit", { id: three, version: 1, dependsOn: [one] }),
    { status: 422 },
  )
  assert.throws(
    () => act("projectEdit", { id: one, version: 1, state: "completed" }),
    { status: 409 },
  )
  assert.throws(() => dispatch(s, c, "projectHistory", { id: one }))
  assert.throws(() =>
    dispatch(s, b, "projectEdit", { id: one, version: 2, priority: "low" }),
  )
  const seen = { id: one, version: 2 }
  assert.throws(
    () => act("projectSeen", { items: [seen, { id: two, version: 1 }] }),
    { status: 409 },
  )
  assert.equal(projectView(s, a, one).changed, true)
  const last = query()
  act("projectSeen", { items: [seen] })
  assert.equal(
    query(last.portfolioVersion).portfolio?.projects.find((p) => p.id === one)
      ?.changed,
    false,
  )
  assert.equal(
    projectView(JSON.parse(JSON.stringify(s)), a, one).changed,
    false,
  )
  assert.equal(projectView(s, b, one).changed, true)
  assert.equal(projectView(s, b, one).blocked, true)
  s.members[0].denies.push(two)
  assert.deepEqual(projectView(s, a, one).dependsOn, [])
  assert.equal(projectView(s, a, one).blocked, false)
  assert.throws(() => act("projectEdit", { ...seen, dependsOn: [] }))
  s.members[0].denies = []
  act("projectEdit", { id: two, version: 2, state: "completed" })
  assert.equal(projectView(s, b, one).blocked, false)
  act("projectEdit", { ...seen, state: "archived" })
  assert.equal(projectView(s, a, one).changed, true)
  assert.equal(projectView(s, a, one).state, "archived")
})

test("Atlas rehydrates decision, handoff and latest progress across a page of automatic activity", () => {
  const { s, a, act, create } = setup()
  const ref = create("Long running")
  for (const kind of ["decision", "handoff", "progress"]) {
    act("projectNote", {
      id: ref,
      version: projectView(s, a, ref).version,
      kind,
      body: "Saved " + kind,
    })
  }
  for (let i = 0; i < 41; i++) addProjectMilestone(s, a, ref, "Task changed.")
  const p = projectView(s, a, ref)
  assert.equal(p.notes.length, 40)
  const older = operateProject(s, a, "projectHistory", {
    id: ref,
    before: p.notes[0].id,
  })
  assert.ok("notes" in older)
  assert.equal(older.notes?.length, 5)
  assert.throws(() => act("projectHistory", { id: ref, before: id() }), {
    status: 409,
  })
  const answer = ground(s, a, "Resume", { project: ref, fresh: true }).context
    .portfolio!.answer
  for (const word of ["decision", "handoff", "progress"])
    assert.match(answer, new RegExp("Saved " + word))
  s.members[0].denies.push("project.checkpoint")
  assert.equal(projectView(s, a, ref).canCheckpoint, false)
  assert.throws(() =>
    act("projectNote", {
      id: ref,
      version: p.version,
      kind: "lesson",
      body: "Unapproved",
    }),
  )
})

test("private labels, unknown fields and credential-shaped project updates are rejected", () => {
  const { s, a, act, create } = setup()
  const ref = create("Example")
  const secret = "authorization: placeholderOnly"
  assert.throws(() =>
    act("projectEdit", { id: ref, version: 1, agents: [secret] }),
  )
  assert.throws(() => act("projectEdit", { id: ref, version: 1, unit: id() }))
  assert.equal(projectView(s, a, ref).version, 1)
  s.members[0].name = secret
  assert.throws(() => create("Legacy owner"))
  assert.ok(!JSON.stringify(projectPortfolio(s, a)).includes(secret))
})
