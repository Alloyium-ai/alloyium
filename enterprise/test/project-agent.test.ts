import test from "node:test"
import assert from "node:assert/strict"
import { answer, ground } from "../src/assistant.ts"
import { id } from "../src/model.ts"
import { newProject } from "../src/project-catalog.ts"
import { isProjectQuestion, projectAgent } from "../src/project-agent.ts"
import type { ProjectView } from "../src/project-types.ts"
import { example } from "../src/seed.ts"

const now = Date.UTC(2026, 10, 30)
const day = 86_400_000
function project(name: string, fields: Partial<ProjectView> = {}): ProjectView {
  return {
    ...newProject("engineering", name, now),
    epics: [],
    changed: false,
    canEdit: false,
    canCheckpoint: false,
    stale: false,
    blocked: false,
    flags: [],
    ...fields,
  }
}

test("the primary agent distinguishes attention, new activity, decisions and dormant projects", () => {
  const projects = [
    project("A"),
    project("IT"),
    project("Lab", { needsDecision: true, updated: now - 10 * day }),
    project("Demo", {
      stale: true,
      created: now - 23 * day,
      updated: now - 12 * day,
    }),
    project("Test", { changed: true, updated: now - day }),
    project("Old rollout", { state: "archived", updated: now - 30 * day }),
  ]
  const ask = (q: string) =>
    projectAgent(
      { projects, units: [], unlinked: [] },
      q,
      { portfolio: true },
      now,
    ).sources.map((x) => x.title)
  assert.deepEqual(ask("Which projects have gone quiet?"), ["Demo"])
  assert.deepEqual(ask("What needs my attention?"), ["Lab", "Demo"])
  assert.deepEqual(ask("Which projects are waiting for me today?"), ["Lab"])
  assert.deepEqual(ask("What changed since my last visit?"), ["Test"])
  assert.deepEqual(ask("What changed since yesterday?").sort(), [
    "A",
    "IT",
    "Test",
  ])
  assert.deepEqual(ask("How is project IT doing?"), ["IT"])
  assert.deepEqual(
    ask("What happened to the project we started three weeks ago?"),
    ["Demo"],
  )
  assert.deepEqual(ask("Which projects need a decision?"), ["Lab"])
  assert.deepEqual(ask("Which projects are archived?"), ["Old rollout"])
  assert.equal(ask("Active projects").length, 5)
  assert.equal(isProjectQuestion("How many tasks?", {}), false)
  assert.equal(
    isProjectQuestion("Shared knowledge — project planning", {}),
    false,
  )
  assert.equal(isProjectQuestion("Which projects are blocked?", {}), true)
})

test("Atlas shares the attention filter and excludes completed prerequisites", () => {
  const target = project("Storage migration", { state: "completed" })
  const follow = project("Index rebuild", {
    dependsOn: [target.id],
    flags: ["No next owner"],
  })
  const p = {
    projects: [target, follow, project("Queue", { flags: ["No next action"] })],
    units: [],
    unlinked: [],
  }
  const reply = projectAgent(
    p,
    "What needs my attention?",
    { portfolio: true },
    now,
  )
  assert.equal(reply.sources.length, 2)
  assert.match(reply.answer, /No next owner/)
  assert.equal(
    projectAgent(p, "What is blocked by Storage migration?", {}, now).sources
      .length,
    0,
  )
})

test("dependency answers resolve only visible edges, bound responses and retain epic identity", () => {
  const lab = project("Lab bring-up")
  const launch = project("Release", {
    blocked: true,
    dependsOn: [lab.id, "hidden-id"],
    blocker: "No receipt",
    epics: Array.from({ length: 10 }, (_, i) => ({
      id: id(),
      unit: lab.unit,
      source: "fleet",
      externalId: i + 1,
      externalProject: 7,
      title: "Taskboard epic " + (i + 1),
      state: "Open",
    })),
  })
  const projects = [
    lab,
    launch,
    ...Array.from({ length: 40 }, (_, i) => project("Trial " + i)),
  ]
  const input = { projects, units: [], unlinked: [] }
  const out = projectAgent(
    input,
    "Which projects are blocked by Lab bring-up?",
    {},
    now,
  )
  assert.deepEqual(
    out.sources.map((x) => x.id),
    [launch.id],
  )
  assert.match(out.answer, /Depends on · Lab bring-up/)
  assert.ok(!JSON.stringify(out).includes("hidden-id"))
  const cross = projectAgent(
    input,
    "Which projects are blocked by another project?",
    {},
    now,
  )
  assert.deepEqual(
    cross.sources.map((x) => x.id),
    [launch.id],
  )
  const result = projectAgent(input, "Epic 10", {}, now)
  assert.match(result.answer, /#10 Taskboard epic 10/)
  const large = projectAgent(input, "All projects", {}, now)
  assert.match(large.answer, /Showing 6 of 42/)
  assert.equal(large.sources.length, 6)
  assert.throws(() => projectAgent(input, "Handoff", { fresh: true }))
  assert.throws(() => projectAgent(input, "Handoff", { project: "hidden-id" }))
})

function workspace() {
  const space = example(
    "https://example.invalid",
    ["alex", "reviewer", "finance"].map((username) => ({ id: id(), username })),
  )
  const [alex, reviewer, finance] = space.members.map((m) => ({ member: m.id }))
  const p = newProject(space.members[0].seats[0].unit, "Beta launch", now)
  p.goal = "Verify the trial package"
  p.owner = "Scout"
  p.nextOwner = "Echo"
  p.next = "Collect live test evidence"
  p.version = 58
  p.notes.push(
    {
      id: id(),
      actor: "alex",
      time: now - 3 * day,
      kind: "decision",
      body: "Only the test workspace",
    },
    {
      id: id(),
      actor: "alex",
      agent: "Scout",
      time: now - 2 * day,
      kind: "handoff",
      body: "Run the integration checks",
    },
    ...Array.from({ length: 44 }, (_, i) => ({
      id: id(),
      actor: "Scout",
      time: now - day + i,
      kind: "progress" as const,
      body: "Result " + i,
    })),
    {
      id: id(),
      actor: "alex",
      time: now,
      kind: "decision",
      body: "Inaccessible release detail",
      release: id(),
      digest: id(),
    },
  )
  const other = newProject(space.members[2].seats[0].unit, "Payroll trial", now)
  space.portfolio = { projects: [p, other], epics: [], seen: {} }
  return { space, alex, reviewer, finance, p }
}

test("fresh sessions restore scoped decisions beyond the latest page and pin a source revision", async () => {
  const { space, reviewer, finance, p } = workspace()
  const query = "Start a fresh session"
  const options = { project: p.id, fresh: true }
  const evidence = ground(space, reviewer, query, options)
  const reply = await answer(query, evidence, undefined)
  assert.equal(reply.mode, "local")
  assert.equal(reply.suggest, undefined)
  assert.deepEqual(reply.sources, [
    {
      id: p.id,
      title: p.name,
      action: "project",
      detail: "Revision 58",
      revision: 58,
    },
  ])
  for (const value of [
    p.goal,
    p.owner,
    p.next,
    p.nextOwner,
    "Only the test workspace",
    "Run the integration checks",
    "Result 43",
  ])
    assert.ok(reply.answer.includes(value), value)
  assert.doesNotMatch(
    JSON.stringify(evidence),
    /Inaccessible release detail|Payroll trial|Result 12/,
  )
  assert.throws(() => ground(space, finance, query, options))
  p.version++
  assert.notEqual(
    ground(space, reviewer, query, options).version,
    evidence.version,
  )
  space.members[1].disabled = true
  assert.throws(() => ground(space, reviewer, query, options))
})

test("the trusted model needs specific project opt-in, never sees hidden evidence or acts on a project", async () => {
  const { space, alex, p } = workspace()
  const q = "Show me the current project handoff"
  const options = { project: p.id }
  const g = ground(space, alex, q, options)
  const original = globalThis.fetch
  const cfg = {
    url: "https://model.example.invalid/chat/completions",
    name: "test",
  }
  let request = ""
  try {
    globalThis.fetch = async (_url, init) => {
      request = String(init?.body)
      return Response.json({
        choices: [
          { message: { content: "The trial is awaiting evidence [1]." } },
        ],
      })
    }
    assert.equal((await answer(q, g, cfg)).mode, "local")
    const model = { ...cfg, projects: true }
    const fresh = ground(space, alex, q, { ...options, fresh: true })
    assert.equal((await answer(q, fresh, model)).mode, "local")
    assert.equal(request, "")
    const result = await answer(q, g, model)
    assert.equal(result.mode, "model")
    assert.match(request, /Only the test workspace/)
    assert.doesNotMatch(
      request,
      /Payroll trial|Inaccessible release detail|Result 12|tools|Diagnose delayed work/,
    )
    assert.equal(result.suggest, undefined)
    globalThis.fetch = async () =>
      Response.json({
        choices: [{ message: { content: "Unknown source [22]" } }],
      })
    const fallback = await answer(q, g, model)
    assert.equal(fallback.mode, "local")
    assert.doesNotMatch(fallback.answer, /Unknown source/)
    assert.equal(p.version, 58)
    assert.equal(space.tasks.length, 0)
  } finally {
    globalThis.fetch = original
  }
})
