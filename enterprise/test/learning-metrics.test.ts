import test from "node:test"
import assert from "node:assert/strict"
import { example } from "../src/seed.ts"
import { id, type Release, type Trial, type Receipt } from "../src/model.ts"
import { learningMetrics } from "../src/learning-metrics.ts"
import { learningSummary, overview } from "../web/overview.js"

function setup() {
  const s = example(
    "https://issuer.test",
    ["alex", "reviewer", "finance"].map((username) => ({ username, id: id() })),
  )
  const [author, reviewer, finance] = s.members
  const viewer = { member: author.id }
  const dept = author.seats[0].unit
  const other = finance.seats[0].unit
  const branch = s.units.find((u) => u.parent === dept)!.id
  const root = s.units[0].id
  const report = (unit = dept, start = 100, end = 200) =>
    learningMetrics(s, viewer, unit, start, end)
  function skill(fields: Partial<Release> = {}, responsible = dept) {
    const r: Release = {
      id: id(),
      logical: id(),
      digest: id(),
      owner: author.id,
      reviewer: reviewer.id,
      submitted: 100,
      published: 110,
      status: "active",
      kind: "skill",
      title: "Study",
      body: "A procedure",
      evidence: "Evidence",
      refs: [],
      dependencies: [],
      learning: { source: "task", checkpoints: ["One", "Two"] },
      scope: {
        unit: responsible,
        responsible,
        descendants: true,
        groups: [],
        jobs: [],
        visibility: "restricted",
      },
      ...fields,
    }
    s.releases.push(r)
    return r
  }
  function check(r: Release, fields: Partial<Trial> = {}) {
    s.trials.push({
      id: id(),
      by: reviewer.id,
      candidate: r.id,
      digest: r.digest,
      at: 105,
      cases: [{ name: "Round trip", base: true, pass: false }],
      passed: false,
      evidence: "Failed",
      automation: {
        suite: "suite",
        runner: "runner",
        checksum: "checksum",
        required: [],
        inherited: [],
      },
      ...fields,
    })
  }
  function use(r: Release, fields: Partial<Receipt> = {}) {
    const receipt: Receipt = {
      id: id(),
      by: reviewer.id,
      task: id(),
      release: r.id,
      when: 120,
      ok: true,
      basis: "Private task details",
      unit: dept,
      ...fields,
    }
    s.receipts.push(receipt)
    return receipt
  }
  return {
    s,
    author,
    reviewer,
    viewer,
    dept,
    branch,
    other,
    root,
    report,
    skill,
    check,
    use,
  }
}

test("only submitted discoveries count and unchanged restorations add no improvements", () => {
  const { s, report, skill } = setup()
  s.drafts[0].learning = { source: "task", checkpoints: ["Private step"] }
  assert.equal(report().discoveredSkills, 0)
  assert.equal(report().coverage, null)
  const first = skill()
  const lineage = { logical: first.logical, parent: first.id }
  skill({ ...lineage, body: "Better steps", submitted: 120, published: 150 })
  skill({ ...lineage, submitted: 160, published: 170 })
  skill({
    learning: { source: "report", checkpoints: ["Check"] },
    status: "review",
    published: undefined,
  })
  skill({ kind: "concept", learning: undefined })
  skill({ parent: first.id, owner: "fork-author" })
  skill({ submitted: 200, published: 220 })
  assert.equal(report().discoveredSkills, 2)
  assert.equal(report().improvements, 1)
  assert.equal(report().submissions, 5)
  assert.equal(report().coverage, 0)
  assert.equal(report(undefined, 120, 150).improvements, 0)
  assert.equal(report(undefined, 120, 150).discoveredSkills, 0)
})

test("automated coverage counts only eligible submissions without losing ordinary skill reuse", () => {
  const { report, skill, check, use } = setup()
  const ordinary = skill({ learning: undefined })
  use(ordinary)
  check(ordinary, { automation: undefined })
  assert.equal(report().coverage, null)
  assert.equal(report().skillReuse?.successes, 1)

  check(skill())
  skill({ kind: "script", learning: undefined })
  const mixed = report()
  assert.equal(mixed.submissions, 2)
  assert.equal(mixed.checked, 1)
  assert.equal(mixed.coverage, 0.5)
})

test("distinct independent machine checks count with a matching revision and time window", () => {
  const { report, skill, check, author } = setup()
  const first = skill()
  const r = skill({
    parent: first.id,
    logical: first.logical,
    status: "review",
    published: undefined,
  })
  const script = skill({ kind: "script", learning: undefined })
  check(first, { by: author.id })
  check(first, { by: "unassigned" })
  check(first, { digest: "wrong" })
  check(first, { automation: undefined })
  check(first, { at: 200 })
  check(script)
  check(r, { cases: [{ name: "New check", pass: false }] })
  assert.equal(report().checked, 2)
  assert.equal(report().coverage, 2 / 3)
  assert.equal(report().regressionsBlocked, 0)
  check(r)
  check(r, { at: 150 })
  assert.equal(report().regressionsBlocked, 1)
  assert.equal(report(undefined, 150, 201).regressionsBlocked, 0)
  assert.equal(report(undefined, 150, 201).coverage, null)
})

test("successful skill use is divided by all distinct independent attempts, with signed net savings", () => {
  const { author, report, skill, use } = setup()
  const r = skill({ ended: 180 })
  assert.equal(report().skillReuse?.successRate, null)
  use(r, { when: 109 })
  use(r, { when: 181 })
  use(r, { by: author.id })
  use(skill({ kind: "script", learning: undefined }))
  use(r, { ok: false, beforeMinutes: 50, afterMinutes: 10 })
  assert.equal(report().skillReuse?.successRate, 0)
  assert.equal(report().skillReuse?.savedMinutes, null)
  const x = use(r, { beforeMinutes: 10, afterMinutes: 7 })
  use(r, { ...x })
  use(r, { beforeMinutes: 4, afterMinutes: 10 })
  use(r)
  assert.deepEqual(report().skillReuse, {
    attempts: 4,
    successes: 3,
    successRate: 0.75,
    timed: 2,
    savedMinutes: -3,
  })
  assert.doesNotMatch(JSON.stringify(report()), /Private task details/)
})

test("growth, reuse and nested unit permissions are rechecked across both sides of a receipt", () => {
  const { s, author, reviewer, dept, other, root, branch, report, skill, use } =
    setup()
  const r = skill({}, branch)
  use(r, { unit: other, beforeMinutes: 40, afterMinutes: 10 })
  assert.equal(report(root).skillReuse?.savedMinutes, 30)
  assert.equal(report(dept).skillReuse?.successes, 1)
  assert.equal(report(other).skillReuse?.attempts, 0)
  author.denies.push(other)
  assert.equal(report(dept).skillReuse?.savedMinutes, null)
  author.denies.pop()
  const grant = s.grants.find(
    (g) => g.member === author.id && g.role === "reuse_viewer",
  )!
  grant.exact = true
  assert.equal(report(root).skillReuse?.attempts, 0)
  assert.ok(!("skillReuse" in report(dept)))
  author.denies.push(branch)
  assert.equal(report(root).discoveredSkills, 0)
  assert.throws(() => report(branch))
  assert.throws(() =>
    learningMetrics(s, { member: reviewer.id }, dept, 100, 200),
  )
})

test("live reports render the selected scope, preserve zero rates and hide unavailable metrics", () => {
  const { author, report, skill, use } = setup()
  use(skill(), { ok: false })
  const chart = () => ({
    id: "test",
    name: "A < B",
    series: [
      { month: "2026-12", learning: report(), stock: 1, byKind: { skill: 1 } },
    ],
  })
  const summary = learningSummary(chart())
  assert.match(summary, /A &lt; B/)
  assert.match(summary, /0%<small>0 of 1 independent attempt/)
  assert.match(summary, /—<small>No timed receipts/)
  author.denies.push("analytics.reuse")
  assert.doesNotMatch(
    learningSummary(chart()),
    /Time saved|Skill reuse success/,
  )
  assert.equal(learningSummary({ series: [{ month: "2026-12" }] }), "")
  assert.match(
    overview({
      charts: [chart()],
      units: [{ id: "test", kind: "department" }],
    }),
    /0 improved skills/,
  )
})
