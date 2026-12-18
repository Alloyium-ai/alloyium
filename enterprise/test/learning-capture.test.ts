import test from "node:test"
import assert from "node:assert/strict"
import { generateKeyPairSync } from "node:crypto"
import { dispatch } from "../src/actions.ts"
import { authenticate, envelope } from "../src/agent.ts"
import {
  catalogDigest,
  code,
  isolated,
  localBoard,
  project,
} from "../src/compute.ts"
import { review, save, submit } from "../src/knowledge.ts"
import { learnReport } from "../src/learning.ts"
import { digest, get, id, type Draft, type Trial } from "../src/model.ts"
import { fingerprint } from "../src/policy.ts"
import { recipeCaseNames } from "../src/recipe-checks.ts"
import { example } from "../src/seed.ts"
import { projection } from "../src/workspace.ts"
import { procedure as formProcedure } from "../web/learning.js"

const procedure = {
  title: "Check the import",
  steps: ["Check the source checksum", "Match row counts"],
}

function fixture() {
  const s = example(
    "https://identity.example",
    ["alex", "reviewer"].map((username) => ({ username, id: id() })),
  )
  const [owner, reviewer] = s.members.map((m) => ({ member: m.id }))
  const unit = s.members[0].seats[0].unit
  const propose = (d: Draft) =>
    submit(s, owner, {
      draft: d.id,
      etag: d.etag,
      reviewer: reviewer.member,
      scope: {
        unit,
        responsible: unit,
        descendants: true,
        groups: [],
        jobs: [],
        visibility: "restricted",
      },
      evidence: "Check the procedure independently",
    })
  const approve = (candidate: ReturnType<typeof propose>, trialId?: string) => {
    review(s, reviewer, {
      ...candidate,
      trialId,
      approve: true,
      reason: "Reproduced the procedure independently",
    })
    return get(s.releases, candidate.id)
  }
  return { s, owner, reviewer, unit, propose, approve }
}

function delegated(actions = ["task.complete", "learning.propose"]) {
  const setup = fixture()
  const { s, owner, unit, propose, approve } = setup
  const concept = approve(propose(s.drafts.find((d) => d.kind === "concept")!))
  const { publicKey, privateKey } = generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  })
  const agent = dispatch(s, owner, "register", {
    name: "Importer",
    publicKey,
  }) as { id: string }
  const task = dispatch(s, owner, "task", {
    agent: agent.id,
    title: "Private task title",
    unit,
    release: concept.id,
  }) as { id: string }
  const grant = dispatch(s, owner, "delegate", {
    task: task.id,
    units: [unit],
    resources: [concept.id],
    actions: ["knowledge.read", ...actions],
    minutes: 5,
    purpose: "Run an import",
  }) as { id: string }
  function finish(details: object) {
    const signed = envelope(
      s.id,
      grant.id,
      "finish",
      {
        id: task.id,
        result: "Private outcome",
        ...details,
      },
      privateKey,
    )
    const { actor, data } = authenticate(s, signed)
    return dispatch(s, actor, "finish", data.body)
  }
  return { ...setup, finish, agent, task: get(s.tasks, task.id), concept }
}

test("a signed completion proposes a private skill without copying the task or its result", () => {
  const { s, owner, reviewer, finish, task, agent, concept, propose } =
    delegated()
  const reply = finish({ procedure })
  assert.equal(task.state, "done")
  const draft = s.drafts.find((d) => d.learning)!
  assert.equal(draft.kind, "skill")
  assert.equal(draft.owner, owner.member)
  assert.equal(draft.body, procedure.steps.join("\n"))
  assert.deepEqual(draft.refs, [concept.id])
  assert.ok(draft.sourceSalt)
  assert.equal(Buffer.from(draft.sourceSalt, "base64url").length, 32)
  const sourceDigest = digest(["task", task.id, draft.sourceSalt])
  assert.equal(draft.learning?.sourceDigest, sourceDigest)
  assert.notEqual(sourceDigest, digest(["report", task.id, draft.sourceSalt]))
  const capture = s.events.find(
    (e) =>
      e.ref === draft.id &&
      e.agent === agent.id &&
      e.action === "learning.proposed.task",
  )
  assert.ok(capture)
  const link = s.events.find((e) => e.prev === capture.hash)
  assert.equal(link?.action, "learning.source.task")
  assert.equal(link?.agent, agent.id)
  assert.equal(link?.ref, sourceDigest)
  assert.ok(!JSON.stringify(s.events).includes(draft.sourceSalt))
  assert.ok(!JSON.stringify(reply).includes(draft.id))
  assert.doesNotMatch(
    JSON.stringify(draft),
    /Private task title|Private outcome/,
  )
  assert.doesNotMatch(
    JSON.stringify(projection(s, reviewer)),
    /Check the import|source checksum/,
  )
  assert.throws(() => finish({ procedure }))
  const candidate = get(s.releases, propose(draft).id)
  assert.equal(candidate.status, "review")
  assert.equal(candidate.learning?.source, "task")
  assert.equal(candidate.learning?.sourceDigest, sourceDigest)
  const changed = structuredClone(candidate)
  changed.learning!.sourceDigest = digest(["task", id(), draft.sourceSalt])
  assert.notEqual(fingerprint(changed), candidate.digest)
  assert.ok(!JSON.stringify(candidate).includes(task.id))
  assert.ok(!JSON.stringify(candidate).includes(draft.sourceSalt))
  assert.ok(!JSON.stringify(projection(s, reviewer)).includes(draft.sourceSalt))
  assert.doesNotMatch(
    JSON.stringify(candidate),
    /Private task title|Private outcome/,
  )
})

test("proposal permission is separate from completion and cannot override a private-draft deny", () => {
  assert.throws(() => delegated(["learning.propose"]), /Allow task completion/)
  for (const denyOwner of [false, true]) {
    const { s, task, finish } = denyOwner
      ? delegated()
      : delegated(["task.complete"])
    if (denyOwner) s.members[0].denies.push("private.manage_own")
    assert.throws(() => finish({ procedure }), /Skill proposal unavailable/)
    assert.equal(task.state, "running")
    finish({})
    assert.equal(task.state, "done")
    assert.ok(!s.drafts.some((d) => d.learning))
  }
})

test("the form and signed capture reject steps outside replay limits after normalization", () => {
  const { s, task, finish } = delegated()
  for (const step of ["e\u0301x", "\ufb03".repeat(81)]) {
    const steps = ["Check row counts", step]
    assert.throws(() =>
      formProcedure({ skillTitle: procedure.title, steps: steps.join("\n") }),
    )
    assert.throws(() => finish({ procedure: { ...procedure, steps } }))
  }
  assert.equal(task.state, "running")
  assert.ok(!s.drafts.some((d) => d.learning))
})

test("invalid or cancelled procedures never save a draft or silently complete the task", () => {
  const { s, finish, task } = delegated()
  for (const steps of [
    ["Single step"],
    ["Check row counts", " check   ROW counts "],
    ["Read rows", "Check\ncounts"],
    ["Compare rows", "password " + "x".repeat(12)],
    Array.from({ length: 13 }, (_, i) => "Step " + i),
  ])
    assert.throws(() => finish({ procedure: { ...procedure, steps } }))
  assert.throws(() => finish({ procedure: { ...procedure, origin: "forged" } }))
  assert.throws(() =>
    finish({ procedure: { ...procedure, sourceDigest: digest("forged") } }),
  )
  assert.throws(() => finish({ procedure, cancel: true }), /Cancelled tasks/)
  assert.equal(task.state, "running")
  finish({ cancel: true })
  assert.equal(task.state, "cancelled")
  assert.ok(!s.drafts.some((d) => d.learning))
})

test("repeated procedures preserve edits and deduplicate only within each owner", () => {
  const { s, owner, reviewer, unit } = fixture()
  function complete(actor: typeof owner, steps: string[]) {
    const task = dispatch(s, actor, "task", {
      title: "Another batch",
      unit,
    }) as { id: string }
    dispatch(s, actor, "finish", {
      id: task.id,
      result: "Verified",
      procedure: { ...procedure, steps },
    })
  }
  complete(owner, procedure.steps)
  const draft = s.drafts.find((d) => d.learning)!
  const { sourceSalt, origin } = draft
  const original = draft.learning?.sourceDigest
  const edit = draft.body + "\nCheck the audit trail"
  save(s, owner, {
    id: draft.id,
    expected_body_etag: draft.etag,
    title: draft.title,
    kind: "skill",
    body: edit,
    refs: [],
  })
  complete(
    owner,
    procedure.steps.map((step) => step.toUpperCase()),
  )
  assert.equal(s.drafts.filter((d) => d.learning).length, 1)
  assert.equal(draft.body, edit)
  assert.equal(draft.sourceSalt, sourceSalt)
  assert.equal(draft.origin, origin)
  assert.equal(draft.learning?.sourceDigest, original)
  assert.equal(s.events.filter((e) => e.ref === original).length, 1)
  complete(reviewer, procedure.steps)
  assert.equal(s.drafts.filter((d) => d.learning).length, 2)
  const separate = s.drafts.find((d) => d.owner === reviewer.member)!
  assert.notEqual(separate.sourceSalt, sourceSalt)
  assert.notEqual(separate.learning?.sourceDigest, original)
  assert.equal(
    s.drafts.find((d) => d.owner === reviewer.member)?.body,
    procedure.steps.join("\n"),
  )
})

test("a completed report yields a private procedure bound to the checked recipe, without board data", async () => {
  const { s, owner, reviewer, unit, approve, propose } = fixture()
  const script = propose(s.drafts.find((d) => d.kind === "script")!)
  const trial = (await dispatch(s, reviewer, "runChecks", script)) as Trial
  assert.equal(trial.passed, true)
  const release = approve(script, trial.id)
  const board = s.boards[0]
  board.epic = 921873641
  board.tasks[0].id = 938716579
  const inputs = { project_id: board.project, epic_id: board.epic }
  const request = code(s, owner, "a2a_code_run", {
    inputs,
    idempotency_key: id(),
    catalog_digest: catalogDigest,
    program: {
      mode: "verified",
      revision_ref: release.id,
      manifest_digest: release.digest,
    },
  }) as { run_id: string }
  const run = get(s.runs, request.run_id)
  const projected = await project(inputs, localBoard(board))
  run.result = await isolated(projected)
  run.digest = digest([run.id, run.revision, projected, run.result])
  for (const state of ["queued", "running", "failed", "cancelled"] as const)
    learnReport(s, { ...run, state }, unit)
  run.state = "completed"
  learnReport(s, { ...run, digest: undefined }, unit)
  s.members[0].denies.push("learning.propose")
  learnReport(s, run, unit)
  s.members[0].denies.pop()
  assert.ok(!s.drafts.some((d) => d.learning))
  learnReport(s, run, unit)
  learnReport(s, run, unit)
  const learned = s.drafts.filter((d) => d.learning)
  assert.equal(learned.length, 1)
  const draft = learned[0]
  assert.equal(draft.learning?.source, "report")
  assert.ok(draft.sourceSalt)
  const sourceDigest = digest(["report", run.id, draft.sourceSalt])
  assert.equal(draft.learning?.sourceDigest, sourceDigest)
  const capture = s.events.find(
    (e) => e.ref === draft.id && e.action === "learning.proposed.report",
  )
  assert.ok(capture)
  const links = s.events.filter((e) => e.action === "learning.source.report")
  assert.equal(links.length, 1)
  assert.equal(links[0].prev, capture.hash)
  assert.equal(links[0].ref, sourceDigest)
  assert.deepEqual(draft.refs, [release.id])
  assert.doesNotMatch(
    JSON.stringify(draft),
    /921873641|938716579|epic_id|project_id/,
  )
  assert.ok(!JSON.stringify(projection(s, reviewer)).includes(draft.title))
  const edit = (refs: string[]) =>
    save(s, owner, {
      id: draft.id,
      expected_body_etag: draft.etag,
      title: draft.title,
      kind: "skill",
      body: draft.body,
      refs,
    })
  assert.throws(() => propose(edit([])), /Keep the release/)
  const candidate = propose(edit([release.id]))
  const submitted = get(s.releases, candidate.id)
  assert.equal(submitted.learning?.sourceDigest, sourceDigest)
  assert.ok(!JSON.stringify(submitted).includes(run.id))
  assert.ok(!JSON.stringify(submitted).includes(draft.sourceSalt))
  const checks = (await dispatch(s, reviewer, "runChecks", candidate)) as Trial
  assert.ok(checks.passed)
  assert.deepEqual(
    checks.cases.slice(-recipeCaseNames.length).map((c) => c.name),
    recipeCaseNames,
  )
  assert.ok(checks.cases.length > recipeCaseNames.length)
  assert.equal(approve(candidate, checks.id).status, "active")
})

test("measured reuse requires both valid durations and a successful skill outcome", () => {
  const { s, reviewer, unit, propose, approve } = fixture()
  const use = (kind: "skill" | "concept") => {
    const release = approve(propose(s.drafts.find((d) => d.kind === kind)!))
    const task = dispatch(s, reviewer, "task", {
      unit,
      title: "Reuse",
      release: release.id,
    }) as { id: string }
    dispatch(s, reviewer, "finish", { id: task.id, result: "Complete" })
    return (values: object) =>
      dispatch(s, reviewer, "feedback", {
        id: release.id,
        task: task.id,
        ok: true,
        basis: "Measured on the same case",
        ...values,
      })
  }
  const feedback = use("skill")
  const measured = { beforeMinutes: 8, afterMinutes: 10 }
  for (const data of [
    { beforeMinutes: 8 },
    { afterMinutes: 10 },
    { ...measured, ok: false },
    { ...measured, beforeMinutes: 0 },
    { ...measured, afterMinutes: 10081 },
    { ...measured, afterMinutes: 0.5 },
  ])
    assert.throws(() => feedback(data))
  const other = use("concept")
  assert.throws(() => other(measured))
  assert.equal(s.receipts.length, 0)
  feedback(measured)
  assert.equal(s.receipts[0].beforeMinutes, 8)
  assert.equal(s.receipts[0].afterMinutes, 10)
})

test("delegated completion leaves feedback to the human task owner", () => {
  const { s, owner, task, concept, finish } = delegated()
  const agent = { ...owner, delegation: s.delegations[0] }
  const feedback = {
    id: concept.id,
    task: task.id,
    ok: true,
    basis: "Verified the completed import",
  }
  finish({})
  assert.throws(() => dispatch(s, agent, "feedback", feedback), { status: 404 })
  dispatch(s, owner, "feedback", feedback)
  assert.equal(s.receipts.length, 1)
})

test("feedback requires current access to the consuming unit even when the skill remains visible", () => {
  const { s, owner, reviewer, unit, propose, approve } = fixture()
  const release = approve(propose(s.drafts.find((d) => d.kind === "skill")!))
  const branch = s.units.find((u) => u.parent === unit)!.id
  const seat = { member: reviewer.member, unit: branch, groups: [], jobs: [] }
  dispatch(s, owner, "seat", seat)
  const task = dispatch(s, reviewer, "task", {
    unit: branch,
    title: "Branch import",
    release: release.id,
  }) as { id: string }
  dispatch(s, reviewer, "finish", { id: task.id, result: "Complete" })
  dispatch(s, owner, "seat", { ...seat, remove: true })
  const view = projection(s, reviewer)
  assert.ok(view.releases.some((r) => r.id === release.id))
  assert.ok(!view.tasks?.some((t) => t.id === task.id))
  const feedback = { id: release.id, task: task.id, basis: "Branch evidence" }
  const timed = { ...feedback, ok: true, beforeMinutes: 12, afterMinutes: 5 }
  const events = s.events.length
  assert.throws(() => dispatch(s, reviewer, "feedback", timed), {
    status: 404,
  })
  assert.throws(
    () => dispatch(s, reviewer, "feedback", { ...feedback, ok: false }),
    { status: 404 },
  )
  assert.equal(s.receipts.length, 0)
  assert.equal(s.events.length, events)
  assert.ok(!s.drafts.some((d) => d.origin === "feedback/" + release.id))
  dispatch(s, owner, "seat", seat)
  dispatch(s, reviewer, "feedback", timed)
  assert.equal(s.receipts[0].unit, branch)
})
