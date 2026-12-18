import { test } from "node:test"
import assert from "node:assert/strict"
import { dispatch } from "../src/actions.ts"
import { example } from "../src/seed.ts"
import { get, id, type Draft, type Space, type Trial } from "../src/model.ts"
import { canRead, fingerprint } from "../src/policy.ts"
import {
  evaluate,
  publish,
  review,
  save,
  submit,
  receipt,
  rollback,
  withdraw,
} from "../src/knowledge.ts"
import { checksCurrent, prepareChecks } from "../src/skill-checks.ts"
import { report } from "../src/workspace.ts"

const procedure = {
  title: "Restore an import",
  steps: ["Check the backup", "Replay missing records", "Compare row counts"],
}
function setup() {
  const s = example(
    "test",
    ["alex", "reviewer", "finance", "steward"].map((username) => ({
      username,
      id: id(),
    })),
    true,
  )
  const [a, b, other, publisher] = s.members.map((m) => ({ member: m.id }))
  const unit = s.members[0].seats[0].unit
  const scope = {
    unit,
    responsible: unit,
    visibility: "restricted" as const,
    descendants: false,
    jobs: [],
    groups: [],
  }
  function task(owner = a, release?: string) {
    return dispatch(s, owner, "task", {
      title: "Private incident",
      unit,
      release,
    }) as { id: string }
  }
  const t = task()
  dispatch(s, a, "finish", {
    id: t.id,
    result: "Private task outcome",
    procedure,
  })
  const draft = s.drafts.find((d) => d.origin === "task/" + t.id)!
  function propose(d: Draft) {
    return submit(s, a, {
      draft: d.id,
      etag: d.etag,
      scope,
      reviewer: b.member,
      evidence: "Use a copy of the rehearsal data",
    })
  }
  const q = propose(draft)
  const checks = async (
    q: { id: string; digest: string },
    required?: string[],
  ) => (await dispatch(s, b, "runChecks", { ...q, required })) as Trial
  const accept = (
    q: { id: string; digest: string },
    trialId?: string,
    omissions?: { phrase: string; reason: string }[],
  ) =>
    review(s, b, {
      ...q,
      trialId,
      omissions,
      approve: true,
      reason: "Verified independently",
    })
  return {
    s,
    a,
    b,
    other,
    publisher,
    unit,
    task,
    draft,
    propose,
    q,
    checks,
    accept,
    scope,
  }
}

test("only a current, authorized machine trial on the exact snapshot can pass review", async () => {
  const { s, a, b, other, q, accept, checks } = setup()
  const r = get(s.releases, q.id)
  assert.throws(() => accept(q))
  assert.throws(() => prepareChecks(s, a, q))
  assert.throws(() => prepareChecks(s, other, q))
  assert.throws(() => prepareChecks(s, b, { ...q, digest: "changed" }))
  assert.throws(() => dispatch(s, b, "runChecks", { ...q, cases: [] }))
  assert.throws(() =>
    dispatch(s, b, "runChecks", { ...q, required: ["token=privatevalue"] }),
  )
  assert.throws(() =>
    evaluate(s, b, {
      ...q,
      evidence: "Claims all passed",
      cases: [{ name: "test", base: true, pass: true }],
    }),
  )
  const commit = await prepareChecks(s, b, q)()
  assert.throws(() => commit({ ...s, id: id() }, b))
  assert.throws(() => commit({ ...s, epoch: s.epoch + 1 }, b))
  assert.throws(() => commit({ ...s, grants: [] }, b))
  assert.throws(() => commit(s, other))
  const first = commit(s, b)
  assert.ok(first.passed)
  assert.throws(() => commit(s, b))
  const failed = await checks(q, ["Missing safeguard"])
  assert.ok(!failed.passed)
  assert.throws(() => accept(q, first.id))
  assert.throws(() => accept(q, failed.id))
  const passed = await checks(q, ["Compare row counts"])
  assert.ok(passed.passed)
  assert.throws(() => accept(q, first.id))
  assert.equal(r.status, "review")
  assert.equal(canRead(s, b, r), false)
  const persisted: Space = JSON.parse(JSON.stringify(s))
  assert.ok(checksCurrent(persisted, get(persisted.releases, r.id)))
  passed.cases.pop()
  assert.throws(() => accept(q, passed.id))
})

test("a successor and a recovery both require intact published trials", async () => {
  const { s, a, b, q, accept, checks, propose } = setup()
  const extend = (parent: string, body: string) =>
    propose(
      save(s, a, {
        parent,
        title: procedure.title,
        body,
        kind: "skill",
        refs: [],
      }),
    )
  const original = procedure.steps.join("\n")
  accept(q, (await checks(q)).id)
  const v2 = extend(q.id, original + "\nVerify the archive")
  const first = await checks(v2, ["Verify the archive"])
  accept(v2, first.id)
  const v3 = extend(v2.id, original + "\nVerify the archive\nCompare totals")
  const second = await checks(v3, ["Compare totals"])
  function rejectDamagedEvidence(
    candidate: typeof q,
    source: Trial,
    trial: Trial,
  ) {
    const current = get(s.releases, candidate.id)
    assert.ok(checksCurrent(s, current))
    const saved = structuredClone(source)
    source.automation!.required = []
    assert.throws(() => prepareChecks(s, b, candidate), { status: 422 })
    assert.ok(!checksCurrent(s, current))
    assert.throws(() => accept(candidate, trial.id))
    Object.assign(source, saved)
    const index = s.trials.indexOf(source)
    s.trials.splice(index, 1)
    assert.throws(() => prepareChecks(s, b, candidate), { status: 422 })
    assert.ok(!checksCurrent(s, current))
    s.trials.splice(index, 0, source)
  }
  rejectDamagedEvidence(v3, first, second)
  accept(v3, second.id)
  withdraw(s, a, { ...v3, reason: "Incorrect comparison" })
  const restore = rollback(s, a, {
    ...v2,
    reviewer: b.member,
    reason: "Recover the archive check",
  })
  const restored = await checks(restore)
  rejectDamagedEvidence(restore, first, restored)
  rejectDamagedEvidence(restore, second, restored)
  accept(restore, restored.id, [
    { phrase: "Compare totals", reason: "The comparison was incorrect." },
  ])
})

test("only exact bundled script bytes qualify for the executable suite", () => {
  const { s, b, propose } = setup()
  const q = propose(s.drafts.find((d) => d.kind === "script")!)
  const old = get(s.releases, q.id)
  old.body += "\n// prior bundle"
  old.digest = fingerprint(old)
  assert.throws(
    () => prepareChecks(s, b, { id: old.id, digest: old.digest }),
    /current bundled recipe/,
  )
})
test("corrections and rollbacks replay the active release's requirements", async () => {
  const { s, a, b, task, q, draft, propose, accept, checks, unit } = setup()
  const trial = await checks(q, ["Replay missing records"])
  accept(q, trial.id)
  const original = get(s.releases, q.id)
  const use = task(b, q.id)
  dispatch(s, b, "finish", { id: use.id, result: "Private task outcome" })
  receipt(s, b, q.id, use.id, false, "Private feedback text")
  const fix = s.drafts.find((d) => d.origin === "feedback/" + q.id)!
  assert.ok(!JSON.stringify(fix).includes("Private"))
  assert.throws(() => propose(fix))
  const renamed = save(s, a, {
    parent: q.id,
    title: "Renamed import",
    kind: "skill",
    body: original.body.toUpperCase() + "  ",
    refs: [],
  })
  assert.throws(() => propose(renamed), /Revise the failed procedure/)
  function change(steps: string[]) {
    save(s, a, {
      id: fix.id,
      expected_body_etag: fix.etag,
      parent: q.id,
      kind: "skill",
      title: fix.title + " revised",
      refs: [],
      body: steps.join("\n"),
    })
    return propose(fix)
  }
  assert.throws(() => change(procedure.steps))
  const bad = change([procedure.steps[2], procedure.steps[0]])
  const failed = await checks(bad, [])
  assert.equal(failed.passed, false)
  assert.ok(failed.cases.some((c) => c.base && !c.pass))
  assert.deepEqual(failed.automation?.inherited, ["Replay missing records"])
  assert.throws(() => accept(bad, failed.id))
  assert.equal(report(s, a, unit).at(-1)?.learning.regressionsBlocked, 1)
  assert.equal(original.status, "active")
  review(s, b, { ...bad, approve: false, reason: "Restore the missing step" })
  const good = change([...procedure.steps, "Inspect the duplicate report"])
  accept(good, (await checks(good, ["Check the backup"])).id)
  assert.equal(original.status, "superseded")
  assert.equal(get(s.releases, good.id).status, "active")
  const restored = rollback(s, a, {
    ...q,
    reviewer: b.member,
    reason: "Restore previous version",
  })
  assert.throws(() => accept(restored))
  const rerun = await checks(restored)
  assert.deepEqual(rerun.automation?.inherited, [
    "Replay missing records",
    "Check the backup",
  ])
  accept(restored, rerun.id)
  assert.equal(report(s, a, unit).at(-1)?.learning.improvements, 1)
  withdraw(s, a, { ...restored, reason: "Withdraw obsolete procedure" })
  assert.throws(() => propose(draft))
  assert.throws(() => propose(fix))
})

test("split publication requires fresh evidence and resource-specific reviewer authority", async () => {
  const { s, b, publisher, q, checks, accept, unit } = setup()
  s.split = true
  s.grants.push({
    id: id(),
    role: "publisher",
    unit,
    member: publisher.member,
    by: "bootstrap",
    source: "test",
    approved: "bootstrap",
    expires: Date.now() + 60_000,
  })
  const trial = await checks(q)
  accept(q, trial.id)
  const r = get(s.releases, q.id)
  assert.equal(r.status, "verified")
  assert.throws(() => publish(s, publisher, q))
  assert.throws(() => publish(s, b, { ...q, trialId: trial.id }))
  trial.automation!.suite = "changed"
  assert.throws(() => publish(s, publisher, { ...q, trialId: trial.id }))
  const renewed = await checks(q)
  assert.throws(() => publish(s, publisher, { ...q, trialId: trial.id }))
  const principal = get(s.members, publisher.member)
  principal.denies.push(r.id)
  assert.ok(
    !JSON.stringify(dispatch(s, publisher, "query", {})).includes(r.title),
  )
  assert.throws(() => publish(s, publisher, { ...q, trialId: renewed.id }))
  principal.denies = []
  const reviewer = get(s.members, b.member)
  reviewer.denies.push(r.id)
  assert.throws(() => publish(s, publisher, { ...q, trialId: renewed.id }))
  reviewer.denies = []
  publish(s, publisher, { ...q, trialId: renewed.id })
  assert.equal(r.status, "active")
})

test("a learned revision cannot add exact portfolio readers by moving the responsible unit", async () => {
  const { s, a, b, other, unit, task, accept, checks } = setup()
  const branch = s.units.find((u) => u.parent === unit)!.id
  s.grants.push({
    id: id(),
    member: other.member,
    unit,
    role: "portfolio_reader",
    exact: true,
    expires: Date.now() + 60_000,
    approved: "steward",
    by: "admin",
    source: "bootstrap",
  })
  const t = task()
  dispatch(s, a, "finish", {
    id: t.id,
    result: "Reconciled",
    procedure: { ...procedure, steps: [...procedure.steps, "Check totals"] },
  })
  function share(d: Draft, responsible: string) {
    return submit(s, a, {
      draft: d.id,
      etag: d.etag,
      reviewer: b.member,
      evidence: "Verify independently",
      scope: {
        unit,
        responsible,
        visibility: "department_shared",
        descendants: true,
        groups: [],
        jobs: [],
      },
    })
  }
  const original = s.drafts.find((d) => d.origin === "task/" + t.id)!
  const first = share(original, branch)
  accept(first, (await checks(first)).id)
  assert.ok(!canRead(s, other, get(s.releases, first.id)))
  const next = save(s, a, {
    parent: first.id,
    title: original.title,
    kind: "skill",
    body: original.body,
    refs: [],
  })
  assert.throws(() => share(next, unit), /Keep the previous procedure/)
  const revision = share(next, branch)
  accept(revision, (await checks(revision)).id)
  assert.ok(!canRead(s, other, get(s.releases, revision.id)))
})

test("a fork cannot take a previous department's reviewer checks across an access change", async () => {
  const { s, a, b, other, q, checks, accept, unit, scope } = setup()
  accept(q, (await checks(q, ["Check the backup"])).id)
  const finance = get(s.members, other.member)
  finance.seats.push({ unit, groups: [], jobs: [] })
  const parent = get(s.releases, q.id)
  const fork = save(s, other, {
    parent: q.id,
    title: "New guide",
    kind: "skill",
    body: parent.body,
    refs: [],
  })
  assert.ok(fork.refs.includes(q.id))
  const request = {
    draft: fork.id,
    etag: fork.etag,
    scope,
    reviewer: b.member,
    evidence: "Check the fallback procedure",
  }
  s.grants.push({
    id: id(),
    member: other.member,
    unit,
    role: "contributor",
    expires: Date.now() + 60000,
    approved: "yes",
    source: "bootstrap",
    by: "admin",
  })
  finance.seats.pop()
  assert.throws(() => submit(s, other, request))
  finance.seats.push({ unit, groups: [], jobs: [] })
  const copy = submit(s, other, request)
  const trial = await checks(copy)
  assert.deepEqual(trial.automation?.inherited, [])
  get(s.members, b.member).denies.push(q.id)
  assert.throws(() => prepareChecks(s, b, copy))
  assert.throws(() => accept(copy, trial.id))
  assert.ok(!JSON.stringify(dispatch(s, b, "query", {})).includes(fork.title))
  assert.ok(canRead(s, a, parent))
  get(s.members, b.member).denies = []
  accept(copy, trial.id)
  const edit = save(s, other, {
    parent: copy.id,
    title: "Amended guide",
    kind: "skill",
    body: fork.body,
    refs: [],
  })
  assert.deepEqual(edit.refs, [parent.id])
  const next = submit(s, other, { ...request, draft: edit.id, etag: edit.etag })
  accept(next, (await checks(next)).id)
  const revision = get(s.releases, next.id)
  assert.ok(canRead(s, other, revision))
  withdraw(s, a, { ...q, reason: "Retire original source" })
  assert.equal(revision.status, "withdrawn")
  assert.ok(!canRead(s, other, revision))
})

test("cannot finish an assignment that is no longer visible under current membership", () => {
  const { s, a, task } = setup()
  const t = task()
  get(s.members, a.member).seats = []
  assert.throws(() =>
    dispatch(s, a, "finish", { id: t.id, result: "Done", procedure }),
  )
  assert.equal(get(s.tasks, t.id).state, "open")
})

test("a submitted procedure is traceable without revealing its source ID or salt", () => {
  const { s, q, draft } = setup()
  const r = get(s.releases, q.id)
  const source = draft.learning?.sourceDigest
  assert.ok(source && draft.sourceSalt && draft.origin)
  assert.equal(r.learning?.sourceDigest, source)
  assert.ok(!JSON.stringify(r).includes(draft.sourceSalt))
  assert.ok(!JSON.stringify(r).includes(draft.origin.split("/")[1]))
  const event = s.events.find(
    (x) => x.action === "learning.submitted" && x.ref === source,
  )
  assert.ok(event)
  assert.equal(s.events.find((x) => x.hash === event.prev)?.ref, r.id)
})

test("restore after withdrawal keeps access limits and drops the withdrawn version's new requirement", async () => {
  const { s, a, b, q, scope, checks, accept } = setup()
  accept(q, (await checks(q, ["Check the backup"])).id)
  const v1 = get(s.releases, q.id)
  const d = save(s, a, {
    parent: q.id,
    title: v1.title,
    body: v1.body + "\nDelete the staging table",
    kind: "skill",
    refs: [],
  })
  const narrowed = { ...scope, groups: ["ops"] }
  for (const m of [a, b]) get(s.members, m.member).seats[0].groups.push("ops")
  const v2 = submit(s, a, {
    draft: d.id,
    etag: d.etag,
    scope: narrowed,
    reviewer: b.member,
    evidence: "Try a staging cleanup",
  })
  accept(v2, (await checks(v2, ["Delete the staging table"])).id)
  withdraw(s, a, { ...v2, reason: "Remove incorrect instructions" })
  const args = {
    ...q,
    reviewer: b.member,
    reason: "Restore the previous procedure",
  }
  const reviewer = get(s.members, b.member)
  reviewer.denies.push(v2.id)
  assert.throws(() => rollback(structuredClone(s), a, args))
  reviewer.denies = []
  const restored = rollback(s, a, args)
  const r = get(s.releases, restored.id)
  assert.deepEqual(r.scope, narrowed)
  assert.equal(r.parent, v2.id)
  assert.equal(r.restoredFrom, v1.id)
  assert.throws(() => accept(restored))
  const trial = await checks(restored)
  assert.ok(trial.passed)
  assert.deepEqual(trial.automation?.inherited, ["Check the backup"])
  assert.equal(trial.automation?.restorationBaseline, v1.id)
  assert.equal(report(s, a, scope.unit).at(-1)?.learning.regressionsBlocked, 0)
  const omissions = [
    {
      phrase: "Delete the staging table",
      reason: "Deletion destroys the staging records.",
    },
  ]
  reviewer.denies.push(v1.id)
  assert.throws(() => accept(restored, trial.id, omissions))
  reviewer.denies = []
  assert.throws(() => accept(restored, trial.id), /Explain each omitted/)
  accept(restored, trial.id, omissions)
  assert.ok(canRead(s, b, r))
  assert.ok(!canRead(s, b, v1) && !canRead(s, b, get(s.releases, v2.id)))
})

test("source replacement lets the fork owner update in place through private review", async () => {
  const { s, a, b, other, q, scope, unit, checks, accept, propose } = setup()
  accept(q, (await checks(q, ["Check the backup"])).id)
  const finance = get(s.members, other.member)
  finance.seats.push({ unit, groups: [], jobs: [] })
  s.grants.push({
    id: id(),
    member: other.member,
    unit,
    role: "contributor",
    expires: Date.now() + 60000,
    approved: "yes",
    source: "bootstrap",
    by: "admin",
  })
  const initial = {
    parent: q.id,
    title: "Copy for finance",
    kind: "skill" as const,
    body: get(s.releases, q.id).body + "\nNotify finance",
    refs: [],
  }
  function submitCopy(d: Draft) {
    return submit(s, other, {
      draft: d.id,
      etag: d.etag,
      scope,
      reviewer: b.member,
      evidence: "Review finance copy",
    })
  }
  const copy = submitCopy(save(s, other, initial))
  accept(copy, (await checks(copy, ["Notify finance"])).id)
  const fork = get(s.releases, copy.id)
  const stale = save(s, other, { ...initial, parent: copy.id })
  const v2 = propose(
    save(s, a, {
      ...initial,
      title: procedure.title,
      body: procedure.steps.join("\n") + "\nReview every import",
    }),
  )
  accept(v2, (await checks(v2, ["Review every import"])).id)
  assert.equal(fork.status, "withdrawn")
  assert.ok(!canRead(s, other, fork))
  assert.throws(() => submitCopy(stale))
  const request = { ...initial, parent: copy.id, source: v2.id, refs: [q.id] }
  assert.throws(() => save(s, other, { ...request, source: q.id }))
  assert.throws(() => save(s, a, request))
  function updateId() {
    const projection = dispatch(s, other, "query", {}) as {
      candidates: { id: string; sourceUpdate?: string }[]
    }
    return get(projection.candidates, copy.id).sourceUpdate
  }
  for (const denied of [q.id, copy.id, v2.id]) {
    finance.denies.push(denied)
    assert.equal(updateId(), undefined)
    assert.throws(() => save(s, other, request))
    finance.denies = []
  }
  assert.equal(updateId(), v2.id)
  finance.denies.push("knowledge.discover")
  assert.equal(updateId(), undefined)
  finance.denies = []
  const revised = save(s, other, request)
  assert.deepEqual(revised.refs, [v2.id])
  assert.equal(revised.logical, fork.logical)
  assert.equal(revised.learning?.forkOf, v2.id)
  const edit = save(s, other, {
    ...initial,
    parent: copy.id,
    id: revised.id,
    expected_body_etag: revised.etag,
    body: revised.body + "\nReview every import",
  })
  assert.deepEqual(edit.refs, [v2.id])
  const latest = submitCopy(edit)
  const r = get(s.releases, latest.id)
  assert.throws(() => accept(latest))
  const trial = await checks(latest)
  assert.deepEqual(trial.automation?.inherited, ["Notify finance"])
  get(s.members, b.member).denies.push(q.id)
  assert.throws(() => accept(latest, trial.id))
  get(s.members, b.member).denies = []
  accept(latest, trial.id)
  assert.equal(r.parent, copy.id)
  assert.ok(canRead(s, other, r))
  assert.equal(updateId(), undefined)
  withdraw(s, a, { ...v2, reason: "Remove original procedure" })
  assert.equal(r.status, "withdrawn")
  assert.throws(() => save(s, other, { ...request, parent: r.id }))
})

test("withdrawal during restoration invalidates old trials and rechecks access to the selected version", async () => {
  const { s, a, b, q, checks, accept, propose } = setup()
  accept(q, (await checks(q, ["Check the backup"])).id)
  const v1 = get(s.releases, q.id)
  async function revision(parent: string, suffix: string, requirement: string) {
    const candidate = propose(
      save(s, a, {
        parent,
        title: v1.title,
        kind: "skill",
        body: v1.body + "\n" + suffix,
        refs: [],
      }),
    )
    accept(candidate, (await checks(candidate, [requirement])).id)
    return candidate
  }
  const v2 = await revision(v1.id, "Archive totals", "Compare row counts")
  const v3 = await revision(v2.id, "Archive all data", "Replay missing records")
  const restore = rollback(s, a, {
    ...q,
    reviewer: b.member,
    reason: "Restore the first procedure",
  })
  const before = await checks(restore)
  assert.equal(before.automation?.inherited.length, 3)
  const pending = await prepareChecks(s, b, restore)()
  withdraw(s, a, { ...v3, reason: "Unsupported archival procedure" })
  assert.throws(() => pending(s, b))
  assert.throws(() => accept(restore, before.id))
  const verifier = get(s.members, b.member)
  verifier.denies.push(v1.id)
  assert.throws(() => prepareChecks(s, b, restore))
  verifier.denies = []
  const after = await checks(restore)
  assert.deepEqual(after.automation?.inherited, ["Check the backup"])
  assert.equal(after.automation?.restorationBaseline, v1.id)
  assert.deepEqual(after.automation?.excluded, [
    "Compare row counts",
    "Replay missing records",
  ])
  assert.throws(() =>
    accept(restore, after.id, [
      { phrase: "Compare row counts", reason: "Only one decision recorded." },
    ]),
  )
  const kept = await checks(restore, [
    "Compare row counts",
    "Replay missing records",
  ])
  assert.deepEqual(kept.automation?.excluded, [])
  assert.throws(() => accept(restore, after.id))
  accept(restore, kept.id)
  const restored = get(s.releases, restore.id)
  assert.ok(canRead(s, b, restored))
  assert.equal(restored.parent, v3.id)
  assert.equal(restored.restoredFrom, v1.id)
})

test("recovery to v1 excludes a harmful requirement introduced in v2 and carried into v3", async () => {
  const { s, a, b, q, checks, accept, propose, unit } = setup()
  const v1 = get(s.releases, q.id)
  accept(q, (await checks(q, ["Replay missing records"])).id)
  const harmful = "Delete the staging table"
  function extend(parent: string, step: string) {
    return propose(
      save(s, a, {
        parent,
        kind: "skill",
        title: v1.title,
        body: get(s.releases, parent).body + "\n" + step,
        refs: [],
      }),
    )
  }
  const v2 = extend(q.id, harmful)
  accept(v2, (await checks(v2, [harmful])).id)
  const v3 = extend(v2.id, "Send the report")
  accept(v3, (await checks(v3)).id)
  withdraw(s, a, { ...v3, reason: "This procedure deletes the staging table" })
  const restore = rollback(s, a, {
    ...q,
    reviewer: b.member,
    reason: "Recover original import behavior",
  })
  const trial = await checks(restore)
  assert.ok(trial.passed)
  assert.deepEqual(trial.automation?.inherited, ["Replay missing records"])
  assert.equal(trial.automation?.restorationBaseline, q.id)
  assert.ok(!trial.cases.some((c) => c.name.includes(harmful)))
  assert.deepEqual(trial.automation?.excluded, [harmful])
  assert.equal(report(s, a, unit).at(-1)?.learning.regressionsBlocked, 0)
  const omissions = [
    { phrase: harmful, reason: "Preserve staged rows for recovery" },
  ]
  assert.throws(() => accept(restore, trial.id))
  assert.throws(() =>
    accept(restore, trial.id, [
      { ...omissions[0], phrase: "Different phrase" },
    ]),
  )
  assert.throws(() =>
    accept(restore, trial.id, [
      { ...omissions[0], reason: "password=privatevalue" },
    ]),
  )
  const approve = {
    ...restore,
    trialId: trial.id,
    approve: true,
    reason: "Recover the earlier procedure",
  }
  assert.throws(() =>
    dispatch(s, b, "review", {
      ...approve,
      omissions: [{ phrase: harmful, reason: "" }],
    }),
  )
  dispatch(s, b, "review", { ...approve, omissions })
  assert.deepEqual(get(s.releases, restore.id).omissions, omissions)
  assert.ok(
    s.events.some(
      (e) =>
        e.ref === restore.id && e.action.startsWith("restoration.omissions."),
    ),
  )
  const restored = get(s.releases, restore.id)
  assert.ok(canRead(s, b, restored))
  assert.equal(restored.body, v1.body)
  assert.equal(restored.parent, v3.id)
  assert.equal(restored.restoredFrom, v1.id)
  const next = extend(restored.id, "Check totals")
  assert.deepEqual((await checks(next)).automation?.inherited, [
    "Replay missing records",
  ])
})

test("a withdrawal between verification and publication needs a fresh omission decision", async () => {
  const { s, a, b, q, accept, propose, checks, unit, publisher } = setup()
  accept(q, (await checks(q)).id)
  const v2 = propose(
    save(s, a, {
      parent: q.id,
      title: procedure.title,
      body: procedure.steps.join("\n") + "\nCompare backup counts",
      kind: "skill",
      refs: [],
    }),
  )
  const phrase = "Check the backup"
  accept(v2, (await checks(v2, [phrase])).id)
  s.split = true
  s.grants.push({
    id: id(),
    role: "publisher",
    unit,
    member: publisher.member,
    by: "bootstrap",
    source: "test",
    approved: "bootstrap",
    expires: Date.now() + 60000,
  })
  get(s.members, publisher.member).seats.push({ unit, groups: [], jobs: [] })
  const restore = rollback(s, a, {
    ...q,
    reviewer: b.member,
    reason: "Return to previous procedure",
  })
  const old = await checks(restore)
  accept(restore, old.id)
  const r = get(s.releases, restore.id)
  assert.equal(r.status, "verified")
  withdraw(s, a, { ...v2, reason: "Retire the second version" })
  assert.throws(() => publish(s, publisher, { ...restore, trialId: old.id }))
  const fresh = await checks(restore)
  assert.equal(r.status, "review")
  assert.deepEqual(fresh.automation?.excluded, [phrase])
  assert.throws(() => publish(s, publisher, { ...restore, trialId: fresh.id }))
  assert.throws(() => accept(restore, fresh.id))
  accept(restore, fresh.id, [
    { phrase, reason: "Step one already requires this check." },
  ])
  assert.equal(r.status, "verified")
  publish(s, publisher, { ...restore, trialId: fresh.id })
  assert.equal(r.status, "active")
})

test("a fresh recovery merges an added phrase that becomes inherited after withdrawal", async () => {
  const { s, a, b, q, accept, propose, checks } = setup()
  accept(q, (await checks(q)).id)
  const phrase = "Check the backup"
  const extend = (parent: string, line: string) =>
    propose(
      save(s, a, {
        parent,
        title: procedure.title,
        kind: "skill",
        refs: [],
        body: get(s.releases, parent).body + "\n" + line,
      }),
    )
  const v2 = extend(q.id, "Confirm storage")
  accept(v2, (await checks(v2, [phrase])).id)
  const v3 = extend(v2.id, "Archive records")
  accept(v3, (await checks(v3)).id)
  withdraw(s, a, { ...v3, reason: "Remove the archival steps" })
  const v4 = rollback(s, a, {
    ...q,
    reviewer: b.member,
    reason: "Restore original procedure",
  })
  accept(v4, (await checks(v4)).id, [
    { phrase, reason: "Covered by the recorded step." },
  ])
  s.split = true
  const restore = rollback(s, a, {
    ...v2,
    reviewer: b.member,
    reason: "Reinstate the storage check",
  })
  const before = await checks(restore, [phrase.toUpperCase()])
  accept(restore, before.id)
  const r = get(s.releases, restore.id)
  assert.equal(r.status, "verified")
  withdraw(s, a, {
    ...v4,
    reason: "Require a new check of the storage procedure",
  })
  assert.equal(r.status, "review")
  assert.equal(r.verified, undefined)
  const updated = await checks(restore)
  assert.ok(updated.passed)
  assert.deepEqual(updated.automation?.inherited, [phrase])
  assert.deepEqual(updated.automation?.required, [])
  assert.throws(() => accept(restore, before.id))
  accept(restore, updated.id)
  assert.equal(r.status, "verified")
})
