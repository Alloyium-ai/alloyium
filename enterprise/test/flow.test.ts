import test from "node:test"
import assert from "node:assert/strict"
import { generateKeyPairSync } from "node:crypto"
import swagger from "@apidevtools/swagger-parser"
import { example } from "../src/seed.ts"
import { dispatch, openapi } from "../src/actions.ts"
import { authenticate, envelope } from "../src/agent.ts"
import {
  catalogDigest,
  code,
  expireRuns,
  isolated,
  localBoard,
  project,
} from "../src/compute.ts"
import { historyQuery, swarmHistory } from "../src/history.ts"
import { ground } from "../src/assistant.ts"
import {
  evaluate,
  recipe,
  review,
  save,
  submit,
  withdraw,
  rollback,
  receipt,
} from "../src/knowledge.ts"
import { canRead, privateRead, executable } from "../src/policy.ts"
import { recipeCaseNames } from "../src/recipe-checks.ts"
import { prepareChecks } from "../src/skill-checks.ts"
import {
  get,
  id,
  bump,
  kinds,
  hash,
  digest,
  type Actor,
  type Scope,
  type Kind,
  type Release,
} from "../src/model.ts"
import { operate, projection, report, tick } from "../src/workspace.ts"

export function fixture() {
  const s = example(
    "https://login.example.invalid",
    ["alex", "reviewer", "finance", "steward"].map((username) => ({
      username,
      id: id(),
    })),
    true,
  )
  const [a, b, f, admin] = s.members.map((m) => ({ member: m.id }))
  const unit = s.members[0].seats[0].unit
  const scope: Scope = {
    unit,
    responsible: unit,
    groups: ["oncall"],
    jobs: ["responder"],
    visibility: "department_shared",
    descendants: true,
  }
  const propose = (
    kind: Kind = "skill",
    refs: string[] = [],
    parent?: string,
    p = scope,
  ) => {
    const d = save(s, a, {
      title: "Inspect " + kind,
      kind,
      refs,
      parent,
      body: kind === "script" ? recipe : "Evidence for the " + kind,
      project: kind === "script" ? 1 : undefined,
    })
    const proposal = submit(s, a, {
      draft: d.id,
      etag: d.etag,
      scope: p,
      reviewer: b.member,
      evidence: "Reproduced expected result",
    })
    return get(s.releases, proposal.id)
  }
  const testRun = (r: Release, pass = true) =>
    evaluate(s, b, {
      id: r.id,
      digest: r.digest,
      evidence: "Independent verification",
      cases: [{ name: "baseline", base: true, pass }],
    })
  const accept = (r: Release) =>
    review(s, b, {
      id: r.id,
      digest: r.digest,
      trialId: s.trials.findLast((t) => t.candidate === r.id)?.id,
      reason: "All expected checks passed",
      approve: true,
    })
  const publish = (...args: Parameters<typeof propose>) => {
    const r = propose(...args)
    testRun(r)
    accept(r)
    return r
  }
  const publishScript = async () => {
    const r = propose("script")
    await dispatch(s, b, "runChecks", { id: r.id, digest: r.digest })
    accept(r)
    return r
  }
  return {
    s,
    a,
    b,
    f,
    admin,
    scope,
    unit,
    propose,
    testRun,
    accept,
    publish,
    publishScript,
  }
}
test("all six kinds, immutable snapshots, scoped search and aggregate counts", async () => {
  const { s, a, b, f, publish, publishScript, unit } = fixture()
  for (const k of kinds) {
    const r = k === "script" ? await publishScript() : publish(k)
    assert.ok(canRead(s, b, r))
    assert.ok(!canRead(s, f, r))
    const draft = s.drafts.find((d) => d.logical === r.logical)!
    assert.ok(privateRead(s, a, draft))
    assert.ok(!privateRead(s, b, draft))
    save(s, a, {
      ...draft,
      body: "after submission",
      expected_body_etag: draft.etag,
    })
    assert.ok(canRead(s, b, r))
    assert.notEqual(r.body, draft.body)
    assert.throws(() => save(s, a, { ...draft, expected_body_etag: "wrong" }))
  }
  assert.equal(projection(s, f).releases.length, 0)
  assert.equal(report(s, a, unit).at(-1)!.stock, 6)
  assert.throws(() => report(s, b, unit))
  assert.equal(projection(s, a).charts?.length, 17)
  assert.equal(s.units.length, 209)
})
test("a changed snapshot, self review, unsafe evidence, hidden link or failed trial cannot publish", () => {
  const { s, a, b, propose, testRun, accept, publish, scope } = fixture(),
    r = propose()
  assert.throws(() =>
    review(s, a, {
      id: r.id,
      digest: r.digest,
      approve: true,
      reason: "I authored this",
    }),
  )
  assert.throws(() =>
    review(s, b, {
      id: r.id,
      digest: "bad",
      approve: true,
      reason: "I reviewed this",
    }),
  )
  testRun(r, false)
  assert.throws(() => accept(r))
  testRun(r)
  r.body += "changed"
  assert.throws(() => accept(r))
  const child = publish("concept", [], undefined, {
    ...scope,
    visibility: "restricted",
  })
  assert.throws(() => propose("skill", [child.id]))
  assert.throws(() =>
    save(s, a, {
      title: "secret",
      kind: "document",
      body: "password=very-sensitive",
      refs: [],
    }),
  )
})
test("ordinary shared references retain per-dependency checks across units", () => {
  const { s, b, f, scope, unit, publish } = fixture()
  const branch = s.units.find((u) => u.parent === unit)!.id
  const child = publish("concept", [], undefined, {
    ...scope,
    responsible: branch,
  })
  const parent = publish("skill", [child.id])
  assert.ok(canRead(s, b, parent))
  s.grants.push({
    id: id(),
    member: f.member,
    unit,
    role: "portfolio_reader",
    exact: true,
    expires: Date.now() + 60_000,
    by: "admin",
    approved: "steward",
    source: "bootstrap",
  })
  assert.ok(!canRead(s, f, parent))
  s.grants.at(-1)!.exact = false
  assert.ok(canRead(s, f, parent))
})

test("manual script publications upgrade without treating lost automation as manual evidence", async () => {
  const { s, b, propose, accept } = fixture()
  const old = propose("script")
  const at = Date.now()
  // Before automated checks, each manual case had an explicit baseline.
  s.trials.push({
    id: id(),
    candidate: old.id,
    by: b.member,
    at,
    digest: old.digest,
    passed: true,
    evidence: "Checked against the example board",
    cases: recipeCaseNames.map((name) => ({ name, base: true, pass: true })),
  })
  old.verified = old.published = at
  old.status = "active"
  old.decision = "Approved before upgrade"
  const next = propose("script", [], old.id)
  const request = { id: next.id, digest: next.digest }
  const manual = s.trials.at(-1)!
  manual.by = old.owner
  assert.throws(() => prepareChecks(s, b, request), { status: 422 })
  manual.by = b.member
  assert.throws(() => accept(next))
  const trial = (await prepareChecks(s, b, request)())(s, b)
  assert.deepEqual(trial.automation?.inherited, [])
  assert.ok(trial.cases.every((c) => c.base && c.pass))
  accept(next)
  const successor = propose("script", [], next.id)
  delete trial.automation
  assert.throws(() => prepareChecks(s, b, successor), { status: 422 })
})

test("withdrawal invalidates parents, assistant evidence and cached messages", async () => {
  const { s, a, b, unit, publish, publishScript } = fixture(),
    script = await publishScript(),
    concept = publish("concept"),
    r = publish("skill", [script.id, concept.id])
  const room = operate(s, b, { op: "room", name: "Team", unit }) as {
    id: string
  }
  operate(s, b, { op: "message", id: room.id, body: "See this", refs: [r.id] })
  const before = ground(s, b, "Inspect")
  assert.ok(executable(s, b, script))
  withdraw(s, a, {
    id: script.id,
    digest: script.digest,
    reason: "Reproduction failed",
  })
  assert.equal(canRead(s, b, r), false)
  assert.equal(projection(s, b).rooms![0].messages.length, 0)
  assert.notEqual(ground(s, b, "Inspect").version, before.version)
})
test("two distinct protected grant authorizers, portfolio read only and revocation", async () => {
  const { s, a, f, admin, publish, publishScript, unit } = fixture(),
    r = await publishScript()
  const g = operate(s, a, {
    op: "grant",
    member: f.member,
    role: "portfolio_reader",
    unit,
    days: 30,
    reason: "Portfolio oversight",
  }) as { id: string }
  assert.equal(canRead(s, f, r), false)
  assert.throws(() => operate(s, a, { op: "authorize", id: g.id }))
  operate(s, admin, { op: "authorize", id: g.id })
  assert.ok(canRead(s, f, r))
  assert.ok(!executable(s, f, r))
  assert.throws(() => report(s, f, unit))
  operate(s, a, { op: "revoke", id: g.id })
  assert.ok(!canRead(s, f, r))
})
test("signed agent task binds owner, resource, key and current membership", () => {
  const { s, b, a, publish, unit } = fixture(),
    r = publish(),
    x = publish("concept")
  const keys = generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  })
  const g = operate(s, b, {
    op: "register",
    name: "Assistant",
    publicKey: keys.publicKey,
  }) as { id: string }
  const task = operate(s, b, {
    op: "task",
    title: "Brief",
    agent: g.id,
    unit,
    release: r.id,
  }) as { id: string }
  const d = operate(s, b, {
    op: "delegate",
    task: task.id,
    resources: [r.id],
    units: [unit],
    actions: ["knowledge.read", "knowledge.discover"],
    minutes: 10,
    purpose: "Prepare brief",
  }) as { id: string }
  const signed = envelope(s.id, d.id, "query", {}, keys.privateKey)
  const { actor } = authenticate(s, signed)
  assert.ok(canRead(s, actor, r))
  assert.ok(!canRead(s, actor, x))
  assert.throws(() => authenticate(s, { ...signed, op: "review" }))
  assert.throws(() => dispatch(s, actor, "grant", {}))
  operate(s, a, {
    op: "seat",
    unit,
    member: b.member,
    groups: [],
    jobs: [],
    remove: false,
  })
  assert.throws(() => authenticate(s, signed))
  assert.ok(!canRead(s, b, r))
})
test("two generations, regression rejection, reviewed rollback and unique reuse", () => {
  const { s, a, b, publish, unit, propose, testRun, accept } = fixture(),
    first = publish()
  const task = operate(s, b, {
    op: "task",
    unit,
    title: "Trial",
    release: first.id,
  }) as { id: string }
  operate(s, b, {
    op: "finish",
    id: task.id,
    result: "Resolved",
    cancel: false,
  })
  receipt(s, b, first.id, task.id, true, "Observed successful reuse")
  assert.throws(() =>
    receipt(s, b, first.id, task.id, true, "Duplicated receipt"),
  )
  const second = propose("skill", [], first.id)
  testRun(second, false)
  assert.throws(() => accept(second))
  assert.ok(canRead(s, b, first))
  testRun(second, true)
  accept(second)
  assert.ok(!canRead(s, b, first))
  const restored = rollback(s, a, {
    id: first.id,
    digest: first.digest,
    reason: "Restore original behavior",
    reviewer: b.member,
  })
  assert.ok(canRead(s, b, second))
  const r = get(s.releases, restored.id)
  testRun(r)
  accept(r)
  assert.equal(r.body, first.body)
  const metric = report(s, a, unit).at(-1)!
  assert.equal(metric.stock, 1)
  assert.equal(metric.reuse, 1)
})
test("schedule does not double-dispatch and loses authority after a change", () => {
  const { s, a, b, unit } = fixture()
  const t = operate(s, b, {
    op: "template",
    name: "Check",
    title: "Task",
    unit,
  }) as { id: string }
  operate(s, b, {
    op: "schedule",
    template: t.id,
    cron: "0 8 * * 1",
    zone: "America/New_York",
  })
  const v = s.schedules[0],
    due = v.next
  tick(s, due)
  tick(s, due)
  assert.equal(s.tasks.length, 1)
  operate(s, a, { op: "suspend", member: b.member, active: false })
  tick(s, v.next)
  assert.ok(!v.enabled)
  assert.equal(s.tasks.length, 1)
})
test("compact tool schema, exact digest, idempotency, cancellation and no arbitrary source", async () => {
  const { s, b, f, publish, publishScript } = fixture(),
    r = await publishScript()
  const q = {
    catalog_digest: catalogDigest,
    idempotency_key: id(),
    program: {
      mode: "verified",
      revision_ref: r.id,
      manifest_digest: r.digest,
    },
    inputs: { project_id: 1, epic_id: 1 },
  }
  const search = code(s, b, "a2a_code_search", {
    query: "",
    detail: "schema",
  }) as { items: unknown[] }
  assert.equal(search.items.length, 1)
  const run = (a: Actor, v: unknown) =>
    code(s, a, "a2a_code_run", v) as { run_id: string }
  assert.throws(() => run(f, q))
  assert.throws(() =>
    run(b, { ...q, program: { mode: "ephemeral", source: "anything" } }),
  )
  const x = run(b, q)
  assert.deepEqual(run(b, q), x)
  assert.throws(() => run(b, { ...q, inputs: { ...q.inputs, epic_id: 2 } }))
  code(s, b, "a2a_code_cancel", { run_id: x.run_id, idempotency_key: id() })
  assert.equal(s.runs[0].state, "cancelled")
  const data = await project(q.inputs, localBoard(s.boards[0]))
  assert.deepEqual(await isolated(data), {
    examined: 2,
    blocked: [{ task: 1, by: [2] }],
  })
  assert.ok(!JSON.stringify(data).includes("authorization"))
  await assert.rejects(
    project(q.inputs, async () => ({
      ok: true,
      tasks: [],
      total: 1,
      count: 0,
    })),
  )
})
test("report history deduplicates starts, scopes pages and preserves unknown values", async () => {
  const { s, b, a, publishScript } = fixture()
  const release = await publishScript()
  const queue = (owner: Actor, key = id()) => {
    const result = code(s, owner, "a2a_code_run", {
      catalog_digest: catalogDigest,
      idempotency_key: key,
      inputs: { project_id: 1, epic_id: 1 },
      program: {
        mode: "verified",
        revision_ref: release.id,
        manifest_digest: release.digest,
      },
    }) as { run_id: string }
    return get(s.runs, result.run_id)
  }
  const history = (body: object = {}, actor = b) =>
    swarmHistory(s, actor, historyQuery.parse(body))
  const key = id()
  const first = queue(b, key)
  assert.equal(first, queue(b, key))
  assert.equal(history().items.length, 1)
  assert.deepEqual(
    history().items[0].events.map((e) => e.kind),
    ["queued"],
  )
  assert.equal(history().items[0].reads, null)
  assert.equal(history().items[0].attempt_id, null)
  assert.equal(history().items[0].run_id, first.id)
  assert.equal(history({}, a).items.length, 0)
  assert.throws(() => history({ run_id: first.id }, a))
  assert.throws(() => dispatch(s, b, "swarmHistory", { limit: 26 }))
  assert.throws(() => history({ tenant_id: id() }))
  const cancel = () =>
    code(s, b, "a2a_code_cancel", { run_id: first.id, idempotency_key: id() })
  cancel()
  const cancelled = history().items[0]
  assert.equal(cancelled.reason, "requested")
  assert.equal(cancelled.events.length, 2)
  assert.ok(cancelled.events[1].occurred_at)
  cancel()
  assert.deepEqual(history().items[0], cancelled)
  const second = queue(b)
  queue(a)
  const page = history({ limit: 1 })
  assert.equal(page.items[0].compute_run_id, second.id)
  assert.ok(page.next_cursor)
  const third = queue(b)
  const older = history({ limit: 1, cursor: page.next_cursor })
  assert.deepEqual(older.items, [cancelled])
  assert.equal(older.next_cursor, null)
  assert.throws(() => history({ cursor: page.next_cursor }, a))
  second.state = "running"
  second.started = 1000
  second.lease = "hidden-lease"
  const legacy = history({ run_id: second.id }).items[0]
  assert.equal(legacy.coverage, "partial")
  assert.equal(legacy.attempt_id, null)
  assert.doesNotMatch(JSON.stringify(legacy), /hidden-lease/)
  expireRuns(s, 62000)
  expireRuns(s, 63000)
  const failed = history({ run_id: second.id }).items[0]
  assert.equal(failed.reason, "lease_expired")
  assert.deepEqual(
    failed.events.map((e) => e.kind),
    ["queued", "started", "failed"],
  )
  assert.equal(new Set(failed.events.map((e) => e.event_id)).size, 3)
  third.state = "running"
  third.started = Date.now()
  third.lease = id()
  third.attempt = id()
  bump(s)
  const interrupted = history({ run_id: third.id }).items[0]
  assert.equal(interrupted.reason, "access_changed")
  assert.equal(interrupted.attempt_id, third.attempt)
  assert.equal(third.lease, undefined)
  assert.throws(() => history({ cursor: page.next_cursor }))
  assert.deepEqual(history({ run_id: first.id }).items[0], cancelled)
  s.members[1].denies.push("compute.read")
  assert.throws(() => history({ run_id: second.id }))
  assert.deepEqual(history().items, [])
  s.members[1].denies.pop()
  withdraw(s, a, {
    id: release.id,
    digest: release.digest,
    reason: "Retired script",
  })
  assert.deepEqual(history().items, [])
})
test("tamper-evident event chain and portable API document", async () => {
  const { s, publish } = fixture()
  publish()
  let prev = "genesis"
  for (const e of s.events) {
    const { hash, ...value } = e
    assert.equal(value.prev, prev)
    assert.equal(digest(value), hash)
    prev = hash
  }
  const spec = openapi()
  assert.ok(Object.keys(spec.paths).length >= 28)
  await swagger.validate(spec as never)
})

test("failed reuse creates one private correction with no consumer text", () => {
  const { s, b, a, unit, publish, scope } = fixture()
  const r = publish()
  for (let i = 0; i < 2; i++) {
    const task = operate(s, b, {
      op: "task",
      unit,
      title: "Review",
      release: r.id,
    }) as { id: string }
    operate(s, b, {
      op: "finish",
      id: task.id,
      result: "Issue found",
      cancel: false,
    })
    receipt(s, b, r.id, task.id, false, "Private transaction record ABC")
  }
  const corrections = s.drafts.filter((d) => d.origin)
  assert.equal(corrections.length, 1)
  assert.ok(!JSON.stringify(corrections).includes("transaction record"))
  assert.ok(!privateRead(s, b, corrections[0]))
  assert.throws(() =>
    submit(s, a, {
      draft: corrections[0].id,
      etag: corrections[0].etag,
      scope,
      reviewer: b.member,
      evidence: "No changes to apply",
    }),
  )
  assert.equal(report(s, a, unit).at(-1)?.reuse, 0)
})
test("signed directory feed rejects stale input and cannot undo a local suspension", async () => {
  const { sign } = await import("node:crypto")
  const { synchronize } = await import("../src/directory.ts")
  const { s, unit, a } = fixture()
  const keys = generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  })
  const issuer = "https://id.example.invalid/realms/demo"
  const policy = {
    issuer,
    publicKey: keys.publicKey,
    mapping: { groupA: { unit, groups: ["oncall"], jobs: ["responder"] } },
  }
  const send = (revision: number, groups: string[]) => {
    const bytes = Buffer.from(
      JSON.stringify({
        tenant: s.id,
        issuer,
        revision,
        validUntil: Date.now() + 60000,
        entries: [{ subject: "holder", name: "Pat", enabled: true, groups }],
      }),
    )
    return synchronize(s, policy, bytes, sign(null, bytes, keys.privateKey))
  }
  send(1, ["groupA"])
  const m = s.members.at(-1)!
  assert.equal(m.seats[0].unit, unit)
  assert.throws(() => send(1, []))
  assert.throws(() =>
    synchronize(s, policy, Buffer.from("{}"), Buffer.alloc(64)),
  )
  operate(s, a, { op: "suspend", active: false, member: m.id })
  send(2, ["groupA"])
  assert.equal(m.active, false)
  send(3, [])
  assert.equal(m.disabled, true)
})

test("new enterprise is clean and signed imports resume without promoting legacy ACLs", async () => {
  const { provision, ingest } = await import("../src/onboarding.ts")
  const { sign } = await import("node:crypto")
  const issuer = "https://iam.example.invalid/realms/example"
  const s = provision(issuer, {
    tenant: id(),
    issuer,
    name: "Example",
    directory: "enterprise",
    separatePublisher: true,
    stewards: [
      { subject: "left", name: "Left" },
      { subject: "right", name: "Right" },
    ],
  })
  assert.equal(s.units.length, 209)
  assert.equal(s.drafts.length + s.releases.length + s.boards.length, 0)
  const { privateKey, publicKey } = generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  })
  const apply = (commit: boolean, body = "Approved on the old server") => {
    const row = { title: "Example", body, kind: "concept" }
    const bytes = Buffer.from(
      JSON.stringify({
        issuer,
        tenant: s.id,
        source: "legacy",
        items: ["left", "unmapped"].map((ownerSubject) => ({
          ...row,
          bodyDigest: digest(row),
          ref: ownerSubject + "/example",
          ownerSubject,
          version: "v2",
        })),
      }),
    )
    return ingest(
      s,
      issuer,
      publicKey,
      bytes,
      sign(null, bytes, privateKey),
      commit,
    )
  }
  assert.equal(apply(false).eligible, 1)
  assert.equal(s.drafts.length, 0)
  assert.equal(apply(true).applied, 1)
  assert.equal(apply(true).skipped, 1)
  assert.equal(apply(true).unmapped, 1)
  assert.throws(() => apply(true, "Overwritten after approval"))
  assert.equal(s.drafts.length, 1)
  assert.equal(projection(s, { member: s.members[1].id }).drafts.length, 0)
  assert.equal(s.releases.length, 0)
})
test("independent readers from two departments must qualify on a single job and membership", async () => {
  const { s, a, f, b, admin, publish, scope } = fixture()
  const finance = s.members[2].seats[0].unit
  const people = s.units.find(
    (u) => u.name.startsWith("People") && u.kind === "department",
  )!.id
  const role = (actor: Actor, unit: string, role: string) => {
    const grant = operate(s, a, {
      op: "grant",
      member: actor.member,
      unit,
      role,
      days: 30,
      reason: "authorized trial",
    }) as { id: string }
    if (role === "portfolio_reader")
      operate(s, admin, { op: "authorize", id: grant.id })
  }
  const cfo = { member: id() },
    cto = { member: id() },
    chro = { member: id() }
  for (const target of [cto, cfo, chro])
    s.members.push({
      id: target.member,
      name: "Executive",
      identity: id(),
      active: true,
      seats: [],
      denies: [],
    })
  role(cfo, finance, "portfolio_reader")
  role(chro, people, "portfolio_reader")
  role(cto, s.units[0].id, "portfolio_reader")
  role(f, people, "contributor")
  for (const unit of [finance, people]) {
    for (const kind of kinds) {
      const d = save(s, f, {
        title: "Department " + kind,
        body: kind === "script" ? recipe : "Procedure",
        kind,
        refs: [],
        project: kind === "script" ? 1 : undefined,
      })
      const snap = submit(s, f, {
        draft: d.id,
        etag: d.etag,
        scope: { ...scope, unit, responsible: unit },
        reviewer: b.member,
        evidence: "Test procedure",
      })
      if (kind === "script") await dispatch(s, b, "runChecks", snap)
      else
        evaluate(s, b, {
          ...snap,
          evidence: "Verified expected result",
          cases: [{ name: "behavior", base: true, pass: true }],
        })
      review(s, b, {
        ...snap,
        trialId: s.trials.at(-1)?.id,
        reason: "Checks passed",
        approve: true,
      })
      const r = get(s.releases, snap.id)
      assert.ok(canRead(s, cto, r))
      assert.equal(canRead(s, cfo, r), unit === finance)
      assert.equal(canRead(s, chro, r), unit === people)
      assert.ok(!canRead(s, admin, r))
      assert.ok(!executable(s, cto, r))
    }
  }
})

test("assistant model adapter sends only eligible evidence and never authorizes an action", async () => {
  const { answer } = await import("../src/assistant.ts")
  const { s, a, b, f, publish } = fixture()
  const r = publish("concept")
  const original = globalThis.fetch
  let request = ""
  try {
    globalThis.fetch = async (_input, init) => {
      request = String(init?.body)
      return Response.json({
        choices: [
          { message: { content: "Review the dependency reasoning [1]." } },
        ],
      })
    }
    const model = {
      name: "fixture",
      url: "https://model.example.invalid/chat/completions",
    }
    const reply = await answer(
      "Create a task from this concept",
      ground(s, b, "concept"),
      model,
    )
    assert.equal(reply.sources[0].title, r.title)
    assert.ok(request.includes(r.body))
    assert.ok(!request.includes(s.drafts[0].body))
    assert.ok(reply.suggest)
    assert.equal(s.tasks.length, 0)
    request = ""
    const hidden = await answer("concept", ground(s, f, "concept"), model)
    assert.equal(hidden.sources.length, 0)
    assert.equal(request, "")
    assert.ok(!request.includes(r.body))
  } finally {
    globalThis.fetch = original
  }
})
test("without visibility into the consuming unit, reuse disappears from reports", () => {
  const { s, a, b, unit, publish } = fixture(),
    r = publish()
  const finance = s.units.find(
    (u) => u.name === "Finance" || u.name.startsWith("Finance"),
  )!.id
  const task = operate(s, b, {
    op: "task",
    unit,
    title: "Trial",
    release: r.id,
  }) as { id: string }
  operate(s, b, {
    op: "finish",
    id: task.id,
    result: "Resolved",
    cancel: false,
  })
  receipt(s, b, r.id, task.id, true, "Verified task receipt")
  s.receipts[0].unit = finance
  assert.equal(report(s, a, unit).at(-1)!.crossDepartment, 1)
  const grant = s.grants.find(
    (g) => g.member === a.member && g.role === "reuse_viewer",
  )!
  grant.unit = unit
  const limited = report(s, a, unit).at(-1)!
  assert.equal(limited.reuse, 0)
  assert.equal(limited.crossDepartment, 0)
  assert.equal(limited.quality.firstPassRate, 1)
})

test("permission indexes stay request-local when a large directory loses its only verifier", () => {
  const { s, a, b } = fixture()
  while (s.members.length < 500) {
    const member = id()
    s.members.push({
      id: member,
      identity: member,
      name: "Member",
      active: true,
      seats: [],
      denies: [],
    })
  }
  const first = projection(s, a)
  assert.deepEqual(
    first.people?.filter((m) => m.reviewUnits.length).map((m) => m.id),
    [b.member],
  )
  const grant = s.grants.find(
    (g) => g.member === b.member && g.role === "verifier",
  )!
  operate(s, a, { op: "revoke", id: grant.id })
  assert.equal(
    projection(s, a).people?.filter((m) => m.reviewUnits.length).length,
    0,
  )
})
