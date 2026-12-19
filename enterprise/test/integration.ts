// Use only against a disposable installation. This process creates and deletes its own test tenants.
import { Pool } from "pg"
import assert from "node:assert/strict"
import { generateKeyPairSync } from "node:crypto"
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js"
import { setTimeout as wait } from "node:timers/promises"
import { example } from "../src/seed.ts"
import { access, connect, transaction, scoped, tenants } from "../src/store.ts"
import { get, hash, id, must, token } from "../src/model.ts"
import { dispatch } from "../src/actions.ts"
import {
  reconcileProjects,
  projectView,
  operateProject,
} from "../src/projects.ts"
import { submit, review } from "../src/knowledge.ts"
import { operate } from "../src/workspace.ts"
import { catalogDigest } from "../src/compute.ts"
import { historyQuery, swarmHistory } from "../src/history.ts"
import { envelope } from "../src/agent.ts"
import { backup, restore } from "../src/transfer.ts"

function testDatabase() {
  if (process.env.DISPOSABLE_TEST === "compose") {
    const { database, password } = JSON.parse(
      readFileSync("/state/admin/bootstrap.json", "utf8"),
    )
    const application = new URL(database)
    application.username = "alloyium"
    application.password = password
    process.env.DATABASE_URL = application.href
    return database as string
  }
  must(
    process.env.DISPOSABLE_TEST === "yes" &&
      process.env.ADMIN_DATABASE_URL &&
      process.env.DATABASE_URL,
  )
  return process.env.ADMIN_DATABASE_URL
}
const admin = new Pool({ connectionString: testDatabase() })
const db = connect()
delete process.env.ADMIN_DATABASE_URL
delete process.env.DATABASE_URL
const users = ["alex", "reviewer", "finance"].map((username) => ({
  username,
  id: id(),
}))
const s = example("test", users),
  other = example("test", users)
const [a, b] = s.members.map((m) => ({ member: m.id }))
const draft = s.drafts.find((d) => d.kind === "script")!,
  unit = s.members[0].seats[0].unit
const candidate = submit(s, a, {
  draft: draft.id,
  etag: draft.etag,
  scope: {
    unit,
    responsible: unit,
    groups: [],
    jobs: [],
    visibility: "restricted",
    descendants: true,
  },
  reviewer: b.member,
  evidence: "Known fixture with one blocker",
})
await dispatch(s, b, "runChecks", candidate)
review(s, b, {
  ...candidate,
  approve: true,
  trialId: s.trials.at(-1)?.id,
  reason: "Pinned read recipe matched",
})
const { privateKey, publicKey } = generateKeyPairSync("ed25519", {
  publicKeyEncoding: { type: "spki", format: "pem" },
  privateKeyEncoding: { type: "pkcs8", format: "pem" },
})
const agent = (
  operate(s, b, { op: "register", name: "test", publicKey }) as { id: string }
).id
const task = (
  operate(s, b, {
    op: "task",
    unit,
    title: "test task",
    agent,
    release: candidate.id,
  }) as { id: string }
).id
const delegation = (
  operate(s, b, {
    op: "delegate",
    units: [unit],
    purpose: "inspect blockers",
    resources: [candidate.id],
    minutes: 10,
    task,
    actions: [
      "learning.propose",
      "task.complete",
      "compute.read",
      "script.run",
      "knowledge.read",
      "knowledge.discover",
    ],
  }) as { id: string }
).id
const dir = mkdtempSync(join(tmpdir(), "alloyium-trial-")),
  keyFile = join(dir, "key"),
  path = join(dir, "client.json")
const origin = process.env.TEST_ORIGIN ?? "http://localhost:8080"
const client = new Client({ name: "verify", version: "1" })
// Mint disposable browser sessions only in this test database. Exercise the
// HTTP session, origin, CSRF, tenant selection and authorization checks.
const sessions: string[] = []
async function browser(subject: string, tenant: string) {
  const cookie = token(),
    csrf = token()
  sessions.push(hash(cookie))
  await db.query(
    "INSERT INTO sessions(key,subject,data,expires) VALUES($1,$2,$3,now()+interval '2 minutes')",
    [hash(cookie), subject, { tenant, csrf, login: Date.now() }],
  )
  const name =
    new URL(origin).protocol === "https:" ? "__Host-alloyium" : "alloyium-local"
  return (body: object, nonce = csrf) =>
    fetch(origin + "/api/swarmHistory", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Origin: new URL(origin).origin,
        Cookie: name + "=" + cookie,
        "X-CSRF-Token": nonce,
      },
      body: JSON.stringify(body),
    })
}
try {
  for (const tenant of [s, other])
    await transaction(admin, async (c) => {
      await scoped(c, tenant.id)
      await c.query("INSERT INTO spaces VALUES($1,$2)", [tenant.id, tenant])
      for (const m of tenant.members)
        await c.query("INSERT INTO directory VALUES($1,$2)", [
          m.identity,
          tenant.id,
        ])
    })
  assert.equal((await tenants(db, s.members[0].identity)).length, 2)
  assert.equal((await db.query("SELECT * FROM spaces")).rowCount, 0)
  await access(db, s.id, async (space, c) => {
    assert.equal((await c.query("SELECT * FROM spaces")).rowCount, 1)
    assert.equal(
      (await c.query("SELECT * FROM spaces WHERE id=$1", [other.id])).rowCount,
      0,
    )
    assert.equal(
      (await c.query("UPDATE spaces SET data=data WHERE id=$1", [other.id]))
        .rowCount,
      0,
    )
    assert.equal(space.releases.length, 1)
  })
  await access(db, other.id, (second) =>
    assert.equal(second.releases.length, 0),
  )
  console.log("Two organizations, RLS, collision and membership checks passed")
  // Import an existing project and race two independent editors on the
  // original version. Row locking must allow exactly one of them to commit.
  const projectId = await access(db, s.id, (space) => {
    reconcileProjects(space, {
      source: "trial",
      unit,
      projects: [{ id: 14, name: "Readiness", updated: Date.UTC(2015, 1, 1) }],
      epics: [{ id: 99, projectId: 14, title: "Replay", state: "Open" }],
    })
    return space.portfolio!.projects.find((p) => p.source === "trial")!.id
  })
  const competing = await Promise.allSettled(
    ["Primary", "Alternate"].map((body) =>
      access(db, s.id, (space) =>
        operateProject(space, a, "projectNote", {
          id: projectId,
          version: 1,
          kind: "decision",
          body,
        }),
      ),
    ),
  )
  assert.equal(competing.filter((r) => r.status === "fulfilled").length, 1)
  const rejected = competing.find((r) => r.status === "rejected")
  assert.equal(rejected?.reason.status, 409)
  const decision = await access(
    db,
    s.id,
    (space) => {
      const view = projectView(space, b, projectId)
      assert.equal(view.version, 2)
      assert.equal(view.epics[0].externalId, 99)
      assert.ok(view.latestDecision)
      return view.latestDecision
    },
    false,
  )
  await access(
    db,
    other.id,
    (second) =>
      assert.throws(() =>
        projectView(second, { member: second.members[0].id }, projectId),
      ),
    false,
  )
  console.log(
    "Project import, competing edits, cross-reader recovery and tenant isolation passed",
  )
  const request = (data: object) =>
    fetch(origin + "/api/agent", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    })
  const worker = generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  })
  const grant = await access(db, s.id, (space) => {
    const registered = operate(space, a, {
      op: "register",
      name: "Recovery worker",
      publicKey: worker.publicKey,
    }) as { id: string }
    const assigned = operate(space, a, {
      op: "task",
      unit,
      projectId,
      title: "Owner instructions",
      agent: registered.id,
    }) as { id: string }
    const grant = operate(space, a, {
      op: "delegate",
      task: assigned.id,
      units: [unit],
      resources: [projectId],
      actions: ["project.read", "project.checkpoint", "task.complete"],
      purpose: "Recover project",
      minutes: 5,
    }) as { id: string }
    return { id: grant.id, task: assigned.id }
  })
  const signed = (op: string, body = {}) =>
    request(envelope(s.id, grant.id, op, body, worker.privateKey))
  const initial = await signed("projectBrief")
  assert.equal(initial.status, 200)
  const brief = await initial.json()
  assert.equal(brief.id, projectId)
  assert.equal(brief.latestDecision.id, decision.id)
  assert.equal(brief.epics[0].title, "Replay")
  assert.ok(!JSON.stringify(brief).includes("Owner instructions"))
  const handoff = {
    kind: "handoff",
    version: brief.version,
    body: "Confirm replay totals.",
  }
  assert.equal((await signed("projectCheckpoint", handoff)).status, 200)
  assert.equal((await signed("projectCheckpoint", handoff)).status, 409)
  assert.equal(
    (await signed("finish", { id: grant.task, result: "Private result" }))
      .status,
    200,
  )
  assert.equal((await signed("projectBrief")).status, 404)
  await access(
    db,
    s.id,
    (space) => {
      const shared = projectView(space, b, projectId)
      assert.equal(shared.latestHandoff?.body, handoff.body)
      assert.ok(!JSON.stringify(shared).includes("Private result"))
    },
    false,
  )
  console.log(
    "Signed project brief, checkpoint, conflict and task closure passed",
  )
  const proof = envelope(s.id, delegation, "query", {}, privateKey)
  assert.equal((await request(proof)).status, 200)
  assert.equal((await request(proof)).status, 404)
  assert.equal((await request({ ...proof, tenant: other.id })).status, 404)
  writeFileSync(keyFile, privateKey, { mode: 0o600 })
  writeFileSync(
    path,
    JSON.stringify({ origin, tenant: s.id, delegation, keyFile }),
    { mode: 0o600 },
  )
  await client.connect(
    new StdioClientTransport({
      command: process.execPath,
      args: ["src/mcp.ts", path],
    }),
  )
  assert.equal((await client.listTools()).tools.length, 4)
  async function call(name: string, args: object) {
    const result = await client.callTool({
      name: "a2a_code_" + name,
      arguments: { ...args },
    })
    assert.ok(!result.isError, name)
    return result.structuredContent as Record<string, unknown>
  }
  const search = await call("search", { query: "", detail: "summary" })
  assert.equal(search.catalog_digest, catalogDigest)
  const payload = {
    catalog_digest: catalogDigest,
    inputs: { project_id: 1, epic_id: 1 },
    program: {
      mode: "verified",
      revision_ref: candidate.id,
      manifest_digest: candidate.digest,
    },
    idempotency_key: id(),
  }
  const run = await call("run", payload)
  const replay = await call("run", payload)
  assert.equal(replay.run_id, run.run_id)
  let status = run
  for (
    let n = 0;
    n < 24 && ["queued", "running"].includes(String(status.state));
    n++
  ) {
    await wait(350)
    status = await call("status", { run_id: run.run_id })
  }
  assert.equal(status.state, "succeeded")
  assert.deepEqual(status.report, {
    examined: 2,
    blocked: [{ task: 1, by: [2] }],
  })
  assert.ok(status.evidence_ref)
  await access(
    db,
    s.id,
    (space) => {
      const discoveries = space.drafts.filter(
        (d) => d.learning?.source === "report",
      )
      assert.equal(discoveries.length, 1)
      assert.equal(discoveries[0].owner, b.member)
      assert.deepEqual(discoveries[0].refs, [candidate.id])
      assert.ok(!JSON.stringify(discoveries).includes("epic_id"))
    },
    false,
  )
  console.log(
    "Signed agent replay defense, end-to-end MCP read and private report discovery passed",
  )
  const owner = await browser(s.members[1].identity, s.id)
  const author = await browser(s.members[0].identity, s.id)
  const second = await browser(s.members[1].identity, other.id)
  const filter = { task_id: task, run_id: delegation }
  assert.equal((await owner(filter, "invalid")).status, 403)
  assert.equal((await owner({ ...filter, tenant_id: other.id })).status, 422)
  assert.equal((await author(filter)).status, 404)
  assert.equal((await second(filter)).status, 404)
  assert.equal(
    (
      await request(
        envelope(s.id, delegation, "swarmHistory", filter, privateKey),
      )
    ).status,
    404,
  )
  const response = await owner(filter)
  assert.equal(response.status, 200)
  const history = await response.json()
  assert.equal(history.items.length, 1)
  const item = history.items[0]
  assert.equal(item.parent_task_id, task)
  assert.equal(item.run_id, delegation)
  assert.equal(item.compute_run_id, run.run_id)
  assert.equal(item.reads, status.calls)
  assert.equal(item.evidence_ref, status.evidence_ref)
  assert.ok(item.attempt_id)
  assert.equal(item.harness_digest, null)
  assert.deepEqual(
    item.events.map((event: { kind: string }) => event.kind),
    ["queued", "started", "succeeded"],
  )
  assert.deepEqual(await (await owner(filter)).json(), history)
  assert.doesNotMatch(
    JSON.stringify(history),
    /inspect blockers|blocked|lease|signature|resources/,
  )
  const sibling = await call("run", { ...payload, idempotency_key: id() })
  assert.notEqual(sibling.run_id, run.run_id)
  let next = sibling
  for (
    let n = 0;
    n < 24 && ["queued", "running"].includes(String(next.state));
    n++
  ) {
    await wait(350)
    next = await call("status", { run_id: sibling.run_id })
  }
  assert.equal(next.state, "succeeded")
  const together = await (await owner(filter)).json()
  assert.equal(together.items.length, 2)
  assert.equal(together.items[0].run_id, delegation)
  assert.equal(together.items[0].task_id, sibling.run_id)
  assert.ok(together.items[0].attempt_id)
  assert.notEqual(together.items[0].attempt_id, item.attempt_id)
  assert.deepEqual(together.items[1], item)
  console.log(
    "Owner-only authenticated history matched the persisted MCP report",
  )
  const key = Buffer.from(id().replaceAll("-", ""))
  const data = await backup(db, s.id, key)
  const corrupted = Buffer.from(data)
  corrupted[corrupted.length - 1] ^= 1
  assert.throws(() => restore(corrupted, key))
  const restored = restore(data, key)
  assert.equal(get(restored.releases, candidate.id).digest, candidate.digest)
  assert.equal(restored.delegations.length, 0)
  assert.deepEqual(projectView(restored, b, projectId).latestDecision, decision)
  assert.deepEqual(
    swarmHistory(restored, b, historyQuery.parse(filter)),
    together,
  )
  await access(db, s.id, (space) =>
    operate(space, a, { op: "suspend", active: false, member: b.member }),
  )
  assert.equal((await client.listTools()).tools.length, 0)
  assert.equal((await owner(filter)).status, 404)
  assert.equal(
    (await request(envelope(s.id, delegation, "query", {}, privateKey))).status,
    404,
  )
  console.log(
    "Authenticated snapshot, tamper detection and mid-session revocation passed",
  )
} finally {
  await client.close()
  await db.query("DELETE FROM sessions WHERE key=ANY($1::text[])", [sessions])
  for (const tenant of [s, other])
    await transaction(admin, async (c) => {
      await scoped(c, tenant.id)
      await c.query("DELETE FROM directory WHERE tenant=$1", [tenant.id])
      await c.query("DELETE FROM spaces WHERE id=$1", [tenant.id])
    })
  await Promise.all([db.end(), admin.end()])
  rmSync(dir, { recursive: true, force: true })
}
