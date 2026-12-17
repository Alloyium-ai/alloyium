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
import { get, id, must } from "../src/model.ts"
import { dispatch } from "../src/actions.ts"
import { submit, review } from "../src/knowledge.ts"
import { operate } from "../src/workspace.ts"
import { catalogDigest } from "../src/compute.ts"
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
  const request = (data: object) =>
    fetch(origin + "/api/agent", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    })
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
  const run = await call("run", {
    catalog_digest: catalogDigest,
    inputs: { project_id: 1, epic_id: 1 },
    program: {
      mode: "verified",
      revision_ref: candidate.id,
      manifest_digest: candidate.digest,
    },
    idempotency_key: id(),
  })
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
  const key = Buffer.from(id().replaceAll("-", ""))
  const data = await backup(db, s.id, key)
  const corrupted = Buffer.from(data)
  corrupted[corrupted.length - 1] ^= 1
  assert.throws(() => restore(corrupted, key))
  const restored = restore(data, key)
  assert.equal(get(restored.releases, candidate.id).digest, candidate.digest)
  assert.equal(restored.delegations.length, 0)
  await access(db, s.id, (space) =>
    operate(space, a, { op: "suspend", active: false, member: b.member }),
  )
  assert.equal((await client.listTools()).tools.length, 0)
  assert.equal(
    (await request(envelope(s.id, delegation, "query", {}, privateKey))).status,
    404,
  )
  console.log(
    "Authenticated snapshot, tamper detection and mid-session revocation passed",
  )
} finally {
  await client.close()
  for (const tenant of [s, other])
    await transaction(admin, async (c) => {
      await scoped(c, tenant.id)
      await c.query("DELETE FROM directory WHERE tenant=$1", [tenant.id])
      await c.query("DELETE FROM spaces WHERE id=$1", [tenant.id])
    })
  await Promise.all([db.end(), admin.end()])
  rmSync(dir, { recursive: true, force: true })
}
