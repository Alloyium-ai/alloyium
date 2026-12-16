import { EventEmitter } from "node:events"
import { test } from "node:test"
import assert from "node:assert/strict"
import type { Pool } from "pg"
import { coalesce, projectView } from "../src/sdlc.ts"
import { marker } from "../src/revision.ts"
import { example } from "../src/seed.ts"
import { id, type Run } from "../src/model.ts"
import { dispatch } from "../src/actions.ts"
import { expireRuns, processTenants } from "../src/compute.ts"
import { connect, transaction } from "../src/store.ts"

function seed() {
  return example(
    "https://issuer.example",
    ["alex", "reviewer"].map((username) => ({ username, id: id() })),
  )
}
test("rollback failure preserves the primary exception and evicts the client", async () => {
  const original = Error("primary")
  let discard = false
  const fake = {
    connect: async () =>
      Object.assign(new EventEmitter(), {
        query: async (q: string) => {
          if (q === "ROLLBACK") throw Error("cleanup")
        },
        release: (bad: boolean) => {
          discard = bad
        },
      }),
  } as unknown as Pool
  await assert.rejects(
    transaction(fake, async () => {
      throw original
    }),
    (e) => e === original,
  )
  assert.ok(discard)
  const old = process.env.DATABASE_URL
  process.env.DATABASE_URL = "postgresql://localhost/unused"
  const db = connect()
  try {
    assert.doesNotThrow(() => db.emit("error", Error("idle"), {} as never))
  } finally {
    await db.end()
    if (old === undefined) delete process.env.DATABASE_URL
    else process.env.DATABASE_URL = old
  }
})
test("disconnects during work are handled until release and prevent commit", async () => {
  const statements: string[] = []
  let discarded = false
  const client = Object.assign(new EventEmitter(), {
    query: async (sql: string) => statements.push(sql),
    release: (bad: boolean) => {
      discarded = bad
    },
  })
  const db = { connect: async () => client } as unknown as Pool
  const fault = Error("lost")
  await assert.rejects(
    transaction(db, async () => {
      client.emit("error", fault)
      client.emit("error", Error("duplicate"))
    }),
    (e) => e === fault,
  )
  assert.deepEqual(statements, ["BEGIN", "ROLLBACK"])
  assert.ok(discarded)
  assert.equal(client.listenerCount("error"), 0)
  assert.equal(await transaction(db, async () => "ok"), "ok")
  assert.ok(!discarded)
  assert.equal(client.listenerCount("error"), 0)
})
test("a broken tenant and a failed job do not prevent the remaining work", async () => {
  const calls: string[] = []
  await processTenants(
    [{ tenant: "a" }, { tenant: "b" }, { tenant: "c" }],
    async (tenant) => {
      if (tenant === "a") throw Error("tenant")
      return ["1", "2"]
    },
    async (tenant, ref) => {
      if (tenant === "b" && ref === "1") throw Error("job")
      calls.push(tenant + ref)
    },
  )
  assert.deepEqual(calls, ["b2", "c1", "c2"])
})
test("compute lease starts at execution and terminal failures are recorded once", () => {
  const s = seed()
  const run = {
    id: id(),
    state: "running",
    time: 1,
    started: 90000,
    actor: { member: s.members[0].id },
    revision: id(),
  } as Run
  s.runs.push(run)
  expireRuns(s, 93000)
  assert.equal(run.state, "running")
  expireRuns(s, 151000)
  expireRuns(s, 152000)
  assert.equal(run.finished, 151000)
  assert.equal(run.state, "failed")
  assert.equal(
    s.events.filter(
      (e) => e.ref === run.id && e.action === "compute.failed.lease_expired",
    ).length,
    1,
  )
})
test("settings round-trip, self mode, owner-only updates and explicit reset", () => {
  const s = seed()
  const a = { member: s.members[0].id }
  const unit = s.members[0].seats[0].unit
  const execution = {
    backend: "pi",
    endpoint: "local",
    model: "small",
    effort: "high",
  }
  const t = dispatch(s, a, "task", {
    title: "Own this",
    unit,
    development_mode: "self",
    execution,
  }) as (typeof s.tasks)[number]
  assert.equal(t.development_mode, "self")
  assert.deepEqual(t.execution, execution)
  assert.throws(() =>
    dispatch(s, { member: s.members[1].id }, "taskSettings", {
      id: t.id,
      execution: null,
    }),
  )
  assert.throws(() =>
    dispatch(s, a, "taskSettings", {
      id: t.id,
      execution: { endpoint: "https://bad.example" },
    }),
  )
  dispatch(s, a, "taskSettings", { id: t.id, development_mode: "queued" })
  assert.deepEqual(t.execution, execution)
  dispatch(s, a, "taskSettings", { id: t.id, execution: null })
  assert.equal(t.execution, null)
})
test("the workspace rejects an old target or a legacy marker, then finds a current receipt on page two", async () => {
  const sha = "a".repeat(40),
    base = "b".repeat(40)
  const pr = {
    number: 4,
    title: "Review",
    head: { sha },
    base: { ref: "stable", sha: base, repo: { id: 6 } },
  }
  let calls = 0
  let found = false
  const comment = (body: string) => ({
    user: { login: "alloyium-review" },
    body,
  })
  const view = () =>
    projectView(
      async (input) => {
        calls++
        const url = String(input)
        if (url.includes("/pulls?")) return Response.json([pr])
        if (url.includes("page=1"))
          return Response.json([
            comment("<!-- alloyium-review:" + sha + " -->"),
            ...Array(49).fill(comment(marker(6, 4, sha, "main", base))),
          ])
        return Response.json(
          found && url.includes("page=2")
            ? [comment(marker(6, 4, sha, "stable", base))]
            : [],
        )
      },
      () => "test",
      true,
    )
  const load = coalesce(view)
  const results = await Promise.all(Array.from({ length: 20 }, () => load()))
  assert.equal(calls, 4)
  assert.ok(results.every((r) => (r.pulls?.[0] as any).review === "waiting"))
  found = true
  assert.equal(((await view()).pulls?.[0] as any).review, "posted")
})
