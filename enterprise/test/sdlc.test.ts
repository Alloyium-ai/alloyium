import { marker } from "../src/revision.ts"
import { test } from "node:test"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import {
  canSeeProject,
  issuer,
  projectView,
  installation,
} from "../src/sdlc.ts"
import { example, identity } from "../src/seed.ts"

test("the SDLC panel is restricted to the original installation and live seats", () => {
  const unit = randomUUID()
  const users = ["alex", "reviewer"].map((username) => ({
    username,
    id: randomUUID(),
  }))
  const space = example(issuer, users, false, unit)
  const cfg = installation.parse({
    unit,
    tenant: space.id,
    subjects: users.map((u) => u.id),
  })
  for (const m of space.members) {
    const actor = { member: m.id }
    assert.ok(canSeeProject(space, actor, cfg))
    assert.ok(!canSeeProject(space, actor, { ...cfg, tenant: randomUUID() }))
    assert.ok(!canSeeProject(space, actor, { ...cfg, unit: randomUUID() }))
    assert.ok(!canSeeProject(space, { ...actor, delegation: {} as never }, cfg))
    m.denies.push("project.read")
    assert.ok(!canSeeProject(space, actor, cfg))
    m.denies = [space.units[0].id]
    assert.ok(!canSeeProject(space, actor, cfg))
    m.denies = []
    m.disabled = true
    assert.ok(!canSeeProject(space, actor, cfg))
    m.disabled = false
    m.identity = identity("https://another.example.test", users[0].id)
    assert.ok(!canSeeProject(space, actor, cfg))
  }
})

test("Forgejo integration only returns selected metadata from fixed endpoints", async () => {
  const sha = "ab".repeat(20)
  const sample = {
    title: "Check the rollback",
    number: 2,
    body: "internal",
    html_url: "https://untrusted.example.test",
    head: { sha },
    base: { ref: "main" },
  }
  const paths: string[] = []
  const view = await projectView(
    async (input, init) => {
      const url = new URL(String(input))
      assert.equal(url.origin, "http://forgejo:3000")
      assert.equal(init?.redirect, "error")
      assert.equal(
        new Headers(init?.headers).get("Authorization"),
        "token test",
      )
      paths.push(url.pathname)
      return Response.json([sample])
    },
    () => "test",
  )
  assert.equal(
    view.url,
    "http://forgejo.localhost:3000/alloyium/hello-alloyium",
  )
  assert.deepEqual(
    paths,
    ["issues", "pulls"].map(
      (p) => "/api/v1/repos/alloyium/hello-alloyium/" + p,
    ),
  )
  assert.deepEqual(view.issues, [{ title: sample.title, number: 2 }])
  assert.deepEqual(view.pulls, [
    { title: sample.title, number: 2, sha, base: "main" },
  ])
})

test("protocol errors, lost credentials, and invalid refs fail closed", async () => {
  for (const response of [
    () => Response.json({ error: "sensitive" }, { status: 403 }),
    () => Response.json([{ number: -1, title: "sensitive" }]),
    () =>
      Response.json([
        {
          number: 1,
          title: "sensitive",
          head: { sha: "../branch" },
          base: { ref: "main" },
        },
      ]),
    () => {
      throw Error("sensitive")
    },
  ]) {
    const view = await projectView(
      async () => response(),
      () => "secret",
    )
    assert.deepEqual(view, {
      url: "http://forgejo.localhost:3000/alloyium/hello-alloyium",
      unavailable: true,
    })
  }
})

test("integrated workspace accepts only a bot receipt on the current revision", async () => {
  const sha = "b".repeat(40)
  const sample = {
    number: 2,
    title: "Check",
    head: { sha },
    base: { ref: "main", sha, repo: { id: 1 } },
  }
  for (const [author, rev, expected] of [
    ["alex", sha, "waiting"],
    ["alloyium-review", "c".repeat(40), "waiting"],
    ["alloyium-review", sha, "posted"],
  ]) {
    const view = await projectView(
      async (input) =>
        Response.json(
          String(input).includes("/comments")
            ? [
                {
                  user: { login: author },
                  body: "untrusted text " + marker(1, 2, rev, "main", sha),
                },
              ]
            : [sample],
        ),
      () => "test",
      true,
    )
    assert.equal((view.pulls?.[0] as { review?: string })?.review, expected)
    assert.ok(!JSON.stringify(view).includes("untrusted text"))
  }
})
