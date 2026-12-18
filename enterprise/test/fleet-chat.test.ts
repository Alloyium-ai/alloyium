import assert from "node:assert/strict"
import { test } from "node:test"
import { randomUUID } from "node:crypto"
import { canChat, fleetChat } from "../src/fleet-chat.ts"
import { Fault } from "../src/model.ts"
import { example } from "../src/seed.ts"
import { issuer } from "../src/sdlc.ts"

test("chat requires the installation, live engineering membership and a human administrator", () => {
  const unit = randomUUID()
  const users = ["alex", "reviewer"].map((username) => ({
    username,
    id: randomUUID(),
  }))
  const s = example(issuer, users, false, unit)
  const cfg = { unit, tenant: s.id, subjects: users.map((u) => u.id) }
  const [admin, other] = s.members
  const actor = { member: admin.id }
  assert.ok(canChat(s, actor, cfg))
  assert.ok(!canChat(s, { member: other.id }, cfg))
  assert.ok(!canChat(s, { ...actor, delegation: {} as never }, cfg))
  assert.ok(!canChat(s, actor, { ...cfg, subjects: [randomUUID()] }))
  assert.ok(!canChat(s, actor, { ...cfg, tenant: randomUUID() }))
  assert.ok(!canChat(s, actor, { ...cfg, unit: randomUUID() }))
  admin.denies.push("fleet.chat")
  assert.ok(!canChat(s, actor, cfg))
  admin.denies = []
  admin.disabled = true
  assert.ok(!canChat(s, actor, cfg))
})

const member = randomUUID(),
  authorize = async () => member
const base = "http://a2a-portal:8900/api/"
const id = "portal-send-" + randomUUID()
const draft = {
  op: "send",
  target: "@docs",
  type: "request",
  send_mode: "chat",
  direct_encryption: "required",
  body: "Check the release notes.",
}
const entry = {
  id: "test",
  from: "docs",
  to: "a2a-portal",
  type: "reply",
  body: "Ready.",
  t: 123,
  kind: "dm",
  channel: "@a2a-portal",
  rendered_body: "private metadata",
}
function portal(overrides: Record<string, unknown> = {}) {
  const calls: Request[] = []
  const routes: Record<string, unknown> = {
    channels: {
      channels: [
        { kind: "local", name: "model" },
        { kind: "topic", name: "sdlc" },
        { kind: "topic", name: "../inbox" },
        { kind: "dm", name: "@docs" },
        { kind: "dm", name: "@a2a-portal" },
      ],
    },
    presence: {
      presence: [
        { id: "a2a-portal" },
        { id: "docs", online: true, host: "private metadata" },
        { id: "scout", online: false },
      ],
    },
    "send-status": {
      send: {
        agent_id: "a2a-portal",
        enabled: true,
        queue_enabled: true,
        outbox: { enabled: true },
      },
    },
    "channels/sdlc?limit=80": {
      messages: [
        { ...entry, channel: "sdlc", kind: "topic", to: "topic:sdlc" },
        entry,
        { ...entry, channel: "other", kind: "topic" },
      ],
    },
    "dm/docs?limit=80": {
      messages: [
        entry,
        {
          ...entry,
          from: "a2a-portal",
          to: "docs",
          channel: "@docs",
          id: "out",
        },
        { ...entry, from: "other", to: "docs" },
        { ...entry, to: "other" },
        { ...entry, kind: "topic" },
        { ...entry, body: { token: "private" } },
        null,
      ],
    },
    send: { ok: true, status: "queued", send_id: id, cwd: "private metadata" },
    ...overrides,
  }
  const request: typeof fetch = async (url, init) => {
    const req = new Request(url, init)
    calls.push(req)
    assert.ok(req.url.startsWith(base))
    assert.equal(req.redirect, "error")
    const data = routes[req.url.slice(base.length)]
    assert.ok(data)
    return data instanceof Response ? data : Response.json(data)
  }
  return { request, calls }
}
test("topics and portal DMs exclude unrelated traffic, other operators' metadata and local tools", async () => {
  const { request } = portal()
  const view = await fleetChat({ op: "view" }, authorize, request)
  assert.deepEqual(view, {
    options: [
      { target: "#sdlc" },
      { target: "@docs", online: true },
      { target: "@scout", online: false },
    ],
    target: "#sdlc",
    enabled: true,
    messages: [
      { id: "test", from: "docs", type: "reply", body: "Ready.", t: 123 },
    ],
    delivery: undefined,
  })
  const dm = await fleetChat(
    { op: "view", target: "@docs" },
    authorize,
    request,
  )
  assert.ok(dm.messages)
  assert.deepEqual(
    dm.messages.map((m) => m.id),
    ["test", "out"],
  )
  assert.doesNotMatch(JSON.stringify(dm), /private/)
  const missing = await fleetChat(
    { op: "view", target: "@gone" },
    authorize,
    request,
  )
  assert.ok("target" in missing && missing.target === null)
})
test("publishing uses the authorized member, exact destination and only the requested settings", async () => {
  const { request, calls } = portal()
  assert.deepEqual(await fleetChat(draft, authorize, request), {
    status: "queued",
    id,
  })
  const sends = calls.filter((c) => c.method === "POST")
  assert.equal(sends.length, 1)
  const req = sends[0]
  assert.equal(req.url, base + "send")
  assert.equal(req.headers.get("X-Portal-Operator"), member)
  assert.equal(req.headers.get("cookie"), null)
  assert.equal(req.headers.get("X-Portal-Role"), null)
  const { target, op, ...settings } = draft
  assert.deepEqual(await req.json(), { ...settings, to: target })
  const reader = portal({
    ["send-status?send_id=" + id]: {
      delivery: "published",
      secret: "private",
      send: { enabled: false },
    },
  })
  const view = await fleetChat(
    { op: "view", tracking: id },
    authorize,
    reader.request,
  )
  assert.ok("delivery" in view && view.delivery === "published")
  assert.doesNotMatch(JSON.stringify(view), /private/)
})
test("rejects spoofed, unavailable and malformed destinations and settings before publishing", async () => {
  const { request, calls } = portal()
  for (const change of [
    { operator: "admin" },
    { target: "@a2a-portal" },
    { target: "@unknown" },
    { target: "@../admin" },
    { target: "#model" },
    { target: "#sdlc" },
    { body: " " },
    { body: "api_key=abcdefg" },
    { type: "launch" },
    { send_mode: "anything" },
    { direct_encryption: "never" },
  ]) {
    await assert.rejects(fleetChat({ ...draft, ...change }, authorize, request))
  }
  await assert.rejects(
    fleetChat({ op: "view", tracking: "../other" }, authorize, request),
  )
  assert.ok(!calls.some((c) => c.method === "POST"))
})
test("transport limits apply to directory names and UTF-8 bytes before queueing", async () => {
  const name = "a".repeat(64)
  const { request, calls } = portal({
    channels: { channels: [{ kind: "topic", name: name + "x" }] },
    presence: { presence: [{ id: name }, { id: name + "x" }] },
    ["dm/" + name + "?limit=80"]: { messages: [] },
  })
  const target = "@" + name
  const view = await fleetChat({ op: "view" }, authorize, request)
  assert.ok("options" in view)
  assert.deepEqual(view.options, [{ target, online: false }])
  const body = "界".repeat(2730) + "ab"
  assert.equal(Buffer.byteLength(body), 8192)
  await fleetChat({ ...draft, target, body }, authorize, request)
  const count = calls.length
  for (const change of [
    { target: target + "x" },
    { target: "#" + name + "x" },
    { body: body + "c" },
    { body: "界".repeat(3000) },
  ]) {
    await assert.rejects(
      fleetChat({ ...draft, target, ...change }, authorize, request),
    )
  }
  assert.equal(calls.length, count)
  const wrapped = portal({ send: new Response("private", { status: 413 }) })
  await assert.rejects(fleetChat(draft, authorize, wrapped.request), {
    status: 422,
    message: /Shorten the message/,
  })
})

test("access is checked again after directory and history requests", async () => {
  for (const command of [draft, { op: "view" }]) {
    const { request, calls } = portal()
    let checks = 0
    await assert.rejects(
      fleetChat(
        command,
        async () => (++checks === 1 ? member : "changed"),
        request,
      ),
      { status: 403 },
    )
    assert.equal(checks, 2)
    assert.ok(!calls.some((c) => c.method === "POST"))
  }
  const { request, calls } = portal()
  await assert.rejects(
    fleetChat(
      draft,
      async () => {
        throw new Fault("Forbidden", 403)
      },
      request,
    ),
    { status: 403 },
  )
  assert.equal(calls.length, 0)
})
test("fail closed on a disabled outbox and never relay errors or automatically repeat an ambiguous send", async () => {
  const offline = portal({ "send-status": { send: { enabled: false } } })
  await assert.rejects(fleetChat(draft, authorize, offline.request), {
    status: 503,
  })
  assert.ok(!offline.calls.some((c) => c.method === "POST"))
  for (const status of [403, 503]) {
    const { request, calls } = portal({
      send: new Response("private failure", { status }),
    })
    await assert.rejects(fleetChat(draft, authorize, request), (e: Error) => {
      assert.doesNotMatch(e.message, /private/)
      assert.match(e.message, status === 403 ? /refused/ : /unconfirmed/)
      return true
    })
    assert.equal(calls.filter((c) => c.method === "POST").length, 1)
  }
})
