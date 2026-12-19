import assert from "node:assert/strict"
import { generateKeyPairSync } from "node:crypto"
import { once } from "node:events"
import { mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { createServer } from "node:http"
import { tmpdir } from "node:os"
import { join } from "node:path"
import test from "node:test"
import { fileURLToPath } from "node:url"
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js"
import { dispatch, type Action } from "../src/actions.ts"
import { authenticate, envelope } from "../src/agent.ts"
import { review, submit } from "../src/knowledge.ts"
import { Fault, get, id, type Task } from "../src/model.ts"
import { example } from "../src/seed.ts"
import { projectPortfolio, projectView } from "../src/projects.ts"
import { tick } from "../src/workspace.ts"
import type { projectBrief } from "../src/project-worker.ts"

function fixture() {
  const s = example(
    "test",
    ["alex", "reviewer", "finance"].map((username) => ({ id: id(), username })),
  )
  const [owner, reviewer, outsider] = s.members.map(({ id }) => ({
    member: id,
  }))
  const unit = s.members[0].seats[0].unit
  const create = (name: string) =>
    (
      dispatch(s, owner, "projectCreate", {
        name,
        unit,
        goal: "Verify a clean installation",
        next: "Check the report",
      }) as { id: string }
    ).id
  const projectId = create("Installer")
  const other = create("Separate project")
  const { publicKey, privateKey } = generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  })
  const agent = (
    dispatch(s, owner, "register", {
      name: "Installer agent",
      publicKey,
    }) as { id: string }
  ).id
  const fields = { title: "Private task title", agent, unit, projectId }
  const task = dispatch(s, owner, "task", fields) as Task
  const grant = {
    task: task.id,
    units: [unit],
    actions: ["project.read", "project.checkpoint", "task.complete"],
    resources: [projectId],
    minutes: 5,
    purpose: "Private delegation purpose",
  }
  function delegate(changes = {}) {
    const { id: delegation } = dispatch(s, owner, "delegate", {
      ...grant,
      ...changes,
    }) as { id: string }
    function signed(op: Action, body: object = {}) {
      const request = envelope(s.id, delegation, op, body, privateKey)
      const { actor, data } = authenticate(s, request)
      return dispatch(s, actor, data.op as Action, data.body)
    }
    return {
      signed,
      delegation,
      brief: () => signed("projectBrief") as ReturnType<typeof projectBrief>,
    }
  }
  const project = () => projectView(s, owner, projectId)
  return {
    s,
    owner,
    reviewer,
    outsider,
    unit,
    agent,
    projectId,
    other,
    project,
    fields,
    task,
    delegate,
    privateKey,
  }
}

test("a signed worker rehydrates just its linked project across sessions and appends versioned team updates", () => {
  const { s, owner, projectId, other, project, task, delegate, reviewer } =
    fixture()
  const { signed, brief } = delegate()
  const before = brief()
  assert.equal(before.id, projectId)
  assert.ok(before.canCheckpoint)
  assert.equal(before.next, "Check the report")
  assert.ok(!JSON.stringify(before).includes(other))
  assert.doesNotMatch(
    JSON.stringify(before),
    /Private task title|Private delegation purpose/,
  )
  const note = {
    version: before.version,
    kind: "handoff",
    body: "Check the signed artifact before testing.",
  }
  signed("projectCheckpoint", note)
  assert.throws(() => signed("projectCheckpoint", note), { status: 409 })
  const latest = projectView(s, reviewer, projectId).notes.at(-1)!
  assert.equal(latest.agent, "Installer agent")
  assert.equal(latest.body, note.body)
  assert.throws(() =>
    signed("projectCheckpoint", {
      ...note,
      version: project().version,
      body: "password: example-do-not-save",
    }),
  )
  const state = structuredClone(s)
  const query = dispatch(
    state,
    { member: owner.member, delegation: state.delegations[0] },
    "query",
    {},
  ) as { projectBrief: typeof before; task: Task }
  assert.deepEqual(query.projectBrief, brief())
  assert.equal(query.task.projectId, projectId)
  assert.equal(query.projectBrief.notes.at(-1)?.body, note.body)
  assert.ok(!("portfolio" in query))
  assert.ok(!("canEdit" in query.projectBrief))
  assert.ok(!("dependsOn" in query.projectBrief))
  const privateResult = "Private outcome"
  signed("finish", { id: task.id, result: privateResult })
  assert.throws(() => brief())
  assert.throws(() =>
    signed("projectCheckpoint", { ...note, version: project().version }),
  )
  const record = JSON.stringify(project())
  assert.doesNotMatch(
    record,
    /Private task title|Private delegation purpose|Private outcome/,
  )
  assert.ok(!record.includes(task.id))
  for (const action of ["created", "delegated", "completed"])
    assert.match(record, new RegExp("linked task was " + action))
})

test("project rights require an exact resource, task and unit, and never authorize a second project or a decision", () => {
  const {
    s,
    owner,
    outsider,
    unit,
    other,
    fields,
    projectId,
    project,
    delegate,
  } = fixture()
  const wrong = s.members[2].seats[0].unit
  assert.throws(() =>
    dispatch(s, outsider, "task", { ...fields, agent: undefined, unit: wrong }),
  )
  assert.throws(() =>
    dispatch(s, owner, "task", { ...fields, projectId: id() }),
  )
  assert.throws(() => delegate({ resources: [other] }))
  assert.throws(() => delegate({ resources: [projectId, other] }))
  assert.throws(() => delegate({ units: [s.units[0].id] }))
  assert.throws(() => delegate({ actions: ["task.complete"] }))
  assert.throws(() => delegate({ actions: ["project.checkpoint"] }))
  assert.equal(s.delegations.length, 0)
  const { signed, brief } = delegate()
  assert.equal(s.delegations[0].units[0], unit)
  const note = {
    version: project().version,
    kind: "progress",
    body: "Review passed.",
  }
  assert.throws(() => signed("projectBrief", { id: other }))
  assert.throws(() =>
    signed("projectEdit", { id: other, version: 1, state: "paused" }),
  )
  assert.throws(() => signed("projectNote", { id: projectId, ...note }))
  assert.throws(() => signed("projectCheckpoint", { ...note, id: other }))
  assert.throws(() =>
    signed("projectCheckpoint", { ...note, kind: "decision" }),
  )
  assert.throws(() => signed("projectCheckpoint", { ...note, release: id() }))
  assert.throws(() => dispatch(s, owner, "projectBrief", {}))
  assert.throws(() => dispatch(s, owner, "projectCheckpoint", note))
  s.members[0].denies.push(projectId)
  assert.throws(() => brief())
  assert.throws(() => signed("projectCheckpoint", note))
  assert.throws(() => signed("query"))
  assert.ok(
    !JSON.stringify(
      (dispatch(s, owner, "query", {}) as { tasks: Task[] }).tasks,
    ).includes(projectId),
  )
  s.members[0].denies.pop()
  s.delegations[0].until = Date.now() - 1
  assert.throws(() => brief())
})

test("the project reader cannot write, and unrelated task grants see no project metadata", () => {
  const { delegate, project } = fixture()
  const { brief, signed } = delegate({ actions: ["project.read"] })
  assert.equal(brief().canCheckpoint, false)
  assert.throws(() =>
    signed("projectCheckpoint", {
      version: project().version,
      kind: "blocker",
      body: "Unavailable.",
    }),
  )
  const other = fixture()
  const unlinked = other.delegate({
    actions: ["private.manage_own", "task.complete"],
    resources: [other.s.drafts[0].id],
  })
  assert.throws(() => unlinked.brief())
  const query = unlinked.signed("query")
  assert.ok(!JSON.stringify(query).includes(other.projectId))
  const completion = unlinked.signed("finish", {
    id: other.task.id,
    result: "Private outcome",
  })
  assert.ok(!JSON.stringify(completion).includes(other.projectId))
  assert.ok(!JSON.stringify(other.project()).includes("Private outcome"))
})

test("a signed checkpoint can cite only a specifically delegated Agent Brain release", () => {
  const { s, owner, reviewer, unit, projectId, fields, delegate } = fixture()
  const draft = s.drafts.find((d) => d.kind === "concept")!
  const release = submit(s, owner, {
    draft: draft.id,
    etag: draft.etag,
    reviewer: reviewer.member,
    scope: {
      unit,
      responsible: unit,
      descendants: true,
      groups: ["oncall"],
      jobs: [],
      visibility: "restricted",
    },
    evidence: "Checked on a sample data set.",
  })
  review(s, reviewer, {
    ...release,
    approve: true,
    reason: "Reproduced independently.",
  })
  const worker = delegate({
    resources: [projectId, release.id],
    actions: [
      "project.read",
      "project.checkpoint",
      "knowledge.read",
      "knowledge.discover",
      "knowledge.cite",
    ],
  })
  const checkpoint = {
    version: worker.brief().version,
    kind: "handoff",
    body: "Use the reviewed dependency guide.",
    release: release.id,
  }
  worker.signed("projectCheckpoint", checkpoint)
  assert.equal(worker.brief().latestHandoff?.release, release.id)
  const other = delegate({
    task: (dispatch(s, owner, "task", fields) as Task).id,
  })
  assert.equal(other.brief().latestHandoff, undefined)
  assert.ok(!JSON.stringify(other.brief()).includes(checkpoint.body))
  assert.throws(() =>
    other.signed("projectCheckpoint", {
      ...checkpoint,
      version: other.brief().version,
    }),
  )
  s.members[0].denies.push("knowledge.cite")
  assert.equal(worker.brief().latestHandoff, undefined)
  assert.equal(worker.brief().latestUpdate, undefined)
})

test("an older decision and handoff survive a long period of new activity", () => {
  const { s, owner, delegate, projectId, project, fields } = fixture()
  const { brief, signed } = delegate()
  const id = projectId
  dispatch(s, owner, "projectNote", {
    id,
    version: project().version,
    kind: "decision",
    body: "Use an isolated workspace.",
  })
  signed("projectCheckpoint", {
    version: project().version,
    kind: "handoff",
    body: "Confirm enrollment before the trial.",
  })
  for (let i = 0; i < 45; i++)
    dispatch(s, owner, "projectNote", {
      id,
      version: project().version,
      kind: "progress",
      body: "Check " + i + " passed.",
    })
  const result = brief()
  assert.equal(result.notes.length, 8)
  assert.equal(result.latestDecision?.body, "Use an isolated workspace.")
  assert.equal(
    result.latestHandoff?.body,
    "Confirm enrollment before the trial.",
  )
  assert.ok(result.notes.every((n) => n.kind === "progress"))
  signed("projectCheckpoint", {
    version: result.version,
    kind: "blocker",
    body: "Waiting for a new test instance.",
  })
  for (let i = 0; i < 45; i++) dispatch(s, owner, "task", fields)
  assert.equal(brief().latestBlocker?.body, "Waiting for a new test instance.")
  assert.ok(brief().blocked)
  signed("projectCheckpoint", {
    version: brief().version,
    kind: "progress",
    body: "Ready to resume.",
  })
  for (let i = 0; i < 45; i++) dispatch(s, owner, "task", fields)
  assert.equal(brief().latestBlocker, undefined)
  assert.equal(brief().latestUpdate?.body, "Ready to resume.")
})

test("a native board project requires live board access even with a valid project delegation", () => {
  const { s, owner, fields, delegate } = fixture()
  const p = projectPortfolio(s, owner).projects.find(
    (p) => p.source === "workspace",
  )!
  const task = dispatch(s, owner, "task", {
    ...fields,
    projectId: p.id,
  }) as Task
  const { brief, signed } = delegate({ task: task.id, resources: [p.id] })
  assert.deepEqual(
    brief().epics.map((e) => e.title),
    ["Epic 1"],
  )
  assert.equal(brief().epics[0].blocked, 1)
  s.members[0].denies.push("compute.read")
  assert.throws(() => brief())
  assert.throws(() => signed("query"))
  const data = dispatch(s, owner, "query", {}) as { tasks: Task[] }
  assert.equal(data.tasks.find((t) => t.id === task.id)?.projectId, undefined)
})

test("a paused project suspends its routine and blocks new task grants and checkpoint writes", () => {
  const { s, owner, project, projectId, fields, delegate } = fixture()
  const template = dispatch(s, owner, "template", {
    ...fields,
    name: "Routine",
  }) as { id: string }
  const run = dispatch(s, owner, "launch", template) as Task
  assert.equal(run.projectId, projectId)
  const record = dispatch(s, owner, "schedule", {
    template: template.id,
    cron: "0 1 * * *",
    zone: "UTC",
  }) as { id: string }
  const { brief, signed } = delegate()
  dispatch(s, owner, "projectEdit", {
    id: projectId,
    version: project().version,
    state: "paused",
  })
  assert.equal(brief().canCheckpoint, false)
  assert.throws(() =>
    signed("projectCheckpoint", {
      version: project().version,
      kind: "handoff",
      body: "Check results.",
    }),
  )
  assert.throws(() => dispatch(s, owner, "launch", template))
  assert.throws(() => dispatch(s, owner, "task", fields))
  assert.throws(() => delegate({ task: run.id }))
  const schedule = get(s.schedules, record.id)
  tick(s, schedule.next)
  assert.equal(schedule.enabled, false)
  assert.equal(s.tasks.length, 2)
})

test("stdio MCP exposes project tools without compute access and reloads the live delegation on every call", async () => {
  const { s, delegate, project, privateKey } = fixture()
  const { delegation } = delegate()
  const http = createServer(async (req, res) => {
    try {
      assert.equal(req.url, "/api/agent")
      assert.equal(req.method, "POST")
      const chunks: Buffer[] = []
      for await (const chunk of req) chunks.push(chunk)
      const { actor, data } = authenticate(
        s,
        JSON.parse(Buffer.concat(chunks).toString()),
      )
      res.end(
        JSON.stringify(await dispatch(s, actor, data.op as Action, data.body)),
      )
    } catch (e) {
      res.writeHead(e instanceof Fault ? e.status : 404).end()
    }
  })
  const directory = mkdtempSync(join(tmpdir(), "alloyium-worker-"))
  const client = new Client({ name: "project-trial", version: "1" })
  try {
    http.listen(0, "127.0.0.1")
    await once(http, "listening")
    const address = http.address()
    assert.ok(address && typeof address !== "string")
    const keyFile = join(directory, "key"),
      cfg = join(directory, "trial.json")
    writeFileSync(keyFile, privateKey, { mode: 0o600 })
    writeFileSync(
      cfg,
      JSON.stringify({
        origin: "http://localhost:" + address.port,
        tenant: s.id,
        delegation,
        keyFile,
      }),
      { mode: 0o600 },
    )
    await client.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [fileURLToPath(new URL("../src/mcp.ts", import.meta.url)), cfg],
      }),
    )
    const names = async () =>
      (await client.listTools()).tools.map((t) => t.name)
    assert.deepEqual(await names(), [
      "a2a_project_brief",
      "a2a_project_checkpoint",
    ])
    const brief = () =>
      client.callTool({ name: "a2a_project_brief", arguments: {} })
    const read = await brief()
    assert.equal((read.structuredContent as { id: string }).id, project().id)
    const write = {
      name: "a2a_project_checkpoint",
      arguments: {
        version: project().version,
        kind: "lesson",
        body: "Use separate trial accounts.",
      },
    }
    assert.ok(!(await client.callTool(write)).isError)
    assert.ok((await client.callTool(write)).isError)
    assert.match(
      JSON.stringify((await brief()).structuredContent),
      /Use separate trial accounts/,
    )
    s.members[0].denies.push("project.checkpoint")
    assert.deepEqual(await names(), ["a2a_project_brief"])
    // A traditional compute delegation sees the existing four tools.
    s.delegations[0].actions = ["compute.read"]
    assert.deepEqual(await names(), [
      "a2a_code_search",
      "a2a_code_run",
      "a2a_code_status",
      "a2a_code_cancel",
    ])
    // The optional host bridge restricts itself to project tools even on
    // a mixed-authority grant, including for calls bypassing discovery.
    s.delegations[0].actions.push("project.read")
    const host = new Client({ name: "host", version: "1" })
    try {
      await host.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [
            fileURLToPath(new URL("../src/mcp.ts", import.meta.url)),
            "--project",
            cfg,
          ],
        }),
      )
      assert.deepEqual(
        (await host.listTools()).tools.map((tool) => tool.name),
        ["a2a_project_brief"],
      )
      const search = {
        name: "a2a_code_search",
        arguments: { query: "", detail: "name" },
      }
      assert.ok(!(await client.callTool(search)).isError)
      assert.ok((await host.callTool(search)).isError)
    } finally {
      await host.close()
    }
    s.delegations.length = 0
    assert.deepEqual(await names(), [])
    assert.ok((await brief()).isError)
  } finally {
    await client.close()
    http.close()
    rmSync(directory, { recursive: true, force: true })
  }
})
