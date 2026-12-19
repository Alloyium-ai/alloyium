import assert from "node:assert/strict"
import { EventEmitter } from "node:events"
import { chmod, mkdtemp, rm, symlink, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { test, type TestContext } from "node:test"
import type { Pool } from "pg"
import { blank, id, type Space } from "../src/model.ts"
import { startProjectSync, syncProjects } from "../src/project-sync.ts"

const source = "planning"
async function fixture(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "alloyium-inventory-"))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const file = join(dir, "config.json"),
    snapshot = join(dir, "snapshot.json"),
    tokenFile = join(dir, "reader")
  const unit = id()
  const state = {
    space: blank("Trial", [
      { id: unit, name: "Engineering", parent: null, kind: "department" },
    ]),
    writes: 0,
    locked: false,
  }
  const tenant = state.space.id
  const target = { tenant, unit, source }
  const cfg = {
    ...target,
    publishToUnit: true,
    projects: "all",
    input: { origin: "https://board.example", tokenFile },
  }
  const json = (file: string, obj: unknown) =>
    writeFile(file, JSON.stringify(obj), { mode: 0o600 })
  const config = (overrides = {}) => json(file, { ...cfg, ...overrides })
  await config()
  await writeFile(tokenFile, "example-only", { mode: 0o600 })
  // Exercise the actual tenant access, staging, reconciliation and dry-run
  // code. The in-memory client takes a fresh snapshot at each read.
  const db = {
    connect: async () =>
      Object.assign(new EventEmitter(), {
        release: () => {
          state.locked = false
        },
        query: async (sql: string, args: unknown[]) => {
          if (sql.startsWith("SELECT data FROM spaces")) {
            state.locked = true
            return {
              rows:
                args[0] === tenant
                  ? [{ data: structuredClone(state.space) }]
                  : [],
            }
          }
          if (sql.startsWith("UPDATE spaces")) {
            assert.equal(args[0], tenant)
            state.space = structuredClone(args[1] as Space)
            state.writes++
          }
        },
      }),
  } as unknown as Pool
  const run = (request: typeof fetch, apply = true) =>
    syncProjects(db, file, apply, undefined, request)
  return {
    state,
    db,
    file,
    tokenFile,
    target,
    cfg,
    config,
    snapshot,
    run,
    save: (body: unknown) => json(snapshot, body),
  }
}
const offline: typeof fetch = async () => {
  throw Error("Unexpected request")
}
const old = "2015-04-12T05:06:07Z"

test("complete offset import includes cold epics, completed work and empty projects", async (t) => {
  const f = await fixture(t)
  const calls: string[] = []
  const rows = Array.from({ length: 101 }, (_, i) => ({
    project_id: i + 1,
    name: "Project " + (i + 1),
    git_url: "not-published",
  }))
  const epics = Array.from({ length: 103 }, (_, i) => ({
    id: i + 1,
    project_id: 101,
    title: "Epic " + (i + 1),
    status: i ? "Done" : "Open",
    updated_at: old,
    description: "not-published",
  }))
  const request: typeof fetch = async (input, opts) => {
    assert.equal(f.state.locked, false)
    assert.equal(opts?.redirect, "error")
    assert.equal(
      new Headers(opts?.headers).get("authorization"),
      "Bearer example-only",
    )
    const url = new URL(String(input))
    assert.equal(url.origin, f.cfg.input.origin)
    assert.equal(url.searchParams.get("limit"), "100")
    assert.equal(url.searchParams.has("created_since"), false)
    const offset = Number(url.searchParams.get("offset"))
    calls.push(url.pathname + " " + offset)
    if (url.pathname === "/api/projects")
      return Response.json({
        projects: rows.slice(offset, offset + 100),
        limit: 100,
        offset,
        total: rows.length,
      })
    assert.equal(url.pathname, "/api/epics")
    const project = Number(url.searchParams.get("project_id"))
    const list = project === 101 ? epics : []
    return Response.json({
      epics: list.slice(offset, offset + 70),
      limit: 70,
      offset,
      total: list.length,
    })
  }
  const plan = await f.run(request, false)
  assert.equal(plan.counts.created, 101)
  assert.equal(f.state.writes, 0)
  assert.ok(calls.includes("/api/projects 100"))
  assert.ok(calls.includes("/api/epics 70"))
  const saved = await f.run(request)
  assert.deepEqual(saved, plan)
  const reg = f.state.space.portfolio!
  assert.equal(reg.projects.filter((x) => x.source === source).length, 101)
  assert.equal(reg.epics.length, 103)
  assert.equal(
    reg.epics.find((e) => e.externalId === 1)?.updated,
    Date.parse(old),
  )
  assert.equal(reg.epics.find((e) => e.externalId === 103)?.state, "Done")
  assert.equal(
    reg.epics[0].projectId,
    reg.projects.find((p) => p.externalId === 101)?.id,
  )
  assert.doesNotMatch(JSON.stringify(reg), /not-published|example-only/)
  await f.run(request)
  assert.equal(f.state.writes, 1)
  epics.push({ ...epics[0], id: 104, title: "Follow-up" })
  await f.run(request)
  assert.equal(f.state.space.portfolio!.epics.length, 104)
  assert.equal(f.state.writes, 2)
})

test("unpaged epic lists and a narrow publication scope never request excluded epics", async (t) => {
  const f = await fixture(t)
  await f.config({
    projects: [2],
    input: { ...f.cfg.input, epicPages: "single" },
  })
  const calls: string[] = []
  await f.run(async (input) => {
    const url = new URL(String(input))
    calls.push(url.pathname + url.search)
    if (url.pathname === "/api/epics/8")
      return Response.json({
        id: 8,
        project_id: 2,
        title: "L".repeat(512),
        status: "Done",
      })
    if (url.pathname === "/api/epics/7")
      return Response.json({
        epic: {
          id: 7,
          project_id: 2,
          title: "Archive",
          status: "Done",
          created_at: old,
        },
      })
    if (url.pathname === "/api/epics")
      return Response.json([
        { id: 7, title: "Unverified", status: "Done", created_at: old },
        { id: 8, project_id: null, title: "List result" },
      ])
    const offset = Number(url.searchParams.get("offset"))
    return Response.json(
      offset === 2 ? [] : [{ id: offset + 1, name: "Entry " + offset }],
    )
  })
  assert.deepEqual(calls, [
    "/api/projects?limit=100&offset=0",
    "/api/projects?limit=100&offset=1",
    "/api/projects?limit=100&offset=2",
    "/api/epics?project_id=2",
    "/api/epics/7",
    "/api/epics/8",
  ])
  assert.equal(f.state.space.portfolio!.projects.length, 1)
  assert.equal(f.state.space.portfolio!.epics[0].externalProject, 2)
  assert.equal(f.state.space.portfolio!.epics[0].title, "Archive")
  assert.equal(f.state.space.portfolio!.epics[1].title, "L".repeat(512))
})

test("missing scope, inconsistent continuation and missing approved projects reject the whole feed", async (t) => {
  const f = await fixture(t)
  await f.config({ projects: [2] })
  const epic = { id: 7, title: "Archive", status: "Done" }
  const request =
    (page: unknown): typeof fetch =>
    async (input) => {
      const url = new URL(String(input))
      if (url.pathname === "/api/projects")
        return Response.json({
          projects: [{ id: 2, name: "Approved" }],
          total: 1,
        })
      if (url.pathname === "/api/epics/7")
        return Response.json({ epic: { ...epic, project_id: 3 } })
      return Response.json(url.searchParams.get("offset") === "0" ? page : [])
    }
  await assert.rejects(f.run(request([epic])))
  for (const bad of [
    { has_more: true },
    { next_offset: 1 },
    { next_offset: 22 },
  ]) {
    await assert.rejects(
      f.run(request({ epics: [epic], project_id: 2, ...bad })),
    )
  }
  await f.config({ projects: [2, 3] })
  await assert.rejects(f.run(request({ epics: [epic], project_id: 2 })))
  assert.equal(f.state.writes, 0)
})

test("incomplete, duplicated, unsafe or conflicting pages never publish a partial batch", async (t) => {
  const f = await fixture(t)
  const ok = { id: 3, title: "Old", status: "Open", project_id: 2 }
  for (const page of [
    { epics: [ok], total: 1, truncated: true },
    { epics: [ok], total: 1, partial: true },
    { epics: [ok], has_more: true, total: 1 },
    { epics: [ok], total: 1, next_cursor: "cursor" },
    { epics: [ok], total: 1, offset: 7 },
    { epics: [], total: 2 },
    { epics: [ok], total: 2 },
    { epics: [ok, ok], total: 2 },
    { epics: [{ ...ok, project_id: 1 }], total: 1 },
    { epics: [{ ...ok, title: "example-only" }], total: 1 },
    {
      epics: [{ ...ok, title: "authorization: redacted-placeholder" }],
      total: 1,
    },
    { error: "unavailable" },
  ]) {
    await assert.rejects(
      f.run(async (input) =>
        Response.json(
          String(input).includes("/api/projects")
            ? {
                total: 2,
                projects: [
                  { id: 1, name: "A" },
                  { id: 2, name: "B" },
                ],
              }
            : String(input).includes("project_id=1")
              ? []
              : page,
        ),
      ),
    )
  }
  await assert.rejects(
    f.run(async () => Response.json([{ id: 1, name: "ignored offset" }])),
  )
  await assert.rejects(
    f.run(async () =>
      Response.json({
        projects: [{ id: 2, name: "x" }],
        padding: "X".repeat(2 * 1024 * 1024),
      }),
    ),
  )
  assert.equal(f.state.writes, 0)
})

test("a private snapshot is checked against the exact target, publisher scope and declared totals", async (t) => {
  const f = await fixture(t)
  await f.config({ input: { snapshot: f.snapshot } })
  const data = {
    ...f.target,
    projects: [{ id: 1, name: "Archive" }],
    epics: [{ id: 42, projectId: null, title: "Unassigned", state: "Open" }],
    projectCount: 1,
    epicCount: 1,
  }
  for (const bad of [
    { source: "wrong" },
    { tenant: id() },
    { unit: id() },
    { epicCount: 2 },
    { projectCount: 2 },
    { epics: [{ ...data.epics[0], projectId: 10 }] },
  ]) {
    await f.save({ ...data, ...bad })
    await assert.rejects(f.run(offline))
  }
  await f.save(data)
  await f.config({ input: { snapshot: f.snapshot }, projects: [1] })
  await assert.rejects(f.run(offline))
  assert.equal(f.state.writes, 0)
  await f.config({ input: { snapshot: f.snapshot } })
  await f.run(offline)
  assert.equal(f.state.space.portfolio!.epics[0].externalId, 42)
  assert.equal(f.state.space.portfolio!.epics[0].projectId, undefined)
  await f.run(offline)
  assert.equal(f.state.writes, 1)
})

test("publisher configuration is local, private, explicit and rechecked before apply", async (t) => {
  const f = await fixture(t)
  let calls = 0
  const request: typeof fetch = async () => {
    calls++
    return Response.json([])
  }
  for (const bad of [
    { tenant: id() },
    { unit: id() },
    { source: "workspace" },
    { publishToUnit: false },
    { input: { ...f.cfg.input, origin: "http://board.example" } },
    { input: { ...f.cfg.input, origin: "https://name@board.example/path" } },
  ]) {
    await f.config(bad)
    await assert.rejects(f.run(request))
  }
  await f.config()
  await chmod(f.tokenFile, 0o644)
  await assert.rejects(f.run(request))
  await chmod(f.tokenFile, 0o600)
  await symlink(f.tokenFile, f.snapshot)
  await f.config({ input: { ...f.cfg.input, tokenFile: f.snapshot } })
  await assert.rejects(f.run(request))
  assert.equal(calls, 0)
  await f.config()
  await assert.rejects(
    f.run(async () => {
      await f.config({ publishToUnit: false })
      return Response.json([])
    }),
  )
  await f.config()
  await assert.rejects(
    f.run(async () => {
      f.state.space.epoch++
      return Response.json([])
    }),
  )
  assert.equal(f.state.writes, 0)
})

test("a racing import cannot overwrite new work or rebind the source to another valid unit", async (t) => {
  const f = await fixture(t)
  const feed =
    (name: string): typeof fetch =>
    async (url) =>
      Response.json(
        String(url).includes("/api/projects")
          ? { projects: [{ id: 1, name }], total: 1 }
          : [],
      )
  const oldFeed = feed("Previous")
  await assert.rejects(
    f.run(async (url, opts) => {
      if (String(url).includes("/api/projects")) await f.run(feed("Latest"))
      return oldFeed(url, opts)
    }),
  )
  assert.equal(f.state.space.portfolio!.projects[0].name, "Latest")
  const unit = id()
  f.state.space.units.push({
    id: unit,
    name: "Other",
    parent: null,
    kind: "department",
  })
  await f.config({ unit })
  let calls = 0
  await assert.rejects(
    f.run(async (url, opts) => {
      calls++
      return oldFeed(url, opts)
    }),
  )
  assert.equal(calls, 0)
  assert.equal(f.state.writes, 1)
})

test("a configured periodic reader imports on startup and again at the chosen interval", async (t) => {
  const f = await fixture(t)
  await f.config({ intervalSeconds: 120, input: { snapshot: f.snapshot } })
  const data = {
    ...f.target,
    projects: [{ id: 3, name: "Legacy" }],
    epics: [],
    projectCount: 1,
    epicCount: 0,
  }
  await f.save(data)
  t.mock.timers.enable({ apis: ["setTimeout"] })
  const old = process.env.ALLOYIUM_PROJECT_SYNC_FILE
  process.env.ALLOYIUM_PROJECT_SYNC_FILE = f.file
  const stop = startProjectSync(f.db)
  try {
    await t.waitFor(() => assert.equal(f.state.writes, 1), {
      timeout: 4000,
      interval: 10,
    })
    assert.equal(f.state.space.portfolio!.projects[0].name, "Legacy")
    await f.save({
      ...data,
      projects: [...data.projects, { id: 4, name: "New" }],
      projectCount: 2,
      epics: [{ id: 23, projectId: 3, title: "Follow-up", state: "Open" }],
      epicCount: 1,
    })
    t.mock.timers.tick(120000)
    await t.waitFor(() => assert.equal(f.state.writes, 2), {
      timeout: 4000,
      interval: 10,
    })
    assert.equal(f.state.space.portfolio!.projects.length, 2)
    assert.equal(f.state.space.portfolio!.epics[0].externalId, 23)
  } finally {
    stop()
    if (old === undefined) delete process.env.ALLOYIUM_PROJECT_SYNC_FILE
    else process.env.ALLOYIUM_PROJECT_SYNC_FILE = old
  }
})

const revision = "de".repeat(16)
const project = { id: 1, name: "Legacy", updated_at: old }
const epic = {
  id: 3,
  project_id: 1,
  title: "First",
  status: "Open",
  blocked: 1,
  updated_at: old,
}
function inventoryPage(url: URL, rows: unknown[]) {
  const offset = Number(url.searchParams.get("offset"))
  const limit = Number(url.searchParams.get("limit"))
  const field = url.pathname === "/api/projects" ? "projects" : "epics"
  return {
    inventory_version: 1,
    revision,
    limit,
    offset,
    total: rows.length,
    has_more: offset + limit < rows.length,
    [field]: rows.slice(offset, offset + limit),
  }
}

test("public Taskboard imports every approved project and epic in one revision, including unassigned work", async (t) => {
  const f = await fixture(t)
  const projects = Array.from({ length: 110 }, (_, i) => ({
    ...project,
    id: i + 1,
    description: "private description",
  }))
  const epics = Array.from({ length: 105 }, (_, i) => ({
    ...epic,
    id: i + 1,
    status: i ? "Done" : "Open",
    blocked: i ? 0 : 1,
    project_id: i ? 110 : (null as number | null),
    comments: "private comments",
  }))
  const calls: string[] = []
  const request: typeof fetch = async (input) => {
    const url = new URL(String(input))
    assert.equal(url.searchParams.has("project_id"), false)
    assert.equal(url.searchParams.get("limit"), "100")
    const offset = url.searchParams.get("offset")
    const first = url.pathname === "/api/projects" && offset === "0"
    assert.equal(url.searchParams.get("revision"), first ? null : revision)
    calls.push(url.pathname + " " + offset)
    return Response.json(
      inventoryPage(url, url.pathname === "/api/projects" ? projects : epics),
    )
  }
  const { counts } = await f.run(request, false)
  assert.deepEqual(counts, {
    created: 110,
    updated: 0,
    linked: 104,
    unlinked: 1,
  })
  assert.equal(f.state.writes, 0)
  assert.deepEqual(calls, [
    "/api/projects 0",
    "/api/projects 100",
    "/api/epics 0",
    "/api/epics 100",
  ])
  await f.run(request)
  const reg = f.state.space.portfolio!
  assert.doesNotMatch(JSON.stringify(reg), /private|example-only|dedededede/)
  assert.equal(reg.epics[0].projectId, undefined)
  assert.equal(reg.epics[0].blocked, 1)
  assert.equal(reg.epics[104].state, "Done")
  assert.equal(reg.epics[104].projectId, reg.projects[109].id)
  const stable = reg.epics.map((e) => e.id)
  const changed = "2024-05-15T13:00:00Z"
  projects[0].name = "Updated project"
  projects[0].updated_at = changed
  epics[0].project_id = 1
  epics[0].blocked = 0
  epics[0].updated_at = changed
  epics[1].project_id = null
  epics[1].status = "Blocked"
  epics[1].updated_at = changed
  await f.run(request)
  await f.run(request)
  const next = f.state.space.portfolio!
  assert.equal(f.state.writes, 2)
  assert.equal(next.projects[0].name, "Updated project")
  assert.equal(next.epics[0].projectId, reg.projects[0].id)
  assert.equal(next.epics[0].blocked, 0)
  assert.equal(next.epics[1].state, "Blocked")
  assert.equal(next.epics[1].projectId, undefined)
  assert.deepEqual(
    next.epics.map((e) => e.id),
    stable,
  )
})

test("a Taskboard with no assigned projects still supplies unlinked epics", async (t) => {
  const f = await fixture(t)
  await f.run(async (input) => {
    const url = new URL(String(input))
    return Response.json(
      inventoryPage(
        url,
        url.pathname === "/api/projects" ? [] : [{ ...epic, project_id: null }],
      ),
    )
  })
  assert.equal(f.state.space.portfolio!.projects.length, 0)
  assert.equal(f.state.space.portfolio!.epics[0].externalProject, null)
})

test("a scoped Taskboard sync reads only explicitly approved epic lists", async (t) => {
  const f = await fixture(t)
  await f.config({ projects: [1] })
  const request =
    (link: unknown): typeof fetch =>
    async (input) => {
      const url = new URL(String(input))
      if (url.pathname === "/api/projects")
        return Response.json(
          inventoryPage(url, [
            project,
            { ...project, id: 2, name: "Excluded" },
          ]),
        )
      assert.equal(url.pathname, "/api/epics")
      assert.equal(url.searchParams.get("project_id"), "1")
      assert.equal(url.searchParams.get("revision"), revision)
      return Response.json(inventoryPage(url, [{ ...epic, project_id: link }]))
    }
  await f.run(request(1))
  assert.equal(f.state.space.portfolio!.projects.length, 1)
  assert.equal(f.state.space.portfolio!.epics[0].externalProject, 1)
  for (const invalid of [null, undefined, 2])
    await assert.rejects(f.run(request(invalid)))
  assert.equal(f.state.writes, 1)
})

test("a changed revision, missing metadata or malformed membership leaves the previous inventory intact", async (t) => {
  const f = await fixture(t)
  const request =
    (patch: object, phase: string = "/api/epics"): typeof fetch =>
    async (input) => {
      const url = new URL(String(input))
      const page = inventoryPage(
        url,
        url.pathname === "/api/projects" ? [project] : [epic],
      )
      return Response.json(
        url.pathname === phase ? { ...page, ...patch } : page,
      )
    }
  await f.run(request({}))
  const before = structuredClone(f.state.space)
  for (const invalid of [
    { inventory_version: undefined },
    { inventory_version: 2 },
    { revision: "bc".repeat(16) },
    { revision: undefined },
    { has_more: undefined },
    { total: undefined },
    { epics: [{ ...epic, project_id: undefined }] },
    { epics: [{ ...epic, project_id: 2 }] },
    { epics: [{ ...epic, blocked: -1 }] },
    { epics: [{ ...epic, updated_at: undefined }] },
  ])
    await assert.rejects(f.run(request(invalid)))
  await assert.rejects(f.run(request({ revision: "invalid" }, "/api/projects")))
  await assert.rejects(
    f.run(request({ inventory_version: undefined }, "/api/projects")),
  )
  await assert.rejects(
    f.run(async (input) => {
      const url = new URL(String(input))
      if (url.pathname === "/api/epics")
        return new Response(null, { status: 409 })
      return Response.json(inventoryPage(url, [project]))
    }),
  )
  assert.equal(f.state.writes, 1)
  assert.deepEqual(f.state.space, before)
})

test("an empty versioned page cannot silently downgrade to a legacy inventory", async (t) => {
  const f = await fixture(t)
  await assert.rejects(
    f.run(async (input) => {
      const url = new URL(String(input))
      return Response.json({
        ...inventoryPage(url, []),
        inventory_version: undefined,
      })
    }),
  )
  assert.equal(f.state.writes, 0)
})
