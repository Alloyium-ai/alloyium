// Run from enterprise with "node test/taskboard-integration.ts /path/to/taskboard".
// Requires Node 24, OpenSSL, initdb, pg_ctl and python3 with Taskboard's requirements.
// All writes go to a disposable directory. No existing database or provider is used.
import assert from "node:assert/strict"
import { execFileSync, spawn } from "node:child_process"
import { once } from "node:events"
import {
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs"
import { tmpdir } from "node:os"
import { join, resolve } from "node:path"
import { createInterface } from "node:readline"
import { DatabaseSync } from "node:sqlite"
import test from "node:test"
import { setDefaultCACertificates } from "node:tls"
import { Pool } from "pg"
import { ground } from "../src/assistant.ts"
import { id, token } from "../src/model.ts"
import { syncProjects } from "../src/project-sync.ts"
import { projectPortfolio, projectView } from "../src/projects.ts"
import { example } from "../src/seed.ts"
import { access } from "../src/store.ts"

// Public legacy tasks plus an existing operator catalog. Cross both HTTP
// collections' first pages with prior work and an unresolved blocker.
function legacyBoard(root: string) {
  mkdirSync(join(root, "data"))
  const db = new DatabaseSync(join(root, "data/tasks.db"))
  try {
    db.exec(`CREATE TABLE tasks (
      id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL,
      description TEXT DEFAULT '', status TEXT DEFAULT 'Backlog',
      priority TEXT DEFAULT 'Medium', agent TEXT DEFAULT 'Unassigned',
      due_date TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
      board TEXT DEFAULT 'tasks', working_agent TEXT, agent_session_key TEXT
    )`)
    db.exec(`CREATE TABLE projects (
      id INTEGER PRIMARY KEY, name TEXT, updated_at TEXT, description TEXT
    );
    INSERT INTO projects VALUES (91,'Prior project','2019-02-01T12:00:00','private description');
    CREATE TABLE epics (
      id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT, status TEXT, description TEXT
    );
    INSERT INTO epics VALUES (88,91,'Prior epic','Done','private description'),
                             (90,NULL,'Awaiting review','Open','private description');`)
    const insert = db.prepare(`INSERT INTO tasks
      (title, description, status, created_at, updated_at, board)
      VALUES ('private task', 'private description', ?, '2019-01-01T12:00:00', '2019-01-01T12:00:00', ?)`)
    for (let i = 0; i <= 100; i++)
      insert.run(i ? "Done" : "Blocked", i ? "Archive " + i : "tasks")
  } finally {
    db.close()
  }
}

test("Taskboard upgrade, HTTPS import, PostgreSQL persistence and Atlas", async (t) => {
  const checkout = process.argv[2]
  assert.ok(checkout, "Supply a trusted public Taskboard checkout path")
  const dir = mkdtempSync(join(tmpdir(), "board-"))
  const env = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir, LANG: "C" }
  const pg = join(dir, "pg")
  const pem = join(dir, "localhost.pem")
  const write = (name: string, value: string) => {
    const file = join(dir, name)
    writeFileSync(file, value, { mode: 0o600 })
    return file
  }
  const run = (command: string, args: string[], extra = {}) =>
    execFileSync(command, args, {
      encoding: "utf8",
      env: { ...env, ...extra },
      stdio: ["ignore", "pipe", "inherit"],
      timeout: 30_000,
    })
  let started = false
  const database = (user: string) =>
    "postgresql://" +
    user +
    "@localhost:5432/postgres?host=" +
    encodeURIComponent(pg)
  const db = new Pool({ connectionString: database("alloyium") })
  t.after(async () => {
    await db.end()
    if (started) run("pg_ctl", ["-D", pg, "-m", "fast", "-w", "stop"])
    rmSync(dir, { recursive: true, force: true })
  })

  // No TCP listener. The socket lives under the private temporary cluster.
  run("initdb", [
    "-U",
    "postgres",
    "-D",
    pg,
    "-E",
    "UTF8",
    "--no-locale",
    "--auth-local=trust",
    "--auth-host=reject",
  ])
  write(
    "pg/postgresql.auto.conf",
    "listen_addresses = ''\nunix_socket_directories = '.'\n",
  )
  run("pg_ctl", ["-D", pg, "-l", join(dir, "postgres.log"), "-w", "start"])
  started = true
  const users = ["alex", "finance"].map((username) => ({ username, id: id() }))
  const space = example("trial", users)
  space.boards = []
  const [reader, outside] = space.members.map((m) => ({ member: m.id }))
  const unit = space.members[0].seats[0].unit
  mkdirSync(join(dir, "admin"))
  write(
    "admin/bootstrap.json",
    JSON.stringify({
      database: database("postgres"),
      password: token(),
      spaces: [space],
    }),
  )
  run(process.execPath, ["src/migrate.ts"], { STATE: dir })
  const read = () => access(db, space.id, (s) => s, false)

  // Copy just the executable source. Never read a checkout's data/ or .env.
  for (const file of ["app.py", "projects.py", "catalog.py"])
    copyFileSync(resolve(checkout, file), join(dir, file))
  legacyBoard(dir)
  run("openssl", [
    "req",
    "-x509",
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:prime256v1",
    "-nodes",
    "-days",
    "1",
    "-subj",
    "/CN=127.0.0.1",
    "-addext",
    "subjectAltName=IP:127.0.0.1",
    "-keyout",
    join(dir, "key.pem"),
    "-out",
    pem,
  ])
  setDefaultCACertificates([readFileSync(pem, "utf8")])
  const readerKey = token(),
    editor = token()
  const server = spawn(
    "python3",
    [
      "-B",
      "-m",
      "uvicorn",
      "app:app",
      "--host",
      "127.0.0.1",
      "--port",
      "0",
      "--ssl-keyfile",
      "key.pem",
      "--ssl-certfile",
      pem,
      "--no-access-log",
      "--no-use-colors",
    ],
    {
      cwd: dir,
      env: {
        ...env,
        PROJECT_NAME: "Migration",
        TASKBOARD_API_KEY: editor,
        TASKBOARD_SYNC_TOKEN: readerKey,
        TASKBOARD_SYNC_PROJECTS: "all",
      },
      stdio: ["ignore", "ignore", "pipe"],
    },
  )
  const closed = once(server, "close")
  t.after(async () => {
    server.kill()
    await closed
  })
  let origin = ""
  const output = createInterface({
    input: server.stderr,
    signal: AbortSignal.timeout(15000),
  })
  for await (const line of output) {
    const ready = line.match(/running on (https:\/\/127\.0\.0\.1:\d+)/)
    if (ready) {
      origin = ready[1]
      break
    }
    console.error(line)
  }
  assert.ok(origin, "Taskboard did not start")
  const api = async (route: string, method = "GET", body?: object) => {
    const response = await fetch(origin + "/api/" + route, {
      method,
      headers: { "X-API-Key": editor, "Content-Type": "application/json" },
      redirect: "error",
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(5000),
    })
    assert.ok(response.ok, method + " " + route + " HTTP " + response.status)
    return response.json()
  }
  const first = await api("tasks/1")
  assert.equal(first.title, "private task")
  assert.ok(first.project_id && first.epic_id)
  const empty = await api("projects", "POST", { name: "Migration" })
  assert.notEqual(empty.id, first.project_id)
  // A migrated status column can lack the new SQL default. The public
  // endpoint must still produce a readable state when only a title is sent.
  const newEpic = await api("epics", "POST", { title: "New milestone" })
  assert.equal(newEpic.status, "Open")
  assert.equal(newEpic.project_id, null)
  await api("epics/" + newEpic.id, "PATCH", { project_id: first.project_id })
  const orphan = await api("epics/90")
  const cfg = {
    tenant: space.id,
    unit,
    source: "board",
    publishToUnit: true,
  }
  const live = { origin, tokenFile: write("reader", readerKey) }
  const sync = (
    mode: "--dry-run" | "--apply",
    projects: number[] | "all" = "all",
    input: typeof live | { snapshot: string } = live,
  ) => {
    const config = write(
      "sync.json",
      JSON.stringify({ ...cfg, projects, input }),
    )
    return JSON.parse(
      run(process.execPath, ["src/project-sync.ts", mode, config], {
        DATABASE_URL: database("alloyium"),
        NODE_EXTRA_CA_CERTS: pem,
      }),
    )
  }

  const before = await read()
  const plan = sync("--dry-run")
  assert.deepEqual([plan.created, plan.linked, plan.unlinked], [103, 103, 1])
  assert.deepEqual(await read(), before)
  const scoped = sync("--apply", [first.project_id])
  assert.deepEqual([scoped.created, scoped.linked, scoped.unlinked], [1, 2, 0])
  const partial = projectPortfolio(await read(), reader)
  assert.equal(partial.projects.length, 1)
  assert.deepEqual(partial.unlinked, [])
  const project = partial.projects[0]
  assert.equal(project.externalId, first.project_id)
  assert.equal(
    project.epics.find((e) => e.externalId === first.epic_id)?.blocked,
    1,
  )
  assert.equal(
    project.epics.find((e) => e.externalId === newEpic.id)?.state,
    "Open",
  )

  sync("--apply")
  const loaded = await read()
  const all = projectPortfolio(loaded, reader)
  assert.equal(all.projects.length, 103)
  assert.equal(all.projects.filter((p) => p.name === "Migration").length, 2)
  const dormant = all.projects.find((p) => p.name === "Archive 100")!
  assert.equal(dormant.epics[0].updated, Date.UTC(2019, 0, 1, 12))
  assert.equal(dormant.stale, true)
  const prior = all.projects.find((p) => p.externalId === 91)!
  assert.equal(prior.name, "Prior project")
  assert.equal(prior.epics[0].externalId, 88)
  assert.equal(prior.epics[0].state, "Done")
  assert.equal(
    all.projects.find((p) => p.externalId === empty.id)?.epics.length,
    0,
  )
  assert.deepEqual(
    all.unlinked.map((e) => e.externalId),
    [orphan.id],
  )
  assert.equal(all.projects.flatMap((p) => p.epics).length, 103)
  assert.doesNotMatch(
    JSON.stringify(loaded.portfolio),
    /private task|private description/,
  )
  assert.deepEqual(projectPortfolio(loaded, outside).projects, [])
  assert.deepEqual(projectPortfolio(loaded, outside).unlinked, [])
  const resume = { project: project.id, fresh: true }
  assert.throws(() => ground(loaded, outside, "Resume", resume))
  const atlas = ground(loaded, reader, "Resume", resume).context.portfolio!
  assert.match(atlas.answer, /New milestone/)
  assert.equal(atlas.sources[0].id, project.id)
  const noChange = {
    mode: "--apply",
    created: 0,
    updated: 0,
    linked: 0,
    unlinked: 0,
  }
  assert.deepEqual(sync("--apply"), noChange)
  assert.deepEqual(await read(), loaded)

  // An operator can switch transport without inventing a new source or
  // publishing duplicate records, including the unlinked epic.
  const snapshot = join(dir, "inventory.json")
  run("python3", [
    "-B",
    join(dir, "catalog.py"),
    "export",
    "--tenant",
    space.id,
    "--unit",
    unit,
    "--source",
    cfg.source,
    "--all",
    "--out",
    snapshot,
  ])
  assert.doesNotMatch(
    readFileSync(snapshot, "utf8"),
    /private task|private description/,
  )
  assert.deepEqual(sync("--apply", "all", { snapshot }), noChange)
  assert.deepEqual(await read(), loaded)

  // Interleave a real edit between two HTTP pages. A stale read must fail
  // before PostgreSQL publication. The next CLI invocation starts clean.
  const liveConfig = write(
    "live.json",
    JSON.stringify({ ...cfg, projects: "all", input: live }),
  )
  const responses: number[] = []
  await assert.rejects(
    syncProjects(db, liveConfig, true, undefined, async (url, opts) => {
      const response = await fetch(url, opts)
      responses.push(response.status)
      if (responses.length === 1)
        await api("projects/" + first.project_id, "PATCH", { name: "Renamed" })
      return response
    }),
  )
  assert.deepEqual(responses, [200, 409])
  assert.deepEqual(await read(), loaded)
  await api("tasks/1", "PATCH", { status: "Done" })
  await api("epics/" + orphan.id, "PATCH", { project_id: first.project_id })
  sync("--apply")
  const changed = await read()
  const renamed = projectView(changed, reader, project.id)
  assert.equal(renamed.name, "Renamed")
  const rolledUp = renamed.epics.find((e) => e.externalId === first.epic_id)!
  assert.equal(rolledUp.blocked, 0)
  assert.equal(rolledUp.state, "Done")
  assert.equal(
    renamed.epics.find((e) => e.externalId === orphan.id)?.id,
    all.unlinked[0].id,
  )
  assert.deepEqual(projectPortfolio(changed, reader).unlinked, [])
})
