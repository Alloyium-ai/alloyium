// Operator-only intake. The server, CLI and scheduled poll all use the same
// target and publisher policy. No caller-supplied URL or credentials.
import { constants } from "node:fs"
import { open } from "node:fs/promises"
import type { Pool } from "pg"
import { z } from "zod"
import {
  conflict,
  digest,
  get,
  key,
  must,
  safeBody,
  type Space,
} from "./model.ts"
import { reconcileProjects } from "./project-catalog.ts"
import type { ProjectFeed } from "./project-types.ts"
import { access, connect } from "./store.ts"

const maxBytes = 16 * 1024 * 1024
const maxRows = 25000
const pageSize = 100
const positive = z.int().positive()
const path = z.string().startsWith("/").max(4096)
const source = z
  .string()
  .regex(/^[a-z][a-z0-9_-]{0,47}$/)
  .refine((v) => !["workspace", "local", "forgejo"].includes(v))
const target = { tenant: z.uuid(), unit: key, source }
const policy = z.strictObject({
  ...target,
  publishToUnit: z.literal(true),
  projects: z.union([z.literal("all"), z.array(positive).min(1).max(maxRows)]),
  intervalSeconds: z.int().min(60).max(86400).default(300),
  input: z.union([
    z.strictObject({ snapshot: path }),
    z.strictObject({
      origin: z
        .url()
        .refine((v) => v.startsWith("https://") && new URL(v).origin === v),
      tokenFile: path,
      // Some legacy /api/epics endpoints return the complete project in one array.
      epicPages: z.enum(["offset", "single"]).default("offset"),
    }),
  ]),
})
type Policy = z.infer<typeof policy>

const text = (max: number) => z.string().trim().min(1).max(max)
const updated = z.int().nonnegative().max(8640000000000000).optional()
const snapshot = z.strictObject({
  ...target,
  projectCount: z.int().nonnegative(),
  epicCount: z.int().nonnegative(),
  projects: z
    .array(
      z.strictObject({
        id: positive,
        name: text(200),
        description: z.string().max(2000).optional(),
        updated,
      }),
    )
    .max(maxRows),
  epics: z
    .array(
      z.strictObject({
        id: positive,
        projectId: positive.nullable(),
        title: text(512),
        state: text(48),
        blocked: z.int().nonnegative().optional(),
        updated,
      }),
    )
    .max(maxRows),
})

// Read one pinned, private regular file. Bound even a concurrent append and
// reject a partial read. Operators replace files by atomic rename.
async function privateFile(file: string, limit: number) {
  const fh = await open(
    path.parse(file),
    constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW,
  )
  try {
    const info = await fh.stat()
    must(
      info.isFile() &&
        !(info.mode & 0o077) &&
        [0, process.getuid?.()].includes(info.uid) &&
        info.size > 0 &&
        info.size <= limit,
    )
    const buf = Buffer.alloc(info.size + 1)
    let n = 0
    while (n < buf.length) {
      const { bytesRead } = await fh.read(buf, n, buf.length - n)
      if (!bytesRead) break
      n += bytesRead
    }
    must(n === info.size)
    return new TextDecoder("utf-8", { fatal: true }).decode(buf.subarray(0, n))
  } finally {
    await fh.close()
  }
}

function validate(cfg: Policy, raw: unknown): ProjectFeed {
  const { tenant, unit, source, projectCount, epicCount, projects, epics } =
    snapshot.parse(raw)
  must(tenant === cfg.tenant && unit === cfg.unit && source === cfg.source)
  must(projectCount === projects.length && epicCount === epics.length)
  const ids = new Set(projects.map((p) => p.id))
  must(
    ids.size === projects.length &&
      new Set(epics.map((e) => e.id)).size === epics.length,
  )
  if (cfg.projects !== "all") {
    const allowed = new Set(cfg.projects)
    must(
      allowed.size === cfg.projects.length &&
        allowed.size === ids.size &&
        projects.every((p) => allowed.has(p.id)),
    )
  }
  for (const p of projects) {
    safeBody(p.name)
    if (p.description) safeBody(p.description)
  }
  for (const e of epics) {
    must(e.projectId === null ? cfg.projects === "all" : ids.has(e.projectId))
    safeBody(e.title)
    safeBody(e.state)
  }
  return { unit, source, projects, epics }
}

const row = z.record(z.string(), z.unknown())
// Public Taskboard v1 advertises a complete, revision-pinned list of epics,
// including unassigned work. Legacy lists have no such completeness promise.
const inventoryPage = z.object({
  inventory_version: z.literal(1),
  revision: z.string().regex(/^[a-f0-9]{32}$/),
  total: z.int().nonnegative().max(maxRows),
  offset: z.int().nonnegative(),
  limit: positive.max(pageSize),
  has_more: z.boolean(),
})
const rowId = z.union([
  positive,
  z
    .string()
    .regex(/^[1-9][0-9]*$/)
    .transform(Number)
    .pipe(positive),
])
function timestamp(item: z.infer<typeof row>) {
  const value = item.updated_at ?? item.created_at
  if (value == null) return undefined
  must(typeof value === "string")
  const ms = Date.parse(
    /(?:z|[+-]\d\d:?\d\d)$/i.test(value) ? value : value + "Z",
  )
  must(Number.isFinite(ms))
  return ms
}

// Download into a staging area before taking a database write lock. Only
// public project and epic labels can leave the HTTP adapter.
async function crawl(cfg: Policy, request: typeof fetch, signal: AbortSignal) {
  const input = cfg.input
  must("origin" in input)
  const { origin, epicPages, tokenFile } = input
  const secret = (await privateFile(tokenFile, 8192)).trim()
  must(/^[\x21-\x7e]+$/.test(secret))
  function label(value: unknown, max: number) {
    const result = text(max).parse(value)
    must(!result.includes(secret))
    return result
  }
  let requests = 0,
    remaining = maxBytes
  async function read(url: URL) {
    signal.throwIfAborted()
    must(++requests <= 5000)
    const res = await request(url, {
      redirect: "error",
      headers: {
        authorization: "Bearer " + secret,
        accept: "application/json",
      },
      signal: AbortSignal.any([signal, AbortSignal.timeout(10000)]),
    })
    must(res.status === 200 && res.body)
    const reader = res.body.getReader()
    const chunks: Uint8Array[] = []
    let bytes = 0
    try {
      for (;;) {
        const part = await reader.read()
        if (part.done) break
        bytes += part.value.length
        remaining -= part.value.length
        must(bytes <= 2 * 1024 * 1024 && remaining >= 0)
        chunks.push(part.value)
      }
    } finally {
      await reader.cancel()
    }
    return JSON.parse(
      new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks)),
    ) as unknown
  }

  const projects: ProjectFeed["projects"] = [],
    epics: ProjectFeed["epics"] = []
  const allowed = cfg.projects === "all" ? undefined : new Set(cfg.projects)
  const projectIds = new Set<number>(),
    epicIds = new Set<number>()
  let revision: string | undefined
  async function pages(scope: "projects" | "all" | number) {
    const field = scope === "projects" ? "projects" : "epics"
    const single = !revision && field === "epics" && epicPages === "single"
    let offset = 0,
      promised = false,
      total: number | undefined
    for (;;) {
      const url = new URL("/api/" + field, origin)
      if (typeof scope === "number")
        url.searchParams.set("project_id", String(scope))
      if (revision) url.searchParams.set("revision", revision)
      if (!single) {
        url.searchParams.set("limit", String(pageSize))
        url.searchParams.set("offset", String(offset))
      }
      const raw = await read(url)
      const envelope = Array.isArray(raw) ? { [field]: raw } : row.parse(raw)
      if (
        revision ||
        envelope.inventory_version !== undefined ||
        envelope.revision !== undefined
      ) {
        const page = inventoryPage.parse(envelope)
        if (field === "projects" && offset === 0) revision = page.revision
        // Missing, changed or newly introduced metadata fails the entire
        // crawl. Never splice responses from different database snapshots.
        must(revision === page.revision && Array.isArray(envelope[field]))
      }
      const rows = z
        .array(row)
        .max(single ? maxRows : pageSize)
        .parse(envelope[field] ?? envelope.items ?? envelope.data)
      must(!promised || rows.length > 0)
      must(
        !envelope.truncated &&
          !envelope.partial &&
          envelope.ok !== false &&
          envelope.complete !== false &&
          !envelope.error &&
          !envelope.next_cursor &&
          !envelope.nextCursor &&
          !envelope.next,
      )
      if (field === "epics" && envelope.project_id != null)
        must(rowId.parse(envelope.project_id) === scope)
      if (envelope.offset !== undefined) must(offset === envelope.offset)
      const limit =
        envelope.limit === undefined ? pageSize : positive.parse(envelope.limit)
      must(
        single
          ? envelope.limit === undefined || rows.length <= limit
          : limit <= pageSize && rows.length <= limit,
      )
      if (envelope.total !== undefined) {
        const count = z.int().nonnegative().max(maxRows).parse(envelope.total)
        must(total === undefined || total === count)
        total = count
      }
      for (const r of rows) {
        if (revision) {
          positive.parse(r.id)
          must(typeof r.updated_at === "string")
        }
        if (scope === "projects") {
          const id = rowId.parse(r.project_id ?? r.id)
          if (r.id != null) must(rowId.parse(r.id) === id)
          must(!projectIds.has(id) && projectIds.size < maxRows)
          projectIds.add(id)
          if (!allowed || allowed.has(id))
            projects.push({
              id,
              name: label(r.name, 200),
              updated: timestamp(r),
            })
        } else {
          const id = rowId.parse(r.id)
          must(!epicIds.has(id) && epicIds.size < maxRows)
          epicIds.add(id)
          if (revision) {
            // Never infer membership from the query alone. Only a full,
            // explicitly approved inventory may publish an unassigned epic.
            const projectId = positive.nullable().parse(r.project_id)
            must(scope === "all" || scope === projectId)
            epics.push({
              id,
              projectId,
              title: label(r.title, 512),
              state: label(r.status, 48),
              blocked: z.int().nonnegative().parse(r.blocked),
              updated: timestamp(r),
            })
            continue
          }
          // Legacy filtered lists can omit identity. Confirm the epic
          // itself before publishing its title to a unit.
          must(typeof scope === "number")
          let epic = r
          if (
            r.project_id === null ||
            (r.project_id === undefined && envelope.project_id == null)
          ) {
            const detail = row.parse(
              await read(new URL("/api/epics/" + id, origin)),
            )
            must(detail.ok !== false && !detail.error)
            epic = row.parse(detail.epic ?? detail)
            must(
              rowId.parse(epic.id) === id &&
                rowId.parse(epic.project_id) === scope,
            )
          } else if (r.project_id !== undefined) {
            must(rowId.parse(r.project_id) === scope)
          }
          epics.push({
            id,
            projectId: scope,
            title: label(epic.title, 512),
            state: label(epic.status ?? epic.state, 48),
            updated: timestamp(epic),
          })
        }
      }
      offset += rows.length
      if (total !== undefined) must(offset <= total)
      const more = z
        .boolean()
        .optional()
        .parse(envelope.has_more ?? envelope.hasMore)
      const next = envelope.next_offset ?? envelope.nextOffset
      if (next != null)
        must(next === offset && more !== false && total !== offset)
      promised = more === true || next != null
      if (total !== undefined && more !== undefined)
        must(more ? offset < total : offset === total)
      if (single || !rows.length || more === false || total === offset) {
        must(!promised && (total === undefined || offset === total))
        return
      }
      // A source may silently cap page size below the requested limit.
      // Keep walking by actual row count, even after a short nonempty page.
    }
  }
  await pages("projects")
  if (revision && cfg.projects === "all") {
    // A full scan costs one request per page, even for many empty projects.
    await pages("all")
  } else {
    let next = 0
    await Promise.all(
      Array.from({ length: Math.min(projects.length, 4) }, async () => {
        while (next < projects.length) await pages(projects[next++].id)
      }),
    )
  }
  signal.throwIfAborted()
  return validate(cfg, {
    tenant: cfg.tenant,
    source: cfg.source,
    unit: cfg.unit,
    projects,
    epics: epics.sort((a, b) => a.id - b.id),
    projectCount: projects.length,
    epicCount: epics.length,
  })
}

async function projectInventory(
  cfg: Policy,
  request: typeof fetch,
  signal: AbortSignal,
) {
  if ("snapshot" in cfg.input)
    return validate(
      cfg,
      JSON.parse(await privateFile(cfg.input.snapshot, maxBytes)),
    )
  const batch = new AbortController()
  try {
    return await crawl(
      cfg,
      request,
      AbortSignal.any([batch.signal, signal, AbortSignal.timeout(120000)]),
    )
  } finally {
    batch.abort()
  }
}

async function configuration(file: string) {
  return policy.parse(JSON.parse(await privateFile(file, 65536)))
}
function generation(s: Space, cfg: Policy) {
  must(
    s.id === cfg.tenant &&
      !s.unavailable &&
      (!s.directoryUntil || s.directoryUntil > Date.now()),
  )
  get(s.units, cfg.unit)
  const projects = (s.portfolio?.projects ?? []).filter(
    (p) => p.source === cfg.source,
  )
  const epics = (s.portfolio?.epics ?? []).filter(
    (e) => e.source === cfg.source,
  )
  must(
    projects.every((p) => p.unit === cfg.unit) &&
      epics.every((e) => e.unit === cfg.unit),
  )
  // A concurrent import of this source invalidates the staged feed. Unrelated
  // work and read acknowledgments must not starve a long crawl.
  return digest([
    s.epoch,
    projects.map((p) => [p.id, p.name, p.sourceUpdated]),
    epics,
  ])
}
export async function syncProjects(
  db: Pool,
  file: string,
  apply: boolean,
  signal = new AbortController().signal,
  request = fetch,
) {
  const cfg = await configuration(file)
  const before = await access(db, cfg.tenant, (s) => generation(s, cfg), false)
  const feed = await projectInventory(cfg, request, signal)
  conflict(digest(await configuration(file)) === digest(cfg))
  const counts = await access(
    db,
    cfg.tenant,
    (s) => {
      signal.throwIfAborted()
      conflict(generation(s, cfg) === before)
      return reconcileProjects(s, feed)
    },
    apply,
  )
  return { counts, interval: cfg.intervalSeconds }
}

export function startProjectSync(db: Pool) {
  const file = process.env.ALLOYIUM_PROJECT_SYNC_FILE
  if (!file) return () => {}
  const abort = new AbortController()
  let timer: NodeJS.Timeout | undefined
  async function poll() {
    let delay = 60
    try {
      const result = await syncProjects(db, file!, true, abort.signal)
      delay = result.interval
    } catch {
      if (!abort.signal.aborted)
        console.error(
          JSON.stringify({
            stage: "project_sync",
            error_code: "refresh_failed",
          }),
        )
    }
    if (!abort.signal.aborted) timer = setTimeout(poll, delay * 1000).unref()
  }
  void poll()
  return () => {
    abort.abort()
    clearTimeout(timer)
  }
}

if (import.meta.main) {
  try {
    const [mode, file, ...extra] = process.argv.slice(2)
    must((mode === "--dry-run" || mode === "--apply") && file && !extra.length)
    const db = connect()
    try {
      const { counts } = await syncProjects(db, file, mode === "--apply")
      console.log(JSON.stringify({ mode, ...counts }))
    } finally {
      await db.end()
    }
  } catch {
    console.error(
      "Project sync failed. Check the approved configuration, target, inventory and source availability.",
    )
    process.exitCode = 1
  }
}
