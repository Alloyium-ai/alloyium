import { spawn } from "node:child_process"
import { fileURLToPath } from "node:url"
import { Ajv2020 } from "ajv/dist/2020.js"
import type { Pool } from "pg"
import catalog from "../config/mcp-tools.json" with { type: "json" }
import {
  audit,
  cancelRun,
  conflict,
  digest,
  get,
  id,
  must,
  type Space,
  type Actor,
  type Run,
  type Board,
} from "./model.ts"
import { recipe } from "./knowledge.ts"
import { learnReport } from "./learning.ts"
import { executable, has, live } from "./policy.ts"
import { access } from "./store.ts"
const ajv = new Ajv2020({ strict: false })
export const descriptors = catalog.tools.map((t) => ({
  ...t,
  ...(t.name === "a2a_code_run"
    ? {
        inputSchema: {
          ...t.inputSchema,
          properties: {
            ...t.inputSchema.properties,
            program: t.inputSchema.properties.program!.oneOf[0],
          },
        },
      }
    : {}),
}))
const validators = descriptors.map((t) => ({
  input: ajv.compile(t.inputSchema),
  output: ajv.compile(t.outputSchema),
}))
const adapters = catalog.adapters.map((t) => ajv.compile(t.output))
export const catalogDigest = digest([catalog.adapters, recipe])
const budget = "read_only_v1"
interface Params {
  query: string
  detail: string
  cursor?: string
  limit?: number
  run_id: string
  program: { revision_ref: string; manifest_digest: string }
  inputs: Run["inputs"]
  catalog_digest: string
  idempotency_key: string
}
function authorized(s: Space, r: Run) {
  const a = r.actor,
    x = get(s.releases, r.revision)
  const b = s.boards.find(
    (v) => v.epic === r.inputs.epic_id && v.project === r.inputs.project_id,
  )
  must(
    r.epoch === s.epoch &&
      b &&
      x.project === b.project &&
      x.body === recipe &&
      executable(s, a, x) &&
      has(s, a, "compute.read", b.unit, x.id),
  )
  return b
}
function state(r: Run) {
  return {
    run_id: r.id,
    state: r.state === "completed" ? "succeeded" : r.state,
    mode: "verified",
    budget_ref: budget,
    ...(r.state === "completed"
      ? {
          report: r.result,
          calls: r.reads,
          evidence_ref: r.digest,
          observed_from: new Date(r.time).toISOString(),
          observed_to: new Date(r.finished!).toISOString(),
        }
      : {}),
  }
}
export function code(s: Space, a: Actor, tool: string, args: unknown) {
  const index = descriptors.findIndex((t) => t.name === tool)
  must(
    index !== -1 && validators[index].input(args),
    "Invalid read tool or arguments",
    422,
  )
  const q = args as unknown as Params
  must(live(s, a))
  const output = (v: object) => {
    must(validators[index].output(v), "Invalid output", 500)
    return v
  }
  if (index === 0) {
    must(s.boards.some((b) => has(s, a, "compute.read", b.unit)))
    const matched = catalog.adapters.filter((t) =>
      t.id.toLowerCase().includes(q.query.toLowerCase()),
    )
    const cursor = (i: number) =>
      digest([a, s.id, s.epoch, catalogDigest, q.query, q.detail, i])
    const start = q.cursor
      ? matched.findIndex((_, i) => cursor(i) === q.cursor)
      : 0
    must(start >= 0)
    const end = start + (q.detail === "schema" ? 1 : (q.limit ?? 5))
    return output({
      catalog_digest: catalogDigest,
      items: matched.slice(start, end).map((t) => ({
        id: t.id,
        effect: t.effect,
        ...(q.detail === "name"
          ? {}
          : {
              summary: t.id.endsWith("epicTasks")
                ? "Read task IDs and statuses in one epic"
                : "Read one task’s directed dependencies",
            }),
        ...(q.detail === "schema"
          ? { signature: JSON.stringify([t.input, t.output]) }
          : {}),
      })),
      ...(end < matched.length ? { next_cursor: cursor(end) } : {}),
    })
  }
  if (index === 1) {
    const revision = q.program.revision_ref
    const x = get(s.releases, revision)
    must(
      q.catalog_digest === catalogDigest &&
        q.program.manifest_digest === x.digest,
    )
    const key = digest([a.member, a.delegation?.id, q.idempotency_key]),
      request = digest(q)
    const prior = s.runs.find((r) => r.key === key)
    if (prior) {
      authorized(s, prior)
      conflict(prior.request === request)
      return output(state(prior))
    }
    const row: Run = {
      id: id(),
      actor: a,
      revision,
      inputs: q.inputs,
      key,
      request,
      state: "queued",
      time: Date.now(),
      epoch: s.epoch,
    }
    authorized(s, row)
    must(
      s.runs.filter(
        (r) => r.actor.member === a.member && r.time > Date.now() - 60000,
      ).length < 12,
      "Run limit reached",
      429,
    )
    s.runs.push(row)
    audit(s, a, "compute.queued", row.id, x.scope.responsible)
    return output(state(row))
  }
  const row = get(s.runs, q.run_id)
  must(
    row.actor.member === a.member &&
      row.actor.delegation?.id === a.delegation?.id,
  )
  const b = authorized(s, row)
  if (index === 3 && ["queued", "running"].includes(row.state)) {
    cancelRun(row, "requested")
    audit(s, a, "compute.cancelled", row.id, b.unit)
  }
  return output(state(row))
}
export type ToolCall = (
  tool: string,
  args: Record<string, number>,
) => Promise<Record<string, unknown>>
export function localBoard(b: Board): ToolCall {
  return async (tool, args) => {
    if (tool === catalog.adapters[0].provider)
      return {
        ok: true,
        project_id: b.project,
        epic_id: b.epic,
        total: b.tasks.length,
        count: b.tasks.length,
        tasks: b.tasks,
      }
    const dependencies = b.tasks
      .find((x) => x.id === args.task_id)!
      .blockedBy.map((target) => ({
        task_id: args.task_id,
        depends_on_id: target,
        direction: "outbound",
        type: "blocked_by",
      }))
    return {
      ok: true,
      task_id: args.task_id,
      count: dependencies.length,
      dependencies,
    }
  }
}
export async function project(inputs: Run["inputs"], call: ToolCall) {
  const page = await call(catalog.adapters[0].provider, {
    ...inputs,
    limit: 50,
  })
  must(
    page.ok === true &&
      page.project_id === inputs.project_id &&
      page.epic_id === inputs.epic_id &&
      Array.isArray(page.tasks) &&
      page.total === page.tasks.length &&
      page.count === page.total &&
      page.tasks.length <= 50,
  )
  const tasks = page.tasks.map((x) => ({
    id: x.id ?? x.task_id,
    status: x.status,
  }))
  must(
    adapters[0](tasks) && new Set(tasks.map((x) => x.id)).size === tasks.length,
  )
  const active = tasks.filter((x) => x.status !== "Done")
  must(active.length <= 24)
  const edges: Record<number, unknown> = {}
  for (const { id } of active) {
    const p = await call(catalog.adapters[1].provider, {
      task_id: id,
      limit: 50,
      offset: 0,
    })
    must(
      p.ok === true &&
        p.task_id === id &&
        Array.isArray(p.dependencies) &&
        p.count === p.dependencies.length &&
        p.count < 50,
    )
    const projected = p.dependencies.map((x) => {
      must(x.task_id === id)
      return {
        target: x.depends_on_task_id ?? x.depends_on_id,
        direction: x.direction,
        type: x.type ?? x.dependency_type,
      }
    })
    must(adapters[1](projected))
    edges[id] = projected
  }
  return { input: inputs, tasks, edges, reads: active.length + 1 }
}
export class IncompleteBoard extends Error {}
export function isolated(data: Awaited<ReturnType<typeof project>>) {
  const dir = fileURLToPath(new URL("./", import.meta.url))
  return new Promise<unknown>((resolve, reject) => {
    const child = spawn(
      process.execPath,
      [
        "--permission",
        "--allow-fs-read=" + dir + "runner.mjs",
        "--allow-fs-read=" + dir + "blockers.mjs",
        "--max-old-space-size=32",
        dir + "runner.mjs",
      ],
      { env: {}, stdio: ["pipe", "pipe", "ignore"], timeout: 3000 },
    )
    let out = ""
    child.stdout.on("data", (chunk) => {
      out += chunk
      if (out.length > 16384) child.kill()
    })
    child.on("error", reject)
    child.stdin.on("error", reject)
    child.on("close", (c) => {
      try {
        if (c === 65 && out === "INCOMPLETE") throw new IncompleteBoard()
        must(c === 0)
        resolve(JSON.parse(out))
      } catch (e) {
        reject(e)
      }
    })
    child.stdin.end(JSON.stringify(data))
  })
}
export function failRun(s: Space, r: Run, reason: string, now = Date.now()) {
  if (!["running", "queued"].includes(r.state)) return
  r.state = "failed"
  r.failure = reason
  r.finished = now
  delete r.lease
  const unit =
    s.releases.find((x) => x.id === r.revision)?.scope.responsible ??
    s.units[0].id
  audit(s, r.actor, "compute.failed." + reason, r.id, unit)
}
export function expireRuns(s: Space, now = Date.now()) {
  for (const r of s.runs)
    if (r.state === "running" && (!r.started || r.started + 60000 < now))
      failRun(s, r, "lease_expired", now)
}
export async function drain(
  db: Pool,
  tenant: string,
  ref: string,
  provider?: (a: Actor, b: Board) => ToolCall,
) {
  const lease = id()
  let stage = "claim"
  try {
    const job = await access(db, tenant, (s) => {
      const r = get(s.runs, ref)
      if (r.state !== "queued") return
      authorized(s, r)
      r.state = "running"
      r.started = Date.now()
      r.attempt = id()
      r.lease = lease
      return r
    })
    if (!job) return
    stage = "projection"
    const projected = await project(job.inputs, async (tool, args) => {
      const b = await access(
        db,
        tenant,
        (s) => {
          const r = get(s.runs, ref)
          must(r.state === "running" && r.lease === lease)
          return authorized(s, r)
        },
        false,
      )
      return (provider ? provider(job.actor, b) : localBoard(b))(tool, args)
    })
    stage = "execution"
    const report = await isolated(projected)
    stage = "commit"
    await access(db, tenant, (s) => {
      const r = get(s.runs, ref)
      must(r.state === "running" && r.lease === lease)
      const b = authorized(s, r)
      r.result = report
      r.reads = projected.reads
      r.digest = digest([r.id, r.revision, projected, report])
      r.state = "completed"
      delete r.lease
      r.finished = Date.now()
      must(validators[2].output(state(r)))
      audit(s, r.actor, "compute.succeeded", r.id, b.unit)
      learnReport(s, r, b.unit)
    })
  } catch {
    await access(db, tenant, (s) => {
      const r = get(s.runs, ref)
      if (r.lease === lease || (r.state === "queued" && stage === "claim")) {
        failRun(s, r, stage)
        console.error(
          JSON.stringify({
            stage,
            tenant,
            run_id: ref,
            error_code: "run_failed",
          }),
        )
      }
    })
  }
}

// A failed tenant or job must never stop progress in the rest of this poll.
export async function processTenants(
  tenants: { tenant: string }[],
  pending: (tenant: string) => Promise<string[]>,
  execute: (tenant: string, id: string) => Promise<void>,
) {
  for (const { tenant } of tenants) {
    try {
      const refs = await pending(tenant)
      for (const ref of refs) {
        try {
          await execute(tenant, ref)
        } catch {
          console.error(
            JSON.stringify({
              stage: "drain",
              tenant,
              run_id: ref,
              error_code: "job_unavailable",
            }),
          )
        }
      }
    } catch {
      console.error(
        JSON.stringify({
          stage: "poll",
          tenant,
          error_code: "tenant_unavailable",
        }),
      )
    }
  }
}
