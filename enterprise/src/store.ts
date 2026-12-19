import { installation, issuer, origin, type Installation } from "./sdlc.ts"
import { readFileSync } from "node:fs"
import { Pool, type PoolClient } from "pg"
import { must, type Space } from "./model.ts"
export function settings() {
  const config = JSON.parse(
    readFileSync(
      process.env.CONFIG_FILE ??
        (process.env.STATE ?? "/state") + "/app/config.json",
      "utf8",
    ),
  )
  for (const k of ["origin", "issuer", "clientId", "clientSecret", "database"])
    must(
      typeof config[k] === "string" && config[k].length > 0,
      "Missing setting " + k,
    )
  if (config.sdlc !== undefined) {
    config.sdlc = installation.parse(config.sdlc)
    must(config.origin === origin && config.issuer === issuer)
  }
  for (const key of ["origin", "issuer"]) {
    const u = new URL(config[key])
    must(
      u.protocol === "https:" ||
        (u.protocol === "http:" && u.hostname === "localhost") ||
        !!config.sdlc,
    )
    must(!u.username && !u.password && !u.search && !u.hash)
    if (key === "origin") must(u.origin === config.origin)
  }
  return config as {
    origin: string
    issuer: string
    clientId: string
    clientSecret: string
    database: string
    sdlc?: Installation
    model?: { url: string; name: string; token?: string; projects?: boolean }
  }
}
export function connect() {
  const pool = new Pool({
    connectionString: process.env.DATABASE_URL ?? settings().database,
    connectionTimeoutMillis: 4500,
    max: 12,
    statement_timeout: 8000,
  })
  pool.on("error", () =>
    console.error(
      JSON.stringify({ stage: "postgres", error_code: "idle_client_lost" }),
    ),
  )
  return pool
}
export async function transaction<T>(
  db: Pool,
  work: (c: PoolClient) => Promise<T>,
) {
  const c = await db.connect()
  let discard = false
  let lost: Error | undefined
  // pg-pool removes its idle error listener while this client is checked out.
  // A failed query and an asynchronous socket error can both reach us.
  const disconnected = (error: Error) => {
    if (lost) return
    lost = error
    discard = true
    console.error(
      JSON.stringify({
        stage: "postgres",
        error_code: "active_client_lost",
        decision: "discard",
      }),
    )
  }
  c.on("error", disconnected)
  try {
    await c.query("BEGIN")
    const result = await work(c)
    if (lost) throw lost
    await c.query("COMMIT")
    return result
  } catch (e) {
    try {
      await c.query("ROLLBACK")
    } catch {
      discard = true
      console.error(
        JSON.stringify({
          stage: "postgres",
          error_code: "rollback_failed",
          decision: "discard",
        }),
      )
    }
    throw e
  } finally {
    c.off("error", disconnected)
    c.release(discard)
  }
}
export async function scoped(c: PoolClient, tenant: string) {
  await c.query("SELECT set_config('app.tenant',$1,true)", [tenant])
}
export async function access<T>(
  db: Pool,
  tenant: string,
  fn: (s: Space, c: PoolClient) => T | Promise<T>,
  write = true,
) {
  return transaction(db, async (c) => {
    await scoped(c, tenant)
    const {
      rows: [row],
    } = await c.query(
      "SELECT data FROM spaces WHERE id=$1" +
        (write ? " FOR UPDATE" : " FOR SHARE"),
      [tenant],
    )
    must(row && row.data.id === tenant)
    const s: Space = row.data
    const before = write ? JSON.stringify(s) : ""
    const out = await fn(s, c)
    if (write && before !== JSON.stringify(s)) {
      await c.query("UPDATE spaces SET data=$2 WHERE id=$1", [tenant, s])
    }
    return out
  })
}
export async function tenants(db: Pool, subject: string) {
  const { rows } = await db.query(
    "SELECT tenant FROM directory WHERE subject=$1",
    [subject],
  )
  const available = []
  for (const row of rows) {
    const item = await access(
      db,
      row.tenant,
      (s) => {
        const member = s.members.find(
          (m) => m.active && !m.disabled && m.identity === subject,
        )
        return member
          ? { id: s.id, name: s.name, member: member.id }
          : undefined
      },
      false,
    )
    if (item) available.push(item)
  }
  return available
}
