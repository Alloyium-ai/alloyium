import { readFileSync, writeFileSync } from "node:fs"
import { Pool } from "pg"
import { transaction, scoped } from "./store.ts"
import { backup, restore } from "./transfer.ts"
import { synchronize } from "./directory.ts"
import { provision, ingest } from "./onboarding.ts"
import { must } from "./model.ts"
const [op, ref, path, keyFile, signature] = process.argv.slice(2)
const cfg = JSON.parse(
  readFileSync(
    (process.env.STATE ?? "/state") + "/admin/bootstrap.json",
    "utf8",
  ),
)
const db = new Pool({
  connectionString: process.env.ADMIN_DATABASE_URL ?? cfg.database,
})
try {
  if (op === "create") {
    const s = provision(cfg.issuer, JSON.parse(readFileSync(ref, "utf8")))
    await transaction(db, async (c) => {
      await scoped(c, s.id)
      await c.query("INSERT INTO spaces VALUES ($1,$2)", [s.id, s])
      for (const m of s.members)
        await c.query("INSERT INTO directory VALUES ($1,$2)", [
          m.identity,
          s.id,
        ])
    })
    console.log("Created", s.id, s.units.length, "units")
  } else if (op === "import" || op === "dry-run") {
    const result = await transaction(db, async (c) => {
      await scoped(c, ref)
      const {
        rows: [row],
      } = await c.query("SELECT data FROM spaces WHERE id=$1 FOR UPDATE", [ref])
      must(row)
      const result = ingest(
        row.data,
        cfg.issuer,
        readFileSync(keyFile, "utf8"),
        readFileSync(path),
        readFileSync(signature),
        op === "import",
      )
      if (result.applied)
        await c.query("UPDATE spaces SET data=$2 WHERE id=$1", [ref, row.data])
      return result
    })
    console.log(result)
  } else if (op === "backup") {
    const data = await backup(db, ref, readFileSync(keyFile))
    writeFileSync(path, data, { mode: 0o600, flag: "wx" })
    console.log("Encrypted snapshot", ref)
  } else if (op === "restore" || op === "inspect") {
    const s = restore(readFileSync(path), readFileSync(keyFile))
    must(s.id === ref)
    if (op === "restore")
      await transaction(db, async (c) => {
        await scoped(c, s.id)
        await c.query("INSERT INTO spaces VALUES ($1,$2)", [s.id, s])
        for (const m of s.members)
          await c.query("INSERT INTO directory VALUES($1,$2)", [
            m.identity,
            s.id,
          ])
      })
    console.log(
      op,
      s.id,
      s.releases.length,
      "revisions",
      s.events.length,
      "events",
    )
  } else if (op === "sync") {
    const policy = JSON.parse(readFileSync(keyFile, "utf8"))
    must(policy.issuer === cfg.issuer)
    const bytes = readFileSync(path)
    const changes = await transaction(db, async (c) => {
      await scoped(c, ref)
      const {
        rows: [row],
      } = await c.query("SELECT data FROM spaces WHERE id=$1 FOR UPDATE", [ref])
      must(row)
      const result = synchronize(
        row.data,
        policy,
        bytes,
        readFileSync(signature),
      )
      for (const m of row.data.members)
        await c.query(
          "INSERT INTO directory VALUES($1,$2) ON CONFLICT DO NOTHING",
          [m.identity, ref],
        )
      await c.query("UPDATE spaces SET data=$2 WHERE id=$1", [ref, row.data])
      return result
    })
    console.log("Directory synchronized", changes)
  } else if (op === "inventory") {
    const rows = await db.query("SELECT DISTINCT tenant FROM directory")
    for (const { tenant } of rows.rows)
      await transaction(db, async (c) => {
        await scoped(c, tenant)
        const {
          rows: [row],
        } = await c.query("SELECT data FROM spaces WHERE id=$1", [tenant])
        console.log(
          JSON.stringify({
            id: tenant,
            name: row.data.name,
            units: row.data.units,
            revision: row.data.directoryRevision ?? 0,
          }),
        )
      })
  } else throw new Error("Use inventory, sync, backup, inspect or restore")
} finally {
  await db.end()
}
