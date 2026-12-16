import { readFileSync } from "node:fs"
import { Pool } from "pg"
import { must } from "./model.ts"
import { example } from "./seed.ts"
import { transaction, scoped } from "./store.ts"
const config = JSON.parse(
  readFileSync(
    (process.env.STATE ?? "/state") + "/admin/bootstrap.json",
    "utf8",
  ),
)
const db = new Pool({
  connectionString: process.env.ADMIN_DATABASE_URL ?? config.database,
})
try {
  await transaction(db, async (c) => {
    await c.query("SELECT pg_advisory_xact_lock(504812)")
    must(/^[A-Za-z0-9_-]{40,64}$/.test(config.password))
    if (
      !(await c.query("SELECT 1 FROM pg_roles WHERE rolname='alloyium'"))
        .rowCount
    )
      await c.query(
        "CREATE ROLE alloyium LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '" +
          config.password +
          "'",
      )
    await c.query(`
 CREATE TABLE IF NOT EXISTS migrations(version integer primary key);
 CREATE TABLE IF NOT EXISTS spaces(id uuid primary key,data jsonb NOT NULL CHECK(data->>'id'=id::text));
 ALTER TABLE spaces ENABLE ROW LEVEL SECURITY;
 ALTER TABLE spaces FORCE ROW LEVEL SECURITY;
 DROP POLICY IF EXISTS tenant ON spaces;
 CREATE POLICY tenant ON spaces USING (id::text=current_setting('app.tenant',true)) WITH CHECK(id::text=current_setting('app.tenant',true));
 CREATE TABLE IF NOT EXISTS directory(subject text NOT NULL,tenant uuid REFERENCES spaces,PRIMARY KEY(subject,tenant));
 CREATE TABLE IF NOT EXISTS logins(key text PRIMARY KEY, data jsonb NOT NULL, expires timestamptz NOT NULL);
 CREATE TABLE IF NOT EXISTS sessions(key text PRIMARY KEY, subject text NOT NULL, sid text, data jsonb NOT NULL, touched timestamptz DEFAULT now(), expires timestamptz NOT NULL);
 CREATE TABLE IF NOT EXISTS nonces(key text PRIMARY KEY, expires timestamptz NOT NULL);
 CREATE INDEX IF NOT EXISTS expiration ON sessions(expires);
 GRANT SELECT,UPDATE ON spaces TO alloyium;
 GRANT SELECT ON migrations,directory TO alloyium;
 GRANT SELECT,INSERT,UPDATE,DELETE ON logins,sessions,nonces TO alloyium;
 `)
    if (
      (
        await c.query(
          "INSERT INTO migrations VALUES (1) ON CONFLICT DO NOTHING",
        )
      ).rowCount
    ) {
      const spaces = config.spaces ?? [
        example(config.issuer, config.users, false, config.unit),
      ]
      if (config.tenant && !config.spaces) {
        const space: import("./model.ts").Space = spaces[0]
        space.id = config.tenant
        space.name = "Alloyium SDLC"
        space.units[0].name = "Alloyium"
        space.boards = []
        space.drafts = []
      }
      for (const s of spaces) {
        await scoped(c, s.id)
        await c.query("INSERT INTO spaces VALUES($1,$2)", [s.id, s])
        for (const m of s.members)
          await c.query("INSERT INTO directory VALUES($1,$2)", [
            m.identity,
            s.id,
          ])
      }
    }
  })
} finally {
  await db.end()
}
