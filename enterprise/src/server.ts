import { assets } from "./assets.ts"
import { createServer, type IncomingMessage } from "node:http"
import { readFileSync } from "node:fs"
import { z } from "zod"
import { Fault, get, must, digest } from "./model.ts"
import { authorization } from "./auth.ts"
import { access, connect, settings, tenants } from "./store.ts"
import { actions, dispatch, openapi, type Action } from "./actions.ts"
import { answer, ground } from "./assistant.ts"
import { bindRepository, refreshWorkspaceBoards } from "./project-catalog.ts"
import { nightlyReview } from "./project-memory.ts"
import { startProjectSync } from "./project-sync.ts"
import { tick } from "./workspace.ts"
import { prepareChecks } from "./skill-checks.ts"
import { authenticate } from "./agent.ts"
import { canSeeProject, currentProject } from "./sdlc.ts"
import { canChat, fleetChat } from "./fleet-chat.ts"
import { drain, expireRuns, processTenants } from "./compute.ts"
const config = settings(),
  db = connect()
const auth = await authorization(db, config)
const read = async (req: IncomingMessage) => {
  const chunks: Buffer[] = []
  let length = 0
  for await (const c of req) {
    length += c.length
    must(length <= 100000, "Request too large", 413)
    chunks.push(c)
  }
  return Buffer.concat(chunks).toString("utf8")
}
const server = createServer(async (req, res) => {
  const json = (x: unknown, status = 200) => {
    res.writeHead(status, { "Content-Type": "application/json" })
    res.end(JSON.stringify(x))
  }
  res.setHeader("Cache-Control", "private, no-store")
  res.setHeader("X-Content-Type-Options", "nosniff")
  res.setHeader("Referrer-Policy", "no-referrer")
  res.setHeader(
    "Content-Security-Policy",
    "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'; style-src 'self' 'unsafe-inline'",
  )
  try {
    const url = new URL(req.url!, config.origin),
      path = url.pathname
    must(url.origin === config.origin)
    const post = req.method === "POST"
    must(post || req.method === "GET")
    if (!post && path === "/health") {
      await db.query("SELECT 1 FROM migrations WHERE version=1")
      return json({ ready: true })
    }
    if (!post && Object.hasOwn(assets, path)) {
      res.setHeader(
        "Content-Type",
        assets[path].startsWith("text/")
          ? assets[path] + "; charset=utf-8"
          : assets[path],
      )
      return res.end(
        readFileSync(
          new URL(
            "../web" + (path === "/" ? "/index.html" : path),
            import.meta.url,
          ),
        ),
      )
    }
    if (!post && path === "/auth/login")
      return await auth.login(res, url.searchParams.get("view"))
    if (!post && path === "/auth/callback")
      return await auth.complete(req, res, url)
    if (post && path === "/auth/backchannel") {
      await auth.backchannel(await read(req))
      return json({})
    }
    let body: unknown = {}
    if (post) {
      must(
        req.headers["content-type"]?.split(";")[0] === "application/json",
        "Expected JSON",
        415,
      )
      body = JSON.parse(await read(req))
    }
    if (post && path === "/api/agent") {
      const { tenant } = z.object({ tenant: z.uuid() }).parse(body)
      const result = await access(db, tenant, async (s, c) => {
        const { data, actor } = authenticate(s, body)
        bindRepository(s, config.sdlc)
        must(
          (
            await c.query(
              "INSERT INTO nonces VALUES($1,now()+interval '90 seconds') ON CONFLICT DO NOTHING",
              ["agent/" + digest([tenant, data.nonce])],
            )
          ).rowCount,
        )
        return dispatch(s, actor, data.op as Action, data.body)
      })
      return json(result)
    }
    const user = await auth.session(req)
    if (post && path === "/auth/logout")
      return json(await auth.logout(res, user.key))
    if (!post && path === "/api/openapi.json") return json(openapi())
    if (!post && path === "/api/session") {
      const orgs = await tenants(db, user.subject)
      return json({
        name: user.data.name,
        tenant: orgs.find((x) => x.id === user.data.tenant)?.id,
        orgs,
        csrf: user.data.csrf,
        expires: user.expires,
      })
    }
    if (post && path === "/api/select") {
      await auth.choose(
        res,
        user,
        z.strictObject({ tenant: z.uuid() }).parse(body).tenant,
      )
      return json({ ok: true })
    }
    const tenant = user.data.tenant
    must(tenant && post && path.startsWith("/api/"))
    const op = path.slice(5) as Action
    if (
      [
        "grant",
        "seat",
        "suspend",
        "authorize",
        "revoke",
        "unit",
        "register",
        "delegate",
      ].includes(op)
    )
      must(
        Date.now() - user.data.login < 600000,
        "Sign in again for this operation",
        403,
      )
    const invoke = async <T>(
      fn: (s: import("./model.ts").Space, a: { member: string }) => T,
      write = true,
    ) =>
      access(
        db,
        tenant,
        async (s, c) => {
          const member = s.members.find(
            (m) => m.active && !m.disabled && m.identity === user.subject,
          )
          must(
            member &&
              (
                await c.query(
                  "SELECT 1 FROM sessions WHERE key=$1 AND expires>now() AND data->>'tenant'=$2 FOR SHARE",
                  [user.key, tenant],
                )
              ).rowCount,
          )
          bindRepository(s, config.sdlc)
          return fn(s, { member: member.id })
        },
        write,
      )
    const installation = config.sdlc
    const chatEnabled = process.env.ALLOYIUM_WORKSPACE_CHAT === "1"
    // This route is session-only. It is deliberately absent from the agent
    // dispatcher and the assistant's action list.
    if (path === "/api/fleet-chat") {
      must(
        chatEnabled && installation && installation.tenant === tenant,
        "Chat unavailable",
        403,
      )
      return json(
        await fleetChat(body, () =>
          invoke((s, a) => {
            must(canChat(s, a, installation), "Chat unavailable", 403)
            return a.member
          }, false),
        ),
      )
    }
    must(Object.hasOwn(actions, op))
    if (op === "query" && installation && tenant === installation.tenant) {
      actions.query.parse(body)
      const allowed = await invoke(
        (s, a) => canSeeProject(s, a, installation),
        false,
      )
      // Keep network I/O outside row locks and check the live membership again.
      const project = allowed ? await currentProject() : undefined
      return json(
        await invoke((s, a) => {
          const result = dispatch(s, a, op, body)
          return {
            ...result,
            ...(project && canSeeProject(s, a, installation)
              ? { project }
              : {}),
            ...(chatEnabled && canChat(s, a, installation)
              ? { fleetChat: true }
              : {}),
          }
        }, false),
      )
    }
    if (op === "runChecks") {
      const q = actions.runChecks.parse(body)
      const run = await invoke((s, a) => prepareChecks(s, a, q), false)
      const commit = await run()
      return json(await invoke(commit))
    }
    if (op === "ask") {
      const options = actions.ask.parse(body)
      const q = options.question
      const g = await invoke((s, a) => ground(s, a, q, options), false)
      const output = await answer(q, g, config.model)
      return json(
        await invoke((s, a) => {
          must(
            ground(s, a, q, options).version === g.version,
            "Access or sources changed. Retry.",
            409,
          )
          return output
        }, false),
      )
    }
    return json(
      await invoke(
        (s, a) => dispatch(s, a, op, body),
        !["query", "insights", "swarmHistory", "projectHistory"].includes(op),
      ),
    )
  } catch (e) {
    if (e instanceof Fault) return json({ error: e.message }, e.status)
    if (e instanceof z.ZodError || e instanceof SyntaxError)
      return json({ error: "Check the request fields" }, 422)
    console.error(
      JSON.stringify({
        stage: "request",
        request_id: crypto.randomUUID(),
        error_code: "operation_unavailable",
      }),
    )
    return json({ error: "Operation unavailable" }, 503)
  }
})
let busy = false,
  steps = 0
async function work() {
  if (busy) return
  busy = true
  try {
    const { rows } = await db.query("SELECT DISTINCT tenant FROM directory")
    await processTenants(
      rows,
      (tenant) =>
        access(db, tenant, (s) => {
          bindRepository(s, config.sdlc)
          if (steps % 40 === 0) {
            refreshWorkspaceBoards(s)
            nightlyReview(s)
          }
          tick(s)
          expireRuns(s)
          return s.runs
            .filter((j) => j.state === "queued")
            .slice(0, 2)
            .map((r) => r.id)
        }),
      (tenant, ref) => drain(db, tenant, ref),
    )
    if (++steps % 60 === 0)
      await db.query(
        "DELETE FROM nonces WHERE expires<now(); DELETE FROM sessions WHERE expires<now(); DELETE FROM logins WHERE expires<now()",
      )
  } catch {
    console.error(
      JSON.stringify({ stage: "poll", error_code: "directory_unavailable" }),
    )
  } finally {
    busy = false
  }
}
const stopSync = startProjectSync(db)
const timer = setInterval(work, 1500)
void work()
server.listen(Number(process.env.PORT ?? 8080), process.env.BIND ?? "127.0.0.1")
process.on("SIGTERM", () => {
  clearInterval(timer)
  stopSync()
  server.close(() => db.end())
})
