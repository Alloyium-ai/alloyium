import { marker } from "./revision.ts"
import { readFileSync } from "node:fs"
import { z } from "zod"
import { type Actor, type Space } from "./model.ts"
import { ceiling, person } from "./policy.ts"
import { identity } from "./seed.ts"

export const issuer = "http://authentik.localhost:9000/application/o/alloyium/"
export const origin = "http://alloyium.localhost:8088"
export const installation = z.strictObject({
  tenant: z.uuid(),
  unit: z.uuid(),
  subjects: z.array(z.uuid()).length(2),
})
export type Installation = z.infer<typeof installation>

export function canSeeProject(s: Space, actor: Actor, cfg: Installation) {
  const member = person(s, actor)
  return (
    !!member &&
    !actor.delegation &&
    s.id === cfg.tenant &&
    cfg.subjects.some((sub) => identity(issuer, sub) === member.identity) &&
    member.seats.some((seat) => seat.unit === cfg.unit) &&
    ceiling(s, actor, "knowledge.read", cfg.unit) &&
    ceiling(s, actor, "project.read", cfg.unit)
  )
}

const repo = "/alloyium/hello-alloyium"
const item = z.object({
  number: z.int().positive(),
  title: z.string().max(512),
})
const pull = item.extend({
  head: z.object({ sha: z.string().regex(/^[0-9a-f]{40,64}$/) }),
  base: z.object({
    ref: z.string().max(255),
    sha: z.string().optional(),
    repo: z.object({ id: z.int().positive() }).optional(),
  }),
})

// Never use a response URL, branch name, or user-supplied path as a request target.
export async function projectView(
  request = fetch,
  token = () => readFileSync("/state/app/reader", "utf8").trim(),
  events = process.env.ALLOYIUM_EVENTS === "1",
) {
  const url = "http://forgejo.localhost:3000" + repo
  try {
    const credential = token()
    const read = async (path: string) => {
      const response = await request(
        "http://forgejo:3000/api/v1/repos" + repo + path,
        {
          headers: { Authorization: "token " + credential },
          redirect: "error",
          signal: AbortSignal.timeout(2500),
        },
      )
      if (!response.ok) throw Error("Forgejo read failed")
      return response.json()
    }
    const [issues, pulls] = await Promise.all([
      read("/issues?state=open&type=issues&limit=5"),
      read("/pulls?state=open&limit=5"),
    ])
    const items = pull.array().max(5).parse(pulls)
    const queue = await Promise.all(
      items.map(async (p) => {
        const row = {
          number: p.number,
          title: p.title,
          sha: p.head.sha,
          base: p.base.ref,
        }
        if (!events) return row
        // Never surface comment text or accept a marker from another user.
        try {
          const wanted = marker(
            p.base.repo?.id ?? 0,
            p.number,
            p.head.sha,
            p.base.ref,
            p.base.sha,
          )
          const deadline = Date.now() + 3000
          for (let page = 1; page <= 10 && Date.now() < deadline; page++) {
            const comments = await read(
              "/issues/" + p.number + "/comments?limit=50&page=" + page,
            )
            if (!Array.isArray(comments)) throw Error("Invalid comments")
            if (
              comments.some(
                (c) =>
                  c?.user?.login === "alloyium-review" &&
                  typeof c.body === "string" &&
                  c.body.trimEnd().endsWith(wanted),
              )
            )
              return { ...row, review: "posted" }
            if (comments.length < 50) return { ...row, review: "waiting" }
          }
          return { ...row, review: "unknown" }
        } catch {
          console.warn(
            JSON.stringify({
              stage: "review_status",
              pr: p.number,
              error_code: "unverified",
            }),
          )
          return { ...row, review: "unknown" }
        }
      }),
    )
    return { url, issues: item.array().max(5).parse(issues), pulls: queue }
  } catch {
    console.warn(
      JSON.stringify({ stage: "project", error_code: "unavailable" }),
    )
    return { url, unavailable: true }
  }
}

// Only the single enrolled repository projection is shared. Each request still
// checks its membership and authorization before and after this read.
export function coalesce<T>(load: () => Promise<T>, ttl = 2000) {
  let entry: Promise<T> | undefined
  let until = 0
  return () => {
    if (entry && Date.now() < until) return entry
    until = Infinity
    entry = load().then(
      (v) => {
        until = Date.now() + ttl
        return v
      },
      (e) => {
        until = 0
        throw e
      },
    )
    return entry
  }
}
export const currentProject = coalesce(() => projectView())
