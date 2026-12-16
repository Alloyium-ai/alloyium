import { roundTrip } from "./fabric.ts"
import { example } from "./seed.ts"
import { get, id, must } from "./model.ts"
import { review, submit } from "./knowledge.ts"
import { canRead, privateRead } from "./policy.ts"
import { isolated, localBoard, project } from "./compute.ts"
const origin = process.env.CHECK_ORIGIN ?? "http://portal:8080"
const health = await fetch(origin + "/health", {
  signal: AbortSignal.timeout(4000),
})
must(health.ok && (await health.json()).ready)
const login = await fetch(origin + "/auth/login", { redirect: "manual" })
must(
  login.status === 303 &&
    new URL(login.headers.get("location")!).searchParams.get(
      "code_challenge_method",
    ) === "S256",
)
await roundTrip()
const s = example(
  "trial",
  ["alex", "reviewer", "finance"].map((username) => ({ username, id: id() })),
)
const [owner, reviewer, other] = s.members.map((m) => ({ member: m.id }))
const d = s.drafts[0],
  unit = s.members[0].seats[0].unit
must(!privateRead(s, reviewer, d))
const candidate = submit(s, owner, {
  draft: d.id,
  etag: d.etag,
  reviewer: reviewer.member,
  evidence: "Disposable verification",
  scope: {
    unit,
    responsible: unit,
    groups: [],
    jobs: [],
    visibility: "restricted",
    descendants: true,
  },
})
review(s, reviewer, {
  ...candidate,
  approve: true,
  reason: "Reproduced on isolated fixtures",
})
const r = get(s.releases, candidate.id)
must(canRead(s, reviewer, r) && !canRead(s, other, r))
const result = await isolated(
  await project({ project_id: 1, epic_id: 1 }, localBoard(s.boards[0])),
)
must(
  JSON.stringify(result) ===
    JSON.stringify({ examined: 2, blocked: [{ task: 1, by: [2] }] }),
)
console.log(
  "Portal and OIDC redirect ready. Signed NATS exchange passed. Disposable publication, denial and blocker checks passed.",
)
