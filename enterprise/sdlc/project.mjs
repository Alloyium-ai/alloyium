import {
  readFileSync,
  writeFileSync,
  existsSync,
  rmSync,
  renameSync,
} from "node:fs"

const receipt = "/bootstrap/project.json"
const org = "/orgs/alloyium"
const repo = "/repos/alloyium/hello-alloyium"
const branch = "docs/first-review"
const admin = "/bootstrap/admin"
function starter(saved) {
  if (process.env.ALLOYIUM_EVENTS !== "1") return
  const sample = {
    repository: saved.repository,
    issue: saved.issue,
    pull: saved.pull,
    branch,
  }
  writeFileSync("/target/sample.new", JSON.stringify(sample), { mode: 0o600 })
  renameSync("/target/sample.new", "/target/sample.json")
}
if (existsSync(receipt)) {
  if (process.env.ALLOYIUM_EVENTS === "1") {
    const saved = JSON.parse(readFileSync(receipt, "utf8"))
    if (
      !saved.hookId ||
      String(saved.repository) !== readFileSync("/target/repo", "utf8")
    )
      throw Error("Restored event target does not match project enrollment")
  }
  starter(JSON.parse(readFileSync(receipt, "utf8")))
  rmSync(admin, { force: true })
  console.log("Project already provisioned. Preserving local changes.")
  process.exit(0)
}
const basic = Buffer.from(
  "forge-owner:" + readFileSync(admin, "utf8"),
).toString("base64")

async function api(path, body, method = body ? "POST" : "GET") {
  const res = await fetch("http://forgejo:3000/api/v1" + path, {
    headers: {
      Authorization: "Basic " + basic,
      "Content-Type": "application/json",
    },
    method,
    body: JSON.stringify(body),
    redirect: "error",
    signal: AbortSignal.timeout(20000),
  })
  if (res.status === 404 && method === "GET") return null
  if (!res.ok)
    throw Error("Forgejo " + method + " " + path + " returned " + res.status)
  return res.status === 204 ? true : res.json()
}

if (!(await api(org)))
  await api("/orgs", { username: "alloyium", visibility: "private" })
const project =
  (await api(repo)) ??
  (await api(org + "/repos", {
    name: "hello-alloyium",
    private: true,
    auto_init: true,
    default_branch: "main",
    description: "Practice a change, a review and a reusable lesson.",
  }))
if (!project.private || project.default_branch !== "main")
  throw Error("Unexpected starter repository")
if (!(await api(org + "/teams")).some((team) => team.name === "Developers")) {
  await api(org + "/teams", {
    name: "Developers",
    permission: "write",
    includes_all_repositories: true,
    units: ["repo.code", "repo.issues", "repo.pulls"],
  })
}
await api(
  repo + "/collaborators/alloyium-reader",
  { permission: "read" },
  "PUT",
)
const protection = {
  rule_name: "main",
  branch_name: "main",
  enable_push: false,
  required_approvals: 1,
  apply_to_admins: true,
  dismiss_stale_approvals: true,
  block_on_rejected_reviews: true,
}
if (
  !(await api(repo + "/branch_protections")).some(
    (p) => p.rule_name === "main" || p.branch_name === "main",
  )
) {
  await api(repo + "/branch_protections", protection)
}
const rule = await api(repo + "/branch_protections/main")
if (
  !rule ||
  rule.enable_push ||
  rule.required_approvals !== 1 ||
  !rule.dismiss_stale_approvals
) {
  throw Error("Expected protected main with one fresh approval")
}
// Install the hook before creating the example PR. The worker can read code and
// comment, but has no push permission, administrative token or merge authority.
let hookId
if (process.env.ALLOYIUM_EVENTS === "1") {
  await api(
    repo + "/collaborators/alloyium-review",
    { permission: "read" },
    "PUT",
  )
  const target = "/target/repo"
  const repoId = String(project.id)
  if (existsSync(target) && readFileSync(target, "utf8") !== repoId)
    throw Error("Repository ID changed. Check the installation volumes.")
  writeFileSync(target + ".new", repoId, { mode: 0o600 })
  renameSync(target + ".new", target)
  const url = "http://forge-events:8090/hooks/forgejo"
  const hooks = await api(repo + "/hooks")
  const existing = hooks.find((h) => h.config.url === url)
  const hook = {
    type: "forgejo",
    active: true,
    events: [
      "pull_request",
      "pull_request_sync",
      "pull_request_review",
      "pull_request_review_approved",
      "pull_request_review_rejected",
      "pull_request_review_comment",
      "pull_request_label",
    ],
    config: {
      url,
      content_type: "json",
      secret: readFileSync("/hook/secret", "utf8"),
    },
  }
  const configured = existing
    ? await api(repo + "/hooks/" + existing.id, hook, "PATCH")
    : await api(repo + "/hooks", hook)
  if (!configured.active || !configured.events.includes("pull_request"))
    throw Error("Forgejo event registration failed")
  hookId = configured.id
}
const title = "Document a safe rollback"
const issue =
  (await api(repo + "/issues?state=all&type=issues")).find(
    (i) => i.title === title,
  ) ??
  (await api(repo + "/issues", {
    title,
    body: "Give the on-call engineer a way to verify a rollback. Include the signal to check, who owns it and what to do if it fails.",
  }))
if (!(await api(repo + "/branches/docs%2Ffirst-review"))) {
  const guide =
    "# Rollback checklist\n\n1. The release owner records the last known good revision.\n2. Restore that revision and check the health endpoint.\n3. Compare error rates to the pre-release baseline for ten minutes.\n4. If errors persist, pause deployments and page the on-call engineer.\n"
  await api(repo + "/contents/ROLLBACK.md", {
    branch: "main",
    new_branch: branch,
    content: Buffer.from(guide).toString("base64"),
    message: "Document the rollback check and escalation path",
  })
}
const pr =
  (await api(repo + "/pulls?state=all")).find((p) => p.head.ref === branch) ??
  (await api(repo + "/pulls", {
    head: branch,
    base: "main",
    title: "Add a rollback checklist",
    body:
      "Closes #" +
      issue.number +
      "\n\nReview the recovery signal and escalation path. Leave feedback or approve the change. Capture the reasoning as a private Alloyium draft.",
  }))
writeFileSync(
  receipt,
  JSON.stringify({
    repository: project.id,
    hookId,
    issue: issue.number,
    pull: pr.number,
  }),
  { mode: 0o600, flag: "wx" },
)
starter(JSON.parse(readFileSync(receipt, "utf8")))
rmSync(admin, { force: true })
console.log(
  "Created private starter issue #" +
    issue.number +
    " and pull request #" +
    pr.number +
    " on protected main.",
)
