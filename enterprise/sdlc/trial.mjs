// Exercise a disposable GitHub runner only. The trial consumes the one-time login.
import { chromium } from "@playwright/test"
import { spawnSync } from "node:child_process"
import assert from "node:assert/strict"

assert.equal(process.env.GITHUB_ACTIONS, "true")
const integrated =
  process.env.COMPOSE_PROJECT_NAME ===
  "oss-" + process.env.GITHUB_RUN_ID + "-" + process.env.GITHUB_RUN_ATTEMPT
assert.ok(integrated || process.env.COMPOSE_PROJECT_NAME === "alloyium-sdlc-ci")
const origin = "http://alloyium.localhost:8088"
const forge = "http://forgejo.localhost:3000"
const pr = forge + "/alloyium/hello-alloyium/pulls/2"
const handoff = () =>
  spawnSync(
    "script",
    ["-qec", "docker compose run --rm --no-deps first-login", "/dev/null"],
    { encoding: "utf8", timeout: 60000 },
  )
const first = handoff()
assert.equal(first.status, 0, "Credential handoff must succeed")
assert.equal(handoff().status, 1, "Credential handoff repeated")
const browser = await chromium.launch()
let stage, current
const mark = (name) => {
  stage = name
  console.log(name)
}
async function login(username) {
  const context = await browser.newContext()
  const page = await context.newPage()
  current = page
  page.setDefaultTimeout(20000)
  page.on("response", (res) => {
    if (
      res.status() >= 400 &&
      ["document", "xhr", "fetch"].includes(res.request().resourceType())
    ) {
      const u = new URL(res.url())
      console.log(
        "HTTP",
        res.status(),
        u.hostname,
        u.pathname.split("/").slice(0, 4).join("/"),
      )
    }
  })
  mark("Open Alloyium as " + username)
  const password = first.stdout.match(
    new RegExp("\\b" + username + "\\s+([a-zA-Z0-9_-]{43})(?=\\s)"),
  )?.[1]
  if (!password) throw Error("Missing credential")
  await page.goto(origin)
  await page.getByRole("link", { name: /Sign in with Authentik/ }).click()
  mark("Enter Authentik identity")
  const user = page
    .locator('input[name="uidField"],input[autocomplete="username"]:visible')
    .first()
  await user.fill(username)
  await user.press("Enter")
  mark("Authenticate")
  // Identification has an extra password input for autofill. Wait for the
  // actual password challenge before sending the generated credential.
  const challenge = page.locator("ak-stage-password")
  await challenge.locator('input[name="password"]').fill(password)
  await challenge.locator('button[name="continue"]').click()
  mark("Verify the workspace and private review queue")
  await page.waitForURL(origin + "/")
  await page.locator("#root main h1").waitFor()
  assert.equal(
    await page.evaluate(
      async () => (await (await fetch("/api/session")).json()).name,
    ),
    username,
  )
  await page
    .getByText(/Add a rollback checklist/)
    .first()
    .waitFor()
  if (integrated)
    await page
      .getByText(/Agent review posted/)
      .first()
      .waitFor()
  const link = page.getByRole("link", { name: /Open review/ })
  assert.equal(await link.count(), 1)
  assert.equal(await link.getAttribute("href"), pr)
  assert.equal(await page.getByRole("link", { name: /Open issue/ }).count(), 1)
  return page
}

try {
  const author = await login("alex")
  mark("Save a private concept with the exact PR revision")
  await author.getByRole("button", { name: "Draft lesson" }).click()
  const field = author.getByLabel("Content")
  const body = await field.inputValue()
  assert.ok(body.includes(pr) && /Revision [a-f0-9]{40}/.test(body))
  await field.fill(
    "Use a pre-release baseline to detect partial failures after a rollback.\n" +
      body,
  )
  await author.getByRole("button", { name: "Save privately" }).click()
  await author.locator("dialog").waitFor({ state: "hidden" })
  await author.getByRole("button", { name: "Agent Brain", exact: true }).click()
  await author.getByRole("button", { name: "Private", exact: true }).click()
  await author
    .getByText(/Review #2 · Add a rollback checklist/)
    .first()
    .waitFor()

  const reviewer = await login("reviewer")
  mark("Open the private review with the same SSO session")
  const popup = reviewer.waitForEvent("popup")
  await reviewer.getByRole("link", { name: /Open review/ }).click()
  const page = await popup
  current = page
  await page.waitForLoadState("domcontentloaded")
  await page.locator('a[href*="/user/oauth2/authentik"]').first().click()
  await page.waitForURL(
    (url) => url.origin === forge && !url.pathname.startsWith("/user/"),
  )
  mark("Verify Engineering team access and submit an independent approval")
  await page.goto(pr + "/files")
  await page.locator(".js-btn-review").click()
  const accepted = page.waitForResponse(
    (r) =>
      r.url().includes("/reviews/submit") && r.request().method() === "POST",
  )
  await page.locator('button[value="approve"]:visible').click()
  assert.ok((await accepted).status() < 400)
  // Forgejo redirects the review form asynchronously. Verify the persisted
  // decision from a new tab in the same user session, outside that navigation.
  mark("Read the persisted approval from a new tab")
  const timeline = await reviewer.context().newPage()
  current = timeline
  await timeline.goto(pr)
  await timeline
    .locator(".timeline-item")
    .filter({ has: timeline.locator('a[href="/reviewer"]') })
    .filter({ hasText: /approved/i })
    .first()
    .waitFor()
  mark("Check draft privacy")
  current = reviewer
  await reviewer
    .getByRole("button", { name: "Agent Brain", exact: true })
    .click()
  await reviewer.getByRole("button", { name: "Private", exact: true }).click()
  assert.equal(
    await reviewer.getByText(/Review #2 · Add a rollback checklist/).count(),
    0,
  )
  mark("Verified SSO, protected review, and private learning")
  if (integrated) {
    mark("Require signed approval event before stopping the reviewer")
    const dc = (...args) => {
      const call = spawnSync("docker", ["compose", ...args], { timeout: 90000 })
      if (call.status !== 0) throw Error("Compose trial step failed")
      return call.stdout.toString().trim()
    }
    const approved = dc(
      "exec",
      "-T",
      "forge-events",
      "bun",
      "portable/event-check.ts",
      "hook-approval",
    )
    assert.match(approved, /^[0-9a-f]{32}$/)
    dc(
      "exec",
      "-T",
      "sdlc-review",
      "bun",
      "portable/event-check.ts",
      "approval",
      approved,
    )
    const password = first.stdout.match(
      /\bforge-owner\s+([a-zA-Z0-9_-]{43})(?=\s)/,
    )?.[1]
    if (!password) throw Error("Missing trial credential")
    dc("stop", "sdlc-review")
    mark("Push a change while the reviewer is offline")
    const response = await fetch(
      "http://127.0.0.1:3000/api/v1/repos/alloyium/hello-alloyium/contents/example.py",
      {
        method: "POST",
        redirect: "error",
        signal: AbortSignal.timeout(20000),
        headers: {
          "Content-Type": "application/json",
          authorization:
            "Basic " +
            Buffer.from("forge-owner:" + password).toString("base64"),
        },
        body: JSON.stringify({
          branch: "docs/first-review",
          content: Buffer.from("def example():\n    return 42\n").toString(
            "base64",
          ),
          message: "Exercise review on a second revision",
        }),
      },
    )
    if (!response.ok) throw Error("Cannot change test branch")
    dc("exec", "-T", "forge-events", "bun", "portable/event-check.ts", "queued")
    dc("start", "sdlc-review")
    mark("Review resumed after JetStream queued the new revision")
  }
} catch (e) {
  // No browser traces, page content, authorization URLs, cookies or credentials in logs.
  const u = new URL(current.url())
  console.error(
    "Trial failed at",
    stage,
    u.hostname,
    u.pathname.split("/").slice(0, 5).join("/"),
    e.name,
    e.stack?.match(/trial\.mjs:\d+/)?.[0],
    e.actual && Number.isInteger(e.actual) ? e.actual : "",
  )
  console.error(
    "Visible controls",
    await current
      .locator("input:visible,button:visible")
      .evaluateAll((nodes) =>
        nodes.slice(0, 12).map((n) => [n.tagName, n.type, n.name]),
      )
      .catch(() => []),
  )
  process.exitCode = 1
} finally {
  await browser.close()
}
