import assert from "node:assert/strict"
import { chromium } from "playwright"
import { example } from "../src/seed.ts"
import { projection } from "../src/workspace.ts"
import { save, submit, review } from "../src/knowledge.ts"
import { readFile } from "node:fs/promises"
const s = example(
  "https://issuer.example",
  ["alex", "reviewer"].map((username) => ({
    username,
    id: crypto.randomUUID(),
  })),
)
const a = { member: s.members[0].id },
  b = { member: s.members[1].id }
const unit = s.members[0].seats[0].unit
const view = projection(s, a)
view.project = {
  url: "http://forgejo.localhost:3000/alloyium/hello-alloyium",
  issues: [],
  pulls: [{ number: 2, title: "Check", sha: "a".repeat(40), base: "main" }],
}
const d = save(s, a, {
  title: "Review outcome",
  body: "Check the baseline before comparing two revisions.",
  kind: "concept",
  refs: [],
})
const p = submit(s, a, {
  draft: d.id,
  etag: d.etag,
  scope: {
    unit,
    responsible: unit,
    groups: [],
    jobs: [],
    visibility: "department_shared",
    descendants: true,
  },
  reviewer: b.member,
  evidence: "Reproduced expected result",
})
const r = s.releases.find((x) => x.id === p.id)
review(s, b, {
  id: p.id,
  digest: r.digest,
  reason: "All expected checks passed",
  approve: true,
})
assert.equal(r.status, "active")
console.log(
  "Seeded promotion",
  JSON.stringify({ separatePublisher: s.split, status: r.status }),
)
const browser = await chromium.launch({
  executablePath: process.env.CHROMIUM_PATH || undefined,
  headless: true,
})
try {
  await Promise.all(
    ["unrelated", "offline", "revoked", "expired", "conflict"].map(
      async (scenario) => {
        const page = await browser.newPage()
        page.setDefaultTimeout(16000)
        const errors = []
        page.on("pageerror", (e) => errors.push(e.name))
        let count = 0,
          changed = false
        await page.route("**/*", async (route) => {
          const path = new URL(route.request().url()).pathname
          if (path === "/api/session")
            return route.fulfill({
              json: {
                tenant: s.id,
                orgs: [{ id: s.id, name: s.name }],
                name: "alex",
                csrf: "fake",
              },
            })
          if (path === "/api/query") {
            count++
            if (changed && ["expired", "revoked"].includes(scenario))
              return route.fulfill({
                status: scenario === "expired" ? 401 : 403,
                json: { error: "expired" },
              })
            if (changed && scenario === "offline" && count === 2)
              return route.fulfill({
                status: 503,
                json: { error: "unavailable" },
              })
            const json = structuredClone(view)
            if (changed) json.drafts[0].etag = "new-etag-of-a-different-draft"
            return route.fulfill({ json })
          }
          if (path === "/api/save" && scenario === "conflict")
            return route.fulfill({
              status: 409,
              json: { error: "Refresh and try again" },
            })
          if (!["/", "/app.js", "/style.css", "/logo.svg"].includes(path))
            return route.abort()
          return route.fulfill({
            body: await readFile(
              new URL(
                "../web" + (path === "/" ? "/index.html" : path),
                import.meta.url,
              ),
            ),
            contentType: {
              "/": "text/html",
              "/app.js": "text/javascript",
              "/style.css": "text/css",
              "/logo.svg": "image/svg+xml",
            }[path],
          })
        })
        await page.goto("http://alloyium.localhost:8088")
        const btn = page.getByRole("button", { name: "Draft lesson" })
        await btn.click()
        const body = page.locator('dialog [name="body"]')
        await body.fill("unique unsaved lesson")
        changed = true
        const poll = page.waitForResponse(
          (res) => new URL(res.url()).pathname === "/api/query",
        )
        await poll
        if (["expired", "revoked"].includes(scenario)) {
          await page.getByText("Welcome back").waitFor()
          assert.equal(await page.locator("dialog [name=body]").count(), 0)
        } else {
          if (scenario === "conflict") {
            await page.locator("dialog form button.primary").click()
            await page
              .getByText("Refresh and try again", { exact: true })
              .waitFor()
          } else if (scenario === "offline") {
            await page
              .getByText("Workspace reconnected", { exact: true })
              .waitFor()
            assert.ok(count >= 3)
          } else await page.waitForTimeout(250)
          assert.equal(await body.isVisible(), true)
          assert.equal(await body.inputValue(), "unique unsaved lesson")
        }
        assert.deepEqual(errors, [])
        console.log("Workspace poll passed", scenario)
        await page.close()
      },
    ),
  )
} finally {
  await browser.close()
}
