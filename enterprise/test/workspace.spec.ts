// Render the same assets and authorized projections as the workspace server.
// Run independently of the sign-in trial with npm run browser -- workspace.spec.ts.
import { expect, test, type Page } from "@playwright/test"
import { readFile } from "node:fs/promises"
import { assets } from "../src/assets.ts"
import { answer, ground } from "../src/assistant.ts"
import { review, submit } from "../src/knowledge.ts"
import { example } from "../src/seed.ts"
import { projection } from "../src/workspace.ts"

const origin = "https://workspace.test"
test.use({
  baseURL: origin,
  serviceWorkers: "block",
  viewport: { width: 1360, height: 804 },
})

// Publish one skill and leave one concept pending in the same department.
function tenant(viewer: "alex" | "reviewer") {
  const space = example(
    "https://issuer.test",
    ["alex", "reviewer"].map((username) => ({
      username,
      id: crypto.randomUUID(),
    })),
  )
  const [author, verifier] = space.members.map((m) => ({ member: m.id }))
  const unit = space.members[0].seats[0].unit
  for (const draft of space.drafts.filter((d) => d.kind !== "script")) {
    const candidate = submit(space, author, {
      draft: draft.id,
      etag: draft.etag,
      scope: {
        unit,
        responsible: unit,
        descendants: true,
        visibility: "department_shared",
        groups: [],
        jobs: [],
      },
      reviewer: verifier.member,
      evidence: "Checked against the example board.",
    })
    if (draft.kind === "skill")
      review(space, verifier, {
        ...candidate,
        reason: "The expected checks passed.",
        approve: true,
      })
  }
  const actor = viewer === "alex" ? author : verifier
  return {
    session: {
      tenant: space.id,
      name: viewer,
      orgs: [{ id: space.id, name: space.name }],
    },
    query: projection(space, actor),
    ask: (question: string) =>
      answer(question, ground(space, actor, question), undefined),
  }
}

async function visit(page: Page, path: string, viewer?: "alex" | "reviewer") {
  const state = viewer && tenant(viewer)
  let signedOut = false
  await page.route("**/*", async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    const key = url.pathname
    if (url.origin === origin) {
      if (req.method() === "GET" && Object.hasOwn(assets, key)) {
        const file = key === "/" ? "/index.html" : key
        return route.fulfill({
          contentType: assets[key],
          body: await readFile(new URL("../web" + file, import.meta.url)),
        })
      }
      if (state) {
        if (key === "/api/session")
          return signedOut
            ? route.fulfill({ status: 401, json: { error: "Signed out" } })
            : route.fulfill({ json: state.session })
        if (key === "/api/query") return route.fulfill({ json: state.query })
        if (key === "/api/ask")
          return route.fulfill({
            json: await state.ask(req.postDataJSON().question),
          })
        if (key === "/auth/logout" && req.method() === "POST") {
          signedOut = true
          return route.fulfill({ json: { redirect: origin } })
        }
      }
    }
    await route.abort()
    throw new Error("Unexpected workspace request " + req.method() + " " + key)
  })
  await page.goto(path)
  return state?.query
}

async function fits(page: Page) {
  await page.evaluate(() => document.fonts.ready.then(() => true))
  await expect
    .poll(() =>
      page.evaluate(() => document.documentElement.scrollWidth - innerWidth),
    )
    .toBeLessThanOrEqual(0)
}

test.afterEach(async ({ page }) => {
  expect(await page.pageErrors()).toEqual([])
})

test("My work opens report history on demand and clears it on access loss", async ({
  page,
}) => {
  await page.clock.install()
  const query = await visit(page, "/", "alex")
  if (!query?.me) throw Error("Expected a member projection")
  let revoked = false
  await page.route("**/api/swarmHistory", async (route) => {
    expect(route.request().method()).toBe("POST")
    expect(route.request().postDataJSON()).toEqual({})
    if (revoked)
      return route.fulfill({ status: 404, json: { error: "Unavailable" } })
    return route.fulfill({
      json: {
        items: [
          {
            run_id: "run1",
            state: "succeeded",
            reads: 3,
            coverage: "recorded",
            attempt_id: "attempt1",
            evidence_ref: "e".repeat(64),
            events: ["queued", "started", "succeeded"].map((kind) => ({
              kind,
              occurred_at: "2026-11-16T14:05:00Z",
            })),
          },
        ],
        next_cursor: null,
      },
    })
  })
  await page.getByRole("button", { name: "Report history" }).click()
  const dialog = page.getByRole("dialog")
  await expect(dialog.getByRole("listitem")).toHaveCount(3)
  await expect(dialog).toContainText("3 board reads")
  await dialog.getByText("Run references").click()
  await expect(dialog).toContainText("Attempt attempt1")
  await page.setViewportSize({ width: 360, height: 800 })
  await fits(page)
  // A workspace poll must not dismiss the independently authorized history.
  query.rooms.push({
    id: "room",
    name: "Updates",
    unit: query.units[0].id,
    messages: [],
  })
  const poll = page.waitForResponse("**/api/query")
  await page.clock.fastForward(4000)
  await poll
  await expect(dialog).toBeVisible()
  revoked = true
  await page.clock.fastForward(5000)
  await expect(dialog).toContainText("Report history unavailable.")
  await expect(dialog).not.toContainText("attempt1")
})

test("task history preserves the outcome draft through paging and stops on access changes", async ({
  page,
}) => {
  await page.clock.install()
  const query = await visit(page, "/", "alex")
  if (!query?.me) throw Error("Expected a member projection")
  query.tasks.push({
    id: "task1",
    title: "Review outstanding blockers",
    owner: query.me,
    unit: query.units[0].id,
    agent: "agent1",
    state: "running",
    created: Date.now(),
  })
  const cursor = "c".repeat(64)
  await page.route("**/api/swarmHistory", async (route) => {
    const body = route.request().postDataJSON()
    expect(body.task_id).toBe("task1")
    if (body.cursor) expect(body.cursor).toBe(cursor)
    return route.fulfill({
      json: {
        items: [
          {
            parent_task_id: "task1",
            run_id: "run1",
            compute_run_id: body.cursor ? "old" : "new",
            agent_id: "agent1",
            state: body.cursor ? "succeeded" : "running",
            events: [],
          },
        ],
        next_cursor: body.cursor ? null : cursor,
      },
    })
  })
  await page.clock.fastForward(4000)
  await page.locator(".open-task").click()
  const dialog = page.getByRole("dialog")
  const button = (name: string) =>
    dialog.getByRole("button", { name, exact: true })
  const outcome = dialog.getByLabel("Outcome", { exact: true })
  const resolution = dialog.getByLabel("Resolution")
  await outcome.fill("Waiting for approval")
  await resolution.selectOption("yes")
  await button("Report history").click()
  await button("Older reports").click()
  await expect(dialog).toContainText("Report old")
  await button("Newest reports").click()
  await expect(dialog).toContainText("Report new")
  await button("Hide history").click()
  await expect(dialog).not.toContainText("Report new")
  await expect(outcome).toHaveValue("Waiting for approval")
  await expect(resolution).toHaveValue("yes")
  await button("Report history").click()
  await expect(button("Older reports")).toBeVisible()
  query.epoch++
  await page.clock.fastForward(5000)
  await expect(dialog).toBeHidden()
  await expect(page.locator("#report-history, #edit")).toHaveCount(0)
})

test("My work search and review sources operate without contacting the service in sample mode", async ({
  page,
}) => {
  await visit(page, "/?sample=1")
  await expect(page.locator("main h1")).toHaveText("My work")
  await expect(
    page.getByText("Sample workspace", { exact: true }),
  ).toBeVisible()
  for (const title of ["Needs my decision", "Working now", "Recently shared"])
    await expect(
      page.getByRole("heading", { name: new RegExp(title) }),
    ).toBeVisible()
  await fits(page)
  await page.keyboard.press("Control+k")
  const dialog = page.getByRole("dialog")
  await expect(page.locator("#finder")).toBeFocused()
  await page.locator("#finder").fill("Atlas")
  const atlas = dialog.getByRole("button", { name: /Atlas.*Agent/ })
  await page.keyboard.press("ArrowDown")
  await expect(atlas).toBeFocused()
  await page.keyboard.press("Escape")
  await expect(dialog).toBeHidden()
  await page
    .locator("#chat")
    .getByRole("button", { name: /Test report 8/ })
    .click()
  await expect(dialog).toContainText("100 distinct import keys")
  await page.keyboard.press("Escape")
  await page.getByRole("button", { name: "Open review", exact: true }).click()
  await expect(dialog).toContainText("Restore a stalled import")
  await dialog.getByRole("button", { name: "Confirm decision" }).click()
  await expect(dialog).toBeHidden()
  await expect(
    page.getByRole("heading", { name: /Needs my decision/ }),
  ).toContainText("2")
  await expect(
    page.getByRole("heading", {
      name: "Restore a stalled import",
      exact: true,
    }),
  ).toBeVisible()
  await page.setViewportSize({ width: 360, height: 800 })
  await fits(page)
})

test("a decision opened from search accepts changes locally and resets on reload", async ({
  page,
}) => {
  await visit(page, "/?sample=1")
  await page.getByRole("button", { name: "Find work or ask Alloyium" }).click()
  const search = page.locator("#finder")
  await search.fill("test dataset")
  await search.press("Enter")
  const dialog = page.getByRole("dialog")
  await dialog.getByLabel("Test dataset").selectOption("1,000 rows")
  await dialog.getByRole("button", { name: "Choose dataset" }).click()
  await expect(dialog).toBeHidden()
  const decisions = page.getByRole("heading", { name: /Needs my decision/ })
  await expect(decisions).toContainText("2")
  await page.reload()
  await expect(decisions).toContainText("3")
})

test("executive overview shows the illustrative totals, department trends and return path", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1607, height: 903 })
  await visit(page, "/?sample=1#overview")
  await expect(page.locator("main h1")).toHaveText(
    "Enterprise knowledge growth",
  )
  await expect(
    page.getByText("Illustrative data", { exact: true }),
  ).toBeVisible()
  await expect(page.locator(".ov-value strong")).toHaveText([
    "2,249",
    "1,189",
    "672",
    "388",
  ])
  await expect(page.getByRole("row", { name: /Engineering/ })).toContainText(
    "810 total",
  )
  await expect(
    page.getByRole("img", { name: /Jun 182.*Nov 418/ }),
  ).toBeVisible()
  await expect(page.getByText(/Shared scripts grew fastest/)).toContainText(
    "138",
  )
  await fits(page)
  await page.setViewportSize({ width: 360, height: 800 })
  await fits(page)
  await page.getByRole("button", { name: /Alloyium.*My work/ }).click()
  await expect(page.locator("main h1")).toHaveText("My work")
  await fits(page)
})

test("the authenticated overview reflects authorized releases, with detailed reports still reachable", async ({
  page,
}) => {
  await visit(page, "/", "alex")
  await expect(page.locator("main h1")).toHaveText("My work")
  await expect(page.locator("body")).not.toContainText("Northstar")
  await page.locator('[data-act="overview"]').click()
  await expect(page.locator(".ov-value strong")).toHaveText([
    "1",
    "1",
    "0",
    "0",
  ])
  await expect(page.locator("main")).not.toContainText("Illustrative data")
  await expect(page.locator("main")).not.toContainText(/NaN|Infinity/)
  await page.getByRole("button", { name: /Detailed reports/ }).click()
  await expect(page.locator("main h1")).toHaveText("Insights")
  await expect(page.getByLabel("Measure")).toBeVisible()
})

test("a verifier sees their assignment and authorized sources without gaining access to Insights via a deep link", async ({
  page,
}) => {
  await visit(page, "/#overview", "reviewer")
  await expect(page.locator("main h1")).toHaveText("My work")
  await expect(
    page.locator('[data-act="overview"], [data-id="Insights"]'),
  ).toHaveCount(0)
  await expect(page.locator("main")).toContainText(
    "Why dependency direction matters",
  )
  await expect(page.locator("body")).not.toContainText(
    "Restore a stalled import",
  )
  await page.getByRole("button", { name: /Which decision/ }).click()
  await page.getByRole("button", { name: "Open review", exact: true }).click()
  await expect(page.getByRole("dialog")).toContainText(
    "Checked against the example board.",
  )
  await page.keyboard.press("Escape")
  await page.getByRole("button", { name: "New conversation" }).click()
  await page.getByRole("button", { name: "Show recent skills" }).click()
  await page
    .locator("#chat")
    .getByRole("button", { name: /Diagnose delayed work/ })
    .click()
  await expect(page.getByRole("dialog")).toContainText("Check the task status")
  await page.keyboard.press("Escape")
  await page.setViewportSize({ width: 360, height: 800 })
  await page.keyboard.press("Escape")
  const ask = page.getByRole("button", { name: "Ask Alloyium", exact: true })
  await ask.click()
  await expect(page.locator("#chat")).toContainText("Diagnose delayed work")
  await page.locator("aside").getByRole("button", { name: "Close" }).click()
  await expect(page.locator("aside")).toBeHidden()
  await fits(page)
  await page.getByRole("button", { name: "Sign out", exact: true }).click()
  await expect(page.getByText("Welcome back", { exact: true })).toBeVisible()
})

test("agent pins, release references and unsent questions survive view changes", async ({
  page,
}) => {
  await visit(page, "/?sample=1")
  await page.locator('nav [data-id="Agents"]').click()
  await page
    .locator(".row")
    .filter({ hasText: "Atlas" })
    .getByRole("button", { name: "Unpin", exact: true })
    .click()
  await expect(page.locator(".pinned")).not.toContainText("Atlas")
  await page.locator('nav [data-id="My work"]').click()
  const question = page.locator("#ask textarea")
  await question.fill("When should I use")
  await page.getByRole("button", { name: "Reference a shared release" }).click()
  await page.getByRole("button", { name: "Insert", exact: true }).click()
  await page.locator('nav [data-act="overview"]').click()
  await page.locator(".ov-brand").click()
  await expect(question).toHaveValue(
    /When should I use.*Check a source checksum/,
  )
  await question.press("Enter")
  await expect(page.locator("#chat")).toContainText("SHA-256")
  await expect(page.locator(".pinned")).not.toContainText("Atlas")
})
