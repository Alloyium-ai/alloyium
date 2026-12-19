import { expect, test, type Page } from "@playwright/test"
import { readFile } from "node:fs/promises"
import { actions, dispatch, type Action } from "../src/actions.ts"
import { assets } from "../src/assets.ts"
import { answer, ground } from "../src/assistant.ts"
import { Fault, id, type Member, type Space } from "../src/model.ts"
import { reconcileProjects } from "../src/projects.ts"
import { example } from "../src/seed.ts"
import { projectWorkflow } from "./projects.ts"

const origin = "https://projects.test"
test.use({ baseURL: origin, serviceWorkers: "block" })

const tenant = () =>
  example(
    "https://issuer.test",
    ["alex", "reviewer", "finance"].map((username) => ({ username, id: id() })),
  )

// No network fallback. The sample must run entirely from public assets.
async function serve(page: Page, viewer?: { space: Space; member: Member }) {
  await page.route("**/*", async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    const path = url.pathname
    expect(url.origin).toBe(origin)
    if (req.method() === "GET" && Object.hasOwn(assets, path))
      return route.fulfill({
        contentType: assets[path],
        body: await readFile(
          new URL(
            "../web" + (path === "/" ? "/index.html" : path),
            import.meta.url,
          ),
        ),
      })
    if (viewer) {
      const { space, member } = viewer
      const actor = { member: member.id }
      if (path === "/api/session")
        return route.fulfill({
          json: {
            tenant: space.id,
            name: member.name,
            csrf: "test-session",
            orgs: [{ id: space.id, name: space.name }],
          },
        })
      const op = path.slice("/api/".length)
      if (
        req.method() === "POST" &&
        path.startsWith("/api/") &&
        Object.hasOwn(actions, op)
      ) {
        expect(req.headers()["x-csrf-token"]).toBe("test-session")
        const body = req.postDataJSON()
        try {
          if (op === "ask") {
            const options = actions.ask.parse(body)
            const evidence = ground(space, actor, options.question, options)
            return route.fulfill({
              json: await answer(options.question, evidence, undefined),
            })
          }
          return route.fulfill({
            json: await dispatch(space, actor, op as Action, body),
          })
        } catch (err) {
          if (!(err instanceof Fault)) throw err
          return route.fulfill({
            status: err.status,
            json: { error: err.message },
          })
        }
      }
    }
    await route.abort()
    throw Error("Unexpected project request " + path)
  })
}

test("existing epics, shared decisions, permissions and fresh sessions survive reloads", async ({
  context,
}) => {
  const space = tenant()
  const viewers = new Map<Page, Member>()
  for (const member of space.members) {
    const page = await context.newPage()
    viewers.set(page, member)
    await serve(page, { space, member })
  }
  // Match the open, independently refreshed tabs in the signed-in trial.
  await Promise.all(
    [...viewers.keys()].map(async (page) => {
      await page.goto("/")
      await expect(page.locator("main h1")).toHaveText("My work")
    }),
  )
  const [author, reader, outside] = viewers.keys()
  await projectWorkflow(author, reader, outside, async (page) =>
    dispatch(space, { member: viewers.get(page)!.id }, "query", {}),
  )
  for (const page of viewers.keys()) expect(await page.pageErrors()).toEqual([])
})

test("sample projects stay in this tab and fit a mobile viewport", async ({
  page,
}) => {
  await serve(page)
  await page.goto("/?sample=1")
  await page
    .getByRole("navigation")
    .getByRole("button", { name: "Projects" })
    .click()
  const launch = page
    .locator("main .project-row")
    .filter({ hasText: "Northstar release review" })
  await expect(launch).toBeVisible()
  await page.setViewportSize({ width: 360, height: 800 })
  await page.evaluate(() => document.fonts.ready.then(() => true))
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true)
  await launch.click()
  const side = page.locator("aside")
  await side.getByRole("button", { name: "Start a fresh session" }).click()
  await expect(side).toContainText("Use dedicated test accounts")
  expect(await side.evaluate((e) => e.scrollWidth <= e.clientWidth)).toBe(true)
  await side.getByRole("button", { name: "Pause project" }).click()
  await expect(launch).not.toBeVisible()
  await page.reload()
  await expect(launch).toBeVisible()
  expect(await page.pageErrors()).toEqual([])
})

test("a fresh session recovers the last decision beyond the recent history page", async ({
  page,
}) => {
  const space = tenant()
  const [author, reader] = space.members
  const actor = { member: author.id }
  const name = "Reconcile invoices"
  const decision = "Keep the original invoice dates."
  const { id } = (await dispatch(space, actor, "projectCreate", {
    unit: author.seats[0].unit,
    name,
  })) as { id: string }
  for (let i = 0; i <= 45; i++)
    await dispatch(space, actor, "projectNote", {
      id,
      version: i + 1,
      kind: i ? "progress" : "decision",
      body: i ? "Reconciled batch " + i : decision,
    })
  await serve(page, { space, member: reader })
  await page.goto("/#projects")
  await page.locator("main .project-row").filter({ hasText: name }).click()
  const chat = page.locator("#chat")
  await chat.getByRole("button", { name: "Start a fresh session" }).click()
  await expect(chat).toContainText(decision)
  await expect(chat).toContainText("Reconciled batch 45")
  await chat.locator(".source").filter({ hasText: name }).click()
  const history = page.getByRole("dialog")
  await expect(history).toContainText("Reconciled batch 45")
  await expect(history).not.toContainText(decision)
  await history.getByRole("button", { name: "Older updates" }).click()
  await expect(history).toContainText(decision)
  await expect(history.getByText(decision, { exact: true })).toHaveCount(1)
  expect(await page.pageErrors()).toEqual([])
})

test("find an epic beyond the first page and track only changes since acknowledgement", async ({
  page,
}) => {
  const space = tenant()
  const member = space.members[0]
  const now = Date.now()
  const feed = {
    unit: member.seats[0].unit,
    source: "planning",
    projects: Array.from({ length: 30 }, (_, n) => ({
      id: n + 1,
      name: "Backlog " + (n + 1),
      updated: now - n * 60000,
    })),
    epics: [
      {
        id: 87,
        projectId: 30,
        title: "Audit margins",
        state: "Open",
        updated: now - 30 * 60000,
      },
    ],
  }
  reconcileProjects(space, feed)
  await serve(page, { space, member })
  await page.goto("/#projects")
  const rows = page.locator("main .project-row")
  const target = rows.filter({ hasText: "Backlog 30" })
  const search = page.getByRole("searchbox", {
    name: "Search projects and epics",
  })
  const changed = page.getByRole("button", { name: "Since last visit" })
  await expect(rows).toHaveCount(25)
  await expect(target).toHaveCount(0)
  await search.fill("Audit margins")
  await expect(rows).toHaveCount(1)
  await expect(target).toBeVisible()
  await changed.click()
  await page.getByRole("button", { name: "Mark as seen" }).click()
  await expect(rows).toHaveCount(0)
  await page.reload()
  await changed.click()
  await page.getByRole("button", { name: "Show more" }).click()
  // The other 29 projects and the seed board were not acknowledged.
  await expect(rows).toHaveCount(30)
  await expect(target).toHaveCount(0)
  Object.assign(feed.epics[0], { state: "Blocked", updated: now })
  reconcileProjects(space, feed)
  await page.reload()
  await changed.click()
  await search.fill("Audit margins")
  await expect(target).toContainText("Blocked")
  expect(await page.pageErrors()).toEqual([])
})

test("old epics remain visible and new links survive a repeated import", async ({
  page,
}) => {
  const space = tenant()
  const member = space.members[0]
  const feed = {
    unit: member.seats[0].unit,
    source: "planning",
    projects: [{ id: 95, name: "Swarm budgets" }],
    epics: [
      {
        id: 240,
        projectId: 95,
        title: "Audit last quarter",
        state: "Done",
        updated: Date.now() - 90 * 86400000,
      },
      {
        id: 246,
        projectId: null,
        title: "Report costs by team",
        state: "Open",
      },
    ],
  }
  reconcileProjects(space, feed)
  await serve(page, { space, member })
  await page.goto("/#projects")
  const budgets = page
    .locator("main .project-row")
    .filter({ hasText: "Swarm budgets" })
  await budgets.click()
  await expect(page.locator("aside")).toContainText("Audit last quarter")
  const unlinked = page.locator(
    'main [data-act="projectTab"][data-id="unlinked"]',
  )
  const pending = page
    .locator("main .project-row")
    .filter({ hasText: "Report costs by team" })
  const link = page.getByRole("button", {
    name: "Link epic to project",
    exact: true,
  })
  await unlinked.click()
  await pending.click()
  await link.click()
  const form = page.getByRole("dialog")
  await page.keyboard.press("Escape")
  await expect(pending).toBeVisible()
  await link.click()
  await form
    .getByRole("combobox", { name: "Project", exact: true })
    .selectOption({ label: "Swarm budgets" })
  await form.getByRole("button", { name: "Link epic", exact: true }).click()
  await expect(form).toBeHidden()
  await expect(page.locator("aside")).toContainText("Report costs by team")
  reconcileProjects(space, feed)
  await page.reload()
  await expect(budgets).toHaveCount(1)
  await budgets.click()
  await expect(page.locator("aside")).toContainText("Report costs by team")
  await unlinked.click()
  await expect(pending).toHaveCount(0)
  expect(await page.pageErrors()).toEqual([])
})

test("a permission change clears the selected project and its previous answer", async ({
  page,
}) => {
  const space = tenant()
  const member = space.members[0]
  await page.clock.install()
  await serve(page, { space, member })
  await page.goto("/#projects")
  await page
    .locator("main .project-row")
    .filter({ hasText: "Taskboard project 1" })
    .click()
  const chat = page.locator("#chat")
  await page.getByRole("button", { name: "Start a fresh session" }).click()
  await expect(chat.locator(".answer")).toContainText("Epic 1")
  await page.getByRole("button", { name: "Add update" }).click()
  const editor = page.getByRole("dialog")
  await expect(editor).toContainText("Taskboard project 1")
  const unchanged = page.waitForResponse("**/api/query")
  await page.clock.fastForward(5000)
  const cached = await unchanged
  const version = cached.request().postDataJSON().portfolioVersion
  expect(version).toEqual(expect.any(String))
  const body = await cached.json()
  expect(body.portfolioVersion).toBe(version)
  expect(body).not.toHaveProperty("portfolio")
  await expect(editor).toBeVisible()
  await expect(chat).toContainText("Epic 1")
  // Simulate a grant expiring without any tenant/epoch change.
  const grant = space.grants.find(
    (g) => g.member === member.id && g.role === "compute_reader",
  )!
  grant.expires = Date.now() - 1
  const poll = page.waitForResponse("**/api/query")
  await page.clock.fastForward(5000)
  const updated = await (await poll).json()
  expect(updated.portfolioVersion).not.toBe(version)
  expect(updated.portfolio.projects).toEqual([])
  await expect(editor).toBeHidden()
  await expect(page.locator("#root")).not.toContainText("Taskboard project 1")
  await expect(chat).not.toContainText("Epic 1")
  await expect(page.getByRole("navigation")).toBeVisible()
  expect(await page.pageErrors()).toEqual([])
})
