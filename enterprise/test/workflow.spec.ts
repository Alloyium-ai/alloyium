import { test, expect, type Page } from "@playwright/test"
import { randomBytes } from "node:crypto"
import { readFileSync } from "node:fs"
import { learningWorkflow } from "./learning.ts"
import { projectWorkflow } from "./projects.ts"
const button = (p: Page, name: string) =>
  p.getByRole("button", { name, exact: true })
test("author, reviewer and excluded department across sign-in, reuse and withdrawal", async ({
  browser,
  baseURL,
}) => {
  const accounts = process.env.TRIAL_ACCOUNTS
    ? JSON.parse(readFileSync(process.env.TRIAL_ACCOUNTS, "utf8"))
    : {}
  const signin = async (name: string) => {
    const p = await browser.newPage({ baseURL })
    await p.goto("/")
    await p.getByRole("link", { name: /Keycloak/ }).click()
    await p.locator("#username").fill(name)
    await p
      .locator("#password")
      .fill(accounts[name] ?? process.env["TEST_" + name.toUpperCase()]!)
    await p.locator("#kc-login").click()
    // Keycloak may still be loading the first-use form after the login click.
    const reset = p.locator("#password-new")
    const home = p.locator("#root main h1")
    await reset.or(home).first().waitFor({ state: "visible", timeout: 20000 })
    if (await reset.isVisible()) {
      console.log("Changing the temporary password for the trial identity")
      const password = randomBytes(24).toString("hex")
      await p.locator("#password-new").fill(password)
      await p.locator("#password-confirm").fill(password)
      await p.locator('[type="submit"]').click()
    }
    try {
      await expect(home).toHaveText("My work", { timeout: 20000 })
    } catch (e) {
      const path = new URL(p.url()).pathname
      const atSignIn = !!(await p.locator("#kc-login").count())
      const atReset = await reset.isVisible()
      console.error("Login did not reach workspace", {
        path,
        atSignIn,
        atReset,
      })
      throw e
    }
    return p
  }
  const a = await signin("alex"),
    b = await signin("reviewer"),
    f = await signin("finance")
  const title = "Inspect dependencies " + Date.now()
  await button(a, "Agent Brain").click()
  await button(a, "+ New draft").click()
  await a.getByLabel("Title").fill(title)
  await a
    .getByLabel("Content")
    .fill(
      "Inspect the unfinished outbound prerequisites in the approved task list.",
    )
  await button(a, "Save privately").click()
  await button(a, "Private").click()
  const item = a.locator(".row").filter({ hasText: title })
  await item.getByText("Submit").click()
  await a
    .getByLabel("Evidence and verification instructions")
    .fill("Independently verified on the example task board.")
  await button(a, "Send for review").click()
  await expect(a.locator("dialog")).not.toBeVisible()
  await b.reload()
  await b.locator(".row").filter({ hasText: title }).getByText("Review").click()
  await expect(b.locator("dialog")).toContainText("unfinished outbound")
  await button(b, "Verify & share").click()
  await b
    .getByLabel("Explain the decision")
    .fill("Reproduced the procedure on the isolated example.")
  await button(b, "Confirm decision").click()
  await expect(b.locator("dialog")).not.toBeVisible()
  await b
    .locator(".row")
    .filter({ hasText: title })
    .getByText("Open", { exact: true })
    .click()
  await button(b, "Use in task").click()
  await b.locator('[name="title"]').fill("Reused " + title)
  await button(b, "Create task").click()
  await b
    .locator(".row")
    .filter({ hasText: "Reused " + title })
    .getByText("Open", { exact: true })
    .click()
  await b.getByLabel("Outcome").fill("Confirmed the outstanding blockers")
  await button(b, "Record outcome").click()
  await b
    .locator(".row")
    .filter({ hasText: title })
    .getByText("Feedback")
    .click()
  await b.getByLabel("Evidence").fill("Matched the approved expected result.")
  await button(b, "Save feedback").click()
  await expect(b.locator("dialog")).not.toBeVisible()
  const query = async (p: Page) => {
    const info = await (await p.request.get("/api/session")).json()
    const headers = { origin: baseURL!, "x-csrf-token": info.csrf }
    const res = await p.request.post("/api/query", { data: {}, headers })
    expect(res.status()).toBe(200)
    return await res.json()
  }
  expect(JSON.stringify(await query(f))).not.toContain(title)
  expect(
    (await query(b)).releases.some((r: { title: string }) => r.title === title),
  ).toBe(true)
  expect((await query(a)).charts[0].series.at(-1).reuse).toBeGreaterThan(0)
  expect((await f.request.post("/api/query", { data: {} })).status()).toBe(403)
  await b.getByRole("button", { name: "Show recent skills" }).click()
  await expect(b.locator("#chat")).toContainText(title)
  await a.reload()
  await button(a, "Agent Brain").click()
  await button(a, "Reviews").click()
  await a
    .locator(".row")
    .filter({ hasText: title })
    .first()
    .getByText("Inspect", { exact: true })
    .click()
  await button(a, "Withdraw").click()
  await a
    .getByLabel("Explain the decision")
    .fill("Retiring the temporary test procedure.")
  await button(a, "Confirm decision").click()
  await expect(a.locator("dialog")).not.toBeVisible()
  expect(JSON.stringify(await query(b))).not.toContain(title)
  await expect(b.locator("#chat")).not.toContainText(title, { timeout: 5800 })
  await test.step("Capture a procedure, check it independently and improve it after failed reuse", () =>
    learningWorkflow(a, b, f, query))
  await test.step("Resume shared project work across independent sessions", () =>
    projectWorkflow(a, b, f, query))
  await f.setViewportSize({ width: 390, height: 844 })
  expect(
    await f.evaluate(() => document.body.scrollWidth <= window.innerWidth),
  ).toBe(true)
  // The click starts an async fetch. Check the session after the server
  // acknowledges logout, without polling away a still-active session.
  const logoutUrl = new URL("/auth/logout", f.url()).href
  const [logout] = await Promise.all([
    f.waitForResponse(
      (r) => r.url() === logoutUrl && r.request().method() === "POST",
    ),
    button(f, "Sign out").click(),
  ])
  expect(logout.status()).toBe(200)
  expect((await f.request.get("/api/session")).status()).toBe(401)
})
