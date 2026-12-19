import { expect, type Locator, type Page } from "@playwright/test"

const button = (scope: Page | Locator, name: string) =>
  scope.getByRole("button", { name, exact: true })
const row = (page: Page, title: string) =>
  page.locator("main .project-row").filter({ hasText: title })
async function changeState(p: Page, name: string) {
  const [response] = await Promise.all([
    p.waitForResponse("**/api/projectEdit"),
    button(p, name).click(),
  ])
  expect(response.status()).toBe(200)
  await p.reload()
}

// Both the isolated browser fixture and the fresh Keycloak trial exercise
// the same workflow. In the latter each user has a separate browser context.
export async function projectWorkflow(
  author: Page,
  teammate: Page,
  outside: Page,
  query: (p: Page) => Promise<unknown>,
) {
  const title = "Review import recovery " + crypto.randomUUID().slice(0, 8)
  const decision = "Replay the batch only after checking duplicate records."
  const next = "Check the replay log"
  await author.bringToFront()
  await author.goto("/#projects")
  await expect(author.locator("main h1")).toHaveText("Projects")
  await row(author, "Taskboard project 1").click()
  await expect(author.locator("aside")).toContainText("Epic 1")
  await button(author, "New project").click()
  const form = author.getByRole("dialog")
  await form.getByLabel("Project name").fill(title)
  await form.getByLabel("Goal").fill("Recover interrupted imports")
  await form.getByLabel("Next action").fill(next)
  await button(form, "Create project").click()
  await expect(form).toBeHidden()
  await row(author, title).click()
  await button(author, "Add update").click()
  await form.getByLabel("Update type").selectOption("decision")
  await form.getByLabel("Summary").fill(decision)
  await button(form, "Save update").click()
  await expect(form).toBeHidden()
  await expect(author.locator("aside")).toContainText(decision)

  // A task contributes a milestone, while its instructions stay private.
  const instructions = "Contact the account owner for replay approval"
  await button(author.locator("nav"), "My work").click()
  await button(author, "+ New task").click()
  await form.getByLabel("Task", { exact: true }).fill(instructions)
  await form
    .getByRole("combobox", { name: "Working unit" })
    .selectOption({ label: "Engineering" })
  await form
    .getByRole("combobox", { name: "Project", exact: true })
    .selectOption({ label: title })
  await button(form, "Create task").click()
  await expect(form).toBeHidden()
  await button(author.locator("nav"), "Projects").click()
  await row(author, title).click()

  await teammate.bringToFront()
  await teammate.goto("/#projects")
  // A hash-only navigation from a previous workflow may reuse the old page.
  await teammate.reload()
  await row(teammate, title).click()
  await expect(button(teammate, "Edit project")).toHaveCount(0)
  await expect(button(teammate, "Add update")).toHaveCount(0)
  const chat = teammate.locator("#chat")
  await teammate.getByLabel("Question context").selectOption("All projects")
  await teammate
    .getByRole("textbox", { name: "Ask Alloyium" })
    .fill("Which projects are blocked?")
  const [all] = await Promise.all([
    teammate.waitForResponse("**/api/ask"),
    button(teammate, "Send question").click(),
  ])
  expect(all.request().postDataJSON()).toEqual({
    question: "Which projects are blocked?",
    portfolio: true,
  })
  await expect(chat).toContainText("Taskboard project 1")
  await expect(chat).not.toContainText(decision)
  await button(chat, "Back to " + title).click()
  const [answer] = await Promise.all([
    teammate.waitForResponse("**/api/ask"),
    button(teammate, "Start a fresh session").click(),
  ])
  expect(answer.status()).toBe(200)
  expect(answer.request().postDataJSON()).toMatchObject({
    fresh: true,
    project: expect.any(String),
  })
  expect(await answer.json()).toMatchObject({
    primary: "Atlas",
    sources: [
      { id: answer.request().postDataJSON().project, action: "project", title },
    ],
  })
  await expect(chat).toContainText(decision)
  await expect(chat).toContainText(next)
  await expect(chat).toContainText("A linked task was created.")
  expect(JSON.stringify(await query(teammate))).not.toContain(instructions)
  await expect(chat).not.toContainText(instructions)
  await expect(chat).not.toContainText("Taskboard project 1")
  await button(teammate.locator("nav"), "Agent Brain").click()
  await button(teammate.locator("main"), "Projects").click()
  await expect(row(teammate, title)).toBeVisible()
  const hidden = JSON.stringify(await query(outside))
  expect(hidden).not.toContain(title)
  expect(hidden).not.toContain(decision)
  expect(hidden).not.toContain("Taskboard project 1")

  await author.bringToFront()
  await changeState(author, "Pause project")
  await expect(row(author, "Taskboard project 1")).toHaveCount(1)
  await expect(row(author, title)).toHaveCount(0)
  await author.locator('main [data-act="projectTab"][data-id="paused"]').click()
  await row(author, title).click()
  await changeState(author, "Resume project")
  await row(author, title).click()
  await expect(author.locator("aside")).toContainText(decision)
}
