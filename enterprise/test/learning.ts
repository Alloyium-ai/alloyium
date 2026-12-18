import { expect, type Locator, type Page } from "@playwright/test"
import type { projection } from "../src/workspace.ts"

type View = Extract<ReturnType<typeof projection>, { me: string }>
const button = (page: Page, name: string) =>
  page.getByRole("button", { name, exact: true })
const row = (page: Page, name: string) =>
  page.locator(".row").filter({
    has: page.getByRole("heading", { name, exact: true }),
  })

// Run the same workflow with the fresh Keycloak sessions and the offline tenant.
export async function learningWorkflow(
  author: Page,
  reviewer: Page,
  outsider: Page,
  query: (p: Page) => Promise<View>,
) {
  const ref = crypto.randomUUID().slice(0, 8)
  const title = "Reconcile imports " + ref
  const task = "Private ticket " + ref
  const outcome = "Private outcome " + ref
  const steps = [
    "Compare input checksums for batch " + ref,
    "Skip existing records",
    "Verify row counts",
  ]
  await author.bringToFront()
  await button(author, "My work").click()
  await button(author, "+ New task").click()
  await author.getByLabel("Task", { exact: true }).fill(task)
  await button(author, "Create task").click()
  await row(author, task).getByText("Open", { exact: true }).click()
  await author.getByLabel("Outcome").fill(outcome)
  await author
    .locator("summary")
    .filter({ hasText: "Save a reusable skill" })
    .click()
  await author.getByLabel("Skill title").fill(title)
  await author.getByLabel("Procedure steps").fill(steps.join("\n"))
  await button(author, "Record outcome").click()
  await expect(author.getByRole("dialog")).toBeHidden()
  expect(JSON.stringify(await query(reviewer))).not.toContain(title)

  await button(author, "Agent Brain").click()
  await button(author, "Private").click()
  const privateRow = row(author, title)
  await expect(privateRow).toContainText("From completed task")
  const submit = async (item: Locator) => {
    await item.getByText("Submit").click()
    await author
      .getByLabel("Independent verifier")
      .selectOption({ label: "reviewer" })
    await author
      .getByLabel("Evidence and verification instructions")
      .fill("Reproduce the checklist on a duplicate import.")
    await button(author, "Send for review").click()
    await expect(author.getByRole("dialog")).toBeHidden()
  }
  await submit(privateRow)
  const assigned = await query(reviewer)
  expect(JSON.stringify(assigned)).not.toContain(task)
  expect(JSON.stringify(assigned)).not.toContain(outcome)
  expect(assigned.releases.some((item) => item.title === title)).toBe(false)
  await reviewer.bringToFront()
  await reviewer.reload()
  await row(reviewer, title).getByText("Review", { exact: true }).click()
  const dialog = reviewer.getByRole("dialog")
  for (const step of steps) await expect(dialog).toContainText(step)
  const approve = button(reviewer, "Verify & share")
  await expect(approve).toBeDisabled()
  const required = dialog.getByLabel("Required phrases")
  const editPhrase = async (phrase: string) => {
    if (!(await required.isVisible()))
      await dialog
        .locator("summary")
        .filter({ hasText: "Additional checks" })
        .click()
    await required.fill(phrase)
  }
  await editPhrase("Check the archive")
  await button(reviewer, "Run checks").click()
  await expect(dialog).toContainText("Automated checks")
  await expect(dialog.getByText("Failed", { exact: true })).toBeVisible()
  await expect(approve).toBeDisabled()
  await editPhrase("Verify row counts")
  await button(reviewer, "Run checks").click()
  await expect(dialog).toContainText(/\d+ of \d+ passed/)
  await expect(approve).toBeEnabled()
  await expect(dialog.getByText("Failed", { exact: true })).toHaveCount(0)
  // Editing check requirements invalidates the displayed result until restored.
  await editPhrase("Different requirement")
  await expect(approve).toBeDisabled()
  await editPhrase("Verify row counts")
  await expect(approve).toBeEnabled()
  // Passing checks must not bypass the human approval step.
  expect(
    (await query(reviewer)).releases.some((item) => item.title === title),
  ).toBe(false)
  const viewport = reviewer.viewportSize()
  await reviewer.setViewportSize({ width: 390, height: 844 })
  await expect
    .poll(() => dialog.evaluate((d) => d.scrollWidth - d.clientWidth))
    .toBeLessThanOrEqual(1)
  if (viewport) await reviewer.setViewportSize(viewport)
  const decide = async (accept: boolean) => {
    await (accept ? approve : button(reviewer, "Reject")).click()
    await reviewer
      .getByLabel("Explain the decision")
      .fill(
        accept
          ? "Reproduced the checks on the import example."
          : "Restore the previous count check.",
      )
    await button(reviewer, "Confirm decision").click()
    await expect(dialog).toBeHidden()
  }
  await decide(true)
  const release = (await query(reviewer)).releases.find(
    (item) => item.title === title,
  )!
  expect(release).toBeDefined()
  expect(JSON.stringify(await query(outsider))).not.toContain(title)

  const privateEvidence = "Consumer notes " + ref
  for (const ok of [true, false]) {
    const name = (ok ? "First reuse " : "Second reuse ") + ref
    await row(reviewer, title).getByText("Open", { exact: true }).click()
    await button(reviewer, "Use in task").click()
    await reviewer.getByLabel("Task", { exact: true }).fill(name)
    await button(reviewer, "Create task").click()
    await row(reviewer, name).getByText("Open", { exact: true }).click()
    await reviewer.getByLabel("Outcome").fill("Compared both batches")
    await button(reviewer, "Record outcome").click()
    await row(reviewer, name).getByText("Feedback").click()
    await reviewer.getByLabel("Evidence").fill(privateEvidence)
    if (ok) {
      await dialog
        .locator("summary")
        .filter({ hasText: "Record time saved" })
        .click()
      await dialog.getByLabel("Minutes before reuse").fill("12")
      await dialog.getByLabel("Minutes after reuse").fill("5")
    } else {
      await dialog
        .getByLabel("Outcome")
        .selectOption({ label: "Needs correction" })
    }
    await button(reviewer, "Save feedback").click()
    await expect(dialog).toBeHidden()
  }
  const view = await query(author)
  expect(
    view.feedback
      .filter((entry) => entry.release === release.id)
      .map((entry) => entry.ok),
  ).toEqual([true, false])
  expect(JSON.stringify(view)).not.toContain(privateEvidence)
  const corrections = view.drafts.filter((d) => d.parent === release.id)
  expect(corrections).toHaveLength(1)
  expect(corrections[0].body).toBe(release.body)
  expect(
    (await query(reviewer)).drafts.some((d) => d.parent === release.id),
  ).toBe(false)
  // A follow-up revision must preserve the previous procedure and the
  // required phrase, even when the reviewer does not type it again.
  const correction = row(author, title).filter({
    hasText: "Correction requested",
  })
  const improvement = "Compare the final checksum"
  for (const fix of [false, true]) {
    await author.bringToFront()
    await author.reload()
    await button(author, "Agent Brain").click()
    await button(author, "Private").click()
    await expect(correction).toHaveCount(1)
    await correction.getByText("Edit").click()
    const edited = [...(fix ? steps : steps.slice(0, -1)), improvement]
    await author.getByLabel("Content").fill(edited.join("\n"))
    await button(author, "Save privately").click()
    // Wait for the refreshed etag before resubmitting this draft.
    await expect(author.locator("#toast")).toHaveText("Saved")
    await submit(correction)
    await reviewer.bringToFront()
    await reviewer.reload()
    await row(reviewer, title).getByText("Review", { exact: true }).click()
    await button(reviewer, "Run checks").click()
    const inherited = dialog
      .getByRole("listitem")
      .filter({ hasText: "Required phrase: Verify row counts" })
    await expect(inherited).toContainText(fix ? "Passed" : "Regressed")
    if (fix) await expect(approve).toBeEnabled()
    else await expect(approve).toBeDisabled()
    await decide(fix)
    const shared = (await query(reviewer)).releases.filter(
      (r) => r.title === title,
    )
    expect(shared).toHaveLength(1)
    expect(shared[0].body).toBe(fix ? edited.join("\n") : release.body)
  }
  await author.bringToFront()
  await author.reload()
  await button(author, "Insights").click()
  const learning = author.getByRole("region", { name: "Learning outcomes" })
  await expect(learning).toContainText("Automated coverage")
  await expect(learning).toContainText("Skill reuse success")
  await expect(learning).toContainText("Time saved")
}
