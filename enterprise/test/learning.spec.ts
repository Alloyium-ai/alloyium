import { test, expect, type Page } from "@playwright/test"
import { readFile } from "node:fs/promises"
import { assets } from "../src/assets.ts"
import { actions, dispatch, type Action } from "../src/actions.ts"
import { example } from "../src/seed.ts"
import { review, rollback, save, submit, withdraw } from "../src/knowledge.ts"
import { get, id, type Member, type Draft, type Space } from "../src/model.ts"
import { prepareChecks } from "../src/skill-checks.ts"
import { projection } from "../src/workspace.ts"
import { learningWorkflow } from "./learning.ts"

async function visit(page: Page, space: Space, member: Member) {
  const origin = "https://learning.test"
  const actor = { member: member.id }
  await page.route("**/*", async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    const path = url.pathname
    if (url.origin === origin) {
      if (req.method() === "GET" && Object.hasOwn(assets, path)) {
        const file = path === "/" ? "/index.html" : path
        return route.fulfill({
          contentType: assets[path],
          body: await readFile(new URL("../web" + file, import.meta.url)),
        })
      }
      if (path === "/api/session")
        return route.fulfill({
          json: {
            tenant: space.id,
            name: member.name,
            orgs: [{ id: space.id, name: space.name }],
          },
        })
      const op = path.slice("/api/".length)
      if (
        req.method() === "POST" &&
        path.startsWith("/api/") &&
        Object.hasOwn(actions, op)
      ) {
        return route.fulfill({
          json: await dispatch(space, actor, op as Action, req.postDataJSON()),
        })
      }
    }
    await route.abort()
    throw Error("Unexpected learning workflow request " + path)
  })
  await page.goto(origin)
}

test("a learned skill goes through independent checks, approval and private correction", async ({
  context,
}) => {
  const space = example(
    "https://issuer.test",
    ["alex", "reviewer", "finance"].map((username) => ({
      username,
      id: crypto.randomUUID(),
    })),
  )
  const actors = new Map<Page, { member: string }>()
  const pages = []
  for (const member of space.members) {
    const page = await context.newPage()
    const actor = { member: member.id }
    actors.set(page, actor)
    pages.push(page)
    await visit(page, space, member)
  }
  await learningWorkflow(pages[0], pages[1], pages[2], async (p) => {
    const view = projection(space, actors.get(p)!)
    if (!view.me) throw Error("Expected a member projection")
    return view
  })
  // Exact totals apply only in this fresh in-memory tenant.
  const outcomes = pages[0].getByRole("region", { name: "Learning outcomes" })
  await expect(outcomes).toContainText("7 min")
  await expect(outcomes).toContainText("1 of 2 independent attempts")
  for (const metric of [
    "Regressions blocked",
    "Published improvements",
    "Discovered skills",
  ]) {
    const label = outcomes.getByText(metric, { exact: true })
    await expect(label.locator("+ dd")).toContainText(/^1(?!\d)/)
  }
  for (const page of pages) expect(await page.pageErrors()).toEqual([])
})

async function publishedSkill() {
  const s = example(
    "https://issuer.test",
    ["alex", "reviewer", "editor"].map((username) => ({ username, id: id() })),
  )
  const [author, reviewer, editor] = s.members.map((m) => ({ member: m.id }))
  const unit = s.members[0].seats[0].unit
  const contributor = s.grants.find((g) => g.role === "contributor")!
  s.grants.push({ ...contributor, id: id(), member: editor.member })
  async function publish(draft: Draft, required: string[] = []) {
    const candidate = submit(
      s,
      { member: draft.owner },
      {
        draft: draft.id,
        etag: draft.etag,
        reviewer: reviewer.member,
        scope: {
          unit,
          responsible: unit,
          visibility: "restricted",
          groups: [],
          jobs: [],
          descendants: false,
        },
        evidence: "Check all steps against a sample import.",
      },
    )
    const commit = await prepareChecks(s, reviewer, {
      ...candidate,
      required,
    })()
    const trial = commit(s, reviewer)
    review(s, reviewer, {
      ...candidate,
      trialId: trial.id,
      approve: true,
      reason: "Verified against the reference board.",
    })
    return candidate.id
  }
  dispatch(s, author, "task", { title: "Rehearse the import", unit })
  const steps = ["Compare checksums", "Verify row counts"]
  dispatch(s, author, "finish", {
    id: s.tasks.at(-1)!.id,
    result: "Import complete",
    procedure: { title: "Import procedure", steps },
  })
  const source = await publish(s.drafts.at(-1)!)
  return { s, author, reviewer, editor, steps, source, publish }
}

test("the author can pin a replacement source without losing a withdrawn fork", async ({
  page,
}) => {
  const { s, author, editor, steps, source, publish } = await publishedSkill()
  // An independently published source revision retires its dependent fork.
  const fork = save(s, editor, {
    parent: source,
    kind: "skill",
    title: "Regional import",
    body: [...steps, "Notify regional owner"].join("\n"),
    refs: [],
  })
  const prior = await publish(fork)
  const revision = save(s, author, {
    parent: source,
    kind: "skill",
    title: "Revised import procedure",
    body: [...steps, "Check for duplicates"].join("\n"),
    refs: [],
  })
  const latest = await publish(revision)
  await visit(page, s, s.members[2])
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true })
  await button("Agent Brain").click()
  await button("Reviews").click()
  const row = page.locator(".row").filter({ hasText: fork.title })
  await expect(row).toContainText("withdrawn")
  await row.getByText("Inspect").click()
  await button("Update source").click()
  const dialog = page.getByRole("dialog")
  await expect(
    dialog.getByRole("heading", { name: "New private draft" }),
  ).toBeVisible()
  await dialog.getByText("Updated source", { exact: true }).click()
  await expect(dialog.locator("pre")).toHaveText(revision.body)
  await expect(dialog.getByLabel("Content")).toHaveValue(fork.body)
  await expect(dialog).toContainText(revision.title)
  await expect(
    dialog.getByRole("option", { name: revision.title }),
  ).toHaveCount(0)
  const saved = page.waitForRequest("**/api/save")
  await button("Save privately").click()
  await expect(dialog).toBeHidden()
  expect((await saved).postDataJSON()).toMatchObject({
    parent: prior,
    source: latest,
    refs: [latest],
    body: fork.body,
  })
  const draft = s.drafts.at(-1)!
  expect(draft).toMatchObject({
    owner: editor.member,
    logical: fork.logical,
    parent: prior,
    refs: [latest],
    learning: { forkOf: latest },
  })
  expect(draft.id).not.toBe(fork.id)
  expect(projection(s, author).drafts.some((d) => d.id === draft.id)).toBe(
    false,
  )
  expect(await page.pageErrors()).toEqual([])
})

test("a restored skill requires a separate reason for omitting a withdrawn revision's phrase", async ({
  page,
}) => {
  const { s, author, reviewer, steps, source, publish } = await publishedSkill()
  const phrase = "Notify the old import team"
  const original = get(s.releases, source)
  const next = save(s, author, {
    parent: source,
    title: original.title,
    kind: "skill",
    body: [...steps, phrase].join("\n"),
    refs: [],
  })
  const latest = await publish(next, [phrase])
  withdraw(s, author, {
    id: latest,
    digest: get(s.releases, latest).digest,
    reason: "The team no longer handles imports.",
  })
  const pending = rollback(s, author, {
    id: source,
    digest: original.digest,
    reviewer: reviewer.member,
    reason: "Restore the earlier import steps.",
  })
  await visit(page, s, get(s.members, reviewer.member))
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true })
  await button("Review").click()
  await button("Run checks").click()
  const dialog = page.getByRole("dialog")
  await expect(
    dialog.getByRole("heading", { name: "Excluded phrases" }),
  ).toBeVisible()
  await expect(dialog.getByText(phrase, { exact: true })).toBeVisible()
  await button("Verify & share").click()
  await dialog
    .getByLabel("Explain the decision")
    .fill("Verified the restored steps.")
  const field = dialog.getByRole("textbox", {
    name: "Reason for omitting “" + phrase + "”",
    exact: true,
  })
  await button("Confirm decision").click()
  await expect(field).toHaveJSProperty("required", true)
  expect(get(s.releases, pending.id).status).toBe("review")
  const reason = "The retired team no longer accepts notifications."
  await field.fill(reason)
  const request = page.waitForRequest("**/api/review")
  await button("Confirm decision").click()
  await expect(dialog).toBeHidden()
  const omissions = [{ phrase, reason }]
  expect((await request).postDataJSON().omissions).toEqual(omissions)
  expect(get(s.releases, pending.id)).toMatchObject({
    status: "active",
    omissions,
  })
})
