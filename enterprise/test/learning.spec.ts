import { test, expect, type Page } from "@playwright/test"
import { readFile } from "node:fs/promises"
import { assets } from "../src/assets.ts"
import { actions, dispatch, type Action } from "../src/actions.ts"
import { example } from "../src/seed.ts"
import { projection } from "../src/workspace.ts"
import { learningWorkflow } from "./learning.ts"

test("a learned skill goes through independent checks, approval and private correction", async ({
  context,
}) => {
  const origin = "https://learning.test"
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
            json: await dispatch(
              space,
              actor,
              op as Action,
              req.postDataJSON(),
            ),
          })
        }
      }
      await route.abort()
      throw Error("Unexpected learning workflow request " + path)
    })
    await page.goto(origin)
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
