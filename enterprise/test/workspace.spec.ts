// Render the same assets and authorized projections as the workspace server.
// Run independently of the sign-in trial with npm run browser -- workspace.spec.ts.
import { expect, test, type Page, type Route } from "@playwright/test"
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

async function visit(
  page: Page,
  path: string,
  viewer?: "alex" | "reviewer",
  fleet?: (r: Route) => Promise<void>,
) {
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
            : route.fulfill({
                json: { ...state.session, csrf: "test-session" },
              })
        if (key === "/api/query")
          return route.fulfill({
            json: fleet ? { ...state.query, fleetChat: true } : state.query,
          })
        if (key === "/api/fleet-chat" && fleet) {
          expect(req.method()).toBe("POST")
          expect(req.headers()["x-csrf-token"]).toBe("test-session")
          return fleet(route)
        }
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

test("report history and private skill drafts stay separate from an open agent chat", async ({
  page,
}) => {
  await page.clock.install()
  const query = await visit(page, "/", "alex", async (route) => {
    const cmd = route.request().postDataJSON()
    expect(cmd.op).toBe("view")
    expect(JSON.stringify(cmd)).not.toContain("Private procedure")
    return route.fulfill({
      json: {
        options: [{ target: "#sdlc" }],
        target: "#sdlc",
        enabled: true,
        messages: [],
      },
    })
  })
  if (!query?.me) throw Error("Expected a member projection")
  await page.route("**/api/swarmHistory", (route) =>
    route.fulfill({ json: { items: [], next_cursor: null } }),
  )
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true })
  await button("Open agent chat").click()
  const draft = page.getByLabel("Message to agent or topic")
  await draft.fill("Question for the team")
  query.drafts.push({
    id: "report-suggestion",
    logical: "new-skill",
    etag: "v1",
    title: "Private procedure",
    kind: "skill",
    body: "Read the report.",
    owner: query.me,
    refs: [],
    updated: Date.now(),
    learning: { source: "report", checkpoints: [] },
  })
  await page.clock.fastForward(4000)
  await expect(page.getByText("From blocker report")).toBeVisible()
  await button("Report history").click()
  await expect(page.getByRole("dialog")).toContainText("No reports")
  await page.keyboard.press("Escape")
  await button("Edit draft").click()
  await expect(page.getByRole("dialog")).toContainText("Edit private draft")
  await page.keyboard.press("Escape")
  await expect(draft).toHaveValue("Question for the team")
  await expect(page.locator(".fleet-chat")).not.toContainText("Private procedure")
})

test("agent chat moves between My work and Rooms while keeping private questions separate", async ({
  page,
}) => {
  await visit(page, "/?sample=1")
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true })
  const draft = page.getByLabel("Message to agent or topic")
  await page.locator("#ask textarea").fill("Keep this private")
  await button("Open agent chat").click()
  await expect(page.locator("aside .fleet-chat")).toBeVisible()
  await expect(page.locator("main h1")).toHaveText("My work")
  await button("Choose recipient").click()
  const filter = page.getByLabel("Filter topics and agents")
  await filter.fill("docs")
  await filter.press("Enter")
  await expect(button("Choose recipient")).toHaveText("@docs")
  await expect(button("Choose conversation")).toHaveText("#release")
  await draft.fill("Please check <b>the checksum</b>")
  await button("Open in Rooms").click()
  await expect(page).toHaveURL(/#rooms$/)
  await expect(page.locator(".fleet-chat")).toHaveCount(1)
  await expect(page.locator("main .fleet-chat")).toBeVisible()
  await expect(draft).toHaveValue("Please check <b>the checksum</b>")
  await expect(page.locator("#ask textarea")).toHaveValue("Keep this private")
  await expect(button("Choose recipient")).toHaveText("@docs")
  await draft.press("Control+Enter")
  await expect(page.getByRole("log")).not.toContainText("Please check")
  await button("View conversation").click()
  await expect(button("Choose conversation")).toHaveText("@docs")
  await expect(page.getByRole("log")).toContainText(
    "Please check <b>the checksum</b>",
  )
  await expect(page.getByRole("log").locator("b")).toHaveCount(0)
  await button("Team rooms").click()
  await expect(page.locator("main")).toContainText("The replay checks passed")
  await button("Agent chat").click()
  await expect(page.getByRole("log")).toContainText("Please check")
  await button("Open beside My work").click()
  await button("Back to Ask Alloyium").click()
  await expect(page.locator("#ask textarea")).toHaveValue("Keep this private")
  await page.reload()
  await button("Open agent chat").click()
  await expect(page.getByRole("log")).not.toContainText("Please check")
  await expect(button("Choose conversation")).toHaveText("#release")
})

test("browsing sample conversations respects drafts and explicit recipients", async ({
  page,
}) => {
  await visit(page, "/?sample=1#rooms")
  const recipient = page.getByLabel("Choose recipient")
  const draft = page.getByLabel("Message to agent or topic")
  const browse = async (name: RegExp) => {
    await page.getByLabel("Choose conversation").click()
    await page.getByRole("option", { name }).click()
  }
  await browse(/@docs/)
  await expect(recipient).toHaveText("@docs")
  await draft.fill("界".repeat(3000))
  await expect(page.getByLabel("Send message")).toBeDisabled()
  await expect(page.getByRole("alert")).toContainText("8,192 UTF-8 bytes")
  await draft.fill("Check this privately")
  await browse(/#engineering/)
  await expect(recipient).toHaveText("@docs")
  await expect(draft).toHaveValue("Check this privately")
  await draft.press("Control+Enter")
  await expect(page.getByRole("log")).not.toContainText("Check this privately")
  await page.getByRole("button", { name: "View conversation" }).click()
  await expect(page.getByRole("log")).toContainText("Check this privately")

  await recipient.click()
  await page.getByRole("option", { name: /@docs/ }).click()
  await browse(/#release/)
  await expect(recipient).toHaveText("@docs")
})

test("small screens keep the compose controls in reach and require an explicit encryption change", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await visit(page, "/?sample=1#rooms")
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true })
  const draft = page.getByLabel("Message to agent or topic")
  await button("Choose conversation").click()
  await page.getByRole("option", { name: /@atlas/ }).click()
  await draft.fill("Check my draft")
  await button("Delivery settings").click()
  await page.getByLabel("Direct encryption").selectOption("required")
  await page.getByLabel("Enter to send").check()
  await page.keyboard.press("Escape")
  await expect(button("Delivery settings")).toBeFocused()
  await button("Choose recipient").click()
  await page.getByRole("option", { name: /#release/ }).click()
  await expect(button("Send message")).toBeDisabled()
  await expect(page.getByRole("alert")).toContainText("direct encryption")
  await button("Choose recipient").click()
  await page.getByRole("option", { name: /@atlas/ }).click()
  await expect(button("Send message")).toBeEnabled()
  for (const width of [320, 390, 768, 1101, 1360]) {
    await page.setViewportSize({ width, height: 720 })
    await fits(page)
    await expect(button("Send message")).toBeInViewport({ ratio: 1 })
  }
  await page.setViewportSize({ width: 320, height: 680 })
  await button("Open beside My work").click()
  await expect(draft).toHaveValue("Check my draft")
  await fits(page)
  await button("Choose recipient").click()
  await page.keyboard.press("Escape")
  await expect(draft).toBeVisible()
  await draft.press("Shift+Enter")
  await expect(draft).toHaveValue("Check my draft\n")
  await draft.press("Enter")
  await expect(page.getByRole("log")).toContainText("Check my draft")
  await expect(draft).toHaveValue("")
  await button("Close").click()
  await expect(draft).toBeHidden()
})

test("a workspace without fleet access keeps its scoped team rooms", async ({
  page,
}) => {
  await visit(page, "/#rooms", "reviewer")
  await expect(page.locator("main h1")).toHaveText("Rooms")
  await expect(page.locator("main")).toContainText(
    "Messages are scoped to a unit",
  )
  await expect(page.locator(".fleet-chat,[data-act=dockChat]")).toHaveCount(0)
})

test("late history cannot overwrite a chosen agent, failed sends keep drafts and revocation clears the panel", async ({
  page,
}) => {
  const options = ["#sdlc", "@atlas", "@docs"].map((target) => ({ target }))
  const waiting = Promise.withResolvers<void>(),
    release = Promise.withResolvers<void>()
  let attempts = 0
  await visit(page, "/#rooms", "alex", async (route) => {
    const cmd = route.request().postDataJSON()
    if (cmd.op === "send") {
      expect(cmd.target).toBe("@docs")
      expect(cmd.body).toBe("Keep this draft")
      attempts++
      return route.fulfill({
        status: attempts === 1 ? 503 : 403,
        json: { error: "Delivery is unconfirmed." },
      })
    }
    const target = cmd.target || "#sdlc"
    if (target === "@atlas") {
      waiting.resolve()
      await release.promise
    }
    return route.fulfill({
      json: {
        options,
        target,
        enabled: true,
        messages: [
          {
            id: "one",
            t: Date.now(),
            from: "peer",
            type: "msg",
            body: "History for " + target,
          },
        ],
      },
    })
  })
  const choose = async (label: RegExp) => {
    await page.getByLabel("Choose conversation").click()
    await page.getByRole("option", { name: label }).click()
  }
  await expect(page.getByRole("log")).toContainText("#sdlc")
  await choose(/@atlas/)
  await waiting.promise
  await choose(/@docs/)
  await expect(page.getByRole("log")).toContainText("History for @docs")
  const returned = page.waitForResponse(
    (r) =>
      r.url().endsWith("/api/fleet-chat") &&
      r.request().postDataJSON().target === "@atlas",
  )
  release.resolve()
  await returned
  const draft = page.getByLabel("Message to agent or topic")
  await draft.fill("Keep this draft")
  await page.getByLabel("Send message").click()
  await expect(page.locator(".fleet-feedback")).toContainText("unconfirmed")
  await expect(page.getByRole("log")).toContainText("History for @docs")
  await expect(draft).toHaveValue("Keep this draft")
  expect(attempts).toBe(1)
  await page.getByLabel("Send message").click()
  await expect(page.locator(".fleet-chat")).toHaveCount(0)
  await expect(page.locator("main")).toContainText("Messages are scoped")
})

test("a queued send keeps its receipt and leaves the next draft editable", async ({
  page,
}) => {
  const options = ["#sdlc", "@atlas", "@docs"].map((target) => ({ target }))
  const sent: string[] = []
  await visit(page, "/#rooms", "alex", async (route) => {
    const cmd = route.request().postDataJSON()
    if (cmd.op === "send") {
      sent.push(cmd.target)
      return route.fulfill({
        json: { status: "queued", id: "test-" + sent.length },
      })
    }
    const target = cmd.target || "#sdlc"
    const delivery =
      cmd.tracking === "test-1"
        ? target === "@docs"
          ? "failed"
          : "queued"
        : cmd.tracking === "test-2"
          ? "published"
          : undefined
    return route.fulfill({
      json: { options, target, enabled: true, messages: [], delivery },
    })
  })
  const recipient = page.getByLabel("Choose recipient")
  const draft = page.getByLabel("Message to agent or topic")
  const send = page.getByLabel("Send message")
  const status = page.locator(".fleet-feedback")
  await recipient.click()
  await page.getByRole("option", { name: /@docs/ }).click()
  await draft.fill("First message")
  await send.click()
  await expect(status).toContainText("Queued for @docs")
  await recipient.click()
  await page.getByRole("option", { name: /@atlas/ }).click()
  await draft.fill("Next message")
  await expect(send).toBeDisabled()
  await draft.press("Control+Enter")
  await page.getByRole("button", { name: "View conversation" }).click()
  await expect(status).toContainText("Could not publish to @docs")
  await expect(recipient).toHaveText("@atlas")
  await expect(draft).toHaveValue("Next message")
  await draft.fill("Next message edited")
  await page.getByText("Show unsent message").click()
  await expect(page.getByLabel("Unsent message")).toHaveValue("First message")
  await expect(draft).toHaveValue("Next message edited")
  expect(sent).toEqual(["@docs"])
  await send.click()
  await expect(status).toContainText("Published to @atlas")
  expect(sent).toEqual(["@docs", "@atlas"])
})

test("operators can stop tracking a stalled send without retrying or losing edits", async ({
  page,
}) => {
  const history = {
    options: [{ target: "#sdlc" }],
    target: "#sdlc",
    enabled: true,
    messages: [],
  }
  let sent = 0
  await visit(page, "/#rooms", "alex", async (route) => {
    const cmd = route.request().postDataJSON()
    if (cmd.op === "send") {
      sent++
      return route.fulfill({ json: { status: "queued", id: "stalled" } })
    }
    return route.fulfill({ json: { ...history, delivery: "publishing" } })
  })
  const draft = page.getByLabel("Message to agent or topic")
  const send = page.getByLabel("Send message")
  await draft.fill("Waiting for delivery")
  await send.click()
  await expect(draft).toHaveValue("")
  await draft.fill("Next message")
  await expect(send).toBeDisabled()
  await page.getByRole("button", { name: "Stop tracking" }).click()
  await expect(page.locator(".fleet-feedback")).toContainText("unconfirmed")
  await expect(draft).toHaveValue("Next message")
  await expect(send).toBeEnabled()
  expect(sent).toBe(1)
})

test("outbox failures restore the sent draft and late receipts preserve new edits", async ({
  page,
}) => {
  const history = {
    options: [{ target: "#sdlc" }],
    target: "#sdlc",
    enabled: true,
    messages: [],
  }
  let sent = 0
  const pause = Promise.withResolvers<void>()
  await visit(page, "/#rooms", "alex", async (route) => {
    const cmd = route.request().postDataJSON()
    if (cmd.op === "send") {
      sent++
      if (sent === 2) await pause.promise
      return route.fulfill({ json: { status: "queued", id: "test-" + sent } })
    }
    const delivery =
      cmd.tracking === "test-1"
        ? "failed"
        : cmd.tracking === "test-2"
          ? "published"
          : undefined
    return route.fulfill({ json: { ...history, delivery } })
  })
  const draft = page.getByLabel("Message to agent or topic")
  const send = page.getByLabel("Send message")
  const status = page.locator(".fleet-feedback")
  await draft.fill("Check the release")
  await send.click()
  await expect(status).toContainText("Could not publish")
  await expect(draft).toHaveValue("Check the release")
  await send.click()
  await expect(send).toBeDisabled()
  await draft.fill("Working on a new message")
  pause.resolve()
  await expect(status).toContainText("Published to #sdlc")
  await expect(draft).toHaveValue("Working on a new message")
  expect(sent).toBe(2)
})
