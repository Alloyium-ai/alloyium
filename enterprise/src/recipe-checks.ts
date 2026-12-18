import { readFileSync } from "node:fs"
import { isDeepStrictEqual } from "node:util"
import { digest, Fault, must } from "./model.ts"
import type { project } from "./compute.ts"

type Input = Awaited<ReturnType<typeof project>>
type Expected =
  { examined: number; blocked: { task: number; by: number[] }[] } | "INCOMPLETE"

function link(target: number, direction = "outbound", type = "blocked_by") {
  return { target, direction, type }
}

// Keep expected reports in the grader. The guest only sees a synthetic projection.
function fixture(
  name: string,
  statuses: string[],
  links: Record<number, ReturnType<typeof link>[]>,
  expected: Expected,
) {
  const tasks = statuses.map((status, index) => ({ id: index + 1, status }))
  const active = tasks.filter((task) => task.status !== "Done")
  const data: Input = {
    input: { project_id: 1, epic_id: 1 },
    tasks,
    edges: Object.fromEntries(active.map(({ id }) => [id, links[id] ?? []])),
    reads: 1 + active.length,
  }
  return { name, data, expected }
}

const pair = ["Blocked", "In Progress"]
const fixtures = [
  fixture(
    "Open dependency",
    pair,
    { 1: [link(2)] },
    { examined: 2, blocked: [{ task: 1, by: [2] }] },
  ),
  fixture(
    "Completed dependency",
    ["In Progress", "Done"],
    { 1: [link(2)] },
    { examined: 1, blocked: [] },
  ),
  fixture(
    "Duplicate edges and ordering",
    [...pair, "Review"],
    { 1: [link(3), link(2), link(3)] },
    { examined: 3, blocked: [{ task: 1, by: [2, 3] }] },
  ),
  fixture(
    "Inbound dependency",
    pair,
    { 1: [link(2, "inbound")] },
    { examined: 2, blocked: [] },
  ),
  fixture(
    "Unrelated edge",
    pair,
    { 1: [link(2, "outbound", "follows")] },
    { examined: 2, blocked: [] },
  ),
  fixture("Missing dependency target", pair, { 1: [link(9)] }, "INCOMPLETE"),
  fixture(
    "All tasks completed",
    ["Done", "Done"],
    {},
    { examined: 0, blocked: [] },
  ),
  fixture(
    "Independent blockers",
    [...pair, "Done", "QA"],
    { 1: [link(2), link(3)], 2: [link(4)] },
    {
      examined: 3,
      blocked: [
        { task: 1, by: [2] },
        { task: 2, by: [4] },
      ],
    },
  ),
]

export const recipeCaseNames = Object.freeze(fixtures.map((f) => f.name))
export const recipe = readFileSync(new URL("./blockers.mjs", import.meta.url),"utf8")
function suiteDigest() {
  return digest({
    version: 1,
    recipe: readFileSync(new URL("./blockers.mjs", import.meta.url), "utf8"),
    runner: readFileSync(new URL("./runner.mjs", import.meta.url), "utf8"),
    fixtures,
  })
}
export const recipeSuiteDigest = suiteDigest()

type Result = { name: string; pass: boolean }
let inflight: Promise<Result[]> | undefined
export async function checkRecipe(): Promise<Result[]> {
  // The fixtures and pinned recipe are identical for all tenants. Coalesce
  // concurrent requests, but keep their results separate and never cache a run.
  inflight ??= runChecks().finally(() => {
    inflight = undefined
  })
  return structuredClone(await inflight)
}

async function runChecks() {
  // Each subprocess reopens the bundled files. Discard results after an
  // in-place change until the server and its suite digest have been reloaded.
  must(suiteDigest() === recipeSuiteDigest, "Recipe suite changed", 409)
  // Compute depends on the knowledge registry. Load it after initialization.
  const { isolated, IncompleteBoard } = await import("./compute.ts")
  const results = []
  for (const { name, data, expected } of fixtures) {
    let pass: boolean
    try {
      const report = await isolated(data)
      pass = expected !== "INCOMPLETE" && isDeepStrictEqual(report, expected)
    } catch (error) {
      if (!(error instanceof IncompleteBoard)) {
        // Infrastructure failures do not measure the quality of a revision.
        throw new Fault("Recipe runner unavailable. Retry the checks.", 503)
      }
      pass = expected === "INCOMPLETE"
    }
    results.push({ name, pass })
  }
  must(suiteDigest() === recipeSuiteDigest, "Recipe suite changed", 409)
  return results
}
