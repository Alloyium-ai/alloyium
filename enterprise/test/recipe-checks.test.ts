import test from "node:test"
import assert from "node:assert/strict"
import { Fault } from "../src/model.ts"
import {
  IncompleteBoard,
  isolated,
  localBoard,
  project,
} from "../src/compute.ts"
import {
  checkRecipe,
  recipeCaseNames,
  recipeSuiteDigest,
} from "../src/recipe-checks.ts"

test("recipe checks exercise the pinned runner without returning fixtures or expected answers", async () => {
  assert.match(recipeSuiteDigest, /^[a-f0-9]{64}$/)
  assert.deepEqual(recipeCaseNames, [
    "Open dependency",
    "Completed dependency",
    "Duplicate edges and ordering",
    "Inbound dependency",
    "Unrelated edge",
    "Missing dependency target",
    "All tasks completed",
    "Independent blockers",
  ])
  const [first, second] = await Promise.all([checkRecipe(), checkRecipe()])
  assert.deepEqual(
    first,
    recipeCaseNames.map((name) => ({ name, pass: true })),
  )
  assert.deepEqual(second, first)
  first[0].pass = false
  assert.equal(second[0].pass, true)
})

test("an incomplete dependency graph has a dedicated rejection distinct from a crashed runner", async () => {
  const input = await project(
    { project_id: 1, epic_id: 1 },
    localBoard({
      project: 1,
      epic: 1,
      unit: "engineering",
      tasks: [{ id: 1, status: "Blocked", blockedBy: [2] }],
    }),
  )
  await assert.rejects(isolated(input), IncompleteBoard)
  // Missing the entire edge list triggers a runner error. It must never
  // satisfy the test for an explicit rejection of an unknown target.
  await assert.rejects(
    isolated({ ...input, edges: {} }),
    (error: unknown) =>
      error instanceof Error && !(error instanceof IncompleteBoard),
  )
})

test("an unavailable runner aborts the trial rather than recording false regressions", async (t) => {
  t.mock.property(process, "execPath", "/dev/null/missing-runner")
  await assert.rejects(
    checkRecipe(),
    (error: unknown) => error instanceof Fault && error.status === 503,
  )
})
