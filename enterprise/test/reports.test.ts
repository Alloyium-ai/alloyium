import test from "node:test"
import assert from "node:assert/strict"
import { compare, leaders, adoption } from "../src/metrics.ts"
import type { Kind } from "../src/model.ts"
import fixtures from "./reports.json" with { type: "json" }

test("growth and volume use independent rankings and handle a zero baseline", () => {
  const rows = fixtures.stock.map((d) => ({
    name: d.name,
    current: d.skills[5] + d.concepts[5] + d.scripts[5],
    previous: d.skills[4] + d.concepts[4] + d.scripts[4],
  }))
  assert.equal(
    rows.reduce((n, r) => n + r.current, 0),
    2249,
  )
  const rank = leaders(rows)
  assert.equal(rank.absolute.name, "Engineering")
  assert.equal(rank.absolute.delta, 138)
  assert.equal(rank.relative.name, "Support")
  assert.equal(rank.relative.percent, 22.1)
  assert.equal(compare(3, 0).label, "New")
  assert.equal(compare(0, 0).label, "—")
  assert.equal(compare(2, 4).percent, -50)
})
test("adoption counts only independent successful tasks for items still active at close", () => {
  const { items, events, expected } = fixtures.adoption
  const stock = Object.keys(items).filter(
    (k) => items[k as keyof typeof items].active_at_close,
  )
  const result = adoption(
    stock,
    events.map((e) => {
      const item = items[e.item as keyof typeof items]
      return {
        ...e,
        logical: e.item,
        author: item.author,
        origin: item.origin,
        kind: item.kind as Kind,
      }
    }),
  )
  assert.deepEqual(
    {
      active: stock.length,
      reused: result.reusedItems,
      events: result.reuse,
      cross_unit: result.crossDepartment,
      reused_active: result.reusedActive,
      reuse_rate: result.reuseRate,
    },
    expected,
  )
  assert.equal(adoption([], []).reuseRate, null)
})
