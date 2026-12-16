import { kinds, type Kind } from "./model.ts"
export const outcomes: Record<Kind, string> = {
  skill: "applied",
  concept: "decision_accepted",
  script: "execution_succeeded",
  code: "integration_tested",
  snippet: "incorporation_checked",
  document: "work_product_accepted",
}
interface Observation {
  task: string
  logical: string
  kind: Kind
  author: string
  consumer?: string | null
  origin?: string
  unit?: string
  outcome: string
}
export function adoption(active: string[], events: Observation[]) {
  const stock = new Set(active)
  const qualified = new Map<string, Observation>()
  for (const e of events) {
    if (
      !e.consumer ||
      e.author === e.consumer ||
      !e.task ||
      e.outcome !== outcomes[e.kind]
    )
      continue
    qualified.set(JSON.stringify([e.task, e.logical, e.consumer]), e)
  }
  const successes = [...qualified.values()]
  const items = new Set(successes.map((e) => e.logical))
  const reusedActive = [...items].filter((x) => stock.has(x)).length
  return {
    reuse: successes.length,
    reusedItems: items.size,
    reusedActive,
    reuseRate: stock.size ? reusedActive / stock.size : null,
    independentUsers: new Set(successes.map((e) => e.consumer)).size,
    crossDepartment: successes.filter(
      (e) => e.origin && e.unit && e.origin !== e.unit,
    ).length,
    unknownDepartment: successes.filter((e) => !e.origin || !e.unit).length,
    reuseByKind: Object.fromEntries(
      kinds.map((k) => [k, successes.filter((e) => e.kind === k).length]),
    ),
  }
}
export function compare(current: number, previous: number) {
  const delta = current - previous
  return {
    delta,
    percent: previous ? Math.round((delta * 1000) / previous) / 10 : null,
    label: previous
      ? (delta > 0 ? "+" : "") + ((delta * 100) / previous).toFixed(1) + "%"
      : current
        ? "New"
        : "—",
  }
}
export function leaders(
  rows: { name: string; current: number; previous: number }[],
) {
  const values = rows.map((r) => ({ ...r, ...compare(r.current, r.previous) }))
  const absolute = values
    .filter((r) => r.delta > 0)
    .sort((a, b) => b.delta - a.delta)[0]
  const relative = values
    .filter((r) => r.delta > 0 && r.previous)
    .sort((a, b) => b.delta / b.previous - a.delta / a.previous)[0]
  return { absolute, relative }
}
