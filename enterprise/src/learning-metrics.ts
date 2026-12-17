import { must, type Actor, type Release, type Space } from "./model.ts"
import { has, under } from "./policy.ts"
import { normalize } from "./learning.ts"
import { automatic } from "./skill-checks.ts"

// Attribute a skill to its responsible unit, even when another unit uses it.
// Check both sides of each receipt before counting the attempt or its duration.
function skillReuse(
  s: Space,
  a: Actor,
  revisions: Map<string, Release>,
  start: number,
  end: number,
) {
  const attempts = new Set<string>()
  let successes = 0,
    timed = 0,
    saved = 0
  for (const x of s.receipts) {
    if (x.when < start || x.when >= end) continue
    const r = revisions.get(x.release)
    if (
      !r ||
      r.kind !== "skill" ||
      !r.published ||
      r.published > x.when ||
      (r.ended && r.ended < x.when) ||
      !x.by ||
      r.owner === x.by ||
      !x.task ||
      !has(s, a, "analytics.reuse", r.scope.responsible, r.id) ||
      !has(s, a, "analytics.reuse", x.unit, x.task)
    )
      continue
    const key = JSON.stringify([x.task, r.logical, x.by])
    if (attempts.has(key)) continue
    attempts.add(key)
    if (!x.ok) continue
    successes++
    const { beforeMinutes, afterMinutes } = x
    if (beforeMinutes != null && afterMinutes != null) {
      saved += beforeMinutes - afterMinutes
      timed++
    }
  }
  return {
    attempts: attempts.size,
    successes,
    successRate: attempts.size ? successes / attempts.size : null,
    timed,
    savedMinutes: timed ? saved : null,
  }
}

// Month-to-date windows are half-open. Never count drafts, private task data,
// or trials that ran after the historical reporting cutoff.
export function learningMetrics(
  s: Space,
  a: Actor,
  unit: string,
  start: number,
  end: number,
) {
  must(!a.delegation && has(s, a, "analytics.growth", unit))
  const revisions = new Map<string, Release>()
  const discoveries = new Set<string>()
  let discoveredSkills = 0,
    submissions = 0
  for (const r of s.releases) {
    if (
      r.submitted >= end ||
      (r.kind !== "skill" && r.kind !== "script") ||
      !under(s, r.scope.responsible, unit) ||
      !has(s, a, "analytics.growth", r.scope.responsible, r.id)
    )
      continue
    revisions.set(r.id, r)
    if (r.submitted >= start && automatic(r)) submissions++
    // Forks inherit their source's checkpoints but are not new discoveries.
    if (
      r.kind === "skill" &&
      r.learning &&
      !r.parent &&
      !discoveries.has(r.logical)
    ) {
      discoveries.add(r.logical)
      if (r.submitted >= start) discoveredSkills++
    }
  }
  let improvements = 0
  for (const r of revisions.values()) {
    if (
      r.kind !== "skill" ||
      !r.parent ||
      r.restoredFrom ||
      !r.published ||
      r.published < start ||
      r.published >= end
    )
      continue
    const parent = revisions.get(r.parent)
    // A restoration of an earlier revision is not new learning.
    if (
      parent &&
      parent.logical === r.logical &&
      normalize(r.body) !== normalize(parent.body)
    )
      improvements++
  }

  const checked = new Set<string>()
  const regressions = new Set<string>()
  let regressionsBlocked = 0
  for (const t of s.trials) {
    if (!t.automation || t.at >= end) continue
    const r = revisions.get(t.candidate)
    if (
      !r ||
      t.by === r.owner ||
      t.by !== r.reviewer ||
      t.digest !== r.digest ||
      t.at < r.submitted
    )
      continue
    if (r.submitted >= start && automatic(r)) checked.add(r.id)
    // A repeated check of one unchanged candidate cannot inflate this count.
    if (
      r.parent &&
      !t.passed &&
      !regressions.has(r.id) &&
      t.cases.some((c) => c.base && !c.pass)
    ) {
      regressions.add(r.id)
      if (t.at >= start) regressionsBlocked++
    }
  }
  return {
    discoveredSkills,
    improvements,
    submissions,
    checked: checked.size,
    coverage: submissions ? checked.size / submissions : null,
    regressionsBlocked,
    ...(has(s, a, "analytics.reuse", unit)
      ? { skillReuse: skillReuse(s, a, revisions, start, end) }
      : {}),
  }
}
