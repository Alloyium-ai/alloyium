import { z } from "zod"
import {
  audit,
  conflict,
  digest,
  get,
  id,
  key,
  must,
  safeBody,
  type Actor,
  type Release,
  type Space,
  type Trial,
} from "./model.ts"
import { reviewable } from "./policy.ts"
import { distinct, normalize, validStepLength } from "./learning.ts"
import {
  checkRecipe,
  recipe,
  recipeCaseNames,
  recipeSuiteDigest,
} from "./recipe-checks.ts"

export const runChecks = z.strictObject({
  id: key,
  digest: key,
  required: z
    .array(
      z
        .string()
        .trim()
        .min(3)
        .max(100)
        .regex(/^[^\p{Cc}]+$/u),
    )
    .max(40)
    .refine(distinct)
    .optional(),
})
type Request = z.infer<typeof runChecks>
type Result = { name: string; pass: boolean }
const version = "alloyium-checks/1"
export const automatic = (r: Release) => !!r.learning || r.kind === "script"
const usesRecipe = (r: Release) =>
  r.kind === "script" || r.learning?.source === "report"
function matchesRecipe(s: Space, r: Release) {
  if (!usesRecipe(r)) return true
  const dep = r.learning?.dependency
  const target =
    r.kind === "script"
      ? r
      : dep && r.refs.includes(dep) && s.releases.find((x) => x.id === dep)
  return !!target && target.kind === "script" && target.body === recipe
}
const latest = (s: Space, candidate?: string) =>
  candidate ? s.trials.findLast((t) => t.candidate === candidate) : undefined
export function canCheck(s: Space, a: Actor, r: Release) {
  return (
    automatic(r) &&
    (r.status === "review" || r.status === "verified") &&
    reviewable(s, a, { ...r, status: "review" })
  )
}

// Replay the completed procedure as an ordered subsequence. Additional
// safeguards can be inserted anywhere. Checking fidelity to recorded steps
// cannot establish that prose is correct; that judgment stays with the reviewer.
function procedureChecks(r: Release, phrases: string[]): Result[] {
  if (!r.learning) return []
  const lines = r.body.split(/\r?\n/).map(normalize).filter(Boolean)
  const hashes = lines.map((x) => digest(x))
  let cursor = 0
  const cases = r.learning.checkpoints.map((checkpoint, i) => {
    const pos = hashes.indexOf(checkpoint, cursor)
    if (pos !== -1) cursor = pos + 1
    return {
      name: "Recorded step " + (i + 1) + " in sequence",
      pass: pos !== -1,
    }
  })
  return [
    {
      name: "2–32 distinct steps, each 3–240 characters",
      pass:
        lines.length >= 2 &&
        lines.length <= 32 &&
        distinct(lines) &&
        lines.every(validStepLength),
    },
    ...cases,
    ...phrases.map((phrase) => ({
      name: "Required phrase: " + phrase,
      pass: lines.some((x) => x.includes(normalize(phrase))),
    })),
  ]
}

function suite(r: Release, phrases: string[]) {
  return digest({
    version,
    learning: r.learning,
    phrases,
    recipe: usesRecipe(r) ? recipeSuiteDigest : undefined,
  })
}
// Detect an inconsistent record, not a malicious database administrator.
function checksum(t: Trial) {
  return digest({ ...t, automation: { ...t.automation, checksum: undefined } })
}
// Only an explicit restoration following withdrawal can reset requirements.
// The selected evidence was checked by priorReadable. A harmful instruction
// can predate the withdrawn release by any number of revisions.
function restorationBaseline(s: Space, r: Release) {
  if (
    r.learning &&
    r.restoredFrom &&
    r.parent &&
    get(s.releases, r.parent).status === "withdrawn"
  )
    return get(s.releases, r.restoredFrom)
}
function passingTrial(s: Space, r: Release) {
  const trial = latest(s, r.id)
  if (trial?.passed && trial.by === r.reviewer && trial.digest === r.digest)
    return trial
}
function evidence(s: Space, r: Release) {
  const trial = passingTrial(s, r)
  const meta = trial?.automation
  if (
    !trial ||
    !meta ||
    (r.publishedTrialChecksum !== undefined &&
      r.publishedTrialChecksum !== meta.checksum) ||
    meta.checksum !== checksum(trial)
  )
    return
  return { trial, meta, phrases: [...meta.inherited, ...meta.required] }
}
function publishedEvidence(s: Space, r: Release) {
  if (!r.published) return
  // Legacy scripts had manual cases with explicit baselines. Never downgrade
  // a publication that was bound to an automated trial.
  if (r.kind === "script" && !r.learning && r.publishedTrialChecksum === undefined) {
    const trial = passingTrial(s, r)
    if (
      trial &&
      trial.automation === undefined &&
      trial.cases.length &&
      trial.cases.every((c) => c.pass && typeof c.base === "boolean")
    )
      return { trial, phrases: [] }
  }
  return evidence(s, r)
}
// Only inherit from the same skill. Recovery needs intact evidence from
// both the selected version and the withdrawn publication it replaces.
function history(s: Space, r: Release) {
  const parent = r.parent && get(s.releases, r.parent)
  if (!parent || parent.logical !== r.logical)
    return { inherited: [], previousPhrases: [] }
  const baseline = restorationBaseline(s, r)
  const prior = publishedEvidence(s, parent)
  const selected = baseline ? publishedEvidence(s, baseline) : prior
  if (!prior || !selected) return
  return {
    baseline,
    previous: selected.trial,
    inherited: selected.phrases,
    previousPhrases: baseline ? prior.phrases : [],
  }
}
function excluded(previous: string[], phrases: string[]) {
  const kept = new Set(phrases.map(normalize))
  return previous.filter((phrase) => !kept.has(normalize(phrase)))
}
export function checksCurrent(s: Space, r: Release) {
  if (!automatic(r) || !matchesRecipe(s, r)) return false
  const current = evidence(s, r)
  const prior = history(s, r)
  if (!current || !prior) return false
  const { trial, meta, phrases } = current
  if (
    meta.runner !== version ||
    meta.restorationBaseline !== prior.baseline?.id ||
    digest(meta.inherited) !== digest(prior.inherited)
  )
    return false
  if (meta.restorationBaseline) {
    if (
      !meta.excluded ||
      digest(meta.excluded) !== digest(excluded(prior.previousPhrases, phrases))
    )
      return false
    if (
      r.status === "verified" &&
      digest(r.omissions?.map((o) => o.phrase) ?? []) !== digest(meta.excluded)
    )
      return false
  }
  const replay = procedureChecks(r, phrases)
  if (!replay.every((c) => c.pass)) return false
  const names = replay.map((c) => c.name)
  if (usesRecipe(r)) names.push(...recipeCaseNames)
  return (
    meta.suite === suite(r, phrases) &&
    trial.cases.length === names.length &&
    trial.cases.every((c, i) => c.name === names[i] && c.pass)
  )
}

function plan(s: Space, a: Actor, q: Request) {
  const r = get(s.releases, q.id)
  must(canCheck(s, a, r))
  must(matchesRecipe(s, r), "Submit the current bundled recipe for review", 422)
  conflict(r.digest === q.digest)
  const before = latest(s, r.id)
  const prior = history(s, r)
  must(prior, "Missing or inconsistent evidence for a prior publication", 422)
  const { baseline, previous, inherited, previousPhrases } = prior
  const requested = q.required ?? before?.automation?.required ?? []
  // A phrase the verifier added while the parent was active can now be
  // mandatory in the restored version. Run it once, as an inherited check.
  const required =
    baseline && before && baseline.id !== before.automation?.restorationBaseline
      ? excluded(requested, inherited)
      : requested
  if (r.status === "verified") {
    // Refreshes may never weaken an already approved review.
    conflict(
      !checksCurrent(s, r) &&
        digest(requested) === digest(before?.automation?.required ?? []),
    )
  }
  const phrases = [...inherited, ...required]
  must(
    excluded(required, previousPhrases).length <= 8,
    "Add at most eight new phrases per review",
    422,
  )
  must(
    (!!r.learning || !required.length) &&
      distinct(phrases) &&
      phrases.length <= 40,
    "Use distinct phrases and keep all inherited checks",
    422,
  )
  for (const phrase of required) safeBody(phrase)
  const runner = version
  const meta = {
    runner,
    required,
    inherited,
    restorationBaseline: baseline?.id,
    excluded: baseline ? excluded(previousPhrases, phrases) : undefined,
    suite: suite(r, phrases),
  }
  const key = digest([
    s.id,
    s.epoch,
    a.member,
    r.id,
    r.digest,
    r.status,
    before?.id,
    previous?.id,
    meta,
  ])
  return {
    r,
    previous,
    key,
    meta,
    steps: procedureChecks(r, phrases),
    recipe: usesRecipe(r),
  }
}

export function reopenReview(r: Release) {
  r.status = "review"
  delete r.verified
  delete r.omissions
  delete r.decision
  delete r.decided
}
// The server prepares and commits in separate, authorized transactions. The
// synthetic runner never receives a tenant, reviewer notes or expected answers.
export function prepareChecks(s: Space, a: Actor, q: Request) {
  const first = plan(s, a, q)
  return async () => {
    const results = first.recipe
      ? [...first.steps, ...(await checkRecipe())]
      : first.steps
    return (current: Space, reviewer: Actor) => {
      const { r, previous, key, meta } = plan(current, reviewer, q)
      conflict(first.key === key)
      const cases = results.map((c) => ({
        ...c,
        base: previous?.cases.find((old) => old.name === c.name)?.pass,
      }))
      const passed = cases.length > 0 && cases.every((c) => c.pass)
      const trial: Trial = {
        id: id(),
        by: reviewer.member,
        candidate: r.id,
        digest: r.digest,
        cases,
        passed,
        at: Date.now(),
        evidence:
          cases.filter((c) => c.pass).length +
          " of " +
          cases.length +
          " checks passed.",
        automation: { ...meta, checksum: "" },
      }
      trial.automation!.checksum = checksum(trial)
      const prior = latest(current, r.id)?.automation
      current.trials.push(trial)
      if (
        r.status === "verified" &&
        (!passed ||
          prior?.restorationBaseline !== meta.restorationBaseline ||
          digest(prior?.excluded ?? []) !== digest(meta.excluded ?? []))
      ) {
        reopenReview(r)
      }
      audit(
        current,
        reviewer,
        passed ? "evaluation.passed" : "evaluation.failed",
        r.id,
        r.scope.responsible,
      )
      return trial
    }
  }
}
