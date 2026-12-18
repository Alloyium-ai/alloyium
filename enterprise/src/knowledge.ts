import { outcomes } from "./metrics.ts"
import { automatic, checksCurrent, reopenReview } from "./skill-checks.ts"
import { normalize } from "./learning.ts"
import { z } from "zod"
import { recipe } from "./recipe-checks.ts"
import {
  audit,
  bump,
  conflict,
  digest,
  get,
  id,
  key,
  keys,
  kinds,
  label,
  must,
  safeBody,
  scope,
  type Actor,
  type Release,
  type Space,
  type Snapshot,
} from "./model.ts"
import {
  canRead,
  ceiling,
  complete,
  covers,
  coversRevision,
  fingerprint,
  has,
  human,
  person,
  priorReadable,
  privateRead,
  publishable,
  reviewable,
  sourceUpdate,
  teammate,
  under,
} from "./policy.ts"
export { recipe }
const note = z.string().trim().min(8).max(3000)
// Up to 40 reasons and the decision must fit in the request body.
const omissionReason = z.string().trim().min(8).max(300)
export const knowledge = {
  save: z.strictObject({
    id: key.optional(),
    expected_body_etag: key.optional(),
    title: label,
    body: z.string().min(1).max(64000),
    kind: z.enum(kinds),
    refs: keys,
    project: z.int().positive().optional(),
    parent: key.optional(),
    source: key.optional(),
  }),
  submit: z.strictObject({
    draft: key,
    etag: key,
    scope,
    reviewer: key,
    evidence: note,
  }),
  evaluate: z.strictObject({
    id: key,
    digest: key,
    evidence: note,
    cases: z
      .array(
        z.strictObject({ name: label, base: z.boolean(), pass: z.boolean() }),
      )
      .min(1)
      .max(80),
  }),
  review: z.strictObject({
    trialId: key.optional(),
    omissions: z
      .array(
        z.strictObject({
          phrase: z.string().min(3).max(100),
          reason: omissionReason,
        }),
      )
      .min(1)
      .max(40)
      .optional(),
    id: key,
    digest: key,
    approve: z.boolean(),
    reason: note,
  }),
  publish: z.strictObject({ id: key, digest: key, trialId: key.optional() }),
  withdraw: z.strictObject({ id: key, digest: key, reason: note }),
  rollback: z.strictObject({
    id: key,
    digest: key,
    reason: note,
    reviewer: key,
  }),
  feedback: z.strictObject({
    beforeMinutes: z.int().min(1).max(10080).optional(),
    afterMinutes: z.int().min(1).max(10080).optional(),
    id: key,
    task: key,
    ok: z.boolean(),
    basis: note,
  }),
}
export function save(s: Space, a: Actor, q: z.infer<typeof knowledge.save>) {
  const m = person(s, a)
  must(
    m && m.seats.some((x) => ceiling(s, a, "private.manage_own", x.unit, q.id)),
  )
  const old = q.id ? get(s.drafts, q.id) : undefined
  must(!a.delegation || old, "Use the delegated private revision", 403)
  must(!old || privateRead(s, a, old))
  conflict(
    old?.etag === q.expected_body_etag &&
      (!old || (old.kind === q.kind && q.parent === old.parent)),
  )
  safeBody(q.title + "\n" + q.body)
  const parent = q.parent ? get(s.releases, q.parent) : undefined
  const replacement = q.source ?? old?.learning?.forkOf
  const refreshing = parent?.status === "withdrawn" && replacement
  if (refreshing) {
    must(!a.delegation && parent.owner === m.id && q.kind === "skill")
    conflict(sourceUpdate(s, a, parent) === replacement)
  } else {
    must(!q.source)
    if (parent) must(canRead(s, a, parent) && q.kind === parent.kind)
  }
  must(q.kind === "script" || !q.project)
  const { title, body, kind, project } = q
  const refs = q.refs.filter(
    (ref) => !refreshing || ref !== parent.learning?.forkOf,
  )
  for (const ref of refs) must(canRead(s, a, get(s.releases, ref)))
  const learning =
    refreshing && parent.learning
      ? { ...parent.learning, forkOf: replacement }
      : (old?.learning ??
        (parent?.learning && parent.owner !== m.id
          ? { ...parent.learning, forkOf: parent.id }
          : parent?.learning))
  if (learning?.forkOf && !refs.includes(learning.forkOf)) {
    must(refs.length < 32, "Leave room for the original procedure", 422)
    // Preserve the external source across edits, corrections and revisions.
    // Each fork's own dependency keeps earlier ancestors in the access chain.
    must(canRead(s, a, get(s.releases, learning.forkOf)))
    refs.push(learning.forkOf)
  }
  const content = { title, body, kind, refs, project }
  const d = {
    ...content,
    learning,
    origin: old?.origin,
    id: old?.id ?? id(),
    owner: m.id,
    logical: old?.logical ?? (parent?.owner === m.id ? parent.logical : id()),
    parent: parent?.id,
    etag: digest(content),
    updated: Date.now(),
  }
  if (old) Object.assign(old, d)
  else s.drafts.push(d)
  audit(s, a, "draft.saved", d.id, m.seats[0].unit)
  if (q.source && parent)
    audit(s, a, "learning.source_updated", d.id, parent.scope.responsible)
  return d
}
function requireCorrection(
  s: Space,
  value: Pick<Snapshot, "body" | "learning" | "logical" | "parent">,
) {
  if (!value.learning || !value.parent) return
  const prior = get(s.releases, value.parent)
  if (
    prior.logical === value.logical &&
    s.receipts.some(
      (x) => x.release === prior.id && !x.ok && x.by !== prior.owner,
    )
  )
    must(
      normalize(prior.body) !== normalize(value.body),
      "Revise the failed procedure before resubmitting",
      422,
    )
}
export function submit(
  s: Space,
  a: Actor,
  q: z.infer<typeof knowledge.submit>,
  restoredFrom?: string,
) {
  human(s, a)
  const d = get(s.drafts, q.draft),
    p = q.scope
  must(
    privateRead(s, a, d) &&
      has(s, a, "candidate.submit", p.responsible) &&
      has(s, a, "candidate.submit", p.unit),
  )
  must(
    under(s, p.responsible, p.unit) &&
      (p.descendants || p.unit === p.responsible),
    "Audience must include the responsible unit",
    422,
  )
  must(
    d.owner !== q.reviewer &&
      has(s, { member: q.reviewer }, "review.decide", p.responsible),
    "Choose an independent verifier for this unit",
    422,
  )
  conflict(
    d.etag === q.etag &&
      !s.releases.some(
        (r) =>
          r.logical === d.logical && ["review", "verified"].includes(r.status),
      ),
  )
  safeBody(q.evidence)
  requireCorrection(s, d)
  if (d.learning) {
    // A revision must not shed its recorded dependency or evade the last
    // published checks by resubmitting the original private suggestion.
    const last = s.releases.findLast(
      (r) => r.logical === d.logical && r.published,
    )
    must(
      !last || d.parent === last.id,
      "Revise the latest published skill instead",
      422,
    )
    if (d.parent) {
      const prior = get(s.releases, d.parent)
      must(
        (prior.logical === d.logical || d.refs.includes(prior.id)) &&
          priorReadable(s, a, { ...d, restoredFrom }) &&
          priorReadable(s, { member: q.reviewer }, { ...d, restoredFrom }) &&
          coversRevision(s, prior.scope, p),
        "Keep the previous procedure accessible to the author, verifier and audience",
        422,
      )
    }
    must(
      (!d.learning.dependency || d.refs.includes(d.learning.dependency)) &&
        (!d.learning.forkOf || d.refs.includes(d.learning.forkOf)),
      "Keep the release used by the original procedure",
      422,
    )
  }
  if (d.origin?.startsWith("feedback/") && d.parent) {
    const previous = get(s.releases, d.parent)
    must(
      priorReadable(s, a, d) &&
        (d.learning || canRead(s, a, previous)) &&
        (previous.body !== d.body ||
          previous.title !== d.title ||
          digest(previous.refs) !== digest(d.refs)),
      "Revise the failed procedure before resubmitting",
      422,
    )
  }
  must(
    d.kind !== "script" || (d.body === recipe && d.project),
    "Only the bundled read recipe can be reviewed as a script",
    422,
  )
  const dependencies = d.refs.map((ref) => {
    const child = get(s.releases, ref)
    must(
      child.logical !== d.logical &&
        canRead(s, a, child) &&
        canRead(s, { member: q.reviewer }, child) &&
        covers(s, child.scope, p),
      "Required dependency would be hidden",
      422,
    )
    return child.digest
  })
  const { title, kind, body, refs, project, logical, owner, parent } = d
  const snapshot: Snapshot = {
    restoredFrom,
    learning: d.learning,
    id: id(),
    title,
    kind,
    body,
    refs,
    project,
    logical,
    owner,
    parent,
    scope: p,
    evidence: q.evidence,
    submitted: Date.now(),
    reviewer: q.reviewer,
    dependencies,
  }
  const r: Release = {
    ...snapshot,
    digest: fingerprint(snapshot),
    status: "review",
  }
  s.releases.push(r)
  audit(s, a, "candidate.submitted", r.id, p.responsible)
  if (d.learning?.sourceDigest)
    audit(s, a, "learning.submitted", d.learning.sourceDigest, p.responsible)
  return { id: r.id, digest: r.digest }
}
export function evaluate(
  s: Space,
  a: Actor,
  q: z.infer<typeof knowledge.evaluate>,
) {
  const r = get(s.releases, q.id)
  must(reviewable(s, a, r))
  conflict(r.digest === q.digest)
  must(!automatic(r), "Use Run checks for this revision", 422)
  safeBody(q.evidence)
  const passed =
    q.cases.every((c) => c.pass) &&
    new Set(q.cases.map((c) => c.name)).size === q.cases.length
  if (r.parent) {
    const prev = s.trials.findLast((t) => t.candidate === r.parent)
    if (prev)
      must(
        prev.cases.every((old) =>
          q.cases.some((c) => c.name === old.name && c.base === old.pass),
        ),
        "Include the previous regression suite",
        422,
      )
  }
  const t = {
    id: id(),
    candidate: r.id,
    digest: r.digest,
    by: a.member,
    at: Date.now(),
    cases: q.cases,
    evidence: q.evidence,
    passed,
  }
  s.trials.push(t)
  audit(
    s,
    a,
    passed ? "evaluation.passed" : "evaluation.failed",
    r.id,
    r.scope.responsible,
  )
  return t
}
function retire(
  s: Space,
  r: Release,
  status: "withdrawn" | "superseded",
  a: Actor,
) {
  r.status = status
  r.ended = Date.now()
  audit(s, a, "release." + status, r.id, r.scope.responsible)
  for (const dep of s.releases) {
    if (
      ["active", "review", "verified"].includes(dep.status) &&
      dep.refs.includes(r.id)
    )
      retire(s, dep, "withdrawn", a)
    else if (
      status === "withdrawn" &&
      dep.status === "verified" &&
      dep.learning &&
      dep.restoredFrom &&
      dep.parent === r.id
    ) {
      // Its baseline changed. Let the verifier edit requirements immediately.
      reopenReview(dep)
      audit(s, a, "restoration.reopened", dep.id, dep.scope.responsible)
    }
  }
}
function activate(s: Space, a: Actor, r: Release) {
  const author = { member: r.owner }
  must(
    r.verified &&
      r.decision &&
      reviewable(s, { member: r.reviewer }, { ...r, status: "review" }) &&
      has(s, author, "candidate.submit", r.scope.responsible, r.id) &&
      has(s, author, "candidate.submit", r.scope.unit, r.id) &&
      r.refs.every((ref) => canRead(s, author, get(s.releases, ref))),
  )
  const old = s.releases.find(
    (x) => x.logical === r.logical && x.status === "active",
  )
  if (old) {
    must(!r.refs.some((ref) => get(s.releases, ref).logical === old.logical))
    retire(s, old, "superseded", a)
    bump(s)
  }
  must(complete(s, r))
  if (automatic(r)) {
    const trial = s.trials.findLast((t) => t.candidate === r.id)
    must(trial?.automation?.checksum)
    r.publishedTrialChecksum = trial.automation.checksum
  }
  r.status = "active"
  r.published = Date.now()
  r.publisher = a.member
  audit(s, a, "release.published", r.id, r.scope.responsible)
  return { id: r.id, status: r.status }
}
function requireChecks(s: Space, r: Release, trialId?: string) {
  requireCorrection(s, r)
  if (automatic(r))
    conflict(s.trials.findLast((t) => t.candidate === r.id)?.id === trialId)
  must(
    !automatic(r) || checksCurrent(s, r),
    "Current passing automated checks are required",
    422,
  )
}
export function review(
  s: Space,
  a: Actor,
  q: z.infer<typeof knowledge.review>,
) {
  const r = get(s.releases, q.id)
  must(reviewable(s, a, r))
  conflict(q.digest === r.digest)
  const trial = s.trials.findLast((t) => t.candidate === r.id)
  if (q.approve) requireChecks(s, r, q.trialId)
  if (q.approve && (trial || r.parent || r.kind === "script"))
    must(
      trial?.passed && trial.digest === r.digest,
      "A passing independent evaluation is required",
      422,
    )
  safeBody(q.reason)
  const excluded = q.approve ? (trial?.automation?.excluded ?? []) : []
  must(
    digest(q.omissions?.map((o) => o.phrase) ?? []) === digest(excluded),
    "Explain each omitted phrase or add it back and rerun checks",
    422,
  )
  if (q.omissions) {
    for (const omission of q.omissions)
      safeBody(omissionReason.parse(omission.reason))
    r.omissions = q.omissions
    audit(
      s,
      a,
      "restoration.omissions." + digest([q.trialId, q.omissions]),
      r.id,
      r.scope.responsible,
    )
  }
  r.decision = q.reason
  r.decided = Date.now()
  r.status = q.approve ? "verified" : "rejected"
  audit(s, a, "candidate." + r.status, r.id, r.scope.responsible)
  if (q.approve) {
    r.verified = Date.now()
    if (!s.split) return activate(s, a, r)
  }
  return { id: r.id, status: r.status }
}
export function publish(
  s: Space,
  a: Actor,
  q: z.infer<typeof knowledge.publish>,
) {
  human(s, a)
  const r = get(s.releases, q.id)
  must(publishable(s, a, r))
  conflict(r.digest === q.digest)
  requireChecks(s, r, q.trialId)
  return activate(s, a, r)
}
export function withdraw(
  s: Space,
  a: Actor,
  q: z.infer<typeof knowledge.withdraw>,
) {
  human(s, a)
  const r = get(s.releases, q.id)
  must(
    ["active", "review", "verified"].includes(r.status) &&
      (r.owner === a.member ||
        has(s, a, "release.withdraw", r.scope.responsible)),
  )
  conflict(r.digest === q.digest)
  retire(s, r, "withdrawn", a)
  bump(s)
  audit(s, a, "reason." + digest(q.reason), r.id, r.scope.responsible)
  return { id: r.id }
}
export function rollback(
  s: Space,
  a: Actor,
  q: z.infer<typeof knowledge.rollback>,
) {
  human(s, a)
  const r = get(s.releases, q.id)
  must(
    r.owner === a.member &&
      r.status === "superseded" &&
      r.digest === q.digest &&
      complete(s, r),
  )
  const latest =
    s.releases.findLast((x) => x.logical === r.logical && x.published) ?? r
  const d = {
    id: id(),
    learning: r.learning,
    title: r.title,
    kind: r.kind,
    body: r.body,
    refs: r.refs,
    project: r.project,
    logical: r.logical,
    owner: r.owner,
    etag: digest(r),
    updated: Date.now(),
    // Preserve the latest audience and publication history. The checks use
    // the selected revision's own suite after withdrawal.
    parent: latest.id,
  }
  s.drafts.push(d)
  return submit(
    s,
    a,
    {
      draft: d.id,
      etag: d.etag,
      scope: r.learning ? latest.scope : r.scope,
      reviewer: q.reviewer,
      evidence: q.reason,
    },
    r.id,
  )
}
export function receipt(
  s: Space,
  a: Actor,
  ref: string,
  task: string,
  ok: boolean,
  basis: string,
  run?: string,
  beforeMinutes?: number,
  afterMinutes?: number,
) {
  const r = get(s.releases, ref)
  must(canRead(s, a, r))
  const t = get(s.tasks, task)
  must(
    t.owner === a.member &&
      t.release === ref &&
      t.state === "done" &&
      teammate(s, a, t.unit),
  )
  if (beforeMinutes !== undefined || afterMinutes !== undefined)
    must(
      ok &&
        r.kind === "skill" &&
        beforeMinutes !== undefined &&
        afterMinutes !== undefined &&
        [beforeMinutes, afterMinutes].every(
          (v) => Number.isInteger(v) && v > 0 && v <= 10080,
        ),
      "Record both measured durations for a successful skill reuse",
      422,
    )
  safeBody(basis)
  conflict(!s.receipts.some((x) => x.task === task && x.release === ref))
  if (ok && r.kind === "script") {
    const proof = s.runs.find(
      (x) =>
        x.actor.member === a.member &&
        x.revision === ref &&
        x.time >= t.created &&
        x.state === "completed" &&
        x.epoch === s.epoch &&
        !s.receipts.some((y) => y.run === x.id),
    )
    must(
      proof?.digest,
      "Run this reviewed recipe successfully after creating the task",
      422,
    )
    run = proof.id
  }
  const row = {
    beforeMinutes,
    afterMinutes,
    id: id(),
    by: a.member,
    when: Date.now(),
    release: ref,
    task,
    ok,
    basis,
    outcome: ok ? outcomes[r.kind] : "failed",
    unit: t.unit,
    run,
  }
  s.receipts.push(row)
  audit(
    s,
    a,
    ok ? "reuse.succeeded" : "reuse.failed",
    row.id,
    r.scope.responsible,
  )
  if (
    !ok &&
    a.member !== r.owner &&
    !s.drafts.some((d) => d.origin === "feedback/" + r.id)
  ) {
    // Only the approved bytes return to the author's private workspace. A failed
    // task's personal data and the consumer's free text stay out of the draft.
    const { title, body, kind, refs, project, owner, logical } = r
    const next = {
      learning: r.learning,
      title,
      body,
      kind,
      refs,
      project,
      owner,
      logical,
      parent: r.id,
      origin: "feedback/" + r.id,
      id: id(),
      etag: digest({ title, body, kind, refs, project }),
      updated: Date.now(),
    }
    s.drafts.push(next)
    audit(
      s,
      { member: r.owner },
      "learning.correction_requested",
      next.id,
      r.scope.responsible,
    )
  }
  return { id: row.id }
}
