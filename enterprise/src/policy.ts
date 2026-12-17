import {
  capabilities,
  protectedRoles,
  must,
  digest,
  get,
  type Actor,
  type Release,
  type Space,
  type Scope,
  type Snapshot,
  type Draft,
} from "./model.ts"

export function under(s: Space, unit: string, root: string) {
  let n = s.units.find((u) => u.id === unit)
  for (let count = 0; n && count < s.units.length; count++) {
    if (n.id === root) return true
    const parent: string | null = n.parent
    n = s.units.find((u) => u.id === parent)
  }
  return false
}
export const person = (s: Space, a: Actor) =>
  s.members.find((m) => m.id === a.member && m.active && !m.disabled)
export function live(s: Space, a: Actor) {
  const d = a.delegation
  return (
    !s.unavailable &&
    (!s.directoryUntil || s.directoryUntil > Date.now()) &&
    !!person(s, a) &&
    (!d ||
      (d.owner === a.member &&
        d.recipient === a.member &&
        d.epoch === s.epoch &&
        d.until > Date.now() &&
        !!s.delegations.find((v) => v.id === d.id && digest(d) === digest(v)) &&
        s.agents.some(
          (w) => w.id === d.agent && w.owner === a.member && w.enabled,
        ) &&
        s.tasks.some(
          (t) =>
            t.id === d.task &&
            t.agent === d.agent &&
            t.owner === a.member &&
            ["open", "running"].includes(t.state),
        )))
  )
}
export function ceiling(
  s: Space,
  a: Actor,
  action: string,
  unit: string,
  ref?: string,
) {
  const d = a.delegation
  return (
    live(s, a) &&
    !person(s, a)!.denies.some(
      (x) => x === "*" || x === action || x === ref || under(s, unit, x),
    ) &&
    (!d ||
      (d.actions.includes(action) &&
        d.units.some((u) => under(s, unit, u)) &&
        (!ref || d.resources.includes(ref))))
  )
}
export function has(
  s: Space,
  a: Actor,
  action: string,
  unit: string,
  ref?: string,
) {
  if (!ceiling(s, a, action, unit, ref)) return false
  return granted(s, a, action, unit)
}
function granted(s: Space, a: Actor, action: string, unit: string) {
  return s.grants.some(
    (g) =>
      g.member === a.member &&
      g.expires > Date.now() &&
      g.approved &&
      (!protectedRoles.includes(g.role) ||
        new Set([g.by, g.approved, g.member]).size === 3) &&
      capabilities[g.role]?.includes(action) &&
      (g.exact ? unit === g.unit : under(s, unit, g.unit)),
  )
}
export function ordinary(s: Space, a: Actor, p: Scope) {
  return !!person(s, a)?.seats.some(
    (seat) =>
      (p.descendants ? under(s, seat.unit, p.unit) : seat.unit === p.unit) &&
      (!p.groups.length || seat.groups.some((x) => p.groups.includes(x))) &&
      (!p.jobs.length || seat.jobs.some((x) => p.jobs.includes(x))),
  )
}
export function covers(s: Space, child: Scope, parent: Scope) {
  const wider = (c: string[], p: string[]) =>
    !c.length || (p.length > 0 && p.every((x) => c.includes(x)))
  return (
    (child.descendants
      ? under(s, parent.unit, child.unit)
      : child.unit === parent.unit && !parent.descendants) &&
    wider(child.groups, parent.groups) &&
    wider(child.jobs, parent.jobs) &&
    (parent.visibility === "restricted" ||
      (child.visibility === "department_shared" &&
        under(s, child.responsible, parent.responsible)))
  )
}
export function fingerprint(r: Snapshot) {
  const {
    id,
    logical,
    owner,
    kind,
    title,
    body,
    refs,
    scope,
    reviewer,
    evidence,
    submitted,
    parent,
    dependencies,
    project,
  } = r
  return digest({
    learning: r.learning,
    restoredFrom: r.restoredFrom,
    id,
    logical,
    owner,
    kind,
    title,
    body,
    refs,
    scope,
    reviewer,
    evidence,
    submitted,
    parent,
    dependencies,
    project,
  })
}
export function complete(
  s: Space,
  r: Release,
  seen = new Set<string>(),
): boolean {
  if (
    seen.has(r.id) ||
    !r.scope ||
    !r.evidence ||
    r.digest !== fingerprint(r) ||
    r.refs.length !== r.dependencies.length
  )
    return false
  const stack = new Set(seen).add(r.id)
  return r.refs.every((ref, i) => {
    const child = s.releases.find((x) => x.id === ref)
    return (
      !!child &&
      child.status === "active" &&
      child.digest === r.dependencies[i] &&
      covers(s, child.scope, r.scope) &&
      complete(s, child, stack)
    )
  })
}
export function canRead(
  s: Space,
  a: Actor,
  r: Release,
  action = "knowledge.read",
  seen = new Set<string>(),
): boolean {
  if (
    !["knowledge.read", "knowledge.discover", "knowledge.cite"].includes(
      action,
    ) ||
    !r ||
    r.status !== "active" ||
    !r.verified ||
    !r.published ||
    !r.decision ||
    r.owner === r.reviewer ||
    !complete(s, r) ||
    seen.has(r.id)
  )
    return false
  const p = r.scope
  if (!ceiling(s, a, action, p.responsible, r.id)) return false
  if (
    !ordinary(s, a, p) &&
    !(
      p.visibility === "department_shared" &&
      granted(s, a, "knowledge.portfolio_read", p.responsible) &&
      (!a.delegation ||
        a.delegation.units.every((u) =>
          granted(s, a, "knowledge.portfolio_read", u),
        ))
    )
  )
    return false
  return r.refs.every((ref) =>
    canRead(s, a, get(s.releases, ref), action, new Set(seen).add(r.id)),
  )
}
// Check historical evidence only within the review flow. Never put a retired
// release back in the library or bypass a deny on it or its dependencies.
function historicalAccess(s: Space, a: Actor, prior: Release) {
  if (a.delegation || !prior.published) return false
  const lineage = new Set([prior.id])
  let source = prior.learning?.forkOf
  while (source) {
    const old = s.releases.find((r) => r.id === source)
    if (!old?.published || lineage.has(source)) return false
    if (old.status === "active") break
    lineage.add(source)
    source = old.learning?.forkOf
  }
  // In this local policy view only the pinned source chain can be retired.
  // All other dependencies must still be active, intact and readable.
  const view: Space = {
    ...s,
    releases: s.releases.map((r) =>
      lineage.has(r.id) ? { ...r, status: "active" } : r,
    ),
  }
  return canRead(view, a, get(view.releases, prior.id))
}
export function sourceUpdate(s: Space, a: Actor, r: Release) {
  if (
    r.status !== "withdrawn" ||
    !r.learning?.forkOf ||
    s.releases.findLast((x) => x.logical === r.logical && x.published)?.id !==
      r.id
  )
    return
  const source = get(s.releases, r.learning.forkOf)
  const next = s.releases.find(
    (x) => x.logical === source.logical && x.status === "active",
  )
  if (
    next?.learning &&
    next.id !== source.id &&
    next.owner === source.owner &&
    next.learning.dependency === source.learning?.dependency &&
    digest(next.learning.checkpoints) ===
      digest(source.learning?.checkpoints) &&
    canRead(s, a, next) &&
    historicalAccess(s, a, r)
  )
    return next.id
}
// A withdrawn revision may have required the very instruction that made it
// unsafe. Keep it as the access boundary, but take the test suite from the
// last publication before it that was not withdrawn.
export function restorationBaseline(
  s: Space,
  r: Pick<Snapshot, "logical" | "learning" | "parent" | "restoredFrom">,
) {
  if (!r.learning || !r.restoredFrom || !r.parent) return
  const index = s.releases.findIndex((x) => x.id === r.parent)
  if (s.releases[index]?.status !== "withdrawn") return
  return s.releases
    .slice(0, index)
    .findLast(
      (x) =>
        x.logical === r.logical && x.published && x.status === "superseded",
    )
}
export function priorReadable(
  s: Space,
  a: Actor,
  r: Pick<
    Snapshot,
    "owner" | "logical" | "learning" | "parent" | "restoredFrom"
  >,
) {
  if (!r.learning || !r.parent) return true
  const prior = get(s.releases, r.parent)
  if (r.restoredFrom) {
    const restored = get(s.releases, r.restoredFrom)
    const baseline = restorationBaseline(s, r)
    if (
      (prior.status === "withdrawn" &&
        (!baseline ||
          (baseline.id !== restored.id &&
            !historicalAccess(s, a, baseline)))) ||
      restored.logical !== r.logical ||
      restored.owner !== r.owner ||
      restored.status !== "superseded" ||
      !covers(s, restored.scope, prior.scope) ||
      !historicalAccess(s, a, restored)
    )
      return false
  }
  if (canRead(s, a, prior)) return true
  if (
    prior.status !== "withdrawn" ||
    prior.logical !== r.logical ||
    prior.owner !== r.owner
  )
    return false
  if (r.restoredFrom) return historicalAccess(s, a, prior)
  return !!r.learning.forkOf && sourceUpdate(s, a, prior) === r.learning.forkOf
}
export function privateRead(s: Space, a: Actor, r: Draft) {
  const m = person(s, a)
  return (
    m?.id === r.owner &&
    m.seats.some((seat) => ceiling(s, a, "private.manage_own", seat.unit, r.id))
  )
}
export function reviewable(s: Space, a: Actor, r: Release) {
  return (
    !a.delegation &&
    a.member !== r.owner &&
    r.reviewer === a.member &&
    r.status === "review" &&
    complete(s, r) &&
    has(s, a, "review.decide", r.scope.responsible, r.id) &&
    priorReadable(s, a, r) &&
    priorReadable(s, { member: r.owner }, r) &&
    r.refs.every((ref) => canRead(s, a, get(s.releases, ref)))
  )
}
export function publishable(s: Space, a: Actor, r: Release) {
  return (
    !a.delegation &&
    r.status === "verified" &&
    ![r.owner, r.reviewer].includes(a.member) &&
    has(s, a, "release.activate", r.scope.responsible, r.id) &&
    priorReadable(s, a, r) &&
    r.refs.every((ref) => canRead(s, a, get(s.releases, ref)))
  )
}
export function executable(s: Space, a: Actor, r: Release) {
  return (
    r.kind === "script" &&
    canRead(s, a, r) &&
    has(s, a, "script.run", r.scope.responsible, r.id) &&
    has(s, a, "compute.read", r.scope.responsible, r.id)
  )
}
export function teammate(s: Space, a: Actor, unit: string) {
  return (
    !a.delegation &&
    ceiling(s, a, "knowledge.read", unit) &&
    person(s, a)!.seats.some((x) => under(s, x.unit, unit))
  )
}
export function human(s: Space, a: Actor) {
  must(!a.delegation && live(s, a))
  return person(s, a)!
}
export function root(s: Space) {
  return s.units.find((u) => u.parent === null)!.id
}
