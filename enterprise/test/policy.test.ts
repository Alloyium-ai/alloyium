import test from "node:test"
import assert from "node:assert/strict"
import ordinary from "./policy-vectors.json" with { type: "json" }
import portfolio from "./portfolio-vectors.json" with { type: "json" }
import tree from "../config/organization.json" with { type: "json" }
import profiles from "./profiles.json" with { type: "json" }
import {
  blank,
  id,
  type Space,
  type Release,
  type Actor,
  type Scope,
} from "../src/model.ts"
import {
  canRead,
  fingerprint,
  privateRead,
  reviewable,
  has,
  under,
} from "../src/policy.ts"
type Flags = Record<string, unknown>
function active(scope: Scope): Release {
  const r: Release = {
    id: "release",
    owner: "alex",
    reviewer: "lee",
    logical: "item",
    kind: "skill",
    title: "Reviewed",
    body: "Example",
    refs: [],
    scope,
    evidence: "reviewed",
    submitted: 10,
    verified: 11,
    published: 12,
    decision: "approved",
    status: "active",
    dependencies: [],
    digest: "",
  }
  r.digest = fingerprint(r)
  return r
}
function grant(
  s: Space,
  member: string,
  unit: string,
  role: string,
  exact = false,
) {
  s.grants.push({
    id: id(),
    member,
    unit,
    role,
    by: "admin1",
    approved: "admin2",
    source: "test",
    expires: Date.now() + 100000,
    exact,
  })
}
function delegate(s: Space, member: string, action: string, c: Flags): Actor {
  if (!c.agent && !c.agent_scope_excludes_item) return { member }
  const agent = id(),
    task = id()
  const owner = c.owner_matches === false ? "other" : member
  s.agents.push({
    id: agent,
    owner,
    name: "agent",
    enabled: true,
    publicKey: "test",
  })
  if (c.task_present !== false)
    s.tasks.push({
      id: task,
      title: "brief",
      unit: "root",
      owner,
      agent,
      state: "running",
      created: Date.now(),
    })
  const d = {
    id: id(),
    task,
    agent,
    owner,
    units: [
      String(
        c.task_anchor ??
          s.grants.find((g) => g.member === member)?.unit ??
          "root",
      ),
    ],
    resources: c.agent_scope_excludes_item ? [] : ["release"],
    actions: c.tool_permitted === false ? [] : [action],
    recipient: c.recipient_permitted === false ? "other" : member,
    until: Date.now() + (c.task_current === false ? -1 : 60000),
    epoch: s.epoch,
    purpose: "brief",
  }
  if (!c.subdelegate) s.delegations.push(d)
  return { member, delegation: d }
}
for (const v of ordinary.cases)
  test(v.id + " " + v.rationale, () => {
    const s = blank(
      "alpha",
      Object.entries(ordinary.unit_parents).map(([id, parent]) => ({
        id,
        name: id,
        parent,
        kind: "unit",
      })),
    )
    const c: Flags = v.conditions,
      member = v.subject
    for (const [name, p] of Object.entries(ordinary.principals)) {
      if (p.org !== "alpha") continue
      s.members.push({
        id: name,
        name,
        identity: name,
        active: !c.suspended,
        denies: c.explicit_deny ? ["*"] : [],
        seats: p.units.map((unit) => ({
          unit,
          groups: p.groups,
          jobs: Object.entries(p.jobs).flatMap(([anchor, j]) =>
            under(s, unit, anchor) ? j : [],
          ),
        })),
      })
      for (const [unit, roles] of Object.entries(p.grants))
        for (const role of roles) grant(s, name, unit, role)
    }
    if (c.extra_verifier_grant) grant(s, member, "engineering", "verifier")
    const audience =
      ordinary.audiences[v.target as keyof typeof ordinary.audiences] ??
      ordinary.audiences.engineering
    const r = active({
      unit: audience.anchor_unit_id,
      responsible: audience.anchor_unit_id,
      visibility: "restricted",
      groups: audience.group_ids,
      jobs: audience.job_role_ids,
      descendants: audience.include_descendants,
    })
    s.releases.push(r)
    if (c.withdrawn) r.status = "withdrawn"
    if (c.stale_epoch) s.unavailable = true
    if (c.missing_dependency) {
      r.refs = ["lost"]
      r.dependencies = ["x"]
      r.digest = fingerprint(r)
    }
    if (c.digest_changed) r.body = "changed"
    if (v.target === "alex_review") {
      r.status = "review"
      r.reviewer = c.assigned ? member : "other"
      r.digest = fingerprint(r)
    }
    const a = delegate(
      s,
      member,
      v.target === "alex_private" ? "private.manage_own" : v.action,
      c,
    )
    const ok =
      v.target === "alex_private"
        ? privateRead(s, a, {
            id: "release",
            owner: "alex",
            kind: "skill",
            body: "private",
            title: "title",
            refs: [],
            etag: "test",
            updated: 0,
            logical: "l",
          })
        : v.action === "review.decide"
          ? reviewable(s, a, r)
          : v.action === "analytics.growth"
            ? has(s, a, v.action, v.target)
            : v.action === "script.run"
              ? canRead(s, a, r) && has(s, a, "script.run", r.scope.responsible)
              : canRead(s, a, r)
    assert.equal(!!ok, v.expected === "allow")
  })
for (const v of portfolio.cases)
  test(v.id + " " + v.description, () => {
    const s = blank("Northstar", tree),
      member = v.actor,
      c: Flags = v
    if (!c.foreign_tenant)
      s.members.push({
        id: member,
        name: member,
        identity: member,
        active: true,
        seats: [],
        denies: c.explicit_deny ? ["release"] : [],
      })
    const profile = profiles.find((x) => x.subject === member)
    if (profile && (profile.state === "approved_demo" || c.activate_proposed))
      for (const unit of profile.anchors)
        grant(s, member, unit, "portfolio_reader", !!c.exact_only)
    const r = active({
      unit: v.unit,
      responsible: v.unit,
      visibility:
        c.protected_release || c.legacy ? "restricted" : "department_shared",
      groups: c.group_limited ? ["oncall"] : [],
      jobs: [],
      descendants: false,
    })
    s.releases.push(r)
    if (c.pending || c.private) r.status = "review"
    if (c.withdrawn) r.status = "withdrawn"
    if (c.revoked) s.grants = []
    if (c.expired) for (const g of s.grants) g.expires = 0
    if (c.incomplete_evidence) r.evidence = ""
    if (c.dependency_blocked) {
      r.refs = ["missing"]
      r.dependencies = ["x"]
      r.digest = fingerprint(r)
    }
    if (c.unapproved_move) r.scope.responsible = "finance"
    if (c.policy_unavailable) s.unavailable = true
    if (c.directory_stale) s.directoryUntil = 1
    const action = String(c.action ?? "knowledge.read"),
      a = delegate(s, member, action, c)
    if (c.stale_epoch) s.epoch++
    assert.equal(canRead(s, a, r, action), v.expected)
  })
