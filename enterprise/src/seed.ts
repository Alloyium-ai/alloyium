import { blank, id, hash, digest, type Space } from "./model.ts"
import { recipe } from "./knowledge.ts"
import organization from "../config/organization.json" with { type: "json" }

export const identity = (issuer: string, sub: string) =>
  hash(JSON.stringify([issuer, sub]))
export function example(
  issuer: string,
  users: { id: string; username: string }[],
  large = false,
  engineeringId?: string,
) {
  const map = new Map(organization.map((u) => [u.id, id()]))
  if (engineeringId) map.set("engineering", engineeringId)
  const units = organization
    .filter(
      (u) =>
        large ||
        [
          "root",
          "engineering",
          "finance",
          "people",
          "operations",
          "customer",
        ].includes(u.id),
    )
    .map((u) => ({
      ...u,
      id: map.get(u.id)!,
      parent: u.parent ? map.get(u.parent)! : null,
    }))
  const s: Space = blank(large ? "Northstar" : "Example workspace", units)
  if (!large) {
    units[0].name = "Example"
    units.push({
      id: id(),
      kind: "branch",
      name: "Platform",
      parent: map.get("engineering")!,
    })
  }
  const engineering = map.get("engineering")!
  for (const user of users) {
    const name = user.username,
      member = id(),
      unit = map.get(
        name === "finance"
          ? "finance"
          : name === "steward"
            ? "operations"
            : "engineering",
      )!
    s.members.push({
      id: member,
      name,
      identity: identity(issuer, user.id),
      active: true,
      seats: [{ unit, groups: ["oncall"], jobs: ["responder"] }],
      denies: [],
    })
    const grant = (role: string, anchor: string) =>
      s.grants.push({
        id: id(),
        member,
        unit: map.get(anchor)!,
        role,
        by: "installation",
        approved: "bootstrap",
        expires: Date.now() + 365 * 86400000,
        source: "bootstrap",
      })
    if (name === "alex" || name === "steward") {
      for (const role of [
        "access_admin",
        "org_admin",
        "auditor",
        "insights_viewer",
        "reuse_viewer",
      ])
        grant(role, "root")
    }
    if (name === "alex" || name === "finance")
      grant("contributor", name === "finance" ? "finance" : "engineering")
    if (name === "reviewer")
      for (const role of [
        "verifier",
        "publisher",
        "compute_reader",
        "script_runner",
      ])
        grant(role, "root")
    if (name === "alex") {
      for (const role of ["compute_reader", "script_runner", "publisher"])
        grant(role, "engineering")
      for (const c of [
        {
          title: "Diagnose delayed work",
          kind: "skill" as const,
          body: "Check the task status, inspect open dependencies, then contact the owner of the first unfinished prerequisite.",
        },
        {
          title: "Why dependency direction matters",
          kind: "concept" as const,
          body: "An incoming link identifies another task waiting on this one. Only unfinished outbound prerequisites block the current task.",
        },
        {
          title: "Find open blockers",
          kind: "script" as const,
          body: recipe,
          project: 1,
        },
      ])
        s.drafts.push({
          ...c,
          id: id(),
          refs: [],
          owner: member,
          logical: id(),
          etag: digest({ ...c, refs: [] }),
          updated: Date.now(),
        })
    }
  }
  s.boards.push({
    project: 1,
    unit: engineering,
    epic: 1,
    tasks: [
      { id: 1, status: "Backlog", blockedBy: [2, 3] },
      { id: 2, status: "Backlog", blockedBy: [] },
      { id: 3, status: "Done", blockedBy: [] },
    ],
  })
  return s
}
