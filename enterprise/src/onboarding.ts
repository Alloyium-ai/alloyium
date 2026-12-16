import { z } from "zod"
import { verify } from "node:crypto"
import {
  id,
  blank,
  get,
  must,
  digest,
  audit,
  conflict,
  key,
  label,
  kinds,
  safeBody,
  type Space,
} from "./model.ts"
import { root } from "./policy.ts"
import { identity } from "./seed.ts"
import tree from "../config/organization.json" with { type: "json" }

const plan = z.strictObject({
  tenant: z.uuid(),
  issuer: z.url(),
  name: label,
  directory: z.enum(["empty", "enterprise"]),
  separatePublisher: z.boolean(),
  stewards: z
    .array(z.strictObject({ subject: z.string().min(1).max(512), name: label }))
    .length(2),
})
export function provision(issuer: string, raw: unknown) {
  const cfg = plan.parse(raw)
  must(
    issuer === cfg.issuer &&
      cfg.stewards[0].subject !== cfg.stewards[1].subject,
  )
  const unitMap = new Map(tree.map((u) => [u.id, id()]))
  const units = tree
    .filter((u) => !u.parent || cfg.directory === "enterprise")
    .map((u) => ({
      id: unitMap.get(u.id)!,
      parent: u.parent ? unitMap.get(u.parent)! : null,
      name: u.parent ? u.name : cfg.name,
      kind: u.kind,
    }))
  const s = blank(cfg.name, units)
  s.id = cfg.tenant
  s.split = cfg.separatePublisher
  for (const user of cfg.stewards) {
    const member = id()
    s.members.push({
      id: member,
      identity: identity(issuer, user.subject),
      name: user.name,
      active: true,
      seats: [{ unit: root(s), jobs: [], groups: [] }],
      denies: [],
    })
    for (const role of ["org_admin", "access_admin"])
      s.grants.push({
        id: id(),
        member,
        unit: root(s),
        role,
        source: "installation",
        by: "deployment",
        approved: "enrollment",
        expires: Date.now() + 365 * 86400000,
      })
  }
  audit(s, { member: "deployment" }, "organization.provisioned", s.id, root(s))
  return s
}
const archive = z.strictObject({
  issuer: z.url(),
  tenant: z.uuid(),
  source: key,
  items: z
    .array(
      z.strictObject({
        ref: z.string().min(1).max(512),
        ownerSubject: z.string().min(1).max(512),
        kind: z.enum(kinds),
        version: key,
        title: label,
        body: z.string().min(1).max(64000),
        bodyDigest: z.string().regex(/^[a-f0-9]{64}$/),
      }),
    )
    .max(5000),
})
// The same signed export can be resumed after an interruption. Only the exact
// source, version, owner and bytes can match a checkpoint. No share claims travel.
export function ingest(
  s: Space,
  issuer: string,
  publicKey: string,
  bytes: Buffer,
  signature: Buffer,
  apply = false,
) {
  must(verify(null, bytes, publicKey, signature))
  const input = archive.parse(JSON.parse(bytes.toString("utf8")))
  must(s.id === input.tenant && issuer === input.issuer)
  const inserts: Space["drafts"] = [],
    seen = new Set<string>()
  let skipped = 0,
    unmapped = 0
  for (const item of input.items) {
    const { title, body, kind } = item
    const ref = digest([input.source, item.ref, item.version])
    must(!seen.has(ref))
    seen.add(ref)
    safeBody(title + "\n" + body)
    must(
      item.bodyDigest === digest({ title, body, kind }),
      "Source digest mismatch",
      422,
    )
    const owner = s.members.find(
      (m) =>
        m.identity === identity(issuer, item.ownerSubject) &&
        m.active &&
        !m.disabled,
    )
    if (!owner) {
      unmapped++
      continue
    }
    const origin = "archive/" + ref + "/" + digest([owner.id, item.bodyDigest])
    const prior = s.drafts.find((d) =>
      d.origin?.startsWith("archive/" + ref + "/"),
    )
    if (prior) {
      conflict(prior.origin === origin)
      skipped++
      continue
    }
    inserts.push({
      owner: owner.id,
      id: id(),
      kind,
      body,
      title,
      refs: [],
      logical: id(),
      etag: digest({ title, body, kind, refs: [] }),
      origin,
      updated: Date.now(),
    })
  }
  if (apply && inserts.length) {
    s.drafts.push(...inserts)
    audit(
      s,
      { member: "migration" },
      "archive.imported",
      digest(inserts.map((d) => d.origin)),
      root(s),
    )
  }
  return {
    eligible: inserts.length,
    skipped,
    unmapped,
    applied: apply ? inserts.length : 0,
  }
}
