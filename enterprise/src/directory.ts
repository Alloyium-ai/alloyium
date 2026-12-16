import { verify } from "node:crypto"
import { z } from "zod"
import { identity } from "./seed.ts"
import {
  audit,
  bump,
  conflict,
  get,
  id,
  key,
  keys,
  label,
  must,
  type Space,
} from "./model.ts"
import { root } from "./policy.ts"
const feed = z.strictObject({
  tenant: z.uuid(),
  issuer: z.url(),
  revision: z.int().positive(),
  validUntil: z.int(),
  entries: z
    .array(
      z.strictObject({
        subject: z.string().min(1).max(512),
        name: label,
        enabled: z.boolean(),
        groups: keys,
      }),
    )
    .max(25000),
})
export interface DirectoryPolicy {
  issuer: string
  publicKey: string
  mapping: Record<string, { unit: string; groups: string[]; jobs: string[] }>
}
// Verify the exact signed input before looking up users. Only local mapping rules
// supply job filters. Protected role assignments use the separate dual-control API.
export function synchronize(
  s: Space,
  policy: DirectoryPolicy,
  bytes: Buffer,
  signature: Buffer,
) {
  must(
    verify(null, bytes, policy.publicKey, signature),
    "Directory signature invalid",
    422,
  )
  const data = feed.parse(JSON.parse(bytes.toString("utf8")))
  must(
    data.issuer === policy.issuer &&
      s.id === data.tenant &&
      data.validUntil > Date.now() &&
      data.validUntil <= Date.now() + 3600000,
  )
  conflict(data.revision > (s.directoryRevision ?? 0))
  const seen = new Set<string>()
  for (const u of data.entries) {
    const account = identity(policy.issuer, u.subject)
    must(!seen.has(account))
    seen.add(account)
    const seats = u.groups
      .filter((g) => Object.hasOwn(policy.mapping, g))
      .map((g) => {
        const rule = policy.mapping[g]
        get(s.units, rule.unit)
        return {
          unit: rule.unit,
          groups: keys.parse(rule.groups),
          jobs: keys.parse(rule.jobs),
          source: g,
        }
      })
    let m = s.members.find((m) => m.identity === account)
    if (!m && seats.length && u.enabled) {
      m = {
        id: id(),
        identity: account,
        name: u.name,
        active: true,
        seats: [],
        denies: [],
        managed: true,
      }
      s.members.push(m)
    }
    if (m) {
      m.name = u.name
      m.seats = [...m.seats.filter((x) => !x.source), ...seats]
      m.disabled = !u.enabled || (!!m.managed && !seats.length)
    }
  }
  for (const m of s.members)
    if (!seen.has(m.identity)) {
      m.seats = m.seats.filter((x) => !x.source)
      if (m.managed) m.disabled = true
    }
  s.directoryRevision = data.revision
  s.directoryUntil = data.validUntil
  bump(s)
  audit(
    s,
    { member: "directory" },
    "directory.refreshed",
    String(data.revision),
    root(s),
  )
  return { revision: data.revision, members: s.members.length }
}
