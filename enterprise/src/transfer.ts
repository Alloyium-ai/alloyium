import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto"
import type { Pool } from "pg"
import { access } from "./store.ts"
import { bump, digest, must, type Space } from "./model.ts"
import { fingerprint } from "./policy.ts"

const label = Buffer.from("alloyium-workspace-1")
export async function backup(db: Pool, tenant: string, key: Buffer) {
  must(key.length === 32)
  const data = await access(db, tenant, (s) => JSON.stringify(s), false)
  const iv = randomBytes(12)
  const cipher = createCipheriv("aes-256-gcm", key, iv)
  cipher.setAAD(label)
  const bytes = Buffer.concat([cipher.update(data, "utf8"), cipher.final()])
  return Buffer.concat([label, iv, cipher.getAuthTag(), bytes])
}
export function restore(file: Buffer, key: Buffer) {
  const n = label.length
  must(file.subarray(0, n).equals(label) && key.length === 32)
  const decipher = createDecipheriv(
    "aes-256-gcm",
    key,
    file.subarray(n, n + 12),
  )
  decipher.setAAD(label)
  decipher.setAuthTag(file.subarray(n + 12, n + 28))
  const s: Space = JSON.parse(
    Buffer.concat([
      decipher.update(file.subarray(n + 28)),
      decipher.final(),
    ]).toString("utf8"),
  )
  let prev = "genesis"
  for (const { hash, ...event } of s.events) {
    must(event.prev === prev && hash === digest(event))
    prev = hash
  }
  for (const r of s.releases) must(r.digest === fingerprint(r))
  bump(s)
  s.delegations = []
  for (const g of s.agents) g.enabled = false
  for (const v of s.schedules) v.enabled = false
  return s
}
