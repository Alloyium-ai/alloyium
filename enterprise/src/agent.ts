import { verify, sign } from "node:crypto"
import { z } from "zod"
import { digest, key, must, token, get, type Space } from "./model.ts"
import { live } from "./policy.ts"
const schema = z.strictObject({
  tenant: z.uuid(),
  delegation: key,
  nonce: key.min(20),
  time: z.int(),
  op: key,
  body: z.unknown(),
  signature: z.string().max(160),
})
export function envelope(
  tenant: string,
  delegation: string,
  op: string,
  body: unknown,
  privateKey: string,
) {
  const data = {
    tenant,
    delegation,
    nonce: token(),
    time: Date.now(),
    op,
    body,
  }
  return {
    ...data,
    signature: sign(null, Buffer.from(digest(data)), privateKey).toString(
      "base64url",
    ),
  }
}
export function authenticate(s: Space, input: unknown) {
  const { signature, ...data } = schema.parse(input)
  must(data.tenant === s.id && Math.abs(data.time - Date.now()) < 30000)
  const d = get(s.delegations, data.delegation),
    g = get(s.agents, d.agent)
  const actor = { member: d.owner, delegation: d }
  must(
    live(s, actor) &&
      verify(
        null,
        Buffer.from(digest(data)),
        g.publicKey,
        Buffer.from(signature, "base64url"),
      ),
  )
  return { data, actor }
}
