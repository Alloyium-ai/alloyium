import { generateKeyPairSync, sign, verify } from "node:crypto"
import { readFileSync } from "node:fs"
import { connect } from "@nats-io/transport-node"
import { createClient } from "redis"
import { token, digest, must } from "./model.ts"

export function credentials() {
  const pair = () =>
    generateKeyPairSync("ed25519", {
      publicKeyEncoding: { type: "spki", format: "pem" },
      privateKeyEncoding: { type: "pkcs8", format: "pem" },
    })
  const agent = pair(),
    probe = pair(),
    installation = token(),
    secret = token(),
    user = token(),
    password = token()
  return {
    peer: {
      installation,
      privateKey: agent.privateKey,
      verifyKey: probe.publicKey,
      password,
      user,
      secret,
    },
    probe: {
      installation,
      privateKey: probe.privateKey,
      verifyKey: agent.publicKey,
      password,
      user,
    },
    nats:
      "port: 4222\nhttp: 8222\nauthorization { user: " +
      JSON.stringify(user) +
      ", password: " +
      JSON.stringify(password) +
      " }\n",
    redis: 'bind 0.0.0.0\nsave ""\nappendonly no\nrequirepass ' + secret + "\n",
  }
}
interface Credential {
  installation: string
  privateKey: string
  verifyKey: string
  user: string
  password: string
  secret?: string
}
export function load(role: string): Credential {
  return JSON.parse(
    readFileSync(
      (process.env.STATE ?? "/state") + "/" + role + "/config.json",
      "utf8",
    ),
  )
}
function packet(c: Credential, challenge: string, nonce: string) {
  const data = {
    installation: c.installation,
    challenge,
    nonce,
    at: Date.now(),
  }
  return JSON.stringify({
    ...data,
    sig: sign(null, Buffer.from(digest(data)), c.privateKey).toString(
      "base64url",
    ),
  })
}
function valid(c: Credential, raw: string) {
  const { sig, ...data } = JSON.parse(raw)
  must(
    data.installation === c.installation &&
      typeof data.nonce === "string" &&
      data.nonce.length === 43 &&
      Math.abs(data.at - Date.now()) <= 15000 &&
      verify(
        null,
        Buffer.from(digest(data)),
        c.verifyKey,
        Buffer.from(sig, "base64url"),
      ),
  )
  return data
}
export async function bus(c: Credential) {
  return connect({
    servers: process.env.NATS_URL ?? "nats://nats:4222",
    user: c.user,
    pass: c.password,
    timeout: 4000,
    maxReconnectAttempts: 8,
  })
}
export async function respond() {
  const c = load("peer")
  const cache = createClient({
    url: process.env.REDIS_URL ?? "redis://redis:6379",
    password: c.secret,
  })
  cache.on("error", () => console.error("Replay cache disconnected"))
  await cache.connect()
  const nc = await bus(c)
  const sub = nc.subscribe("alloyium." + c.installation + ".verify")
  for await (const msg of sub) {
    try {
      const { challenge, nonce } = valid(c, msg.string())
      must(challenge === "workspace.check")
      must(
        await cache.set(c.installation + ":" + nonce, "1", {
          expiration: { type: "EX", value: 60 },
          condition: "NX",
        }),
      )
      msg.respond(packet(c, nonce, token()))
    } catch {
      continue
    }
  }
  await cache.destroy()
}
export async function roundTrip() {
  const c = load("probe"),
    nc = await bus(c)
  try {
    const nonce = token()
    const reply = await nc.request(
      "alloyium." + c.installation + ".verify",
      packet(c, "workspace.check", nonce),
      { timeout: 3000 },
    )
    must(valid(c, reply.string()).challenge === nonce)
  } finally {
    await nc.close()
  }
}
