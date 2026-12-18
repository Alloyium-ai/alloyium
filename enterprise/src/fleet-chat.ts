// The installed fleet is shared. Only a human administrator of the bound
// workspace can use its operator identity. No browser-supplied portal headers.
import { z } from "zod"
import { type Actor, type Space, Fault, must, safeBody } from "./model.ts"
import { canSeeProject, type Installation } from "./sdlc.ts"
import { ceiling, has, root } from "./policy.ts"

export function canChat(s: Space, a: Actor, cfg: Installation) {
  return (
    canSeeProject(s, a, cfg) &&
    has(s, a, "role_grant.manage", root(s)) &&
    ceiling(s, a, "fleet.chat", cfg.unit)
  )
}

const own = "a2a-portal"
const destination = z.string().regex(/^[@#][a-z0-9-]{1,64}$/)
const sendId = z.string().regex(/^portal-send-[a-f0-9-]{36}$/)
const snapshot = z.strictObject({
  op: z.literal("view"),
  target: destination.optional(),
  tracking: sendId.optional(),
})
const send = z.strictObject({
  op: z.literal("send"),
  target: destination,
  body: z.string().min(1).max(8192),
  type: z.enum(["msg", "request"]),
  send_mode: z.enum(["chat", "session", "job", "one-off"]),
  direct_encryption: z.enum(["off", "opportunistic", "required"]),
})
const command = z.discriminatedUnion("op", [snapshot, send])

type Entry = { target: string; online?: boolean }
const message = z.object({
  id: z.string().min(1).max(256),
  from: z.string().min(1).max(128),
  to: z.string().max(128),
  type: z.string().max(40),
  t: z.int().min(0).max(8640000000000000),
  body: z.string(),
  channel: z.string(),
  kind: z.enum(["topic", "dm"]),
})
function history(payload: unknown, target: string) {
  const { messages } = z
    .object({ messages: z.array(z.unknown()).max(100) })
    .parse(payload)
  return messages.flatMap((raw) => {
    const entry = message.safeParse(raw)
    if (!entry.success) return []
    const { id, from, to, t, type, body, channel, kind } = entry.data
    const name = target.slice(1)
    // The observer can see traffic between other peers on the same subject.
    // Only show a two-party conversation with the installed portal.
    if (target.startsWith("@")) {
      if (
        kind !== "dm" ||
        !((from === own && to === name) || (from === name && to === own))
      )
        return []
    } else if (kind !== "topic" || channel !== name) return []
    return [
      {
        id,
        from,
        type,
        t,
        body:
          body.length > 16000 ? body.slice(0, 16000) + "… [truncated]" : body,
      },
    ]
  })
}

export async function fleetChat(
  body: unknown,
  authorize: () => Promise<string>,
  request = fetch,
) {
  const input = command.parse(body)
  const actor = await authorize()
  if (input.op === "send") {
    must(input.body.trim(), "Enter a message.", 422)
    must(
      Buffer.byteLength(input.body, "utf8") <= 8192,
      "Shorten the message to 8,192 UTF-8 bytes or less.",
      422,
    )
    safeBody(input.body)
    must(
      input.target.startsWith("@") || input.direct_encryption === "off",
      "Direct encryption requires an agent.",
      422,
    )
  }
  // Fixed internal destinations only. Never relay cookies, workspace tokens,
  // arbitrary paths, raw upstream errors or any HTML rendered by the portal.
  async function call(path: string, payload?: object) {
    const response = await request("http://a2a-portal:8900/api/" + path, {
      redirect: "error",
      signal: AbortSignal.timeout(4000),
      ...(payload
        ? {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "X-Portal-Operator": actor,
            },
            body: JSON.stringify(payload),
          }
        : {}),
    })
    if (!response.ok) {
      if (payload && response.status === 413)
        throw new Fault(
          "Shorten the message to fit the portal's delivery size limit.",
          422,
        )
      if (payload && response.status >= 400 && response.status < 500)
        throw new Fault(
          "The portal refused this message. Check the recipient and delivery settings.",
          422,
        )
      throw new Error("Portal unavailable")
    }
    return response.json()
  }
  let sending = false
  try {
    const tracking = input.op === "view" ? input.tracking : undefined
    const [channels, peers, status] = await Promise.all([
      call("channels"),
      call("presence"),
      call("send-status" + (tracking ? "?send_id=" + tracking : "")),
    ])
    const entries = new Map<string, Entry>()
    for (const row of channels.channels) {
      if (typeof row?.name !== "string") continue
      const target =
        row.kind === "topic"
          ? "#" + row.name
          : row.kind === "dm" && row.name.startsWith("@")
            ? row.name
            : ""
      if (destination.safeParse(target).success && target !== "@" + own)
        entries.set(target, { target })
    }
    for (const p of peers.presence) {
      if (typeof p?.id !== "string" || p.id === own) continue
      const target = "@" + p.id
      if (!destination.safeParse(target).success) continue
      entries.set(target, { target, online: p.online === true })
    }
    const options = [...entries.values()]
    const target =
      input.target ?? (entries.has("#sdlc") ? "#sdlc" : options[0]?.target)
    const enabled =
      status.send?.agent_id === own &&
      status.send?.enabled === true &&
      status.send?.queue_enabled === true &&
      status.send?.outbox?.enabled === true
    if (input.op === "send") {
      must(enabled, "Sending is unavailable. Your draft is safe.", 503)
      must(entries.has(input.target), "Choose an available recipient.", 422)
      must((await authorize()) === actor, "Workspace access changed.", 403)
      const { target, op, ...settings } = input
      sending = true
      const out = await call("send", { to: target, ...settings })
      must(
        out.ok === true &&
          out.status === "queued" &&
          sendId.safeParse(out.send_id).success,
        "Delivery is unconfirmed. Check the conversation before sending again.",
        502,
      )
      return { status: "queued", id: out.send_id }
    }
    const available = target && entries.has(target)
    const messages = available
      ? history(
          await call(
            (target.startsWith("@") ? "dm/" : "channels/") +
              target.slice(1) +
              "?limit=80",
          ),
          target,
        )
      : []
    must((await authorize()) === actor, "Workspace access changed.", 403)
    const delivery = tracking
      ? z
          .enum(["queued", "publishing", "published", "failed", "unknown"])
          .catch("unknown")
          .parse(status.delivery)
      : undefined
    return {
      options,
      enabled,
      target: available ? target : null,
      messages,
      delivery,
    }
  } catch (e) {
    if (e instanceof Fault) throw e
    throw new Fault(
      sending
        ? "Delivery is unconfirmed. Check the conversation before sending again."
        : "Agent chat is offline. Try again shortly.",
      503,
    )
  }
}
