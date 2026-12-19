// Two purpose-limited test peers. A live request requires both a local operator
// action on the receiving peer and an encrypted, signed request from its partner.
import { randomBytes } from 'node:crypto'
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { RedisClient } from 'bun'
import { onboard } from '../../onboard.ts'
import { A2AChannel } from '../transport/a2a-channel.ts'

export type Peer = 'integration-claude' | 'integration-codex'
export const challengePattern = /^[a-f0-9]{16}$/
export const opposite = (id: Peer) => id === 'integration-codex' ? 'integration-claude' : 'integration-codex'
export type Model = (challenge: string) => Promise<string>
const nonce = () => randomBytes(8).toString('hex')

export function challengeReceiver(self: Peer, model: Model) {
  let pending: string | undefined
  let expires = 0
  let busy = false
  return {
    arm() {
      if (busy || (pending && Date.now() < expires)) throw new Error('exercise_pending')
      pending = nonce()
      expires = Date.now() + 30_000
      return pending
    },
    async receive(body: string, attrs: Record<string, string>) {
      if (attrs.kind !== 'direct' || attrs.type !== 'request' || attrs.from !== opposite(self)
          || attrs.to !== self || !attrs.id) return
      const request = /^(check|exercise) ([a-f0-9]{16})$/.exec(body)
      if (!request) return
      if (request[1] === 'check') return 'pong ' + request[2]
      if (busy || pending !== request[2] || Date.now() >= expires) return
      // Consume before inference. Neither redelivery nor a restart re-arms this request.
      pending = undefined
      busy = true
      try {
        const answer = await model(request[2])
        if (answer === request[2].toUpperCase()) return 'answer ' + answer
      } catch { /* Do not forward provider errors, credentials or raw model output. */ }
      finally { busy = false }
      return 'provider_failed'
    },
  }
}

/** Bus addresses are fixed by the integrated entry point. Tests supply their own loopback bus. */
export async function joinPeer(id: Peer, model: Model, state: string, redisUrl: string, natsUrl: string) {
  const keys = join(state, 'identity')
  if (existsSync(join(keys, id + '.seed')) !== existsSync(join(keys, id + '.pub'))) {
    throw new Error('partial_peer_identity')
  }
  const redis = new RedisClient(redisUrl)
  const identity = await onboard({ id, dir: keys, redis, transport: 'none', natsUrl, redisUrl })
    .finally(() => redis.close())
  if (!identity.verified) throw new Error('peer_identity_failed')

  const receiver = challengeReceiver(id, model)
  const partner = opposite(id)
  const channel = new A2AChannel(async (body, attrs) => {
    const reply = await receiver.receive(body, attrs)
    if (reply) await send(reply, attrs.id)
  }, {
    enabled: true, agentId: id, redisUrl, natsUrl, inboxDbPath: join(state, 'inbox.sqlite3'),
    signingKeyPath: identity.files.seedPath, sigAlg: 'ed25519', transportAuth: 'none',
    devNoAuth: false, directEncryption: 'required', requireEncryptedInbox: true,
    onBusUnrecoverable: () => process.exit(1),
  })
  async function tool(name: string, args: Record<string, unknown>) {
    const result = await channel.callTool(name, args)
    const data = JSON.parse(result.content[0].text)
    if (!data.ok || result.isError) throw new Error('peer_tool_failed')
    return data
  }
  async function send(body: string, corr?: string) {
    const receipt = await tool('a2a_send', {
      to: partner, body, direct_encryption: 'required', ttl_ms: 180_000,
      ...(corr ? { type: 'reply', corr } : { type: 'request' }),
    })
    if (!receipt.encrypted || !receipt.id) throw new Error('encrypted_publication_required')
    return receipt.id
  }
  await channel.start()
  if (!channel.isStarted() || !channel.signingEnabled) throw new Error('peer_start_failed')
  return {
    stop: () => channel.stop(),
    arm: receiver.arm,
    async health() {
      const { peers } = await tool('a2a_peer_detail', { agent_id: id })
      if (!peers.some((peer: any) => peer.id === id && peer.encryption && peer.features.includes('a2a.sign.ed25519.v1'))) {
        throw new Error('peer_identity_not_ready')
      }
    },
    async probe(challenge?: string) {
      if (challenge !== undefined && !challengePattern.test(challenge)) throw new Error('bad_challenge')
      const { peers } = await tool('a2a_peers', {})
      if (!peers.some((peer: any) => peer.id === partner && peer.encryption)) throw new Error('partner_unavailable')
      const token = challenge ?? nonce()
      const request = await send((challenge ? 'exercise ' : 'check ') + token)
      const { messages } = await tool('a2a-inbox-messages', {
        action: 'wait', from: partner, corr: request, timeout_ms: challenge ? 180_000 : 15_000,
      })
      const result = messages.find((m: any) => m.type === 'reply' && m.from === partner && m.to === id && m.corr === request)
      if (!result || result.body !== (challenge ? 'answer ' + token.toUpperCase() : 'pong ' + token)) {
        throw new Error('peer_challenge_failed')
      }
      return { from: id, to: partner, request, reply: result.id, encrypted: true, inference: !!challenge }
    },
  }
}
