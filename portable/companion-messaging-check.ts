import { RedisClient } from 'bun'
import { connect } from 'nats'
import { DIRECT_ENC_ALG, importEd25519Pub, verifyEnvelope } from '../src/transport/a2a-channel.ts'
import { PEER_ID, ROOT } from '../src/companion/companion_discovery.ts'
import { DEPLOYMENT_DEFINITIONS, LOCAL_COMPANION } from '../deployment_contract.ts'
import { tunnelKeyPrefix } from '../src/companion/tunnel_policy.ts'
import { readTunnelSecretFile } from '../src/companion/tunnel_secret_file.ts'
import type { TunnelAudit } from '../src/companion/tunnel_guard.ts'

function check(condition: unknown, code: string): asserts condition {
  if (!condition) throw new Error('companion_messaging_' + code)
}

/** Only the disposable smoke stack grants the test peer permission to message itself. */
export async function checkMessaging(rpc: (method: string, params: object) => Promise<any>, allowed: string) {
  const bus = DEPLOYMENT_DEFINITIONS.dev
  check(LOCAL_COMPANION && process.env.COMPANION_SMOKE === '1' && process.env.COMPANION_SMOKE_MESSAGING === '1'
    && allowed === PEER_ID && bus.natsUrl === 'nats://nats:4222' && bus.redisUrl === 'redis://redis:6379'
    && await readTunnelSecretFile(ROOT + '/client/access/runtime-access') === 'offline-check-only', 'isolation')

  async function tool(name: string, args: object, expectedError?: string) {
    const result = await rpc('tools/call', { name, arguments: args })
    const data = JSON.parse(result.content[0].text)
    if (expectedError) check(result.isError && data.error === expectedError, 'denial')
    else check(!result.isError && data.ok === true, name === 'a2a_send' ? 'send' : 'inbox')
    return data
  }
  const redis = new RedisClient(bus.redisUrl)
  const nc = await connect({ servers: bus.natsUrl })
  try {
    const { A2A_STREAM, A2A_SUBJECT_PREFIX, A2A_PUBKEY_KEY_PREFIX } = bus.namespace
    const manager = await nc.jetstreamManager()
    const initial = (await manager.streams.info(A2A_STREAM)).state.last_seq
    const pub = await redis.get(A2A_PUBKEY_KEY_PREFIX + PEER_ID)
    check(pub, 'registration')
    const key = await importEd25519Pub(Buffer.from(pub, 'base64'))
    const thread = crypto.randomUUID()
    const message = 'Companion offline loopback ' + crypto.randomUUID()
    const send = { to: allowed, type: 'msg', message, thread, operation_id: crypto.randomUUID(), direct_encryption: 'required' }

    await tool('a2a_send', { ...send, to: 'hidden-peer' }, 'tunnel_arguments_invalid')
    const receipt = await tool('a2a_send', send)
    check(receipt.publication === 'durable' && receipt.sender === allowed && receipt.to === allowed
      && receipt.operation_id === send.operation_id && receipt.sequence === initial + 1, 'receipt')
    await tool('a2a_send', send, 'tunnel_send_operation_consumed')
    check((await manager.streams.info(A2A_STREAM)).state.last_seq === receipt.sequence, 'duplicate')

    // Verify the ciphertext and the actual signature from JetStream, independently of MCP.
    const stored = await manager.streams.getMessage(A2A_STREAM, { seq: receipt.sequence })
    const envelope = JSON.parse(new TextDecoder().decode(stored.data))
    check(stored.subject === A2A_SUBJECT_PREFIX + 'agent.' + allowed + '.inbox'
      && envelope.id === receipt.id && envelope.from === allowed && envelope.to === allowed
      && envelope.enc?.alg === DIRECT_ENC_ALG && envelope.body !== message
      && await verifyEnvelope(envelope, key, 'ed25519'), 'signature')

    const inbox = 'a2a-inbox-messages'
    const page = await tool(inbox, { action: 'wait', from: allowed, thread, timeout_ms: 5000 })
    check(page.messages.length === 1 && page.messages[0].id === receipt.id, 'delivery')
    const read = await tool(inbox, { action: 'read', id: receipt.id })
    check(read.message.body === message && read.message.from === allowed && !read.message.handled, 'decryption')
    await tool(inbox, { action: 'ack', id: receipt.id })
    const retained = await tool(inbox, { action: 'read', id: receipt.id })
    check(retained.message.handled && retained.message.body === message, 'retention')

    const rows = await redis.send('XREVRANGE', [tunnelKeyPrefix('dev') + 'audit', '+', '-', 'COUNT', '32']) as [string, string[]][]
    check(!JSON.stringify(rows).includes(message), 'redaction')
    const events: TunnelAudit[] = rows.map(([, fields]) => JSON.parse(fields[1]!))
    const sends = events.filter(e => e.peer === allowed && e.tool === 'a2a_send')
    check(sends.some(e => e.outcome === 'success' && e.operation_id === send.operation_id
      && e.downstream_ids?.[0] === receipt.id && e.argument_hmac_sha256 && e.result_hmac_sha256)
      && sends.some(e => e.outcome === 'tunnel_send_operation_consumed' && e.operation_id === send.operation_id)
      && sends.some(e => e.outcome === 'tunnel_arguments_invalid'), 'audit')
    console.log('Encrypted signed loopback, durable inbox, recipient denial, replay protection and audit passed.')
  } finally {
    redis.close()
    await nc.close()
  }
}
