// Read-only acceptance checks for the disposable sample repository.
import assert from 'node:assert/strict'
import { Database } from 'bun:sqlite'
import { hookReceived } from './forge-events.ts'

import { connect } from 'nats'
import { BrainTools } from '../src/knowledge/brain_tools.ts'
import { FORGEJO_EVENT_STREAM as stream } from '../portable/forge/forgejo_event_envelope.ts'
import { api, bot, durable, file, name, owner, target, root } from './forge-common.ts'
import { ledger } from './ledger.ts'
import { trusted, comparison } from './review-policy.ts'

const arg = process.argv[2] ?? 'open'
const proof = arg.startsWith('hook-')
const mode = proof ? arg.slice(5) : arg
const portal = process.env.CHECK_PORTAL_URL || 'http://a2a-portal:8900'
async function until<T>(label: string, body: () => Promise<T>) {
  for (let i = 0; i < 90; i++) {
    const result = await body()
    if (result) return result
    await Bun.sleep(500)
  }
  throw Error('Timed out waiting for ' + label)
}
const nc = await connect({ servers: process.env.NATS_URL })
try {
  const m = await nc.jetstreamManager()
  if (proof) {
    // The receiver alone can open its spool. Pass only a verified event ID
    // to the reviewer check. A reconciliation event alone cannot pass CI.
    assert.ok(['open', 'approval', 'changed'].includes(mode))
    const kind = mode === 'approval' ? 'review.approved' : mode === 'open' ? 'pr.opened' : 'pr.synchronized'
    const subject = 'forgejo.v1.alloyium.hello-alloyium.pr.2.' + kind.replace(/^pr\./, '')
    const pub = Buffer.from(file('/bridge/pub'), 'base64')
    const db = new Database(root + '/spool/events.sqlite3', { readonly: true })
    try {
      db.exec('PRAGMA busy_timeout=5000')
      const id = await until('signed event and independent hook receipt for ' + kind, async () => {
        const raw = await m.streams.getMessage(stream, { last_by_subj: subject }).catch(() => null)
        if (!raw) return
        const event = await trusted(raw.data, raw.subject, target(), pub)
        assert.ok(event && event.pr && event.event_type === kind && event.pr.number === 2)
        const { via, delivery } = event.source
        assert.ok((via === 'webhook' && delivery) || (via === 'sweep' && delivery === null))
        if (hookReceived(db, 2, event.pr.head_sha, kind, delivery)) return event.event_id
      })
      console.log(id)
    } finally {
      db.close()
    }
  } else if (mode === 'queued') {
    await until('offline consumer backlog', async () => {
      const info = await m.consumers.info(stream, durable)
      const latest = await m.streams
        .getMessage(stream, { last_by_subj: 'forgejo.v1.alloyium.hello-alloyium.pr.2.synchronized' })
        .catch(() => null)
      return latest && info.num_pending > 0
    })
    console.log('JetStream retained the new revision during reviewer downtime')
  } else {
    const forge = api(file('/review/token'))
    const pub = Buffer.from(file('/review/bridge.pub'), 'base64')
    const kind = mode === 'approval' ? 'review.approved' : mode === 'open' ? 'pr.opened' : 'pr.synchronized'
    const message = await until(kind + ' on the portal', async () => {
      const response = await fetch(portal + '/api/channels/sdlc', { signal: AbortSignal.timeout(5000) })
      const { messages } = (await response.json()) as any
      return messages.find((item: any) => item.from === bot && item.body.includes('#2 · ' + kind))
    })
    const eventId = message.body.match(/Event ([a-f0-9]{32})\./)?.[1]
    assert.ok(eventId, 'Expected reviewer event id')
    const subject = 'forgejo.v1.alloyium.hello-alloyium.pr.2.' + kind.replace(/^pr\./, '')
    const raw = await m.streams.getMessage(stream, { last_by_subj: subject })
    const event = await trusted(raw.data, raw.subject, target(), pub)
    assert.ok(
      event &&
        event.event_id === eventId &&
        (process.argv[3] ? event.event_id === process.argv[3] : event.source.via === 'webhook'),
      'Expected a signed hook event',
    )
    const pull = await forge.reader.getPull(owner, name, 2)
    assert.ok(
      pull && pull.headSha === event.pr?.head_sha && pull.state === 'open' && !pull.merged,
      'Expected current revision',
    )
    if (mode === 'approval' && process.env.ALLOYIUM_VERDICTS !== 'off') {
      const l = ledger()
      try {
        await until('owner verdict receipt', async () =>
          l.db.query("SELECT 1 FROM sent WHERE kind='verdict' AND owner='a2a-portal'").get(),
        )
      } finally {
        l.db.close()
      }
    }
    const note = await new BrainTools({ timeoutMs: 10000, readSources:['sdlc'] }).callTool('a2a_brain_get', {
      source: 'sdlc',
      slug: 'events/' + eventId,
    })
    assert.ok(
      !note.isError && JSON.parse(note.content[0].text).markdown.includes(pull.headSha),
      'Missing Brain evidence',
    )
    const comments = []
    for await (const row of forge.pages('/issues/2/comments'))
      if (row.user?.login === bot && row.body?.includes('<!-- alloyium-review:')) comments.push(row.body)
    const changed = kind === 'pr.synchronized'
    assert.equal(comments.length, changed ? 2 : 1, 'Expected one review per revision')
    const current = comments.find(
      (text) => text.includes(pull.headSha) && text.trimEnd().endsWith(comparison(event)),
    )
    assert.ok(current?.includes('Verify a change') && current?.includes('Independent review'))
    if (changed) assert.ok(current.includes('test file'), 'Checklist missed the code-only change')
    console.log(
      'Verified',
      kind,
      'via',
      event.source.via,
      'signature, Brain record, portal delivery and review on the exact head',
    )
  }
} finally {
  await nc.close()
}
