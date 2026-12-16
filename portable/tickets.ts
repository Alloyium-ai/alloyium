import { type ForgejoEventEnvelope } from '../portable/forge/forgejo_event_envelope.ts'
import { bot, fullName, name, owner, type Forge } from './forge-common.ts'
import { preferences } from './development.ts'
import { Failure, operation } from './reliability.ts'
import { type Ledger, type Job } from './ledger.ts'

export type Registry = { get(key: string): Promise<string | null> }
export type Send = (dest: string, body: string, id: string, thread: string) => Promise<void>
export type Assignment = {
  repo: number
  ticket: number
  owner: string
  pub: string
  mode: string
  execution: string
  version: number
  started: number
}
export function numberOf(n: unknown) {
  const v = Number(n)
  if (!Number.isSafeInteger(v) || v < 1) throw new Failure('invalid_number', false)
  return v
}
export async function agentKey(registry: Registry, agent: string) {
  if (agent === bot || !/^[A-Za-z0-9_-]{1,64}$/.test(agent)) throw new Failure('invalid_owner', false)
  const pub = await registry.get((process.env.A2A_PUBKEY_KEY_PREFIX || 'alloyium:a2a:pubkey:') + agent)
  if (!pub || !/^[a-zA-Z0-9+/]{43}=$/.test(pub)) throw new Failure('agent_not_enrolled')
  return pub
}
export function ticket(l: Ledger, repo: number, num: number) {
  return l.db.query('SELECT * FROM tickets WHERE repo=? AND ticket=?').get(repo, num) as Assignment | null
}
// Operator authorization lives at the container boundary. Never derive an owner from PR text.
export function assign(
  l: Ledger,
  repo: number,
  num: number,
  who: string,
  pub: string,
  mode: string,
  settings: unknown,
  expected = 0,
) {
  if (!['queued', 'self'].includes(mode)) throw new Failure('invalid_mode', false)
  const execution = JSON.stringify(preferences(settings))
  return l.db
    .transaction(() => {
      const old = ticket(l, repo, num)
      if (old && old.owner === who && old.pub === pub && old.mode === mode && old.execution === execution)
        return old.version
      if ((old?.version ?? 0) !== expected) throw new Failure('assignment_conflict', false)
      const version = expected + 1
      l.db.run(
        'INSERT OR REPLACE INTO tickets VALUES(?,?,?,?,?,?,?,0)',
        repo,
        num,
        who,
        pub,
        mode,
        execution,
        version,
      )
      l.db.run('INSERT INTO assignments VALUES(?,?,?,?,?)', repo, num, who, version, Date.now())
      return version
    })
    .immediate()
}
export function start(l: Ledger, repo: number, num: number) {
  return l.db
    .transaction(() => {
      const t = ticket(l, repo, num)
      if (!t) throw new Failure('missing_ticket', false)
      if (t.started) return 'already_started'
      l.db.run('UPDATE tickets SET started=1 WHERE repo=? AND ticket=?', repo, num)
      if (t.mode === 'self') return 'observed'
      const id = operation('develop', repo, num, t.version)
      l.accept(
        id,
        num,
        'local.start',
        new TextEncoder().encode(JSON.stringify({ repo, num, version: t.version })),
        'start',
      )
      return 'queued'
    })
    .immediate()
}
export function bind(l: Ledger, repo: number, num: number, pr: number, branch: string) {
  return l.db
    .transaction(() => {
      const t = ticket(l, repo, num)
      if (!t) throw new Failure('missing_ticket', false)
      const b = l.db.query('SELECT * FROM bindings WHERE repo=? AND num=?').get(repo, pr) as any
      if (b && (b.ticket !== num || b.branch !== branch)) throw new Failure('binding_conflict', false)
      l.db.run('INSERT OR IGNORE INTO bindings VALUES(?,?,?,?)', repo, pr, num, branch)
      const pending = l.db
        .query(
          "SELECT id FROM jobs WHERE num=? AND lane='verdict' AND reason='owner_unbound' AND status='parked'",
        )
        .all(pr) as { id: string }[]
      for (const j of pending) l.replay(j.id)
      l.db.run(
        "UPDATE jobs SET due=0 WHERE num=? AND lane='verdict' AND reason='owner_unbound' AND status='pending'",
        pr,
      )
      return t.version
    })
    .immediate()
}
async function deliver(
  l: Ledger,
  t: Assignment,
  registry: Registry,
  id: string,
  kind: string,
  body: string,
  send: Send,
) {
  if (l.db.query('SELECT 1 FROM sent WHERE id=?').get(id)) return 'sent'
  if ((await agentKey(registry, t.owner)) !== t.pub) throw new Failure('owner_key_changed', false)
  if (ticket(l, t.repo, t.ticket)?.version !== t.version) return 'superseded'
  await send(t.owner, body, id, 'ticket-' + t.repo + '-' + t.ticket)
  l.db.run('INSERT OR IGNORE INTO sent VALUES(?,?,?,?)', id, Date.now(), t.owner, kind)
  return 'sent'
}
export async function dispatchStart(l: Ledger, j: Job, registry: Registry, send: Send) {
  const { repo, num, version } = JSON.parse(new TextDecoder().decode(j.bytes))
  const t = ticket(l, repo, num)
  if (!t || !t.started || t.mode !== 'queued' || t.version !== version) return 'superseded'
  return deliver(
    l,
    t,
    registry,
    j.id,
    'development',
    JSON.stringify({
      kind: 'ticket.start',
      repo: fullName,
      ticket: num,
      development_mode: 'queued',
      execution: JSON.parse(t.execution),
      version,
    }),
    send,
  )
}
export async function verdict(
  l: Ledger,
  e: ForgejoEventEnvelope,
  forge: Forge,
  registry: Registry,
  send: Send,
  reviewers: string[],
) {
  const pr = e.pr!,
    r = e.review!,
    repo = e.repo.id
  const state = e.event_type === 'review.approved' ? 'APPROVED' : 'REQUEST_CHANGES'
  if (
    !r ||
    r.state !== state ||
    !r.reviewer ||
    !reviewers.includes(r.reviewer) ||
    r.reviewer === pr.author ||
    r.stale ||
    r.dismissed ||
    r.commit_id !== pr.head_sha
  )
    return 'ineligible'
  const binding = l.db.query('SELECT * FROM bindings WHERE repo=? AND num=?').get(repo, pr.number) as any
  if (!binding) throw new Failure('owner_unbound')
  const t = ticket(l, repo, binding.ticket)
  if (!t) throw new Failure('owner_unbound')
  const native = (await forge.reader.listReviews(owner, name, pr.number)).find((x) => x.id === r.id)
  const live = await forge.reader.getPull(owner, name, pr.number)
  if (
    !live ||
    live.repoId !== repo ||
    live.repoFullName !== fullName ||
    live.number !== pr.number ||
    live.state !== 'open' ||
    live.draft ||
    live.merged ||
    live.headRef !== binding.branch ||
    live.headSha !== pr.head_sha ||
    live.baseSha !== pr.base_sha ||
    live.baseRef !== pr.base_ref ||
    live.author === r.reviewer ||
    !native ||
    native.state !== state ||
    native.reviewer !== r.reviewer ||
    native.commitId !== live.headSha ||
    native.stale ||
    native.dismissed
  )
    return 'superseded'
  const id = operation('verdict', repo, pr.number, r.id, live.headSha, state, t.version)
  return deliver(
    l,
    t,
    registry,
    id,
    'verdict',
    JSON.stringify({
      kind: e.event_type,
      repo: fullName,
      ticket: t.ticket,
      pull: pr.number,
      review: r.id,
      revision: live.headSha,
      assignment: t.version,
    }),
    send,
  )
}
