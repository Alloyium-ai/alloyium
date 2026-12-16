import { describe, expect, test } from 'bun:test'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()

describe('a2a portal UI send lifecycle handling', () => {
  test('does not serialize portal sends in the browser', () => {
    expect(portalSource).not.toContain('sendInFlight')
    expect(portalSource).not.toContain('pendingSendLifecycle')
    expect(portalSource).toContain("if(!sendReady)return")
    expect(portalSource).toContain("state.textContent='queueing'")
  })

  test('tracks lifecycle events by send id instead of a single latest send', () => {
    expect(portalSource).toContain('sendStatuses=new Map()')
    expect(portalSource).toContain('function rememberSendStatus(p,eventType)')
    expect(portalSource).toContain("portal.send.queued.v1")
    expect(portalSource).toContain("portal.send.failed.v1")
  })

  test('renders worker capacity from lifecycle rather than process presence', () => {
    expect(portalSource).toContain("['AVAILABLE',s.available_workers??0")
    expect(portalSource).toContain("['ACTIVE JOBS',s.active_jobs??0")
    expect(portalSource).toContain("life.active_count??'?'")
    expect(portalSource).toContain("p.execution_policy?'unknown'")
  })

  test('raw bus observations cannot settle portal sends', () => {
    const observed = portalSource.slice(portalSource.indexOf('async function onMessage('), portalSource.indexOf('async function onVerifiedPortalDirect('))
    const verified = portalSource.slice(portalSource.indexOf('async function onVerifiedPortalDirect('), portalSource.indexOf('let redis: RedisClient'))
    expect(observed).not.toContain('reconcilePortalTerminalReply(')
    expect(verified).toContain('reconcilePortalTerminalReply(message)')
    expect(portalSource).toContain('verifiedPortalDirectMessages.set(message.id, message)')
  })

  test('the inbox proxy authorizes before it adds the upstream service token', () => {
    const proxy = portalSource.slice(portalSource.indexOf("if (p === '/api/portal-inbox/session')"), portalSource.indexOf("if (p === '/api/send'"))
    expect(proxy).toContain('inboxAuth.authorize(req, inboxAgent!')
    expect(proxy.indexOf('inboxAuth.authorize(req, inboxAgent!')).toBeLessThan(proxy.indexOf('return inboxFetch(inboxAgent!'))
    expect(proxy).toContain('!sameOrigin(req)')
    expect(proxy).not.toContain('portalSessionFromRequest(req)')
  })

  test('a verified reply that beats outbox publication still settles after the bus id is stored', () => {
    const publish = portalSource.slice(portalSource.indexOf('async function publishOutboxRow('), portalSource.indexOf('// Detached reply watcher:'))
    expect(publish.indexOf('portalOutbox?.markPublished(')).toBeLessThan(publish.indexOf('const earlyReply = findPortalReply('))
    expect(publish.indexOf("portal.send.accepted.v1")).toBeLessThan(publish.indexOf('const earlyReply = findPortalReply('))
    expect(publish).toContain('if (earlyReply) reconcilePortalTerminalReply(earlyReply)')
    expect(portalSource).toContain('verifiedPortalDirectMessages.values()')
  })
})
