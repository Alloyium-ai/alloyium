// Taskboard 11601 (T3) — browser confirmation of the sidebar batching acceptance criteria.
//
// Runs in the full PR gate with Chromium and mocked APIs. Local prerequisites:
//
//   bun install --frozen-lockfile
//   bunx playwright install chromium
//   bun test tests/a2a_portal_sidebar_batching.browser.test.ts
//
// It confirms, against real layout and a controlled browser clock, what the headless test can only
// model: that a 50-message SSE burst produces at most one #channels childList mutation per
// animation frame, and that #presence keeps its scroll offset and its keyboard focus across a
// repaint — including across the application's 12-second presence poll.
import { afterAll, beforeAll, expect, test } from 'bun:test'
import { chromium, type Browser, type Page } from 'playwright'
import { registerIsolatedBrowserSuite } from './_isolated_browser.ts'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()
const BROWSER_TEST_TIMEOUT_MS = Number(process.env.A2A_PORTAL_BROWSER_TEST_TIMEOUT_MS ?? 60_000)
const OPERATION_TIMEOUT_MS = 20_000

function renderedPortalHtml() {
  const marker = 'const HTML = `'
  const start = portalSource.indexOf(marker) + marker.length
  const end = portalSource.indexOf('`\n\n// ── boot', start)
  if (start < marker.length || end <= start) throw new Error('portal HTML template not found')
  const render = new Function('PORTAL_LANGCHAIN_CHANNEL', 'return `' + portalSource.slice(start, end) + '`')
  return String(render('langchain-agent'))
}

// 40 agents so #presence is taller than its pane and can actually be scrolled mid-list
const presence = Array.from({ length: 40 }, (_, i) => ({
  id: 'agent-' + String(i).padStart(2, '0'),
  logical_host: ['nodeb', 'nodea', 'nodec'][i % 3],
  ttl: 60,
  profile: { role: 'developer' },
  lifecycle: { state: 'idle' },
}))

const fleet = {
  presence,
  stats: {
    servers: 3, online_agents: 40, offline_agents: 0, available_workers: 40, busy_workers: 0,
    active_jobs: 0, unknown_capacity_workers: 0, pms: 1, teams: 0, unmapped: 0, messages: 0,
    active_agents: 40, open_tasks: 0, done_tasks: 0,
  },
  servers: [
    { logical_host: 'nodeb', label: 'nodeb', agents: 14, pms: 1, teams: 0 },
    { logical_host: 'nodea', label: 'nodea', agents: 13, pms: 0, teams: 0 },
    { logical_host: 'nodec', label: 'nodec', agents: 13, pms: 0, teams: 0 },
  ],
  teams: [],
  activity: { agents: [], trend: [] },
  taskboard: null,
}

const channels = [
  { name: '@agent-00', kind: 'dm', count: 0 },
  { name: 'ops', kind: 'topic', count: 0 },
  { name: 'builds', kind: 'topic', count: 0 },
]

declare global {
  interface Window {
    __portalEventsReady(): boolean
    __emitPortalEvent(type: string, data: unknown): void
    __burst(count: number): void
    __observeChannels(): void
    __readCounters(): { mutations: number; frames: number }
  }
}

async function openMockPortal(page: Page, fleetPolls = { count: 0 }) {
  await page.addInitScript(() => {
    const listeners = new Map<string, ((event: MessageEvent) => void)[]>()
    class MockEventSource {
      onopen: ((event: Event) => void) | null = null
      onerror: ((event: Event) => void) | null = null
      constructor() { queueMicrotask(() => this.onopen?.(new Event('open'))) }
      addEventListener(type: string, fn: (event: MessageEvent) => void) {
        listeners.set(type, (listeners.get(type) ?? []).concat(fn))
      }
      close() {}
    }
    Object.defineProperty(window, 'EventSource', { configurable: true, value: MockEventSource })

    window.__portalEventsReady = () => (listeners.get('a2a.message.v1')?.length ?? 0) > 0
    window.__emitPortalEvent = (type, data) => {
      for (const fn of listeners.get(type) ?? []) fn({ data: JSON.stringify(data) } as MessageEvent)
    }

    let mutations = 0
    let frames = 0
    let counting = false
    const tick = () => { if (counting) { frames += 1; requestAnimationFrame(tick) } }

    window.__observeChannels = () => {
      mutations = 0
      frames = 0
      counting = true
      new MutationObserver(records => { mutations += records.length })
        .observe(document.querySelector('#channels')!, { childList: true })
      requestAnimationFrame(tick)
    }

    // one synchronous burst: every event lands inside the same task, so a correct
    // implementation coalesces all of them into a single animation-frame repaint
    window.__burst = count => {
      for (let i = 0; i < count; i += 1) {
        window.__emitPortalEvent('a2a.message.v1', {
          seq: i + 1,
          event_type: 'a2a.message.v1',
          ts: Date.now(),
          payload: { id: 'burst-' + i, channel: 'ops', from: 'agent-01', to: 'agent-02', type: 'msg', body: 'x', t: Date.now() },
        })
      }
    }

    window.__readCounters = () => { counting = false; return { mutations, frames } }
  })

  await page.route('http://portal.test/**', async route => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    const json = (body: unknown) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(body) })

    if (request.resourceType() === 'document') await route.fulfill({ contentType: 'text/html', body: renderedPortalHtml() })
    else if (path === '/api/portal-inbox/session') await json({ ok: true, authorized: true })
    else if (path === '/api/send-status') await json({ send: { enabled: true, queue_enabled: true, agent_id: 'a2a-portal' } })
    else if (path === '/api/langchain/status') await json({ langchain: { ready: false, error: 'disabled', model: '' } })
    else if (path === '/api/fleet') { fleetPolls.count += 1; await json(fleet) }
    else if (path === '/api/channels') await json({ channels })
    else if (path.startsWith('/api/dm/') || path.startsWith('/api/channels/')) await json({ messages: [] })
    else if (path === '/api/portal-inbox/config') await json({ ok: true, inbox: { agent: 'agent-1', agents: ['agent-1'] } })
    else if (path === '/api/portal-inbox/attention/open') await json({ ok: true, attention: [] })
    else if (path === '/api/portal-inbox/counts') await json({ ok: true, counts: { total: 0, unread: 0 } })
    else if (path.startsWith('/api/')) await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' })
    else await route.fulfill({ status: 204, body: '' })
  })

  await page.goto('http://portal.test/')
  await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '40')
  await page.waitForFunction(() => document.querySelectorAll('#channels .ch').length === 3)
  // loadPresence renders before init registers SSE handlers. DOM readiness alone
  // can lose the entire burst; wait for the actual message consumer.
  await page.waitForFunction(() => window.__portalEventsReady())
}

/** Re-run renderPresenceList() the way the UI does, without waiting out the 12s poll. */
async function repaintPresence(page: Page) {
  await page.evaluate(() => document.querySelector('#agentSearch')!.dispatchEvent(new Event('input')))
}

if (registerIsolatedBrowserSuite(import.meta)) {
let browser: Browser
beforeAll(async () => { browser = await chromium.launch({ headless: true, timeout: OPERATION_TIMEOUT_MS }) })
afterAll(async () => { await browser?.close() })

test('batches a 50-message burst into one #channels repaint per frame', async () => {
  const pageErrors: string[] = []
  const context = await browser.newContext({ viewport: { width: 1360, height: 840 } })
  context.setDefaultTimeout(OPERATION_TIMEOUT_MS)
  context.setDefaultNavigationTimeout(OPERATION_TIMEOUT_MS)
  try {
    const page = await context.newPage()
    await page.clock.install({ time: new Date('2025-01-01T00:00:00Z') })
    page.on('pageerror', error => pageErrors.push(error.message))
    await openMockPortal(page)
    // Pause just ahead of now, before the first 12s/15s polls. Advancing a
    // minute starts asynchronous /api/channels replies with count=0 that can
    // overwrite the burst after its animation frame has rendered.
    await page.clock.pauseAt(new Date(await page.evaluate(() => Date.now()) + 100))

    await page.evaluate(() => window.__observeChannels())
    await page.evaluate(() => window.__burst(50))
    // Run every callback across four frames, including the application's pending
    // render; wall-clock animation frames can be throttled by headless Chromium.
    await page.clock.runFor(64)

    const counters = await page.evaluate(() => window.__readCounters())

    // the burst really landed: 50 messages on #ops
    expect(await page.locator('#channels .ch:has-text("ops") .c').first().textContent()).toBe('50')
    expect(counters.frames).toBeGreaterThanOrEqual(4)
    // AC1: at most one rebuild per animation frame, and nowhere near one per message
    expect(counters.mutations).toBeLessThanOrEqual(counters.frames)
    expect(counters.mutations).toBeLessThan(5)
    expect(counters.mutations).toBeGreaterThan(0)

  } finally {
    await context.close()
  }
  expect(pageErrors).toEqual([])
}, BROWSER_TEST_TIMEOUT_MS)

test('keeps #presence scroll offset and keyboard focus across repaints', async () => {
  const pageErrors: string[] = []
  const context = await browser.newContext({ viewport: { width: 1360, height: 700 } })
  context.setDefaultTimeout(OPERATION_TIMEOUT_MS)
  context.setDefaultNavigationTimeout(OPERATION_TIMEOUT_MS)
  try {
    const page = await context.newPage()
    await page.clock.install()
    const fleetPolls = { count: 0 }
    page.on('pageerror', error => pageErrors.push(error.message))
    await openMockPortal(page, fleetPolls)

    // the list must actually overflow, or the scroll assertion proves nothing
    const scrollable = await page.evaluate(() => {
      const el = document.querySelector('#presence') as HTMLElement
      return el.scrollHeight - el.clientHeight
    })
    expect(scrollable).toBeGreaterThan(200)

    await page.evaluate(() => { (document.querySelector('#presence') as HTMLElement).scrollTop = 150 })
    await page.evaluate(() => (document.querySelector('#presence button[data-agent="agent-20"]') as HTMLElement).focus({ preventScroll: true }))
    expect(await page.evaluate(() => (document.activeElement as HTMLElement).dataset.agent)).toBe('agent-20')

    await repaintPresence(page)

    // AC2 + AC3 across an immediate repaint
    expect(await page.evaluate(() => (document.querySelector('#presence') as HTMLElement).scrollTop)).toBe(150)
    expect(await page.evaluate(() => (document.activeElement as HTMLElement).dataset.agent)).toBe('agent-20')
    expect(await page.evaluate(() => document.querySelector('#presence')!.contains(document.activeElement))).toBe(true)

    // AC2 across the real 12-second presence poll (spec §6 AC-C1)
    const pollsBefore = fleetPolls.count
    await page.evaluate(() => {
      ;(window as any).__pollRepaints = 0
      new MutationObserver(() => { (window as any).__pollRepaints += 1 })
        .observe(document.querySelector('#presence')!, { childList: true })
    })
    await page.clock.fastForward(14_000)
    // A timer firing does not imply its fetch response has been rendered.
    // Resume polling and wait for the browser's observed presence repaint.
    await page.clock.resume()
    await page.waitForFunction(() => (window as any).__pollRepaints > 0, undefined, { timeout: OPERATION_TIMEOUT_MS })
    expect(fleetPolls.count).toBeGreaterThan(pollsBefore)
    expect(await page.evaluate(() => (document.querySelector('#presence') as HTMLElement).scrollTop)).toBe(150)
    expect(await page.evaluate(() => (document.activeElement as HTMLElement).dataset.agent)).toBe('agent-20')

  } finally {
    await context.close()
  }
  expect(pageErrors).toEqual([])
}, BROWSER_TEST_TIMEOUT_MS)
}
