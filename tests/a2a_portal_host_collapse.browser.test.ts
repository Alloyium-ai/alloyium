import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { chromium, type Browser, type Page } from 'playwright'
import { registerIsolatedBrowserSuite } from './_isolated_browser.ts'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()
const BROWSER_TEST_TIMEOUT_MS = Number(process.env.A2A_PORTAL_BROWSER_TEST_TIMEOUT_MS ?? 90_000)
// Task13431 stalls after input dispatch under transport starvation. A nine-second
// Chromium pause reproduces the old eight-second action timeout without a repaint.
const BROWSER_ACTION_TIMEOUT_MS = Number(process.env.A2A_PORTAL_BROWSER_ACTION_TIMEOUT_MS ?? 30_000)
const COLLAPSE_KEY = 'a2a.portal.hostCollapse'

function renderedPortalHtml() {
  const marker = 'const HTML = `'
  const start = portalSource.indexOf(marker) + marker.length
  const end = portalSource.indexOf('`\n\n// ── boot', start)
  if (start < marker.length || end <= start) throw new Error('portal HTML template not found')
  const render = new Function('PORTAL_LANGCHAIN_CHANNEL', 'return `' + portalSource.slice(start, end) + '`')
  return String(render('langchain-agent'))
}

// The portal self row renders without data-agent, so it can never be a DM-hijack subject.
// Every hijack assertion below therefore names a NON-SELF agent (agent-1, agent-code-reviewer).
const presence = [
  { id: 'a2a-portal', logical_host: 'nodeb', ttl: 60, profile: { role: 'portal' }, lifecycle: { state: 'idle' } },
  { id: 'agent-1', logical_host: 'nodeb', ttl: 60, profile: { role: 'project manager' }, lifecycle: { state: 'idle' } },
  { id: 'agent-code-reviewer', logical_host: 'nodea', ttl: 60, profile: { role: 'reviewer' }, lifecycle: { state: 'idle' } },
  { id: 'agent-code-reviewer-sub-qa', logical_host: 'nodea', ttl: 60, profile: { role: 'qa' }, lifecycle: { state: 'busy' } },
  { id: 'codex-gw', logical_host: 'nodea', ttl: 60, profile: { role: 'developer' }, lifecycle: { state: 'idle' } },
  { id: 'claude-gw', logical_host: 'nodec', ttl: 60, profile: { role: 'developer' }, lifecycle: { state: 'idle' } },
  { id: 'offline-agent', logical_host: 'nodec', ttl: 0, profile: { role: 'reviewer' }, lifecycle: { state: 'terminal' } },
]

const fleet = {
  presence,
  stats: {
    servers: 3, online_agents: 6, offline_agents: 1, available_workers: 4, busy_workers: 1,
    active_jobs: 1, unknown_capacity_workers: 0, pms: 1, teams: 1, unmapped: 0, messages: 12,
    active_agents: 5, open_tasks: 2, done_tasks: 3,
  },
  servers: [
    { logical_host: 'nodeb', label: 'nodeb', agents: 2, pms: 1, teams: 0 },
    { logical_host: 'nodea', label: 'nodea', agents: 3, pms: 0, teams: 1 },
    { logical_host: 'nodec', label: 'nodec', agents: 1, pms: 0, teams: 0 },
  ],
  teams: [{ primary_id: 'agent-code-reviewer', logical_host: 'nodea', primary_present: true, sub_agents: 1, agents: 2 }],
  activity: { agents: [{ id: 'agent-code-reviewer', messages: 5, last_t: Date.now() }], trend: [{ label: 'now', messages: 12 }] },
  taskboard: { enabled: true, project_id: 13 },
}

type FleetPolls = { count: number }

async function openMockPortal(
  page: Page,
  sends: Record<string, unknown>[],
  unexpected: string[],
  seedCollapse: Record<string, boolean> | null = null,
  fleetPolls: FleetPolls = { count: 0 },
) {
  // A named Playwright timeout is a diagnosis; a bare bun test timeout is not.
  page.setDefaultTimeout(BROWSER_ACTION_TIMEOUT_MS)
  await page.addInitScript((seed) => {
    class MockEventSource {
      onopen: ((event: Event) => void) | null = null
      onerror: ((event: Event) => void) | null = null
      constructor() { queueMicrotask(() => this.onopen?.(new Event('open'))) }
      addEventListener(type: string) {
        if (type === 'portal.error.v1') (window as any).__hostCollapseEventsReady = true
      }
      close() {}
    }
    Object.defineProperty(window, 'EventSource', { configurable: true, value: MockEventSource })
    if (seed) localStorage.setItem('a2a.portal.hostCollapse', JSON.stringify(seed))
  }, seedCollapse)

  await page.route('http://portal.test/**', async (route) => {
    const request = route.request()
    const url = new URL(request.url())
    const path = url.pathname
    const json = (body: unknown) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(body) })

    if (request.resourceType() === 'document') {
      await route.fulfill({ contentType: 'text/html', body: renderedPortalHtml() })
    } else if (path === '/api/portal-inbox/session') {
      // fb6c4e1 added the authenticated inbox session probe before portal initialization.
      await json({ ok: true, authorized: true })
    } else if (path === '/api/send-status') {
      await json({ send: { enabled: true, queue_enabled: true, agent_id: 'a2a-portal' } })
    } else if (path === '/api/langchain/status') {
      await json({ langchain: { ready: false, error: 'disabled', model: '' } })
    } else if (path === '/api/fleet') {
      fleetPolls.count += 1
      await json(fleet)
    } else if (path === '/api/channels') {
      await json({ channels: [{ name: 'ops', kind: 'topic', count: 2 }] })
    } else if (path.startsWith('/api/dm/')) {
      await json({ messages: [] })
    } else if (path.startsWith('/api/channels/')) {
      await json({ messages: [] })
    } else if (path === '/api/portal-inbox/config') {
      await json({ ok: true, inbox: { agent: 'agent-1', agents: ['agent-1', 'agent-2'] } })
    } else if (path === '/api/portal-inbox/attention/open') {
      await json({ ok: true, attention: [] })
    } else if (path === '/api/portal-inbox/counts') {
      await json({ ok: true, counts: { total: 1, unread: 1 } })
    } else if (path === '/api/portal-inbox/messages') {
      await json({ ok: true, messages: [] })
    } else if (path === '/api/send' && request.method() === 'POST') {
      sends.push(await request.postDataJSON())
      await json({ ok: true, send_id: 'send-collapse-1', status: 'queued' })
    } else if (path.startsWith('/api/')) {
      unexpected.push(path)
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' })
    } else {
      await route.fulfill({ status: 204, body: '' })
    }
  })

  await page.goto('http://portal.test/')
  await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '7')
  // init installs polling after the final event handler. Wait for that boundary.
  await page.waitForFunction(() => (window as any).__hostCollapseEventsReady === true)
}

function toggleFor(page: Page, host: string) {
  return page.locator(`#presence .hostgrp[data-host="${host}"] button.hosttoggle`)
}

function groupFor(page: Page, host: string) {
  return page.locator(`#presence .hostgrp[data-host="${host}"]`)
}

async function storedCollapse(page: Page): Promise<Record<string, boolean>> {
  return page.evaluate((key) => JSON.parse(localStorage.getItem(key) || '{}'), COLLAPSE_KEY)
}

type RowCount = { listitems: number; agentButtons: number; rowsChildren: number; rowsContainer: boolean }

// Counts real DOM nodes inside one host group. A `display:none` row still counts here,
// which is exactly what separates "hidden rows" from "no rows" (task 11604).
async function rowCounts(page: Page, host: string): Promise<RowCount> {
  return page.evaluate((h) => {
    const group = document.querySelector('#presence .hostgrp[data-host="' + h + '"]')
    if (!group) return { listitems: -1, agentButtons: -1, rowsChildren: -1, rowsContainer: false }
    const rows = group.querySelector('.hostrows')
    return {
      listitems: group.querySelectorAll('[role="listitem"]').length,
      agentButtons: group.querySelectorAll('button[data-agent]').length,
      rowsChildren: rows ? rows.children.length : -1,
      rowsContainer: !!rows,
    }
  }, host)
}

function presenceRowTotal(page: Page) {
  return page.locator('#presence [role="listitem"]').count()
}

async function rowsDisplay(page: Page, host: string) {
  const rowsId = await toggleFor(page, host).getAttribute('aria-controls')
  expect(rowsId).toBeTruthy()
  return page.evaluate((id) => {
    const el = document.getElementById(id as string)
    return el ? getComputedStyle(el).display : 'missing'
  }, rowsId)
}

if (registerIsolatedBrowserSuite(import.meta)) {
describe('a2a portal host-group collapse', () => {
  let browser: Browser

  beforeAll(async () => {
    browser = await chromium.launch({ headless: true })
  })

  afterAll(async () => {
    await browser?.close()
  })

  async function withPortal(
    width: number,
    height: number,
    seedCollapse: Record<string, boolean> | null,
    body: (page: Page, sends: Record<string, unknown>[], unexpected: string[], fleetPolls: FleetPolls) => Promise<void>,
  ) {
    const sends: Record<string, unknown>[] = []
    const unexpected: string[] = []
    const fleetPolls: FleetPolls = { count: 0 }
    const context = await browser.newContext({ viewport: { width, height } })
    try {
      const page = await context.newPage()
      const clockStart = new Date()
      await page.clock.install({ time: clockStart })
      // Freeze the empty page before app timers exist. A short future target
      // after navigation can expire while its pause command crosses the transport.
      await page.clock.pauseAt(new Date(clockStart.getTime() + BROWSER_TEST_TIMEOUT_MS))
      await openMockPortal(page, sends, unexpected, seedCollapse, fleetPolls)
      await body(page, sends, unexpected, fleetPolls)
    } finally {
      await context.close()
    }
    return { sends, unexpected, fleetPolls }
  }

  test('host group headers render an accessible chevron control, expanded by default', async () => {
    await withPortal(1360, 840, null, async (page, sends, unexpected) => {
      expect(await page.locator('#presence .hostgrp').count()).toBe(3)
      const toggle = toggleFor(page, 'nodeb')
      expect(await toggle.count()).toBe(1)
      expect(await toggle.getAttribute('type')).toBe('button')
      expect(await toggle.getAttribute('aria-expanded')).toBe('true')
      expect(await toggle.getAttribute('aria-label')).toBe('Toggle nodeb agents')
      expect(await toggle.getAttribute('aria-current')).toBeNull()
      expect(await toggle.getAttribute('data-agent')).toBeNull()

      // Placement proof: the toggle is not inside any .pr[data-agent] subtree.
      expect(await toggle.evaluate(el => !!el.closest('.pr[data-agent]'))).toBe(false)

      // aria-controls resolves to the rows wrapper inside the same host group.
      const rowsId = await toggle.getAttribute('aria-controls')
      expect(rowsId).toBeTruthy()
      const inside = await page.evaluate((id) => {
        const rows = document.getElementById(id as string)
        const group = document.querySelector('#presence .hostgrp[data-host="nodeb"]')
        return {
          exists: !!rows,
          inGroup: !!rows && !!group && group.contains(rows),
          agentButtons: rows ? rows.querySelectorAll('button[data-agent]').length : -1,
        }
      }, rowsId)
      expect(inside.exists).toBe(true)
      expect(inside.inGroup).toBe(true)
      expect(inside.agentButtons).toBe(1)

      // Every host group carries its own control and its own rows target.
      const ids = await page.locator('#presence .hosttoggle').evaluateAll(nodes => nodes.map(n => n.getAttribute('aria-controls')))
      expect(new Set(ids).size).toBe(ids.length)
      expect(await rowsDisplay(page, 'nodea')).toBe('block')
      expect(await rowsDisplay(page, 'nodec')).toBe('block')
      expect(await storedCollapse(page)).toEqual({})
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('collapsing a host group hides rows, persists, and survives a reload', async () => {
    await withPortal(1360, 840, null, async (page, sends, unexpected) => {
      await toggleFor(page, 'nodeb').click()
      expect(await groupFor(page, 'nodeb').evaluate(el => el.classList.contains('collapsed'))).toBe(true)
      expect(await toggleFor(page, 'nodeb').getAttribute('aria-expanded')).toBe('false')
      expect(await rowsDisplay(page, 'nodeb')).toBe('none')
      expect(await groupFor(page, 'nodea').evaluate(el => el.classList.contains('collapsed'))).toBe(false)
      expect(await storedCollapse(page)).toEqual({ nodeb: true })

      await page.reload()
      await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '7')
      expect(await groupFor(page, 'nodeb').evaluate(el => el.classList.contains('collapsed'))).toBe(true)
      expect(await toggleFor(page, 'nodeb').getAttribute('aria-expanded')).toBe('false')
      expect(await rowsDisplay(page, 'nodeb')).toBe('none')
      expect(await toggleFor(page, 'nodea').getAttribute('aria-expanded')).toBe('true')
      expect(await storedCollapse(page)).toEqual({ nodeb: true })

      // Expanding again drops the key, so the map only carries collapsed hosts.
      await toggleFor(page, 'nodeb').click()
      expect(await groupFor(page, 'nodeb').evaluate(el => el.classList.contains('collapsed'))).toBe(false)
      expect(await toggleFor(page, 'nodeb').getAttribute('aria-expanded')).toBe('true')
      expect(await storedCollapse(page)).toEqual({})
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('the host toggle never opens a DM to a non-self agent', async () => {
    await withPortal(1360, 840, null, async (page, sends, unexpected) => {
      const before = await page.locator('#sendTo').inputValue()
      await toggleFor(page, 'nodeb').click()
      await page.waitForFunction(() => document.querySelector('#presence .hostgrp[data-host="nodeb"]')?.classList.contains('collapsed') === true)
      expect(await page.locator('#sendTo').inputValue()).toBe(before)
      expect(sends).toEqual([])
      // agent-1 lives in the collapsed nodeb group, so its row is no longer emitted at all.
      // The hijack proof is therefore that nothing anywhere in #presence became the current DM.
      expect(await page.locator('#presence button[data-agent="agent-1"]').count()).toBe(0)
      expect(await page.locator('#presence [aria-current="page"]').count()).toBe(0)

      // The chevron glyph sits inside the button; clicking it must behave the same way.
      await toggleFor(page, 'nodea').locator('.chev').click()
      expect(await groupFor(page, 'nodea').evaluate(el => el.classList.contains('collapsed'))).toBe(true)
      expect(await page.locator('#sendTo').inputValue()).toBe(before)
      expect(sends).toEqual([])
      expect(await page.locator('#presence button[data-agent="agent-code-reviewer"]').count()).toBe(0)
      expect(await page.locator('#presence [aria-current="page"]').count()).toBe(0)
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('writing the collapse map prunes keys for departed hosts', async () => {
    await withPortal(1360, 840, { nodea: true, 'departed-host': true }, async (page, sends, unexpected) => {
      // The stale key is ignored for rendering but still present before any write.
      expect(await toggleFor(page, 'nodea').getAttribute('aria-expanded')).toBe('false')
      expect(Object.keys(await storedCollapse(page)).sort()).toEqual(['departed-host', 'nodea'])

      await toggleFor(page, 'nodeb').click()
      const stored = await storedCollapse(page)
      expect(Object.keys(stored).sort()).toEqual(['nodea', 'nodeb'])
      expect(stored['departed-host']).toBeUndefined()
      // Live collapsed state survives the prune.
      expect(await toggleFor(page, 'nodea').getAttribute('aria-expanded')).toBe('false')
      expect(await groupFor(page, 'nodea').evaluate(el => el.classList.contains('collapsed'))).toBe(true)
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('an empty live-host set cannot wipe a populated collapse store', async () => {
    await withPortal(1360, 840, { nodeb: true, 'departed-host': true }, async (page, sends, unexpected) => {
      expect(await storedCollapse(page)).toEqual({ nodeb: true, 'departed-host': true })
      expect(await toggleFor(page, 'nodeb').getAttribute('aria-expanded')).toBe('false')

      // loadFleet() falls back to presence:[] when the fleet fetch fails, so liveHostKeys()
      // is empty while the store is still populated. No re-render is forced, so the DOM keeps
      // its host groups and the click below drives the real write path.
      await page.evaluate(() => { presenceList = [] })
      await toggleFor(page, 'nodea').click()
      const survived = await storedCollapse(page)
      expect(Object.keys(survived).sort()).toEqual(['departed-host', 'nodea', 'nodeb'])
      expect(survived).toEqual({ nodeb: true, nodea: true, 'departed-host': true })

      // Contrast: with a non-empty live set the same write drops the departed key.
      // Without this the empty-set assertion could pass while pruning never runs at all.
      await page.evaluate((hosts) => { presenceList = hosts; renderPresenceList() }, presence)
      await toggleFor(page, 'nodec').click()
      const pruned = await storedCollapse(page)
      expect(pruned['departed-host']).toBeUndefined()
      expect(pruned).toEqual({ nodeb: true, nodea: true, nodec: true })
      expect(await toggleFor(page, 'nodea').getAttribute('aria-expanded')).toBe('false')
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  // ── task 11604: a collapsed group must be CHEAPER to render, not merely hidden ──

  test('a collapsed host group contributes ZERO child rows to the DOM, counted as nodes', async () => {
    await withPortal(1360, 840, null, async (page, sends, unexpected) => {
      // Baseline: every HOST group expanded. Since task 11605 the sub-agent groups and the
      // offline bucket default to COLLAPSED, so two of these seven records are deliberately
      // not materialised: agent-code-reviewer-sub-qa sits under a collapsed sub-group on
      // nodea, and offline-agent sits in nodec's collapsed offline bucket.
      expect(await page.locator('#presence .pr.sub').count()).toBe(0)
      expect(await page.locator('#presence .pr.bucketed').count()).toBe(0)
      expect(await page.locator('#presence .subgrp[data-primary="agent-code-reviewer"]').count()).toBe(1)
      expect(await page.locator('#presence .bucket[data-offline-host="nodec"]').count()).toBe(1)
      expect(await rowCounts(page, 'nodeb')).toEqual({ listitems: 2, agentButtons: 1, rowsChildren: 2, rowsContainer: true })
      expect(await rowCounts(page, 'nodea')).toEqual({ listitems: 2, agentButtons: 2, rowsChildren: 2, rowsContainer: true })
      expect(await rowCounts(page, 'nodec')).toEqual({ listitems: 1, agentButtons: 1, rowsChildren: 2, rowsContainer: true })
      expect(await presenceRowTotal(page)).toBe(5)

      await toggleFor(page, 'nodeb').click()

      // The rows are NOT BUILT. `display:none` rows would still be counted by every
      // assertion below, so this fails unless the markup itself omits them.
      expect(await rowCounts(page, 'nodeb')).toEqual({ listitems: 0, agentButtons: 0, rowsChildren: 0, rowsContainer: true })
      // The whole sidebar is cheaper by exactly nodeb's rows — the point of the ticket.
      expect(await presenceRowTotal(page)).toBe(3)
      // Sibling groups keep every row: the skip is scoped to the collapsed group.
      expect(await rowCounts(page, 'nodea')).toEqual({ listitems: 2, agentButtons: 2, rowsChildren: 2, rowsContainer: true })
      expect(await rowCounts(page, 'nodec')).toEqual({ listitems: 1, agentButtons: 1, rowsChildren: 2, rowsContainer: true })
      // The aria-controls target still exists (an empty container), so the ARIA
      // relationship stays valid, and the CSS rule stays as belt-and-braces.
      expect(await rowsDisplay(page, 'nodeb')).toBe('none')

      // Collapse everything: three headers, three toggles, zero rows in the sidebar.
      await toggleFor(page, 'nodea').click()
      await toggleFor(page, 'nodec').click()
      expect(await presenceRowTotal(page)).toBe(0)
      expect(await page.locator('#presence .hostgrp').count()).toBe(3)
      expect(await page.locator('#presence .hosttoggle').count()).toBe(3)
      expect(await page.locator('#presence button[data-agent]').count()).toBe(0)
      // The search count is driven by presence data, not by emitted rows.
      expect(await page.locator('#agentCount').textContent()).toBe('7')

      // Re-expanding rebuilds the rows: the skip is a render decision, not destruction.
      await toggleFor(page, 'nodeb').click()
      expect(await rowCounts(page, 'nodeb')).toEqual({ listitems: 2, agentButtons: 1, rowsChildren: 2, rowsContainer: true })
      expect(await presenceRowTotal(page)).toBe(2)
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('collapse survives 15 s through a #presence repaint, and a reload, still emitting zero rows', async () => {
    await withPortal(1360, 840, null, async (page, sends, unexpected, fleetPolls) => {
      // Count real #presence rewrites so the wait is proven to span a repaint,
      // rather than merely proven to have taken 15 seconds.
      await page.evaluate(() => {
        ;(window as any).__presenceRepaints = 0
        const el = document.querySelector('#presence')
        if (el) new MutationObserver(() => { (window as any).__presenceRepaints += 1 }).observe(el, { childList: true })
      })
      const pollsAtCollapse = fleetPolls.count

      await toggleFor(page, 'nodeb').click()
      expect(await rowCounts(page, 'nodeb')).toEqual({ listitems: 0, agentButtons: 0, rowsChildren: 0, rowsContainer: true })
      expect(await storedCollapse(page)).toEqual({ nodeb: true })

      const repaintsAtCollapse = await page.evaluate(() => (window as any).__presenceRepaints)
      expect(fleetPolls.count).toBe(pollsAtCollapse)
      // Advance the browser clock through the real 12 s interval, then wait for
      // its mocked HTTP response to repaint. This proves expiry without a wall-clock sleep.
      await page.clock.fastForward(15_000)
      await page.waitForFunction((before) => (window as any).__presenceRepaints > before, repaintsAtCollapse)
      expect(fleetPolls.count).toBeGreaterThan(pollsAtCollapse)
      expect(await page.evaluate(() => (window as any).__presenceRepaints)).toBeGreaterThan(0)

      // State was re-emitted from JS, not read back from the DOM that was just wiped.
      expect(await groupFor(page, 'nodeb').evaluate(el => el.classList.contains('collapsed'))).toBe(true)
      expect(await toggleFor(page, 'nodeb').getAttribute('aria-expanded')).toBe('false')
      expect(await rowCounts(page, 'nodeb')).toEqual({ listitems: 0, agentButtons: 0, rowsChildren: 0, rowsContainer: true })
      expect(await presenceRowTotal(page)).toBe(3)
      expect(await toggleFor(page, 'nodea').getAttribute('aria-expanded')).toBe('true')

      // ...and across a reload, where only localStorage can carry the choice.
      await page.reload()
      await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '7')
      expect(await toggleFor(page, 'nodeb').getAttribute('aria-expanded')).toBe('false')
      expect(await rowCounts(page, 'nodeb')).toEqual({ listitems: 0, agentButtons: 0, rowsChildren: 0, rowsContainer: true })
      expect(await presenceRowTotal(page)).toBe(3)
      expect(await storedCollapse(page)).toEqual({ nodeb: true })
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('collapsed host groups cause no horizontal overflow at 390 pixels', async () => {
    await withPortal(390, 844, null, async (page, sends, unexpected) => {
      await page.locator('#navBtn').click()
      await toggleFor(page, 'nodeb').click()
      await toggleFor(page, 'nodea').click()
      expect(await rowsDisplay(page, 'nodeb')).toBe('none')
      const size = await page.evaluate(() => ({
        viewport: window.innerWidth,
        document: document.documentElement.scrollWidth,
        body: document.body.scrollWidth,
      }))
      expect(size.viewport).toBe(390)
      expect(size.document).toBeLessThanOrEqual(size.viewport)
      expect(size.body).toBeLessThanOrEqual(size.viewport)
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)
})
}
