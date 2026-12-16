// Task 11605 — the DEFAULTS are the deliverable, not the toggles.
//
// Task 11604 proved a collapsed host group emits no rows. It did not help the operator,
// because nothing is collapsed until they collapse it by hand. These tests pin the four
// acceptance criteria of 11605 against a 39-record fleet in a real Chromium viewport:
//
//   AC-1  a FRESH profile at 900px shows >= 12 host-level rows without scrolling
//   AC-2  a collapsed group contributes ZERO sub-agent rows, counted as DOM nodes
//   AC-3  every collapsed header's count equals the records it is holding back
//   AC-4  an expanded group survives a reload while the others stay collapsed
//
// Measured on the base commit (f361099) with the same fixture: 9 host-level rows visible.
// The AC-1 test carries its own contrast — it re-measures with the sub-agent groups seeded
// open — so the threshold is proven to be about the DEFAULT, not about the viewport.
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { chromium, type Browser, type Page } from 'playwright'
import { registerIsolatedBrowserSuite } from './_isolated_browser.ts'
import { FLEET_39, FLEET_39_STATS, type PresenceRecord } from './fixtures/portal_fleet_39.ts'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()
const BROWSER_TEST_TIMEOUT_MS = Number(process.env.A2A_PORTAL_BROWSER_TEST_TIMEOUT_MS ?? 30_000)
const HOST_COLLAPSE_KEY = 'a2a.portal.hostCollapse'
const SUB_EXPAND_KEY = 'a2a.portal.subExpand'
const OFFLINE_EXPAND_KEY = 'a2a.portal.offlineExpand'
const PORTAL_AGENT = 'a2a-portal'

// The ticket's acceptance number. AC-1 is asserted against this, never against a constant
// re-derived from whatever the code happens to render.
const MIN_VISIBLE_HOST_ROWS = 12

function renderedPortalHtml() {
  const marker = 'const HTML = `'
  const start = portalSource.indexOf(marker) + marker.length
  const end = portalSource.indexOf('`\n\n// ── boot', start)
  if (start < marker.length || end <= start) throw new Error('portal HTML template not found')
  const render = new Function('PORTAL_LANGCHAIN_CHANNEL', 'return `' + portalSource.slice(start, end) + '`')
  return String(render('langchain-agent'))
}

// ── expectations derived from the fixture, never hand-copied ──────────────────
const isOnline = (p: PresenceRecord) => p.ttl > 0
const primaryOf = (id: string) => { const i = id.indexOf('-sub-'); return i > 0 ? id.slice(0, i) : id }
const isSub = (p: PresenceRecord) => primaryOf(p.id) !== p.id

const HOSTS = [...new Set(FLEET_39.map(p => p.logical_host))]
const recordsPerHost = new Map(HOSTS.map(h => [h, FLEET_39.filter(p => p.logical_host === h)]))
const offlinePerHost = new Map(HOSTS.map(h => [h, FLEET_39.filter(p => p.logical_host === h && !isOnline(p))]))
const onlinePrimaries = FLEET_39.filter(p => isOnline(p) && !isSub(p))
const onlineSubsPerPrimary = new Map<string, PresenceRecord[]>()
for (const p of FLEET_39.filter(p => isOnline(p) && isSub(p))) {
  const key = primaryOf(p.id)
  onlineSubsPerPrimary.set(key, [...(onlineSubsPerPrimary.get(key) ?? []), p])
}

// Guards: if the fixture drifts, these fail before any browser assertion reads it wrong.
const browserWorker = registerIsolatedBrowserSuite(import.meta)
if (browserWorker) {
test('the 39-record fixture still has the shape the ticket was written against', () => {
  expect(FLEET_39.length).toBe(39)
  expect(new Set(FLEET_39.map(p => p.id)).size).toBe(39)
  expect(onlinePrimaries.length).toBe(14)
  expect([...onlineSubsPerPrimary.values()].reduce((n, s) => n + s.length, 0)).toBe(11)
  expect(FLEET_39.filter(p => !isOnline(p)).length).toBe(14)
  expect(HOSTS.length).toBe(4)
})
}

const fleet = {
  presence: FLEET_39,
  stats: FLEET_39_STATS,
  servers: HOSTS.map(h => ({ logical_host: h, label: h, agents: recordsPerHost.get(h)!.length, pms: 0, teams: 0 })),
  teams: [],
  activity: { agents: [], trend: [] },
  taskboard: { enabled: true, project_id: 13 },
}

type Seed = Partial<Record<'host' | 'sub' | 'offline', Record<string, boolean>>>

async function openMockPortal(page: Page, sends: Record<string, unknown>[], unexpected: string[], seed: Seed = {}) {
  page.setDefaultTimeout(8000)
  await page.addInitScript(({ seed, keys }) => {
    class MockEventSource {
      onopen: ((event: Event) => void) | null = null
      onerror: ((event: Event) => void) | null = null
      constructor() { queueMicrotask(() => this.onopen?.(new Event('open'))) }
      addEventListener() {}
      close() {}
    }
    Object.defineProperty(window, 'EventSource', { configurable: true, value: MockEventSource })
    if (seed.host) localStorage.setItem(keys.host, JSON.stringify(seed.host))
    if (seed.sub) localStorage.setItem(keys.sub, JSON.stringify(seed.sub))
    if (seed.offline) localStorage.setItem(keys.offline, JSON.stringify(seed.offline))
  }, { seed, keys: { host: HOST_COLLAPSE_KEY, sub: SUB_EXPAND_KEY, offline: OFFLINE_EXPAND_KEY } })

  await page.route('http://portal.test/**', async (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    const json = (body: unknown) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(body) })

    if (request.resourceType() === 'document') {
      await route.fulfill({ contentType: 'text/html', body: renderedPortalHtml() })
    } else if (path === '/api/portal-inbox/session') {
      // fb6c4e1 added the authenticated inbox session probe before portal initialization.
      await json({ ok: true, authorized: true })
    } else if (path === '/api/send-status') {
      await json({ send: { enabled: true, queue_enabled: true, agent_id: PORTAL_AGENT } })
    } else if (path === '/api/langchain/status') {
      await json({ langchain: { ready: false, error: 'disabled', model: '' } })
    } else if (path === '/api/fleet') {
      await json(fleet)
    } else if (path === '/api/channels') {
      await json({ channels: [{ name: 'ops', kind: 'topic', count: 2 }] })
    } else if (path.startsWith('/api/dm/') || path.startsWith('/api/channels/')) {
      await json({ messages: [] })
    } else if (path === '/api/portal-inbox/config') {
      await json({ ok: true, inbox: { agent: 'agent-1', agents: ['agent-1'] } })
    } else if (path === '/api/portal-inbox/attention/open') {
      await json({ ok: true, attention: [] })
    } else if (path === '/api/portal-inbox/counts') {
      await json({ ok: true, counts: { total: 1, unread: 1 } })
    } else if (path === '/api/portal-inbox/messages') {
      await json({ ok: true, messages: [] })
    } else if (path === '/api/send' && request.method() === 'POST') {
      sends.push(await request.postDataJSON())
      await json({ ok: true, send_id: 'send-11605-1', status: 'queued' })
    } else if (path.startsWith('/api/')) {
      unexpected.push(path)
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' })
    } else {
      await route.fulfill({ status: 204, body: '' })
    }
  })

  await page.goto('http://portal.test/')
  await waitForFleet(page)
}

function waitForFleet(page: Page) {
  return page.waitForFunction(n => document.querySelector('#agentCount')?.textContent === String(n), FLEET_39.length)
}

// "Visible without scrolling" is measured, not assumed: a row counts only when its whole
// box lies inside the #presence scroll viewport. A host-level row is anything that is not a
// sub-agent row — the host headers, the primary rows, and the offline bucket headers, i.e.
// exactly what the operator steers.
function visibleRows(page: Page) {
  return page.evaluate(() => {
    const box = document.querySelector('#presence') as HTMLElement
    const b = box.getBoundingClientRect()
    const lines = [...box.querySelectorAll('.hosthead, .buckethead, [role="listitem"]')] as HTMLElement[]
    const visible = lines.filter(el => {
      const r = el.getBoundingClientRect()
      return r.height > 0 && r.top >= b.top - 0.5 && r.bottom <= b.bottom + 0.5
    })
    const nested = (el: HTMLElement) => !!el.querySelector('.pr.sub, .pr.bucketed')
    return {
      rendered: lines.length,
      visible: visible.length,
      visibleHostLevel: visible.filter(el => !nested(el)).length,
      visiblePrimaries: visible.filter(el => el.getAttribute('role') === 'listitem' && !nested(el)).length,
    }
  })
}

function stores(page: Page) {
  return page.evaluate(keys => ({
    host: localStorage.getItem(keys.host),
    sub: localStorage.getItem(keys.sub),
    offline: localStorage.getItem(keys.offline),
  }), { host: HOST_COLLAPSE_KEY, sub: SUB_EXPAND_KEY, offline: OFFLINE_EXPAND_KEY })
}

function parsedStores(page: Page) {
  return page.evaluate(keys => ({
    host: JSON.parse(localStorage.getItem(keys.host) || '{}'),
    sub: JSON.parse(localStorage.getItem(keys.sub) || '{}'),
    offline: JSON.parse(localStorage.getItem(keys.offline) || '{}'),
  }), { host: HOST_COLLAPSE_KEY, sub: SUB_EXPAND_KEY, offline: OFFLINE_EXPAND_KEY })
}

const hostToggle = (page: Page, host: string) => page.locator(`#presence .hostgrp[data-host="${host}"] > .hosthead button.hosttoggle`)
const subToggle = (page: Page, primary: string) => page.locator(`#presence .subgrp[data-primary="${primary}"] button.subtoggle`)
const offlineToggle = (page: Page, host: string) => page.locator(`#presence .bucket[data-offline-host="${host}"] button.buckettoggle`)

if (browserWorker) {
describe('a2a portal sidebar group defaults (task 11605)', () => {
  let browser: Browser

  beforeAll(async () => { browser = await chromium.launch({ headless: true }) })
  afterAll(async () => { await browser?.close() })

  async function withPortal(
    width: number,
    height: number,
    seed: Seed,
    body: (page: Page, sends: Record<string, unknown>[], unexpected: string[]) => Promise<void>,
  ) {
    const sends: Record<string, unknown>[] = []
    const unexpected: string[] = []
    const context = await browser.newContext({ viewport: { width, height } })
    try {
      const page = await context.newPage()
      await openMockPortal(page, sends, unexpected, seed)
      await body(page, sends, unexpected)
    } finally {
      await context.close()
    }
  }

  // ── AC-1 ────────────────────────────────────────────────────────────────────
  test('expanding a launcher shows a grandchild nested beneath its named parent', async () => {
    await withPortal(1360, 900, {}, async page => {
      const node = { logical_host: 'nodeb', ttl: 90, primary_id: 'agent-1' }
      await page.route('**/api/fleet', route => route.fulfill({ json: { ...fleet, presence: [
        ...fleet.presence, { ...node, id: 'custom-child', parent_agent_id: 'agent-1' },
        { ...node, id: 'custom-grandchild', parent_agent_id: 'custom-child' },
      ] } }))
      await page.reload()
      const group = page.locator('#presence .subgrp[data-primary="agent-1"]')
      await group.waitFor()
      expect(await group.locator('[data-agent="custom-child"]').count()).toBe(0)
      await group.locator('[data-sub-toggle]').click()
      await group.locator('[data-agent="custom-grandchild"]').waitFor()
      const children = group.locator(':scope > .subrows')
      expect(await children.locator(':scope > .agent-item > [data-agent="custom-child"]').count()).toBe(1)
      expect(await children.locator(':scope > .agent-item > [data-agent="agent-1-sub-triage"]').count()).toBe(1)
      expect(await children.locator(':scope > .subrows > .agent-item > [data-agent="custom-grandchild"]').count()).toBe(1)
      await group.locator('[data-sub-toggle]').click()
      expect(await group.locator('[data-agent="custom-grandchild"]').count()).toBe(0)
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('AC-1: a fresh profile at 900px shows at least 12 host rows without scrolling', async () => {
    await withPortal(1360, 900, {}, async (page, sends, unexpected) => {
      // "Fresh profile" is asserted, not assumed: the defaults are defaults, so rendering
      // collapsed must not have written a single byte of group state.
      expect(await stores(page)).toEqual({ host: null, sub: null, offline: null })

      const collapsed = await visibleRows(page)
      // The ticket, asserted first so a regression reds THIS line and not a proxy for it.
      expect(collapsed.visibleHostLevel).toBeGreaterThanOrEqual(MIN_VISIBLE_HOST_ROWS)
      expect(collapsed.rendered).toBe(HOSTS.length + onlinePrimaries.length + HOSTS.length)
      // Every visible line is a host-level line: no sub-agent row is competing for the space.
      expect(collapsed.visible).toBe(collapsed.visibleHostLevel)

      // The contrast that makes this test load-bearing. Same viewport, same fleet, same
      // code — only the sub-agent groups are seeded open, and the AC stops being met.
      const seeded = Object.fromEntries([...onlineSubsPerPrimary.keys()].map(k => [k, true]))
      await page.evaluate(({ key, seeded }) => {
        localStorage.setItem(key, JSON.stringify(seeded))
        renderPresenceList()
      }, { key: SUB_EXPAND_KEY, seeded })
      const expanded = await visibleRows(page)
      expect(expanded.rendered).toBe(collapsed.rendered + 11)
      expect(expanded.visibleHostLevel).toBeLessThan(MIN_VISIBLE_HOST_ROWS)
      expect(collapsed.visibleHostLevel).toBeGreaterThan(expanded.visibleHostLevel)

      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  // ── AC-2 ────────────────────────────────────────────────────────────────────
  test('AC-2: collapsed groups contribute ZERO sub-agent and offline rows, counted as nodes', async () => {
    await withPortal(1360, 900, {}, async (page, sends, unexpected) => {
      // Nodes, not visibility: a display:none row would still be counted by every line here.
      const counts = await page.evaluate(() => ({
        listitems: document.querySelectorAll('#presence [role="listitem"]').length,
        subRows: document.querySelectorAll('#presence .pr.sub').length,
        bucketRows: document.querySelectorAll('#presence .pr.bucketed').length,
        subContainers: document.querySelectorAll('#presence .subrows').length,
        subChildren: [...document.querySelectorAll('#presence .subrows')].reduce((n, el) => n + el.children.length, 0),
        bucketContainers: document.querySelectorAll('#presence .bucketrows').length,
        bucketChildren: [...document.querySelectorAll('#presence .bucketrows')].reduce((n, el) => n + el.children.length, 0),
      }))
      // Exactly the online primaries materialise; the other 25 records are not in the DOM.
      expect(counts.listitems).toBe(onlinePrimaries.length)
      expect(counts.subRows).toBe(0)
      expect(counts.bucketRows).toBe(0)
      expect(counts.subChildren).toBe(0)
      expect(counts.bucketChildren).toBe(0)
      // The aria-controls targets still exist, so the ARIA relationships stay valid.
      expect(counts.subContainers).toBe(onlineSubsPerPrimary.size)
      expect(counts.bucketContainers).toBe(HOSTS.length)

      // Expanding one primary materialises exactly its own sub-agents and nobody else's.
      const primary = 'agent-code-reviewer'
      const subs = onlineSubsPerPrimary.get(primary)!
      await subToggle(page, primary).click()
      expect(await page.locator(`#presence .subgrp[data-primary="${primary}"] .pr.sub`).count()).toBe(subs.length)
      expect(await page.locator('#presence .pr.sub').count()).toBe(subs.length)
      for (const sub of subs) expect(await page.locator(`#presence button[data-agent="${sub.id}"]`).count()).toBe(1)

      // Expanding one offline bucket materialises exactly that host's offline records.
      await offlineToggle(page, 'nodeb').click()
      expect(await page.locator('#presence .bucket[data-offline-host="nodeb"] .pr.bucketed').count())
        .toBe(offlinePerHost.get('nodeb')!.length)
      expect(await page.locator('#presence .pr.bucketed').count()).toBe(offlinePerHost.get('nodeb')!.length)

      // Collapsing the whole host withdraws all of it again — headers, containers and rows.
      await hostToggle(page, 'nodeb').click()
      const after = await page.evaluate(() => {
        const g = document.querySelector('#presence .hostgrp[data-host="nodeb"]')!
        return {
          listitems: g.querySelectorAll('[role="listitem"]').length,
          rowsChildren: g.querySelector('.hostrows')!.children.length,
          subtoggles: g.querySelectorAll('.subtoggle').length,
          buckets: g.querySelectorAll('.bucket').length,
        }
      })
      expect(after).toEqual({ listitems: 0, rowsChildren: 0, subtoggles: 0, buckets: 0 })

      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  // ── AC-3 ────────────────────────────────────────────────────────────────────
  test('AC-3: every collapsed header states exactly how many records it is hiding', async () => {
    await withPortal(1360, 900, {}, async (page, sends, unexpected) => {
      const read = () => page.evaluate(() => ({
        hosts: [...document.querySelectorAll('#presence .hostgrp')].map(g => [
          g.getAttribute('data-host'), Number(g.querySelector('.hosthead .hostcount')?.getAttribute('data-count')),
          (g.querySelector('.hosthead .hostcount') as HTMLElement | null)?.textContent,
        ] as [string, number, string | undefined]),
        subs: [...document.querySelectorAll('#presence .subgrp')].map(g => [
          g.getAttribute('data-primary'), Number(g.querySelector('.subtoggle .subcount')?.getAttribute('data-count')),
          (g.querySelector('.subtoggle .subcount') as HTMLElement | null)?.textContent,
        ] as [string, number, string | undefined]),
        buckets: [...document.querySelectorAll('#presence .bucket')].map(g => [
          g.getAttribute('data-offline-host'), Number(g.querySelector('.bucketcount')?.getAttribute('data-count')),
          (g.querySelector('.bucketcount') as HTMLElement | null)?.textContent,
        ] as [string, number, string | undefined]),
      }))

      const shown = await read()
      // Sub-agent counts: one collapsed group per primary that actually has live sub-agents.
      expect(shown.subs.length).toBe(onlineSubsPerPrimary.size)
      for (const [primary, count, text] of shown.subs) {
        expect(count).toBe(onlineSubsPerPrimary.get(primary)!.length)
        expect(text).toBe(String(count))
      }
      // Offline bucket counts: one per host with offline records.
      expect(shown.buckets.map(b => b[0]).sort()).toEqual([...HOSTS].sort())
      for (const [host, count, text] of shown.buckets) {
        expect(count).toBe(offlinePerHost.get(host)!.length)
        expect(text).toBe(String(count))
      }
      // Host counts: every record in the host, which is what a collapsed host hides.
      for (const [host, count, text] of shown.hosts) {
        expect(count).toBe(recordsPerHost.get(host)!.length)
        expect(text).toBe(String(count))
      }
      // The partition invariant: a record is in exactly one group, so the host count is the
      // primary rows plus every sub-agent count plus the offline count. A count that drifts
      // from the rows it stands for breaks this line even if it looks plausible on its own.
      for (const host of HOSTS) {
        const primaries = onlinePrimaries.filter(p => p.logical_host === host).length
        const subs = [...onlineSubsPerPrimary.entries()]
          .filter(([, list]) => list[0].logical_host === host)
          .reduce((n, [, list]) => n + list.length, 0)
        const offline = offlinePerHost.get(host)!.length
        const headerCount = shown.hosts.find(h => h[0] === host)![1]
        expect(primaries + subs + offline).toBe(headerCount)
      }
      expect(shown.hosts.reduce((n, h) => n + h[1], 0)).toBe(FLEET_39.length)

      // The count is the number of rows that appear on expansion — checked by expanding.
      for (const [primary, count] of shown.subs) {
        await subToggle(page, primary).click()
        expect(await page.locator(`#presence .subgrp[data-primary="${primary}"] .pr.sub`).count()).toBe(count)
        await subToggle(page, primary).click()
      }
      for (const [host, count] of shown.buckets) {
        await offlineToggle(page, host).click()
        expect(await page.locator(`#presence .bucket[data-offline-host="${host}"] .pr.bucketed`).count()).toBe(count)
        await offlineToggle(page, host).click()
      }

      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  // ── AC-4 ────────────────────────────────────────────────────────────────────
  test('AC-4: one expanded group survives a reload while the others stay collapsed', async () => {
    await withPortal(1360, 900, {}, async (page, sends, unexpected) => {
      // Hosts default open, so "one host expanded, the rest collapsed" is reached by
      // collapsing the rest — the store then names only the deviations.
      for (const host of HOSTS.filter(h => h !== 'nodeb')) await hostToggle(page, host).click()
      // One primary's sub-agents and one host's offline bucket opened against their default.
      await subToggle(page, 'agent-1').click()
      await offlineToggle(page, 'nodeb').click()

      const before = await parsedStores(page)
      expect(before.host).toEqual({ nodea: true, nodec: true, west: true })
      expect(before.sub).toEqual({ 'agent-1': true })
      expect(before.offline).toEqual({ nodeb: true })

      await page.reload()
      await waitForFleet(page)

      expect(await hostToggle(page, 'nodeb').getAttribute('aria-expanded')).toBe('true')
      for (const host of HOSTS.filter(h => h !== 'nodeb')) {
        expect(await hostToggle(page, host).getAttribute('aria-expanded')).toBe('false')
        expect(await page.locator(`#presence .hostgrp[data-host="${host}"] [role="listitem"]`).count()).toBe(0)
      }
      expect(await subToggle(page, 'agent-1').getAttribute('aria-expanded')).toBe('true')
      expect(await page.locator('#presence .subgrp[data-primary="agent-1"] .pr.sub').count())
        .toBe(onlineSubsPerPrimary.get('agent-1')!.length)
      for (const primary of [...onlineSubsPerPrimary.keys()].filter(k => k !== 'agent-1')) {
        const toggle = subToggle(page, primary)
        // Only nodeb is expanded, so only its sub-groups are in the DOM at all.
        if (await toggle.count()) expect(await toggle.getAttribute('aria-expanded')).toBe('false')
      }
      expect(await offlineToggle(page, 'nodeb').getAttribute('aria-expanded')).toBe('true')
      expect(await page.locator('#presence .bucket[data-offline-host="nodeb"] .pr.bucketed').count())
        .toBe(offlinePerHost.get('nodeb')!.length)
      expect(await parsedStores(page)).toEqual(before)

      // Returning a group to its default DELETES the key rather than storing the opposite.
      await subToggle(page, 'agent-1').click()
      await offlineToggle(page, 'nodeb').click()
      const restored = await parsedStores(page)
      expect(restored.sub).toEqual({})
      expect(restored.offline).toEqual({})

      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  // ── the filterFn seam ───────────────────────────────────────────────────────
  test('the filterFn seam narrows the list, expands it, writes nothing, and fails open', async () => {
    await withPortal(1360, 900, {}, async (page, sends, unexpected) => {
      expect(await page.locator('#agentCount').textContent()).toBe(String(FLEET_39.length))

      // A filter that matches only sub-agents must still SHOW them: a narrowed list renders
      // fully expanded, otherwise the match would sit inside a collapsed-by-default group.
      const matched = await page.evaluate(() => {
        setPresenceFilter(p => String(p.id).includes('-sub-'))
        return {
          agents: document.querySelectorAll('#presence button[data-agent]').length,
          // Primaries filtered out still get their label row, so the operator can see whose
          // sub-agent a match is; those placeholders are not presence records.
          placeholders: document.querySelectorAll('#presence .pr.placeholder').length,
        }
      })
      const subCount = FLEET_39.filter(isSub).length
      expect(subCount).toBe(20)
      expect(matched.agents).toBe(subCount)
      expect(matched.placeholders).toBe(onlineSubsPerPrimary.size)
      expect(await page.locator('#agentCount').textContent()).toBe(`${subCount} of ${FLEET_39.length}`)
      // Auto-expansion is a render decision only — no group state was written.
      expect(await stores(page)).toEqual({ host: null, sub: null, offline: null })

      // Clearing the seam restores the collapsed defaults exactly.
      await page.evaluate(() => { setPresenceFilter(null) })
      expect(await page.locator('#presence [role="listitem"]').count()).toBe(onlinePrimaries.length)
      expect(await page.locator('#agentCount').textContent()).toBe(String(FLEET_39.length))
      expect(await page.evaluate(() => getPresenceFilter())).toBeNull()

      // A predicate that throws must not cost the operator their fleet view: the filter is
      // abandoned and every record is shown, rather than the sidebar emptying itself.
      const afterThrow = await page.evaluate(() => {
        setPresenceFilter(() => { throw new Error('bad predicate') })
        return {
          listitems: document.querySelectorAll('#presence [role="listitem"]').length,
          count: document.querySelector('#agentCount')?.textContent,
        }
      })
      expect(afterThrow.listitems).toBe(FLEET_39.length)
      expect(afterThrow.count).toBe(`${FLEET_39.length} of ${FLEET_39.length}`)

      // There is deliberately no filter UI: the seam ships without a surface.
      expect(await page.locator('#presenceFilter, [data-presence-filter]').count()).toBe(0)

      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })
  }, BROWSER_TEST_TIMEOUT_MS)

  test('no group toggle ever opens a DM, and none of them overflow at 390 pixels', async () => {
    await withPortal(1360, 900, {}, async (page, sends, unexpected) => {
      const before = await page.locator('#sendTo').inputValue()
      await subToggle(page, 'agent-code-reviewer').click()
      await offlineToggle(page, 'nodea').click()
      await subToggle(page, 'agent-code-reviewer').locator('.chev').click()
      await offlineToggle(page, 'nodea').locator('.chev').click()
      expect(await page.locator('#sendTo').inputValue()).toBe(before)
      expect(await page.locator('#presence [aria-current="page"]').count()).toBe(0)
      expect(sends).toEqual([])
      expect(unexpected).toEqual([])
    })

    await withPortal(390, 844, {}, async (page, sends, unexpected) => {
      await page.locator('#navBtn').click()
      await subToggle(page, 'agent-code-reviewer').click()
      await offlineToggle(page, 'nodea').click()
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
