import { expect, test } from 'bun:test'
import { chromium, type Page } from 'playwright'
import { registerIsolatedBrowserSuite } from './_isolated_browser.ts'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()
const BROWSER_TEST_TIMEOUT_MS = Number(process.env.A2A_PORTAL_BROWSER_TEST_TIMEOUT_MS ?? 30_000)

function renderedPortalHtml() {
  const marker = 'const HTML = `'
  const start = portalSource.indexOf(marker) + marker.length
  const end = portalSource.indexOf('`\n\n// ── boot', start)
  if (start < marker.length || end <= start) throw new Error('portal HTML template not found')
  const render = new Function('PORTAL_LANGCHAIN_CHANNEL', 'return `' + portalSource.slice(start, end) + '`')
  return String(render('langchain-agent'))
}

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
    servers: 3,
    online_agents: 6,
    offline_agents: 1,
    available_workers: 4,
    busy_workers: 1,
    active_jobs: 1,
    unknown_capacity_workers: 0,
    pms: 1,
    teams: 1,
    unmapped: 0,
    messages: 12,
    active_agents: 5,
    open_tasks: 2,
    done_tasks: 3,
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

async function openMockPortal(page: Page, sends: Record<string, unknown>[], unexpected: string[]) {
  await page.addInitScript(() => {
    class MockEventSource {
      onopen: ((event: Event) => void) | null = null
      onerror: ((event: Event) => void) | null = null
      constructor() { queueMicrotask(() => this.onopen?.(new Event('open'))) }
      addEventListener() {}
      close() {}
    }
    Object.defineProperty(window, 'EventSource', { configurable: true, value: MockEventSource })
  })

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
      await json({ ok: true, messages: [{ env_id: 'm-1', sender: 'agent-1', type: 'msg', body: 'ready', ts: Date.now(), read: false }] })
    } else if (path === '/api/send' && request.method() === 'POST') {
      sends.push(await request.postDataJSON())
      await json({ ok: true, send_id: 'send-browser-1', status: 'queued' })
    } else if (path.startsWith('/api/')) {
      unexpected.push(path)
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' })
    } else {
      await route.fulfill({ status: 204, body: '' })
    }
  })

  await page.goto('http://portal.test/')
  await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '7')
}

async function waitForValue(page: Page, selector: string, expected: string) {
  await page.waitForFunction(
    ({ selector, expected }) => (document.querySelector(selector) as HTMLInputElement | null)?.value === expected,
    { selector, expected },
  )
}

async function expectNoHorizontalOverflow(page: Page) {
  const size = await page.evaluate(() => ({
    viewport: window.innerWidth,
    document: document.documentElement.scrollWidth,
    body: document.body.scrollWidth,
  }))
  expect(size.document).toBeLessThanOrEqual(size.viewport)
  expect(size.body).toBeLessThanOrEqual(size.viewport)
}

if (registerIsolatedBrowserSuite(import.meta)) {
test('supports desktop and 390-pixel sidebar behavior with mocked portal APIs', async () => {
  const browser = await chromium.launch({ headless: true })
  const sends: Record<string, unknown>[] = []
  const unexpected: string[] = []
  const pageErrors: string[] = []

  try {
    const desktop = await browser.newContext({ viewport: { width: 1360, height: 840 } })
    const page = await desktop.newPage()
    page.on('pageerror', error => pageErrors.push(error.message))
    await openMockPortal(page, sends, unexpected)

    const fleetButton = page.locator('#homeBtn')
    const inboxButton = page.locator('#openInboxBtn')
    expect(await fleetButton.getAttribute('aria-current')).toBe('page')
    expect(await inboxButton.getAttribute('aria-current')).toBeNull()
    expect(await page.locator('.side .dash-card').count()).toBe(0)
    expect(await page.locator('#msgs .dash-card').count()).toBe(13)

    await page.locator('#agentSearch').fill('nodea reviewer idle')
    await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '1 of 7')
    const result = page.locator('#presence button[data-agent]')
    expect(await result.count()).toBe(1)
    expect(await result.getAttribute('data-agent')).toBe('agent-code-reviewer')
    expect(await result.evaluate(element => element.parentElement?.getAttribute('role'))).toBe('listitem')
    await result.focus()
    expect(await page.evaluate(() => document.activeElement?.getAttribute('data-agent'))).toBe('agent-code-reviewer')
    await result.press('Enter')
    await waitForValue(page, '#sendTo', '@agent-code-reviewer')
    expect(await result.getAttribute('aria-current')).toBe('page')
    expect(await fleetButton.getAttribute('aria-current')).toBeNull()
    expect(await inboxButton.getAttribute('aria-current')).toBeNull()

    await page.locator('#sendBody').fill('Keyboard-selected recipient')
    await page.locator('#sendBtn').click()
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends).toEqual([{
      to: '@agent-code-reviewer',
      type: 'request',
      send_mode: 'chat',
      direct_encryption: 'off',
      body: 'Keyboard-selected recipient',
    }])
    expect(await page.locator('#sendBody').inputValue()).toBe('')

    await inboxButton.click()
    await page.locator('#ibAgent').waitFor()
    expect(await result.getAttribute('aria-current')).toBeNull()
    expect(await inboxButton.getAttribute('aria-current')).toBe('page')
    expect(await fleetButton.getAttribute('aria-current')).toBeNull()
    expect(await page.locator('#sendTo').inputValue()).toBe('@agent-1')
    await page.locator('#ibAgent').selectOption('agent-2')
    await waitForValue(page, '#sendTo', '@agent-2')

    await fleetButton.click()
    expect(await fleetButton.getAttribute('aria-current')).toBe('page')
    expect(await inboxButton.getAttribute('aria-current')).toBeNull()
    await desktop.close()

    const mobile = await browser.newContext({ viewport: { width: 390, height: 844 } })
    const mobilePage = await mobile.newPage()
    mobilePage.on('pageerror', error => pageErrors.push(error.message))
    await openMockPortal(mobilePage, sends, unexpected)
    expect(await mobilePage.evaluate(() => window.innerWidth)).toBe(390)

    const navButton = mobilePage.locator('#navBtn')
    expect(await mobilePage.locator('.side').getAttribute('inert')).not.toBeNull()
    await mobilePage.keyboard.press('Tab')
    expect(await mobilePage.evaluate(() => document.activeElement?.id)).toBe('navBtn')
    await navButton.click()
    expect(await mobilePage.locator('.side').getAttribute('inert')).toBeNull()
    expect(await navButton.getAttribute('aria-expanded')).toBe('true')
    expect(await mobilePage.locator('body').evaluate(body => body.classList.contains('nav-open'))).toBe(true)
    await expectNoHorizontalOverflow(mobilePage)

    await mobilePage.locator('#agentSearch').fill('nodea reviewer idle')
    await mobilePage.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '1 of 7')
    const mobileResult = mobilePage.locator('#presence button[data-agent]')
    await mobileResult.focus()
    await mobileResult.press('Space')
    await waitForValue(mobilePage, '#sendTo', '@agent-code-reviewer')
    expect(await navButton.getAttribute('aria-expanded')).toBe('false')
    expect(await mobilePage.locator('body').evaluate(body => body.classList.contains('nav-open'))).toBe(false)
    expect(await mobilePage.locator('.side').getAttribute('inert')).not.toBeNull()
    expect(await mobilePage.evaluate(() => document.activeElement?.id)).toBe('navBtn')
    expect(await mobilePage.locator('#presence button[data-agent="agent-code-reviewer"]').getAttribute('aria-current')).toBe('page')

    await navButton.click()
    await mobilePage.locator('#openInboxBtn').click()
    await mobilePage.locator('#ibAgent').waitFor()
    expect(await navButton.getAttribute('aria-expanded')).toBe('false')
    expect(await mobilePage.locator('#presence button[data-agent="agent-code-reviewer"]').getAttribute('aria-current')).toBeNull()
    expect(await mobilePage.locator('#openInboxBtn').getAttribute('aria-current')).toBe('page')

    await navButton.click()
    await mobilePage.locator('#homeBtn').click()
    expect(await navButton.getAttribute('aria-expanded')).toBe('false')
    expect(await mobilePage.locator('#homeBtn').getAttribute('aria-current')).toBe('page')
    await expectNoHorizontalOverflow(mobilePage)
    await mobile.close()

    expect(unexpected).toEqual([])
    expect(pageErrors).toEqual([])
  } finally {
    await browser.close()
  }
}, BROWSER_TEST_TIMEOUT_MS)
}
