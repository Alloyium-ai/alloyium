// Rendered-layout acceptance for the portal composer (taskboard 11602 / T1 and 11603 / T2).
//
// Runs in the full PR gate with Playwright Chromium and mocked APIs. Local command:
//   bun test tests/a2a_portal_composer.browser.test.ts
// The browser-free half of these guarantees lives in tests/a2a_portal_composer.test.ts.
import { afterAll, expect, test } from 'bun:test'
import { chromium, devices, type Browser, type BrowserContextOptions, type Page } from 'playwright'
import { registerIsolatedBrowserSuite } from './_isolated_browser.ts'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()
const BROWSER_TEST_TIMEOUT_MS = Number(process.env.A2A_PORTAL_BROWSER_TEST_TIMEOUT_MS ?? 60_000)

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
]

const fleet = {
  presence,
  stats: {
    servers: 1, online_agents: 2, offline_agents: 0, available_workers: 1, busy_workers: 0, active_jobs: 0,
    unknown_capacity_workers: 0, pms: 1, teams: 0, unmapped: 0, messages: 2, active_agents: 2, open_tasks: 0, done_tasks: 0,
  },
  servers: [{ logical_host: 'nodeb', label: 'nodeb', agents: 2, pms: 1, teams: 0 }],
  teams: [],
  activity: { agents: [], trend: [] },
  taskboard: { enabled: false, project_id: 13 },
}

async function openMockPortal(page: Page, sends: Record<string, unknown>[]) {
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
    const path = new URL(request.url()).pathname
    const json = (body: unknown) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(body) })
    if (request.resourceType() === 'document') await route.fulfill({ contentType: 'text/html', body: renderedPortalHtml() })
    else if (path === '/api/send-status') await json({ send: { enabled: true, queue_enabled: true, agent_id: 'a2a-portal' } })
    else if (path === '/api/langchain/status') await json({ langchain: { ready: false, error: 'disabled', model: '' } })
    else if (path === '/api/fleet') await json(fleet)
    else if (path === '/api/channels') await json({ channels: [{ name: 'ops', kind: 'topic', count: 2 }] })
    else if (path.startsWith('/api/dm/') || path.startsWith('/api/channels/')) await json({ messages: [] })
    else if (path === '/api/portal-inbox/config') await json({ ok: true, inbox: { agent: 'agent-1', agents: ['agent-1'] } })
    else if (path === '/api/portal-inbox/attention/open') await json({ ok: true, attention: [] })
    else if (path === '/api/portal-inbox/counts') await json({ ok: true, counts: { total: 0, unread: 0 } })
    else if (path === '/api/portal-inbox/messages') await json({ ok: true, messages: [] })
    else if (path === '/api/send' && request.method() === 'POST') {
      sends.push(await request.postDataJSON())
      await json({ ok: true, send_id: 'send-composer-1', status: 'queued' })
    } else if (path.startsWith('/api/')) await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' })
    else await route.fulfill({ status: 204, body: '' })
  })
  await page.goto('http://portal.test/')
  await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '2')
}

type ComposerMetrics = {
  viewport: number; side: number; main: number; composerOverflow: number; textarea: number
  sendRight: number; mainRight: number; documentOverflow: number
}

async function measureComposer(page: Page): Promise<ComposerMetrics> {
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))))
  return page.evaluate(() => {
    const round = (n: number) => Math.round(n * 100) / 100
    const pick = (selector: string) => document.querySelector(selector) as HTMLElement
    const composer = pick('.composer'), main = pick('.main').getBoundingClientRect()
    return {
      viewport: window.innerWidth,
      side: round(pick('.side').getBoundingClientRect().width),
      main: round(main.width),
      composerOverflow: round(composer.scrollWidth - composer.clientWidth),
      textarea: round(pick('#sendBody').getBoundingClientRect().width),
      sendRight: round(pick('#sendBtn').getBoundingClientRect().right),
      mainRight: round(main.right),
      documentOverflow: document.documentElement.scrollWidth - window.innerWidth,
    }
  })
}

function expectComposerFits(metrics: ComposerMetrics) {
  const where = 'viewport ' + metrics.viewport + 'px (main ' + metrics.main + 'px)'
  expect(metrics.composerOverflow, where + ' composer overflow').toBe(0)
  expect(metrics.documentOverflow, where + ' document overflow').toBeLessThanOrEqual(0)
  expect(metrics.sendRight, where + ' Send right edge past main').toBeLessThanOrEqual(metrics.mainRight)
  expect(metrics.textarea, where + ' textarea width').toBeGreaterThan(0)
}

async function sweep(page: Page, widths: number[]) {
  const rows: ComposerMetrics[] = []
  for (const width of widths) {
    await page.setViewportSize({ width, height: 900 })
    rows.push(await measureComposer(page))
  }
  return rows
}

// Every width the portal is expected to survive, plus the exact boundaries of the layouts:
// 760/761 (mobile media query), 900/901 (container query), and the band that used to overflow.
const SWEEP = [320, 360, 375, 390, 414, 480, 600, 660, 700, 760, 761, 800, 900, 901, 976, 977, 1000,
  1024, 1080, 1081, 1100, 1152, 1200, 1216, 1217, 1280, 1366, 1440, 1600, 1920, 2560]

let browser: Browser | null = null
async function withPage<T>(run: (page: Page, sends: Record<string, unknown>[]) => Promise<T>, seedSidebarWidth?: number,
  viewport = { width: 1360, height: 900 }, options: BrowserContextOptions = {}): Promise<T> {
  browser ??= await chromium.launch({ headless: true })
  const context = await browser.newContext({ ...options, viewport, hasTouch: viewport.width <= 760 })
  const page = await context.newPage()
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  if (seedSidebarWidth) await page.addInitScript(width => { localStorage.setItem('a2a.portal.sidebarWidth', String(width)) }, seedSidebarWidth)
  const sends: Record<string, unknown>[] = []
  try {
    await openMockPortal(page, sends)
    const out = await run(page, sends)
    expect(errors).toEqual([])
    return out
  } finally {
    await context.close()
  }
}

if (registerIsolatedBrowserSuite(import.meta)) {
// Exercise the normal conversation and Markdown renderers with real layout, including
// a long unbroken identifier and a preformatted line wider than a phone.
for (const viewport of [{width: 320, height: 568}, {width: 390, height: 844}, {width: 1360, height: 900}]) {
  test('reading sizes, wrapping and reachable actions at ' + viewport.width + 'px', async () => {
    await withPage(async page => {
      const mobile = viewport.width <= 760
      const long = 'Preview' + 'MobileConversationReadability'.repeat(4)
      const messages = [
        { id: 'text', from: 'agent-1', body: 'The preview is ready for review.\n' + long,
          rendered_body: '### Release notes\n\nThe `preview` build is ready. You can now swipe right from the left edge to open the sidebar.\n\n~~~\nconst panel = document.querySelector("#composeSettings")\n~~~',
          type: 'reply', t: 1700000000000 },
        { id: 'json', from: 'agent-1', body: JSON.stringify({ build: long }), type: 'msg', t: 1700000000000 },
      ]
      await page.route('**/api/dm/agent-1*', route => route.fulfill({ json: { messages } }))
      const font = (selector: string) => page.locator(selector).first().evaluate(el => getComputedStyle(el).fontSize)
      const checkAction = async (selector: string) => {
        const control = page.locator(selector)
        await control.click({ trial: true, timeout: 3000 })
        const box = (await control.boundingBox())!
        expect(box.x, selector).toBeGreaterThanOrEqual(0)
        expect(box.x + box.width, selector).toBeLessThanOrEqual(viewport.width)
        expect(box.y, selector).toBeGreaterThanOrEqual(0)
        expect(box.y + box.height, selector).toBeLessThanOrEqual(viewport.height)
        if (mobile) expect(box.height, selector).toBeGreaterThanOrEqual(44)
      }
      const noOverflow = async (selector: string) => {
        const over = await page.locator(selector).evaluateAll(nodes =>
          nodes.map(el => el.scrollWidth - el.clientWidth))
        expect(over.length, selector).toBeGreaterThan(0)
        expect(Math.max(...over), selector).toBeLessThanOrEqual(1)
      }
      if (mobile) await page.locator('#navBtn').click()
      await page.locator('[data-agent="agent-1"]').click()
      await page.locator('#msgs .body.code').waitFor({ timeout: 4000 })
      const sizes = {
        plain: await font('[data-mid="text"] .body'), code: await font('.body.code'),
        composer: await font('#sendBody'), timestamp: await font('.mh .ts'), summary: await font('#deliverySummary'),
      }
      console.log('Reading sizes ' + viewport.width, JSON.stringify(sizes))
      expect(sizes).toEqual(mobile
        ? { plain: '18px', code: '16px', composer: '18px', timestamp: '14px', summary: '14px' }
        : { plain: '14px', code: '12px', composer: '16px', timestamp: '11px', summary: '12px' })
      await noOverflow('#msgs, .body, .mh')
      await page.locator('#renderOutput').check()
      expect(await font('.rendered p')).toBe(mobile ? '18px' : '13px')
      expect(await font('.rendered p code')).toBe(mobile ? '16px' : '12px')
      expect(await font('.rendered pre code')).toBe(mobile ? '16px' : '12px')
      if (mobile) {
        expect(await page.locator('.rendered p').evaluate(el => el.clientHeight > parseFloat(getComputedStyle(el).lineHeight))).toBe(true)
        await noOverflow('.rendered p, .rendered pre')
      }
      await noOverflow('#msgs, .composer, .top')
      const body = page.locator('#sendBody')
      await body.fill('Review the preview and send a short update.')
      if (mobile) {
        expect(await body.evaluate(el => el.clientHeight > 44 && el.scrollWidth <= el.clientWidth)).toBe(true)
      }
      await checkAction('#sendBtn')
      await checkAction('#composerOpts')
      const dir = process.env.A2A_PORTAL_SCREENSHOT_DIR
      if (dir) await page.screenshot({path: dir + '/reading-' + viewport.width + '.png', animations: 'disabled'})
      await page.locator('#composerOpts').click()
      if (mobile) expect(await font('#deliveryHint')).toBe('14px')
      for (const selector of ['#sendTo', '#sendType', '#sendMode', '#sendEncryption', '#resetContextBtn', '#sendBtn']) {
        await checkAction(selector)
      }
      await noOverflow('.compose-settings, .composer')
      await page.locator('#composerOpts').click()
      expect(await body.inputValue()).toBe('Review the preview and send a short update.')
      expectComposerFits(await measureComposer(page))
      if (mobile) {
        await page.route('**/api/portal-inbox/session', route => route.fulfill({json: { authorized: true }}))
        await page.route('**/api/portal-inbox/messages*', route => route.fulfill({json: { messages: [
          { sender: 'reviewer', env_id: 'sample', ts: 1700000000000, thread: long, body: 'The preview is ready. ' + long },
        ] }}))
        await page.route('**/api/fleet', route => route.fulfill({json: {
          ...fleet, launch_parents: ['agent-1'], launch_workspace: 'Preview',
        }}))
        await page.reload()
        await page.waitForFunction(portalReady)
        await page.locator('#navBtn').click()
        await page.locator('#openInboxBtn').click()
        await page.locator('.ibbody').waitFor({timeout: 4000})
        expect(await font('.ibbody')).toBe('18px')
        await noOverflow('#msgs, .ibmsg, .ibbody, .attnmeta')
        await checkAction('#ibApply')
        await checkAction('[data-ib-action="archive"]')

        // The hotfix forward-port adds these controls independently of typography.
        if (portalSource.includes('id="themeButton"')) {
          await page.locator('#navBtn').click()
          await page.locator('[data-agent="agent-1"]').click()
          await checkAction('#themeButton')
          for (const theme of ['dark', 'light']) {
            await page.locator('#themeButton').click()
            await page.locator('[data-theme-choice="' + theme + '"]').click()
            expect(await page.locator('html').getAttribute('data-theme')).toBe(theme)
            expect(await font('#sendBody')).toBe('18px')
            const textColor = await page.locator('body').evaluate(el => getComputedStyle(el).color)
            for (const selector of ['#sendBody', '#composerOpts', '#deliverySummary', '.rendered code']) {
              expect(await page.locator(selector).first().evaluate(el => getComputedStyle(el).color), selector).toBe(textColor)
            }
          }
          await checkAction('#openChildLaunch')
          await page.locator('#openChildLaunch').click()
          expect(await font('#childLaunchTask')).toBe('18px')
          await checkAction('#closeChildLaunch')
          await noOverflow('#childLaunchDialog, #childLaunchForm, .top')
          await page.locator('#closeChildLaunch').click()
          expect(await page.locator('#childLaunchDialog').isVisible()).toBe(false)
          if (dir) await page.screenshot({path: dir + '/light-' + viewport.width + '.png', animations: 'disabled'})
        }
      }
    }, undefined, viewport)
  }, BROWSER_TEST_TIMEOUT_MS)
}

test('agent chat keeps the recipient visible while editing delivery settings', async () => {
  for (const viewport of [PHONE, { width: 1280, height: 800 }]) {
    await withPage(async page => {
      const capture = async (state: string) => {
        const dir = process.env.A2A_PORTAL_SCREENSHOT_DIR
        if (dir) await page.screenshot({ path: dir + '/portal-' + viewport.width + '-' + state + '.png', animations: 'disabled' })
      }
      if (viewport === PHONE) {
        await page.locator('#navBtn').click()
        await page.waitForFunction(() => document.querySelector('.side')!.getBoundingClientRect().left >= -0.1)
        await capture('drawer')
      }
      await page.locator('[data-agent="agent-1"]').click()
      await page.waitForFunction(() => document.querySelector('#coptsTarget')?.textContent === '@agent-1')
      await page.locator('#sendBody').fill('What changed in the latest release?')
      await page.waitForFunction(() => document.querySelector('#msgs')?.textContent !== 'Loading messages…')
      await capture('draft')
      await page.locator('#composerOpts').click()
      expect(await page.locator('#sendTo').inputValue()).toBe('@agent-1')
      expect(await page.locator('#sendBody').evaluate(el => el.clientHeight >= el.scrollHeight)).toBe(true)
      await capture('settings')
    }, undefined, viewport)
  }
}, BROWSER_TEST_TIMEOUT_MS)

test('switching while history is loading binds the new recipient and ignores late replies', async () => {
  await withPage(async page => {
    let release!: () => void
    const held = new Promise<void>(resolve => { release = resolve })
    await page.route('**/api/dm/agent-1*', async route => {
      await held
      await route.fulfill({ json: { messages: [] } })
    })
    const firstRequest = page.waitForRequest('**/api/dm/agent-1*')
    await page.locator('[data-agent="agent-1"]').click()
    await firstRequest
    expect(await page.locator('#sendTo').inputValue()).toBe('@agent-1')
    await page.locator('[data-ch="ops"]').click()
    expect(await page.locator('#sendTo').inputValue()).toBe('#ops')
    const done = page.waitForResponse('**/api/dm/agent-1*')
    release()
    await (await done).finished()
    await measureComposer(page)
    expect(await page.locator('#coptsTarget').textContent()).toBe('#ops')
    expect(await page.locator('#title').textContent()).toBe('# ops')
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('desktop starts with a compact composer and can switch agents from the rail', async () => {
  await withPage(async page => {
    expect(await page.locator('#composerOpts').isVisible()).toBe(true)
    expect(await page.locator('#sendType').isVisible()).toBe(false)
    await page.locator('#railToggle').click()
    expect(await page.locator('.side').evaluate(el => el.clientWidth)).toBeLessThan(72)
    await page.reload()
    await page.waitForFunction(portalReady)
    expect(await page.locator('#agentSearch').isVisible()).toBe(false)
    await page.keyboard.press('Control+k')
    expect(await page.evaluate(() => document.activeElement?.id)).toBe('agentSearch')
    await page.keyboard.type('agent-1')
    await page.keyboard.press('Enter')
    await page.waitForFunction(() => document.querySelector('#coptsTarget')?.textContent === '@agent-1')
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('phone drawer follows horizontal swipes without hijacking scroll or draft editing', async () => {
  await withPage(async page => {
    const session = await page.context().newCDPSession(page)
    const swipe = async (x: number, y: number, dx: number, dy: number, cancel = false) => {
      const touch = (type: 'touchStart' | 'touchMove' | 'touchEnd' | 'touchCancel', fraction: number) =>
        session.send('Input.dispatchTouchEvent', {
          type, touchPoints: fraction < 0 ? [] : [{ x: x + dx * fraction, y: y + dy * fraction }],
        })
      await touch('touchStart', 0)
      for (const fraction of [0.25, 0.5, 1]) await touch('touchMove', fraction)
      await touch(cancel ? 'touchCancel' : 'touchEnd', -1)
    }
    const open = () => page.locator('#navBtn').getAttribute('aria-expanded')
    await page.locator('#sendBody').fill('unsent draft')
    await swipe(26, 340, 18, -110)
    await swipe(27, 270, 114, 0, true)
    await swipe(190, 350, 95, 4)
    expect(await open()).toBe('false')
    await swipe(28, 310, 119, 4)
    expect(await open()).toBe('true')
    await page.waitForFunction(() => document.querySelector('.side')!.getBoundingClientRect().left >= -0.1)
    await swipe(232, 356, -126, 6)
    expect(await open()).toBe('false')
    expect(await page.locator('#sendBody').inputValue()).toBe('unsent draft')
    expect(await page.evaluate(() => document.activeElement?.id)).toBe('navBtn')
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('Send stays inside the main pane at laptop widths with the sidebar expanded', async () => {
  const rows = await withPage(page => sweep(page, [1024, 1152]))
  for (const row of rows) {
    console.log('AC-1 ' + JSON.stringify(row))
    expectComposerFits(row)
  }
  // The sidebar is at its default width, so these are the exact panes the ticket names.
  expect(rows.map(r => [r.viewport, r.side, r.main])).toEqual([[1024, 310, 707], [1152, 310, 835]])
}, BROWSER_TEST_TIMEOUT_MS)

test('composer does not overflow between 320px and 2560px', async () => {
  const rows = await withPage(page => sweep(page, SWEEP))
  for (const row of rows) expectComposerFits(row)
  expect(rows.map(r => r.viewport)).toEqual(SWEEP)
}, BROWSER_TEST_TIMEOUT_MS)

test('composer does not overflow with the sidebar dragged to its maximum width', async () => {
  // A wide sidebar narrows .main at every viewport, which moved the old overflow band up to
  // ~1190px viewports. The container query has to cover that case too.
  const rows = await withPage(page => sweep(page, [1152, 1180, 1190, 1280, 1366, 1440, 1600, 1920, 2560]), 520)
  for (const row of rows) expectComposerFits(row)
  // The portal re-clamps the stored width to min(520px, 45vw) on resize, so the sidebar sits at or
  // just under its 520px ceiling for the whole sweep; assert it really is wide, not that it is exact.
  for (const row of rows) expect(row.side, 'sidebar not at maximum width').toBeGreaterThanOrEqual(515)
}, BROWSER_TEST_TIMEOUT_MS)

test('sendType survives a reload and is marked when it is not the default', async () => {
  await withPage(async (page, sends) => {
    const composer = page.locator('.composer')
    expect(await composer.getAttribute('data-sendtype')).toBe('request')
    expect(await composer.getAttribute('data-sendtype-default')).toBe('1')
    expect(await page.evaluate(() => localStorage.getItem('a2a.portal.sendType'))).toBeNull()

    await page.locator('#composerOpts').click()
    await page.locator('#sendType').selectOption('msg')
    expect(await page.evaluate(() => localStorage.getItem('a2a.portal.sendType'))).toBe('msg')
    expect(await composer.getAttribute('data-sendtype')).toBe('msg')
    expect(await composer.getAttribute('data-sendtype-default')).toBe('0')
    expect(await page.locator('#sendType').getAttribute('title')).toContain('non-default')

    await page.reload()
    await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '2')
    expect(await page.locator('#sendType').inputValue()).toBe('msg')
    expect(await page.locator('.composer').getAttribute('data-sendtype-default')).toBe('0')

    // The restored choice is what actually gets published.
    await page.locator('#sendTo').fill('@agent-1')
    await page.locator('#sendBody').fill('after reload')
    await page.locator('#sendBtn').click()
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends).toEqual([{
      to: '@agent-1',
      type: 'msg',
      send_mode: 'chat',
      direct_encryption: 'off',
      body: 'after reload',
    }])
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('a stored sendType the control does not offer falls back to the default', async () => {
  await withPage(async (page) => {
    await page.evaluate(() => localStorage.setItem('a2a.portal.sendType', 'broadcast'))
    await page.reload()
    await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '2')
    expect(await page.locator('#sendType').inputValue()).toBe('request')
    expect(await page.locator('.composer').getAttribute('data-sendtype-default')).toBe('1')
  })
}, BROWSER_TEST_TIMEOUT_MS)

// ── T2 (taskboard 11603): the mobile composer collapses to a single entry line ───────────────────
//
// Collapse is a body state (body.composer-collapsed), not a breakpoint: the viewport width only
// decides the default on a first load. These tests measure the rendered grid rather than trusting
// the stylesheet text, so a reverted collapse rule or a broken chip marker turns them red.

const PHONE = { width: 390, height: 844 }
const OPTION_CONTROLS = ['#sendTo', '#sendType', '#sendMode', '#sendEncryption', '#resetContextBtn']
const ENTRY_CONTROLS = ['#sendBody', '#sendBtn']
const COLLAPSED_MAX_HEIGHT = 60
const composerExpandedKey = () => localStorage.getItem('a2a.portal.composerExpanded')
const portalReady = () => document.querySelector('#agentCount')?.textContent === '2'

type GridMetrics = {
  collapsed: boolean; composerHeight: number; rows: number; cols: number; deadCells: number
  msgsShare: number; shortTargets: string[]; visible: string[]
}

// Reads the resolved grid tracks and maps every rendered child onto the cells it covers, so dead
// (auto-placed but empty) cells are counted from geometry, not inferred from the CSS.
async function measureGrid(page: Page): Promise<GridMetrics> {
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))))
  return page.evaluate(() => {
    const composer = document.querySelector('.composer') as HTMLElement
    const style = getComputedStyle(composer)
    const tracks = (list: string) => list.split(' ').filter(Boolean).map(Number.parseFloat)
    const rowTracks = tracks(style.gridTemplateRows), colTracks = tracks(style.gridTemplateColumns)
    const edges = (sizes: number[], origin: number, gap: number) => {
      let at = origin
      return sizes.map(size => { const edge: [number, number] = [at, at + size]; at += size + gap; return edge })
    }
    const box = composer.getBoundingClientRect()
    const rowEdges = edges(rowTracks, box.top + Number.parseFloat(style.paddingTop), Number.parseFloat(style.rowGap) || 0)
    const colEdges = edges(colTracks, box.left + Number.parseFloat(style.paddingLeft), Number.parseFloat(style.columnGap) || 0)
    const covered = new Set<string>(), visible: string[] = [], shortTargets: string[] = []
    for (const child of Array.from(composer.children) as HTMLElement[]) {
      if (getComputedStyle(child).display === 'none') continue
      const rect = child.getBoundingClientRect()
      visible.push(child.id)
      if ((child.tagName === 'BUTTON' || child.tagName === 'TEXTAREA') && rect.height < 44) shortTargets.push(child.id + '=' + Math.round(rect.height))
      rowEdges.forEach(([top, bottom], row) => {
        if (rect.bottom <= top + 0.5 || rect.top >= bottom - 0.5) return
        colEdges.forEach(([left, right], col) => { if (rect.right <= left + 0.5 || rect.left >= right - 0.5) return; covered.add(row + ':' + col) })
      })
    }
    const msgs = document.querySelector('#msgs')!.getBoundingClientRect()
    return {
      collapsed: document.body.classList.contains('composer-collapsed'),
      composerHeight: Math.round(box.height * 100) / 100,
      rows: rowTracks.length, cols: colTracks.length,
      deadCells: rowTracks.length * colTracks.length - covered.size,
      msgsShare: Math.round((msgs.height / window.innerHeight) * 1000) / 1000,
      shortTargets, visible,
    }
  })
}

test('T2 AC-1/AC-5 a first load at 390x844 collapses the composer to one entry line with no dead cells', async () => {
  await withPage(async (page) => {
    const phone = await measureGrid(page)
    console.log('T2 AC-1 collapsed ' + JSON.stringify(phone))
    expect(phone.collapsed, 'body.composer-collapsed on a first mobile load').toBe(true)
    expect(phone.composerHeight, 'collapsed composer height').toBeLessThanOrEqual(COLLAPSED_MAX_HEIGHT)
    expect(phone.rows, 'collapsed grid rows').toBe(1)
    expect(phone.deadCells, 'dead grid cells while collapsed').toBe(0)
    expect(phone.msgsShare, '#msgs share of the viewport').toBeGreaterThanOrEqual(0.6)
    expect(phone.shortTargets, 'touch targets under 44px').toEqual([])
    expect(await page.evaluate(composerExpandedKey), 'a width default is not persisted').toBeNull()
    for (const sel of OPTION_CONTROLS) expect(await page.locator(sel).isVisible(), sel + ' hidden while collapsed').toBe(false)
    for (const sel of [...ENTRY_CONTROLS, '#composerOpts']) expect(await page.locator(sel).isVisible(), sel + ' visible while collapsed').toBe(true)

    // The single line also has to fit the narrowest phones without overflowing or growing taller.
    for (const width of [320, 360, 375, 414]) {
      await page.setViewportSize({ width, height: PHONE.height })
      const fit = await measureComposer(page), grid = await measureGrid(page)
      expectComposerFits(fit)
      expect(grid.collapsed, width + 'px still collapsed').toBe(true)
      expect(grid.rows, width + 'px single entry line').toBe(1)
      expect(grid.composerHeight, width + 'px collapsed height').toBeLessThanOrEqual(COLLAPSED_MAX_HEIGHT)
      expect(grid.deadCells, width + 'px dead cells').toBe(0)
    }
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

// Chromium touch emulation with an Android phone profile. Reducing the viewport
// exercises resizes-content geometry, without claiming to run a physical keyboard.
test('phone composer stays one row through focus, typing, a keyboard-sized resize and send', async () => {
  const phone = devices['Pixel 7']
  const viewport = phone.viewport
  await withPage(async (page, sends) => {
    const body = page.locator('#sendBody'), send = page.locator('#sendBtn')
    const capture = async (state: string) => {
      const dir = process.env.A2A_PORTAL_SCREENSHOT_DIR
      if (dir) await page.screenshot({ path: dir + '/chromium-emulated-' + state + '.png', animations: 'disabled' })
    }
    const checkRow = async (state: string) => {
      const grid = await measureGrid(page)
      const metrics = await page.evaluate(() => {
        const bounds = (selector: string) => document.querySelector(selector)!.getBoundingClientRect()
        const field = bounds('#sendBody'), button = bounds('#sendBtn'), chip = bounds('#composerOpts')
        return {
          align: Math.max(Math.abs(field.top - button.top), Math.abs(field.top - chip.top)),
          visible: chip.left >= 0 && chip.right <= field.left && field.right <= button.left
            && button.right <= innerWidth && button.bottom <= (visualViewport?.height ?? innerHeight),
          font: getComputedStyle(document.querySelector('#sendBody')!).fontSize,
          height: field.height,
        }
      })
      console.log('Phone composer', state, grid.rows, grid.composerHeight, metrics.font)
      expect(grid.rows, state).toBe(1)
      expect(grid.composerHeight, state).toBeLessThanOrEqual(COLLAPSED_MAX_HEIGHT)
      expect(metrics).toEqual({ align: 0, visible: true, font: '18px', height: 44 })
      expect(await page.locator('.delivery').isVisible()).toBe(false)
      expectComposerFits(await measureComposer(page))
      await capture(state)
    }
    expect(await page.locator('meta[name="viewport"]').getAttribute('content')).toContain('interactive-widget=resizes-content')
    await checkRow('initial')
    await page.route('**/api/dm/agent-1*', route => route.fulfill({ json: { messages: [
      { id: 'ready', from: 'agent-1', type: 'reply', t: 1700000000000, body: 'The preview is ready. I checked the new layout on both phone sizes.' },
    ] } }))
    await page.locator('#navBtn').tap()
    await page.locator('[data-agent="agent-1"]').tap()
    await page.waitForFunction(() => document.querySelector('#coptsTarget')?.textContent === '@agent-1')
    expect(await page.locator('#composerOpts').getAttribute('aria-label')).toContain('@agent-1')
    await page.locator('[data-mid="ready"]').waitFor({timeout: 4000})
    await checkRow('chat')
    await body.tap()
    await page.setViewportSize({ width: viewport.width, height: 436 })
    expect(await page.evaluate(() => document.activeElement?.id)).toBe('sendBody')
    await checkRow('focused')
    await page.keyboard.insertText('Status update?')
    await checkRow('typing')
    await body.fill('Status update?\nAny blockers?')
    expect(await body.evaluate(el => el.clientHeight)).toBeGreaterThan(44)
    expect((await measureGrid(page)).rows).toBe(1)
    await capture('multiline')
    await page.clock.install()
    await send.tap()
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends.map(x => [x.to, x.body])).toEqual([['@agent-1', 'Status update?\nAny blockers?']])
    expect(await body.inputValue()).toBe('')
    expect(await page.locator('#sendState').isVisible()).toBe(true)
    await checkRow('sent')
    await page.setViewportSize(viewport)
    await page.clock.fastForward(5500)
    expect(await page.locator('#sendState').isVisible()).toBe(false)
    await checkRow('restored')
    await page.locator('#composerOpts').tap()
    expect(await page.locator('#sendState').isVisible()).toBe(true)
  }, undefined, viewport, phone)
}, BROWSER_TEST_TIMEOUT_MS)

test('retry and timeout warnings remain readable after the confirmation timeout', async () => {
  await withPage(async page => {
    await page.clock.install()
    for (const [status, label] of [['retrying', 'retrying'], ['timeout', 'no reply yet'], ['failed', 'failed']]) {
      await page.evaluate(value => {
        const portal = window as unknown as {
          rememberSendStatus: (p: {send_id: string; status: string}, eventType: string) => void
        }
        portal.rememberSendStatus({send_id: 'sample', status: value}, 'portal.send.' + value)
      }, status)
      await page.clock.fastForward(6000)
      const feedback = page.locator('#sendState')
      expect(await feedback.isVisible()).toBe(true)
      expect(await feedback.textContent()).toContain(label)
      expect((await measureGrid(page)).rows).toBe(1)
    }
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('phone delivery failures stay visible and preserve the draft and recipient', async () => {
  await withPage(async page => {
    await page.route('**/api/send', route => route.fulfill({json: {ok: false, error: 'Delivery failed. Try again.'}}))
    const chip = page.locator('#composerOpts'), field = page.locator('#sendBody')
    await chip.click()
    await page.locator('#sendTo').fill('@reviewer')
    await page.locator('#sendEncryption').selectOption('required')
    await chip.click()
    expect(await page.locator('#coptsFlag').isVisible()).toBe(true)
    expect(await chip.getAttribute('aria-label')).toContain('encryption required')
    await field.fill('Review this?')
    await page.locator('#sendBtn').click()
    await page.locator('#sendState.err').waitFor({ timeout: 3000 })
    expect(await page.locator('#sendState').textContent()).toContain('Delivery failed')
    expect(await field.inputValue()).toBe('Review this?')
    expect(await page.locator('#coptsTarget').textContent()).toBe('@reviewer')
    expect((await measureGrid(page)).rows).toBe(1)
    const dir = process.env.A2A_PORTAL_SCREENSHOT_DIR
    if (dir) await page.screenshot({path: dir + '/chromium-emulated-failure.png', animations: 'disabled'})
    await chip.click()
    expect(await page.locator('#deliverySummary').isVisible()).toBe(true)
    expect(await page.locator('#sendState.err').isVisible()).toBe(true)
    await page.setViewportSize({width: 1360, height: 900})
    await chip.click()
    expect(await page.locator('.composer #sendState.err').isVisible()).toBe(true)
  }, undefined, {width: 320, height: 568})
}, BROWSER_TEST_TIMEOUT_MS)

test('T2 AC-2/AC-5 expanding reveals every control in a grid with no dead cells; Escape collapses; the state persists', async () => {
  await withPage(async (page) => {
    const chip = page.locator('#composerOpts')
    await chip.click()
    const expanded = await measureGrid(page)
    console.log('T2 AC-2 expanded ' + JSON.stringify(expanded))
    expect(expanded.collapsed).toBe(false)
    for (const sel of [...OPTION_CONTROLS, ...ENTRY_CONTROLS, '#composerOpts']) expect(await page.locator(sel).isVisible(), sel + ' reachable when expanded').toBe(true)
    expect(expanded.deadCells, 'dead grid cells while expanded').toBe(0)
    expect(expanded.rows, 'settings, entry and delivery status').toBe(3)
    for (const sel of OPTION_CONTROLS) {
      expect(await page.locator(sel).evaluate(el => el.getBoundingClientRect().height), sel).toBeGreaterThanOrEqual(44)
    }
    expect(expanded.shortTargets, 'touch targets under 44px').toEqual([])
    expect(await chip.getAttribute('aria-expanded')).toBe('true')
    expect(await page.evaluate(() => document.activeElement?.id), 'no automatic phone keyboard').toBe('composeSettings')
    expect(await page.evaluate(composerExpandedKey)).toBe('1')

    // The choice survives a reload even though the width default says collapsed.
    await page.reload()
    await page.waitForFunction(portalReady)
    expect((await measureGrid(page)).collapsed, 'expanded state restored after reload').toBe(false)

    // Escape inside the composer collapses it and leaves the nav drawer alone.
    await page.locator('#sendBody').focus()
    await page.keyboard.press('Escape')
    expect((await measureGrid(page)).collapsed, 'Escape collapses').toBe(true)
    expect(await page.evaluate(() => document.body.classList.contains('nav-open'))).toBe(false)
    expect(await page.evaluate(() => document.activeElement?.id), 'focus lands on the chip').toBe('composerOpts')
    expect(await page.evaluate(composerExpandedKey)).toBe('0')

    // Focusing the message field never re-opens the options, and collapsed persists too.
    await page.locator('#sendBody').focus()
    expect((await measureGrid(page)).collapsed, 'focus does not expand').toBe(true)
    await page.reload()
    await page.waitForFunction(portalReady)
    expect((await measureGrid(page)).collapsed, 'collapsed state restored after reload').toBe(true)
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('T2 AC-3 the collapsed chip is marked whenever type, mode or encryption is not the default', async () => {
  await withPage(async (page) => {
    const chip = page.locator('#composerOpts'), flag = page.locator('#coptsFlag')
    const setOption = async (selector: string, value: string) => {
      await chip.click()
      await page.locator(selector).selectOption(value)
      await chip.click()
      expect((await measureGrid(page)).collapsed).toBe(true)
    }
    expect(await flag.isVisible(), 'no marker at defaults').toBe(false)
    expect(await chip.getAttribute('title')).toContain('type request, mode chat, encryption off')

    const cases: [string, string, string, string][] = [
      ['#sendEncryption', 'required', 'off', 'encryption required'],
      ['#sendMode', 'job', 'chat', 'mode job'],
      ['#sendType', 'msg', 'request', 'type msg'],
    ]
    for (const [selector, value, fallback, text] of cases) {
      await setOption(selector, value)
      expect(await flag.isVisible(), selector + '=' + value + ' marks the chip').toBe(true)
      expect(await chip.getAttribute('title'), selector + ' title carries the state').toContain(text)
      await setOption(selector, fallback)
      expect(await flag.isVisible(), selector + ' back to default clears the marker').toBe(false)
    }

    // A persisted non-default choice is marked on a fresh collapsed load as well.
    await setOption('#sendMode', 'session')
    await page.reload()
    await page.waitForFunction(portalReady)
    expect((await measureGrid(page)).collapsed).toBe(true)
    expect(await flag.isVisible(), 'marker after reload').toBe(true)
    expect(await chip.getAttribute('title')).toContain('mode session')

    // Once a conversation is open the chip names the recipient the hidden field holds.
    await page.locator('#navBtn').click()
    await page.locator('.ch[data-ch="ops"]').click()
    await page.waitForFunction(() => (document.querySelector('#sendTo') as HTMLInputElement | null)?.value === '#ops')
    expect(await page.locator('#coptsTarget').textContent()).toBe('#ops')
    expect((await measureGrid(page)).collapsed, 'channel change never expands').toBe(true)
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('T2 a successful send collapses the mobile composer and drops the grown message field', async () => {
  await withPage(async (page, sends) => {
    const chip = page.locator('#composerOpts'), body = page.locator('#sendBody')
    await chip.click()
    await page.locator('#sendTo').fill('@agent-1')
    await chip.click()
    expect(await page.locator('#coptsTarget').textContent()).toBe('@agent-1')

    const oneLine = await body.evaluate(el => el.getBoundingClientRect().height)
    await body.fill(Array.from({ length: 12 }, (_, i) => 'line ' + (i + 1)).join('\n'))
    const grown = await body.evaluate(el => el.getBoundingClientRect().height)
    const cap = await page.evaluate(() => window.innerHeight * 0.26)
    console.log('T2 grow ' + JSON.stringify({ oneLine, grown, cap }))
    expect(grown, 'message field grows with content').toBeGreaterThan(oneLine)
    expect(grown, 'message field never passes 26dvh').toBeLessThanOrEqual(cap + 1)
    expect((await measureGrid(page)).collapsed, 'typing does not expand').toBe(true)

    await chip.click()
    expect((await measureGrid(page)).collapsed).toBe(false)
    expect(await body.evaluate(el => el.getBoundingClientRect().height), 'expanded draft stays readable').toBe(grown)

    await page.locator('#sendBtn').click()
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends.map(s => s.to)).toEqual(['@agent-1'])
    const after = await measureGrid(page)
    expect(after.collapsed, 'collapsed after a successful send').toBe(true)
    expect(after.composerHeight).toBeLessThanOrEqual(COLLAPSED_MAX_HEIGHT)
    expect(await body.evaluate(el => el.style.height)).toBe('')
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('desktop and landscape settings keep the draft and send target in view', async () => {
  await withPage(async page => {
    const chip = page.locator('#composerOpts')
    for (const [width, height] of [[320, 568], [568, 320], [768, 390], [1024, 768], [1360, 900], [1920, 900]]) {
      await page.setViewportSize({ width, height })
      await page.locator('#sendBody').fill('Keep this draft')
      await chip.click()
      await page.locator('#sendTo').fill('@' + 'a'.repeat(85))
      expectComposerFits(await measureComposer(page))
      const panel = await page.locator('#composeSettings').evaluate(el => ({
        overflow: el.scrollWidth - el.clientWidth,
        top: el.getBoundingClientRect().top,
      }))
      expect(panel.overflow).toBe(0)
      expect(panel.top).toBeGreaterThanOrEqual(0)
      const send = await page.locator('#sendBtn').boundingBox()
      expect(send!.y + send!.height).toBeLessThanOrEqual(height)
      await page.keyboard.press('Escape')
      expect(await chip.getAttribute('aria-expanded')).toBe('false')
      expect(await page.locator('#sendBody').inputValue()).toBe('Keep this draft')
      expectComposerFits(await measureComposer(page))
    }
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('Enter to send is opt-in, survives reload, and respects Shift, composition and delivery options', async () => {
  await withPage(async (page, sends) => {
    const body = page.locator('#sendBody')
    await body.fill('line one')
    await body.press('Enter')
    expect(await body.inputValue()).toBe('line one\n')
    await page.locator('#composerOpts').click()
    await page.locator('#enterSend').check()
    await page.locator('#sendMode').selectOption('session')
    await page.locator('#sendEncryption').selectOption('required')
    await page.reload()
    await page.waitForFunction(portalReady)
    expect(await page.locator('#enterSend').isChecked()).toBe(true)
    await page.locator('#sendTo').fill('@agent-1')
    await page.locator('#composerOpts').click()
    expect(await page.locator('#deliverySummary').textContent()).toContain('Session · Encryption required')
    await body.fill('first')
    await body.press('Shift+Enter')
    await body.pressSequentially('second')
    await body.dispatchEvent('keydown', { key: 'Enter', isComposing: true, bubbles: true })
    expect(await body.inputValue()).toBe('first\nsecond')
    expect(sends).toEqual([])
    await body.press('Enter')
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends).toEqual([{ to: '@agent-1', type: 'request', send_mode: 'session', direct_encryption: 'required', body: 'first\nsecond' }])
  })
}, BROWSER_TEST_TIMEOUT_MS)


afterAll(async () => {
  await browser?.close()
  browser = null
})
}
