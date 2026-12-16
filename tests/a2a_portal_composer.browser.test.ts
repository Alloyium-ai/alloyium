// Rendered-layout and interaction checks for the portal composer.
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
  await page.route('**/*', route => route.abort())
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
      for (const selector of [
        '#composerMenu [data-setting="sendType"][data-value="msg"]',
        '#composerMenu [data-setting="sendMode"][data-value="job"]',
        '#composerMenu [data-setting="sendEncryption"][data-value="required"]',
        '#enterSendItem', '#resetContextBtn', '#sendBtn',
      ]) {
        await checkAction(selector)
      }
      await noOverflow('#composeSettings, .composer')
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
            for (const selector of ['#sendBody', '#composerOpts', '.rendered code']) {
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

test('a recipient picked while loading history stays selected for the next send', async () => {
  await withPage(async (page, sends) => {
    let release!: () => void
    const held = new Promise<void>(resolve => { release = resolve })
    await page.route('**/api/dm/agent-1*', async route => {
      await held
      await route.fulfill({json: {messages: [{id: 'late', from: 'agent-1', body: 'Hello', t: 1}]}})
    })
    const request = page.waitForRequest('**/api/dm/agent-1*')
    await page.locator('[data-agent="agent-1"]').click()
    await request
    await pickRecipient(page, '#ops')
    release()
    await page.locator('[data-mid="late"]').waitFor()
    expect(await page.locator('#sendTo').inputValue()).toBe('#ops')
    expect(await page.locator('#title').textContent()).toBe('@agent-1')
    await page.locator('#sendBody').fill('For the team')
    await page.locator('#sendBody').press('Control+Enter')
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends[0].to).toBe('#ops')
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

    await setMenu(page, 'sendType', 'msg')
    expect(await page.evaluate(() => localStorage.getItem('a2a.portal.sendType'))).toBe('msg')
    expect(await composer.getAttribute('data-sendtype')).toBe('msg')
    expect(await composer.getAttribute('data-sendtype-default')).toBe('0')
    expect(await page.locator('#coptsFlag').isVisible()).toBe(true)

    await page.reload()
    await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '2')
    expect(await page.locator('#sendType').inputValue()).toBe('msg')
    expect(await page.locator('.composer').getAttribute('data-sendtype-default')).toBe('0')

    // The restored choice is what actually gets published.
    await pickRecipient(page, 'agent-1')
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


const PHONE = { width: 390, height: 844 }
const portalReady = () => document.querySelector('#agentCount')?.textContent === '2'
const focusedId = (page: Page) => page.evaluate(() => document.activeElement?.id)
const height = (page: Page, selector: string) => page.locator(selector).evaluate(el => el.getBoundingClientRect().height)

async function setMenu(page: Page, setting: string, value: string) {
  await page.locator('#composerOpts').click()
  await page.locator(`#composerMenu [data-setting="${setting}"][data-value="${value}"]`).click({timeout: 3000})
  expect(await page.locator('#composeSettings').isVisible()).toBe(false)
  expect(await page.locator('#' + setting).inputValue()).toBe(value)
}

async function pickRecipient(page: Page, text: string) {
  await page.locator('#recipientChip').click()
  const search = page.locator('#recipientSearch')
  await search.fill(text)
  await search.press('Enter')
  expect(await page.locator('#recipientPicker').isVisible()).toBe(false)
}

// Use the rendered rectangles to catch wrapping, overlap and undersized touch targets.
async function expectPill(page: Page) {
  const controls = await page.locator('.composer-pill > :is(button,textarea)').evaluateAll(items => items.map(el => {
    const { left, right, bottom, width, height } = el.getBoundingClientRect()
    return { id: el.id, left, right, bottom, width, height }
  }))
  expect(controls.map(item => item.id)).toEqual(['composerOpts', 'sendBody', 'recipientChip', 'sendBtn'])
  for (const [i, item] of controls.entries()) {
    expect(item.width, item.id).toBeGreaterThanOrEqual(44)
    expect(item.height, item.id).toBeGreaterThanOrEqual(44)
    expect(item.bottom, item.id).toBe(controls[0].bottom)
    if (i) expect(item.left, item.id).toBeGreaterThanOrEqual(controls[i - 1].right)
  }
}

async function expectPopoverFits(page: Page, selector: string) {
  const bounds = await page.locator(selector).evaluate(el => {
    const pop = el.getBoundingClientRect()
    return {
      top: pop.top, left: pop.left, right: pop.right, bottom: pop.bottom, overflow: el.scrollWidth - el.clientWidth,
      header: document.querySelector('.main .top')!.getBoundingClientRect().bottom,
      pill: document.querySelector('.composer-pill')!.getBoundingClientRect().top,
      scrollable: el.scrollHeight > el.clientHeight,
    }
  })
  expect(bounds.overflow, selector).toBeLessThanOrEqual(0)
  expect(bounds.top, selector).toBeGreaterThanOrEqual(bounds.header)
  expect(bounds.left, selector).toBeGreaterThanOrEqual(0)
  expect(bounds.right, selector).toBeLessThanOrEqual(page.viewportSize()!.width)
  expect(bounds.pill - bounds.bottom, selector).toBeCloseTo(8, 0)
  return bounds
}

test('the idle phone composer is one row', async () => {
  await withPage(async page => {
    expect(await height(page, '#msgs')).toBeGreaterThanOrEqual(PHONE.height * 0.6)
    expect(await page.evaluate(() => localStorage.getItem('a2a.portal.composerExpanded'))).toBeNull()
    for (const selector of ['#sendTo', '#sendType', '#sendMode', '#sendEncryption', '#enterSend']) {
      expect(await page.locator(selector).isVisible(), selector).toBe(false)
    }
    for (const width of [390, 320, 360, 375, 414, 430]) {
      await page.setViewportSize({ width, height: PHONE.height })
      expectComposerFits(await measureComposer(page))
      await expectPill(page)
      expect(await height(page, '.composer')).toBeLessThanOrEqual(60)
      expect(await page.locator('.delivery').evaluate(el => getComputedStyle(el).display)).toBe('none')
      expect(await page.locator('#coptsTarget').isVisible()).toBe(false)
      expect((await page.locator('#recipientChip').boundingBox())!.width).toBe(44)
      expect(await page.locator('#sendBody').evaluate(el => getComputedStyle(el).lineHeight)).toBe('26px')
    }
    await page.evaluate(() => localStorage.setItem('a2a.portal.composerExpanded', '1'))
    await page.reload()
    await page.waitForFunction(portalReady)
    expect(await page.locator('#composeSettings').isVisible()).toBe(false)
    expect(await height(page, '.composer')).toBeLessThanOrEqual(60)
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
    const checkRow = async (state: string, hasStatus = false) => {
      await expectPill(page)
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
      expect(await height(page, '.composer'), state).toBeLessThanOrEqual(hasStatus ? 80 : 60)
      expect(metrics).toEqual({ align: 0, visible: true, font: '18px', height: 44 })
      expect(await page.locator('.delivery').isVisible()).toBe(hasStatus)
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
    expect(await page.locator('#recipientChip').getAttribute('aria-label')).toBe('Recipient @agent-1')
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
    await expectPill(page)
    await capture('multiline')
    await page.clock.install()
    await send.tap()
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends.map(x => [x.to, x.body])).toEqual([['@agent-1', 'Status update?\nAny blockers?']])
    expect(await body.inputValue()).toBe('')
    expect(await page.locator('#sendState').isVisible()).toBe(true)
    await checkRow('sent', true)
    await page.setViewportSize(viewport)
    await page.clock.fastForward(5500)
    await checkRow('restored', true)
    await body.fill('Next')
    await checkRow('acknowledged')
  }, undefined, viewport, phone)
}, BROWSER_TEST_TIMEOUT_MS)

test('retry and timeout warnings persist until acknowledged and failures always surface', async () => {
  await withPage(async page => {
    await page.clock.install()
    const status = page.locator('#sendState')
    const update = (send_id: string, status: string) => page.evaluate(value => {
      const portal = window as unknown as {
        rememberSendStatus: (p: { send_id: string; status: string }, eventType: string) => void
      }
      portal.rememberSendStatus(value, 'portal.send.' + value.status)
    }, { send_id, status })
    for (const [event, label] of [['retrying', 'retrying'], ['timeout', 'no reply yet']]) {
      await update('first', event)
      await page.clock.fastForward(6000)
      expect(await status.isVisible()).toBe(true)
      expect(await status.textContent()).toContain(label)
      expect(await status.getAttribute('class')).toContain('warn')
    }
    await page.locator('#sendBody').fill('Next draft')
    expect(await status.isVisible()).toBe(false)
    await update('first', 'accepted')
    expect(await status.textContent()).toContain('published')
    expect(await status.isVisible()).toBe(false)
    await update('second', 'queued')
    expect(await status.isVisible()).toBe(true)
    await page.locator('#sendBody').fill('Another draft')
    expect(await status.isVisible()).toBe(false)
    await update('first', 'failed')
    expect(await status.isVisible()).toBe(true)
    expect(await status.textContent()).toContain('failed')
    await page.clock.fastForward(6000)
    expect(await page.locator('#sendState.err').isVisible()).toBe(true)
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('phone delivery failures stay visible and preserve the draft and recipient', async () => {
  await withPage(async page => {
    await page.route('**/api/send', route => route.fulfill({json: {ok: false, error: 'Delivery failed. Try again.'}}))
    const plus = page.locator('#composerOpts'), field = page.locator('#sendBody')
    await pickRecipient(page, '@reviewer')
    await setMenu(page, 'sendEncryption', 'required')
    expect(await page.locator('#coptsFlag').isVisible()).toBe(true)
    expect(await plus.getAttribute('aria-label')).toContain('encryption required')
    await field.fill('Review this?')
    await page.locator('#sendBtn').click()
    await page.locator('#sendState.err').waitFor({ timeout: 3000 })
    expect(await page.locator('#sendState').textContent()).toContain('Delivery failed')
    expect(await field.inputValue()).toBe('Review this?')
    expect(await page.locator('#coptsTarget').textContent()).toBe('@reviewer')
    await expectPill(page)
    const dir = process.env.A2A_PORTAL_SCREENSHOT_DIR
    if (dir) await page.screenshot({path: dir + '/chromium-emulated-failure.png', animations: 'disabled'})
    await plus.click()
    expect(await page.locator('#composerMenu [data-value="required"]').getAttribute('aria-checked')).toBe('true')
    expect(await page.locator('#sendState.err').isVisible()).toBe(true)
    await page.setViewportSize({width: 1360, height: 900})
    await plus.click()
    expect(await page.locator('#deliverySummary').textContent()).toContain('Encryption required')
    expect(await page.locator('.composer #sendState.err').isVisible()).toBe(true)
  }, undefined, {width: 320, height: 568})
}, BROWSER_TEST_TIMEOUT_MS)

test('the + menu exposes every setting, follows the keyboard and returns focus', async () => {
  await withPage(async page => {
    const plus = page.locator('#composerOpts'), pop = page.locator('#composeSettings')
    const keys = async (...names: string[]) => { for (const name of names) await page.keyboard.press(name) }
    await plus.click()
    expect(await pop.isVisible()).toBe(true)
    expect(await plus.getAttribute('aria-expanded')).toBe('true')
    expect(await page.locator('#composerMenu :focus').getAttribute('data-value')).toBe('request')
    expect(await page.getByRole('menuitemradio').evaluateAll(items => items.map(el => el.getAttribute('data-value'))))
      .toEqual(['request', 'msg', 'chat', 'session', 'job', 'one-off', 'off', 'opportunistic', 'required'])
    await keys('ArrowDown', 'ArrowDown', 'ArrowDown', 'Space')
    expect(await page.locator('#sendMode').inputValue()).toBe('session')
    expect(await page.locator('#composerMenu :focus').getAttribute('aria-checked')).toBe('true')
    expect(await pop.isVisible()).toBe(true)
    await keys('End')
    expect(await focusedId(page)).toBe('resetContextBtn')
    await keys('Home', ...Array(8).fill('ArrowDown'), 'Enter')
    expect(await page.locator('#sendEncryption').inputValue()).toBe('required')
    expect(await pop.isVisible()).toBe(false)
    expect(await focusedId(page)).toBe('composerOpts')
    for (const size of [page.viewportSize()!, PHONE]) {
      await page.setViewportSize(size)
      await plus.click()
      await expectPopoverFits(page, '#composeSettings')
      await keys('Escape')
      expect(await pop.isVisible()).toBe(false)
      expect(await focusedId(page)).toBe('composerOpts')
    }
    await keys('ArrowUp')
    expect(await focusedId(page)).toBe('resetContextBtn')
    await keys('ArrowDown')
    expect(await page.locator('#composerMenu :focus').getAttribute('data-value')).toBe('request')
    await keys('Tab')
    expect(await pop.isVisible()).toBe(false)
    expect(await focusedId(page)).toBe('sendBody')
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('the + button is marked whenever type, mode or encryption is not the default', async () => {
  await withPage(async page => {
    const plus = page.locator('#composerOpts'), flag = page.locator('#coptsFlag')
    expect(await flag.isVisible()).toBe(false)
    expect(await plus.getAttribute('title')).toContain('type request, mode chat, encryption off')
    for (const [setting, value, fallback, label] of [
      ['sendEncryption', 'required', 'off', 'encryption required'],
      ['sendMode', 'job', 'chat', 'mode job'],
      ['sendType', 'msg', 'request', 'type msg'],
    ]) {
      await setMenu(page, setting, value)
      expect(await flag.isVisible(), setting).toBe(true)
      expect(await plus.getAttribute('title')).toContain(label)
      expect(await plus.getAttribute('aria-label')).toBe(await plus.getAttribute('title'))
      await setMenu(page, setting, fallback)
      expect(await flag.isVisible(), setting).toBe(false)
    }
    await setMenu(page, 'sendMode', 'session')
    await page.reload()
    await page.waitForFunction(portalReady)
    expect(await flag.isVisible()).toBe(true)
    expect(await plus.getAttribute('title')).toContain('mode session')
    await page.locator('#navBtn').click()
    await page.locator('.ch[data-ch="ops"]').click()
    expect(await page.locator('#coptsTarget').textContent()).toBe('#ops')
    expect(await page.locator('#sendBody').getAttribute('placeholder')).toBe('Message #ops')
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('a phone send returns the composer to one row and shows the status until the next edit', async () => {
  await withPage(async (page, sends) => {
    const field = page.locator('#sendBody'), send = page.locator('#sendBtn'), delivery = page.locator('.delivery')
    await pickRecipient(page, 'agent-1')
    expect(await focusedId(page)).toBe('recipientChip')
    expect(await send.isEnabled()).toBe(true)
    expect(await send.evaluate(el => getComputedStyle(el).opacity)).toBe('0.55')
    await send.click()
    expect(sends).toEqual([])
    const initial = await height(page, '#sendBody')
    await field.fill(Array.from({length: 12}, (_, i) => 'Line ' + i).join('\n'))
    expect(await height(page, '#sendBody')).toBeGreaterThan(initial)
    expect(await height(page, '#sendBody')).toBeLessThanOrEqual(PHONE.height * 0.26 + 1)
    await page.locator('#composerOpts').click()
    await expectPopoverFits(page, '#composeSettings')
    await send.click()
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent?.includes('queued'))
    expect(sends.map(s => s.to)).toEqual(['@agent-1'])
    expect(await page.locator('#composeSettings').isVisible()).toBe(false)
    expect(await field.evaluate(el => el.style.height)).toBe('')
    expect(await height(page, '.composer-pill')).toBe(56)
    expect(await height(page, '.composer')).toBeLessThanOrEqual(80)
    expect(await delivery.isVisible()).toBe(true)
    // The successful send switches to the recipient conversation asynchronously.
    await page.waitForFunction(() => document.querySelector('#title')?.textContent === '@agent-1')
    await field.fill('x')
    expect(await delivery.evaluate(el => getComputedStyle(el).display)).toBe('none')
    await page.route('**/api/send', route => route.fulfill({json: {ok: false, error: 'bad_recipient', detail: 'no route'}}))
    await send.click()
    await page.locator('#sendState.err').waitFor({timeout: 3000})
    expect(await field.inputValue()).toBe('x')
    expect(await page.locator('#sendTo').inputValue()).toBe('@agent-1')
    await field.fill('xy')
    expect(await delivery.isVisible()).toBe(true)
    expect(await page.locator('#sendState.err').textContent()).toContain('no route')
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('desktop and landscape settings keep the draft and send target in view', async () => {
  await withPage(async page => {
    const plus = page.locator('#composerOpts'), chip = page.locator('#recipientChip'), field = page.locator('#sendBody')
    const target = '@' + 'a'.repeat(85)
    for (const [width, height] of [[320, 568], [360, 640], [568, 320], [768, 390], [844, 390], [1024, 768], [1360, 600], [1920, 900]]) {
      await page.setViewportSize({ width, height })
      await field.fill('Keep this draft')
      await pickRecipient(page, target)
      const fit = await measureComposer(page)
      expectComposerFits(fit)
      expect(fit.textarea).toBeGreaterThanOrEqual(140)
      expect(await page.locator('#coptsTarget').isVisible()).toBe(fit.main > 520)
      await plus.click()
      await expectPopoverFits(page, '#composeSettings')
      const send = (await page.locator('#sendBtn').boundingBox())!
      expect(send.y + send.height).toBeLessThanOrEqual(height)
      await page.keyboard.press('Escape')
      expect(await plus.getAttribute('aria-expanded')).toBe('false')
      expect(await field.inputValue()).toBe('Keep this draft')
      await field.fill('long draft\n'.repeat(14))
      await plus.click()
      const menu = await expectPopoverFits(page, '#composeSettings')
      if (height < 500) expect(menu.scrollable).toBe(true)
      await chip.click()
      expect(await plus.getAttribute('aria-expanded')).toBe('false')
      await expectPopoverFits(page, '#recipientPicker')
      await page.keyboard.press('Escape')
      expect(await page.locator('#sendTo').inputValue()).toBe(target)
    }
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('Enter to send is opt-in, survives reload, and respects Shift, composition and delivery options', async () => {
  await withPage(async (page, sends) => {
    const body = page.locator('#sendBody')
    await body.fill('line one')
    await body.press('Enter')
    expect(await body.inputValue()).toBe('line one\n')
    expect(sends).toEqual([])
    await page.locator('#composerOpts').click()
    await page.locator('#enterSendItem').click()
    await setMenu(page, 'sendMode', 'session')
    await setMenu(page, 'sendEncryption', 'required')
    await page.reload()
    await page.waitForFunction(portalReady)
    expect(await page.locator('#enterSend').isChecked()).toBe(true)
    expect(await page.locator('#enterSendItem').getAttribute('aria-checked')).toBe('true')
    await pickRecipient(page, 'agent-1')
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

test('the recipient picker filters peers, commits with Enter and cancels with Escape', async () => {
  await withPage(async page => {
    await page.route('**/api/fleet', route => route.fulfill({json: {
      ...fleet, presence: [{id: 'agent-0', logical_host: 'local', ttl: 0}, ...presence],
    }}))
    await page.reload()
    await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '3')
    const chip = page.locator('#recipientChip'), target = page.locator('#sendTo')
    const search = page.getByRole('combobox', {name: 'Find recipient'})
    const picker = page.locator('#recipientPicker'), title = await page.locator('#title').textContent()
    const names = page.locator('#recipientList .rcpt-name')
    await chip.click()
    expect(await focusedId(page)).toBe('recipientSearch')
    expect(await names.allTextContents()).toEqual(['@agent-1', '@agent-0', 'ops'])
    await search.fill('@manager nodeb')
    expect(await names.allTextContents()).toEqual(['@agent-1'])
    await search.fill('agent-1')
    expect(await picker.getByRole('option').count()).toBe(1)
    await search.press('Enter')
    expect(await target.inputValue()).toBe('@agent-1')
    expect(await picker.isVisible()).toBe(false)
    expect(await focusedId(page)).toBe('sendBody')
    expect(await page.locator('#sendBody').getAttribute('placeholder')).toBe('Message @agent-1')
    expect(await page.locator('#title').textContent()).toBe(title)
    await chip.press('ArrowDown')
    expect(await search.getAttribute('aria-activedescendant')).toBe(await picker.getByRole('option', { selected: true }).getAttribute('id'))
    await search.press('ArrowUp')
    expect(await search.getAttribute('aria-activedescendant')).toBe(await picker.getByRole('option').last().getAttribute('id'))
    await search.fill('zzz')
    await search.press('Escape')
    expect(await target.inputValue()).toBe('@agent-1')
    expect(await focusedId(page)).toBe('recipientChip')
    await chip.click()
    await search.fill('<b>&')
    expect(await picker.getByRole('option').textContent()).toBe('Use “<b>&”')
    await search.dispatchEvent('keydown', {key: 'Enter', isComposing: true, bubbles: true})
    expect(await picker.isVisible()).toBe(true)
    await search.press('Tab')
    expect(await focusedId(page)).toBe('sendBtn')
    expect(await target.inputValue()).toBe('@agent-1')
    await pickRecipient(page, 'worker-9')
    expect(await target.inputValue()).toBe('worker-9')
    await chip.click()
    await search.fill('#')
    expect(await names.allTextContents()).toEqual(['ops'])
    await picker.getByRole('option').first().click()
    expect(await target.inputValue()).toBe('#ops')
    expect(await page.locator('#coptsTarget').textContent()).toBe('#ops')
    expect(await picker.isVisible()).toBe(false)
    expect(await page.locator('#title').textContent()).toBe(title)
  })
}, BROWSER_TEST_TIMEOUT_MS)

test('the picker keeps search and the active option in view for a long list', async () => {
  await withPage(async page => {
    const peers = Array.from({length: 40}, (_, i) => ({id: 'worker-' + i, ttl: 60, logical_host: 'runner'}))
    await page.route('**/api/fleet', route => route.fulfill({json: {...fleet, presence: [...presence, ...peers]}}))
    await page.reload()
    await page.waitForFunction(() => document.querySelector('#agentCount')?.textContent === '42')
    await page.locator('#sendBody').fill('draft\n'.repeat(30))
    await page.locator('#recipientChip').click()
    const search = page.locator('#recipientSearch')
    await search.press('ArrowUp')
    const bounds = await expectPopoverFits(page, '#recipientPicker')
    expect((await search.boundingBox())!.y).toBeGreaterThanOrEqual(bounds.top)
    const active = page.locator('#recipientList .active')
    expect(await active.locator('.rcpt-name').textContent()).toBe('ops')
    const row = (await active.boundingBox())!
    expect(row.y + row.height).toBeLessThanOrEqual(bounds.bottom)
    await search.fill('@' + 'x'.repeat(130))
    await expectPopoverFits(page, '#recipientPicker')
    expect(await page.locator('#recipientList').evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true)
  }, undefined, PHONE)
}, BROWSER_TEST_TIMEOUT_MS)

test('the LangChain channel disables the recipient chip and the delivery settings', async () => {
  await withPage(async (page, sends) => {
    const chats: unknown[] = []
    await page.route('**/api/langchain/messages*', route => route.fulfill({json: {messages: []}}))
    await page.route('**/api/langchain/chat', route => {
      chats.push(route.request().postDataJSON())
      return route.fulfill({json: {ok: true, messages: []}})
    })
    const open = (name: string) => page.evaluate(value =>
      (window as unknown as {open_(name: string): Promise<void>}).open_(value), name)
    await open('langchain-agent')
    const chip = page.locator('#recipientChip'), body = page.locator('#sendBody')
    expect(await chip.isDisabled()).toBe(true)
    expect(await page.locator('#sendBtn').isDisabled()).toBe(true)
    expect(await body.getAttribute('placeholder')).toBe('Message LangChain agent')
    await page.locator('#composerOpts').click()
    expect(await focusedId(page)).toBe('enterSendItem')
    expect(await page.locator('#composerMenu [data-setting][aria-disabled="true"]').count()).toBe(9)
    expect(await page.locator('#resetContextBtn').isDisabled()).toBe(true)
    await page.locator('#enterSendItem').click()
    await page.route('**/api/langchain/status', route => route.fulfill({json: {langchain: {ready: true, model: 'test'}}}))
    await page.reload()
    await page.waitForFunction(portalReady)
    await open('langchain-agent')
    await body.fill('Local message')
    await body.press('Enter')
    await page.waitForFunction(() => document.querySelector('#sendState')?.textContent === 'answered')
    expect(chats).toEqual([{body: 'Local message'}])
    expect(sends).toEqual([])
    await page.locator('#composerOpts').click()
    await open('ops')
    expect(await chip.isEnabled()).toBe(true)
    expect(await page.locator('#composeSettings').isVisible()).toBe(false)
    expect(await page.locator('#composerMenu [data-setting][aria-disabled="false"]').count()).toBe(9)
    await open('langchain-agent')
    await page.locator('#homeBtn').click()
    expect(await chip.isEnabled()).toBe(true)
    expect(await page.locator('#sendTo').inputValue()).toBe('')
    await open('langchain-agent')
    await page.locator('#openQueueBtn').click()
    expect(await chip.isEnabled()).toBe(true)
    expect(await page.locator('#sendTo').inputValue()).toBe('')
  })
}, BROWSER_TEST_TIMEOUT_MS)

afterAll(async () => {
  await browser?.close()
  browser = null
})
}
