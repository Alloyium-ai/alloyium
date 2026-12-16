// Taskboard 11601 (T3) — sidebar render batching, scroll and focus preservation.
//
// The portal UI is a single template literal inside a2a_portal.ts, so there is no module to
// import. These tests slice the *shipped* client functions out of that literal and execute
// them against injected fakes, which keeps the assertions load-bearing: mutate the shipped
// source and the executed tests go red (see the two "unbatched build" negative controls).
import { describe, expect, test } from 'bun:test'

const portalSource = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()

/** Slice a whole function declaration out of the portal client source by its exact header. */
function declaration(header: string): string {
  const at = portalSource.indexOf(header)
  if (at < 0) throw new Error('portal client source no longer contains: ' + header)
  if (portalSource.indexOf(header, at + 1) >= 0) throw new Error('ambiguous header: ' + header)
  let depth = 0
  let quote = ''
  for (let i = at + header.length - 1; i < portalSource.length; i += 1) {
    const ch = portalSource[i]
    if (quote) {
      if (ch === '\\') i += 1
      else if (ch === quote) quote = ''
      continue
    }
    if (ch === "'" || ch === '"' || ch === '`') quote = ch
    else if (ch === '{') depth += 1
    else if (ch === '}') {
      depth -= 1
      if (depth === 0) return portalSource.slice(at, i + 1)
    }
  }
  throw new Error('unbalanced braces after: ' + header)
}

const applyPortalEventSrc = declaration('function applyPortalEvent(e){')
const applyPortalSnapshotSrc = declaration('function applyPortalSnapshot(e){')
const renderSidebarSrc = declaration('function renderSidebar(){')
const renderPresenceListSrc = declaration('function renderPresenceList(){')
const paintIntoSrc = declaration('function paintInto(el,html){')
const sidebarFocusKeySrc = declaration('function sidebarFocusKey(el){')
const scheduleSrc = declaration('function scheduleSidebarRender(){')
const flushSrc = declaration('function flushSidebarRender(){')

// ── event-path sandbox: real scheduler + real applyPortalEvent, fake everything else ────────

interface EventSandbox {
  applyPortalEvent(event: unknown): void
  channels(): { name: string; count: number }[]
  renders(): number
  framesRequested(): number
  runFrame(): void
}

function makeEventSandbox(mutate: (src: string) => string = src => src): EventSandbox {
  let renders = 0
  let framesRequested = 0
  let queued: (() => void)[] = []

  const body = mutate([
    'let sidebarFrame=0',
    scheduleSrc,
    flushSrc,
    applyPortalSnapshotSrc,
    applyPortalEventSrc,
    'return {applyPortalEvent,channels:()=>chans}',
  ].join('\n'))

  const factory = new Function(
    'requestAnimationFrame', 'renderSidebar', 'rememberPortalSeq', 'setRealtime',
    'scheduleChannelRefresh', 'loadPresence', 'isSendLifecycleEvent', 'applySendLifecycleEvent',
    'portalEventMessage', 'messageTouchesActive', 'queueActiveMessage', 'epochMs',
    'fetch', 'activePath', 'render', 'active', 'HOME', 'chans',
    body,
  )

  const api = factory(
    (cb: () => void) => { framesRequested += 1; queued.push(cb); return queued.length },
    () => { renders += 1 },
    () => {}, () => {}, () => {}, () => {},
    () => false, () => {},
    (e: any) => ({ id: e.payload.id, channel: e.payload.channel, kind: 'topic', from: e.payload.from, t: e.payload.t }),
    () => false, () => {},
    (t: unknown) => Number(t) || 0,
    () => { throw new Error('no fetch expected') },
    () => '/api/channels/ops',
    () => {},
    'ops', '__fleet_dashboard__',
    [{ name: 'ops', kind: 'topic', count: 0, lastT: 0, lastFrom: '' }],
  )

  return {
    applyPortalEvent: api.applyPortalEvent,
    channels: api.channels,
    renders: () => renders,
    framesRequested: () => framesRequested,
    runFrame() {
      const batch = queued
      queued = []
      for (const cb of batch) cb()
    },
  }
}

function busMessage(n: number) {
  return {
    seq: n + 1,
    event_type: 'a2a.message.v1',
    ts: 1_700_000_000_000 + n,
    payload: { id: 'm-' + n, channel: 'ops', from: 'agent-1', t: 1_700_000_000_000 + n },
  }
}

describe('sidebar render batching (AC1)', () => {
  test('a 50-message burst inside one frame rebuilds #channels exactly once', () => {
    const sandbox = makeEventSandbox()

    for (let i = 0; i < 50; i += 1) sandbox.applyPortalEvent(busMessage(i))

    // every event really reached the handler — the counter below is not measuring a no-op
    expect(sandbox.channels()[0].count).toBe(50)
    expect(sandbox.renders()).toBe(0)
    expect(sandbox.framesRequested()).toBe(1)

    sandbox.runFrame()
    expect(sandbox.renders()).toBe(1)
  })

  test('bursts spread over five frames render at most once per frame', () => {
    const sandbox = makeEventSandbox()

    for (let frame = 0; frame < 5; frame += 1) {
      for (let i = 0; i < 10; i += 1) sandbox.applyPortalEvent(busMessage(frame * 10 + i))
      sandbox.runFrame()
    }

    expect(sandbox.channels()[0].count).toBe(50)
    expect(sandbox.framesRequested()).toBe(5)
    expect(sandbox.renders()).toBe(5)
  })

  test('an idle scheduler leaves no frame pending', () => {
    const sandbox = makeEventSandbox()
    sandbox.applyPortalEvent(busMessage(0))
    sandbox.runFrame()
    sandbox.applyPortalEvent(busMessage(1))
    expect(sandbox.framesRequested()).toBe(2)
    sandbox.runFrame()
    expect(sandbox.renders()).toBe(2)
  })

  test('a portal snapshot repaints through the scheduler too', () => {
    const sandbox = makeEventSandbox()
    sandbox.applyPortalEvent({
      seq: 1,
      event_type: 'portal.snapshot.v1',
      payload: { channels: [{ name: 'ops', count: 3 }, { name: '@agent-1', count: 1 }] },
    })
    expect(sandbox.renders()).toBe(0)
    expect(sandbox.framesRequested()).toBe(1)
    sandbox.runFrame()
    expect(sandbox.renders()).toBe(1)
    expect(sandbox.channels().map(c => c.name)).toEqual(['ops', '@agent-1'])
  })
})

describe('sidebar render batching negative controls (AC4)', () => {
  test('reverting applyPortalEvent to a direct renderSidebar() call fails the burst budget', () => {
    const unbatched = makeEventSandbox(src =>
      src.replace('scheduleSidebarRender();', 'renderSidebar();'))

    for (let i = 0; i < 50; i += 1) unbatched.applyPortalEvent(busMessage(i))

    expect(unbatched.renders()).toBe(50)
    expect(unbatched.framesRequested()).toBe(0)
  })

  test('dropping the pending-frame guard fails the burst budget', () => {
    const unguarded = makeEventSandbox(src =>
      src.replace('if(!sidebarFrame)sidebarFrame=requestAnimationFrame', 'sidebarFrame=requestAnimationFrame'))

    for (let i = 0; i < 50; i += 1) unguarded.applyPortalEvent(busMessage(i))

    expect(unguarded.framesRequested()).toBe(50)
    unguarded.runFrame()
    expect(unguarded.renders()).toBe(50)
  })
})

// ── paintInto sandbox: real helper against a DOM model of innerHTML replacement ─────────────

// Task 11607 adds the three collapse controls to the model: each is a button that carries
// its own toggle attribute plus a host/primary attribute, and nothing else.
type ToggleKind = 'collapse' | 'sub' | 'offline'
type RowAttrs = {
  id?: string
  agent?: string
  ch?: string
  host?: string
  primary?: string
  toggle?: ToggleKind
}

const TOGGLE_ATTR: Record<ToggleKind, string> = {
  collapse: 'data-collapse-toggle',
  sub: 'data-sub-toggle',
  offline: 'data-offline-toggle',
}

const cssShim = { escape: (v: unknown) => String(v).replace(/[^a-zA-Z0-9_-]/g, c => '\\' + c) }
const unescapeCss = (v: string) => v.replace(/\\(.)/g, '$1')

class FakeRow {
  id: string
  dataset: Record<string, string> = {}
  private attrs = new Set<string>()
  constructor(readonly region: FakeRegion, attrs: RowAttrs) {
    this.id = attrs.id ?? ''
    if (attrs.agent !== undefined) {
      this.dataset.agent = attrs.agent
      this.attrs.add('data-agent')
    }
    if (attrs.ch !== undefined) {
      this.dataset.ch = attrs.ch
      this.attrs.add('data-ch')
    }
    if (attrs.host !== undefined) {
      this.dataset.host = attrs.host
      this.attrs.add('data-host')
    }
    if (attrs.primary !== undefined) {
      this.dataset.primary = attrs.primary
      this.attrs.add('data-primary')
    }
    if (attrs.toggle) this.attrs.add(TOGGLE_ATTR[attrs.toggle])
  }
  hasAttribute(name: string): boolean {
    return this.attrs.has(name)
  }
  matches(selector: string): boolean {
    let m = /^\[data-agent="(.*)"\]$/.exec(selector)
    if (m) return this.dataset.agent === unescapeCss(m[1])
    m = /^\[data-ch="(.*)"\]$/.exec(selector)
    if (m) return this.dataset.ch === unescapeCss(m[1])
    // compound selectors: the toggle attribute must be present AND carry the given value,
    // so a row that carries data-host for another reason cannot answer for a toggle
    m = /^\[data-collapse-toggle\]\[data-host="(.*)"\]$/.exec(selector)
    if (m) return this.attrs.has(TOGGLE_ATTR.collapse) && this.dataset.host === unescapeCss(m[1])
    m = /^\[data-sub-toggle\]\[data-primary="(.*)"\]$/.exec(selector)
    if (m) return this.attrs.has(TOGGLE_ATTR.sub) && this.dataset.primary === unescapeCss(m[1])
    m = /^\[data-offline-toggle\]\[data-host="(.*)"\]$/.exec(selector)
    if (m) return this.attrs.has(TOGGLE_ATTR.offline) && this.dataset.host === unescapeCss(m[1])
    // bare attribute presence, used by the tests to pick a fixture row
    m = /^\[([a-z-]+)\]$/.exec(selector)
    if (m) return this.attrs.has(m[1])
    m = /^#(.*)$/.exec(selector)
    if (m) return this.id !== '' && this.id === unescapeCss(m[1])
    return false
  }
  focus(options?: { preventScroll?: boolean }) {
    this.region.doc.activeElement = this
    // a real browser scrolls a newly focused element into view unless preventScroll is set
    if (!options || !options.preventScroll) this.region.scrollTop = 0
  }
}

class FakeDoc {
  readonly body = { tag: 'body' }
  activeElement: unknown = this.body
}

class FakeRegion {
  scrollTop = 0
  private html = ''
  private rows: FakeRow[] = []
  constructor(readonly doc: FakeDoc) {}
  get innerHTML() { return this.html }
  set innerHTML(next: string) {
    // innerHTML replacement destroys every child: focus is lost and scrollTop clamps to 0
    if (this.rows.includes(this.doc.activeElement as FakeRow)) this.doc.activeElement = this.doc.body
    this.html = next
    this.rows = parseRows(next).map(attrs => new FakeRow(this, attrs))
    this.scrollTop = 0
  }
  contains(node: unknown) { return this.rows.includes(node as FakeRow) }
  querySelector(selector: string) { return this.rows.find(row => row.matches(selector)) ?? null }
}

function parseRows(html: string): RowAttrs[] {
  const rows: RowAttrs[] = []
  for (const m of html.matchAll(/data-agent="([^"]*)"/g)) rows.push({ agent: m[1] })
  for (const m of html.matchAll(/data-ch="([^"]*)"/g)) rows.push({ ch: m[1] })
  for (const m of html.matchAll(/ id="([^"]*)"/g)) rows.push({ id: m[1] })
  for (const m of html.matchAll(/data-collapse-toggle\b[^>]*\bdata-host="([^"]*)"/g)) {
    rows.push({ toggle: 'collapse', host: m[1] })
  }
  for (const m of html.matchAll(/data-sub-toggle\b[^>]*\bdata-primary="([^"]*)"/g)) {
    rows.push({ toggle: 'sub', primary: m[1] })
  }
  for (const m of html.matchAll(/data-offline-toggle\b[^>]*\bdata-host="([^"]*)"/g)) {
    rows.push({ toggle: 'offline', host: m[1] })
  }
  return rows
}

// ids chosen to include a character CSS.escape has to escape, not for tidiness
const AGENTS = ['agent-1', 'agent-code-reviewer', 'a2a-portal.nodeb', 'codex-gw', 'claude-gw']
const agentRows = () => AGENTS.map(id => '<button class="pr" data-agent="' + id + '">' + id + '</button>').join('')
const channelRows = (counts: number[]) =>
  counts.map((n, i) => '<div class="ch" data-ch="ops-' + i + '"><span class="c">' + n + '</span></div>').join('')

// One of each collapse control, mirroring renderHostHead / renderSubToggle / the offline
// bucket head in a2a_portal.ts. Values carry a dot so CSS.escape has to work on them.
const COLLAPSE_HOST = 'nodeb.node'
const SUB_PRIMARY = 'agent-code-reviewer'
const OFFLINE_HOST = 'nodea-45'
const toggleRows = () =>
  '<button class="hosttoggle" type="button" data-collapse-toggle data-host="' + COLLAPSE_HOST +
    '" aria-expanded="true"><span class="chev"></span></button>' +
  '<button class="subtoggle" type="button" data-sub-toggle data-primary="' + SUB_PRIMARY +
    '" aria-expanded="false"><span class="chev"></span></button>' +
  '<button class="buckettoggle" type="button" data-offline-toggle data-host="' + OFFLINE_HOST +
    '" aria-expanded="false"><span class="chev"></span></button>'
// the #presence region holds agent rows and the collapse controls side by side
const presenceFixture = () => agentRows() + toggleRows()

function makePaintSandbox() {
  const doc = new FakeDoc()
  const factory = new Function('document', 'CSS', [
    sidebarFocusKeySrc,
    paintIntoSrc,
    'return {paintInto,sidebarFocusKey}',
  ].join('\n'))
  const api = factory(doc, cssShim)
  return {
    doc,
    region: new FakeRegion(doc),
    paintInto: api.paintInto as (el: unknown, html: string) => void,
    sidebarFocusKey: api.sidebarFocusKey as (el: unknown) => string,
  }
}

describe('paintInto preserves sidebar scroll (AC2)', () => {
  test('scroll offset survives a repaint triggered mid-list', () => {
    const { region, paintInto } = makePaintSandbox()
    region.innerHTML = agentRows()
    region.scrollTop = 150

    paintInto(region, agentRows())

    expect(region.scrollTop).toBe(150)
  })

  test('negative control: a bare innerHTML write loses the scroll offset', () => {
    const { region } = makePaintSandbox()
    region.innerHTML = agentRows()
    region.scrollTop = 150

    region.innerHTML = agentRows()

    expect(region.scrollTop).toBe(0)
  })

  test('scroll is preserved even when the rendered rows change', () => {
    const { region, paintInto } = makePaintSandbox()
    region.innerHTML = channelRows([1, 2, 3])
    region.scrollTop = 64

    paintInto(region, channelRows([9, 9, 9]))

    expect(region.scrollTop).toBe(64)
    expect(region.innerHTML).toContain('>9<')
  })

  test('a missing region is a no-op', () => {
    const { paintInto } = makePaintSandbox()
    expect(() => paintInto(null, agentRows())).not.toThrow()
  })
})

describe('paintInto preserves sidebar keyboard focus (AC3)', () => {
  test('focus on an agent row survives a repaint', () => {
    const { doc, region, paintInto } = makePaintSandbox()
    region.innerHTML = agentRows()
    const focused = region.querySelector('[data-agent="a2a-portal.nodeb"]')!
    focused.focus({ preventScroll: true })
    region.scrollTop = 120
    expect(doc.activeElement).toBe(focused)

    paintInto(region, agentRows())

    expect(doc.activeElement).not.toBe(focused) // the row really was rebuilt
    expect((doc.activeElement as FakeRow).dataset.agent).toBe('a2a-portal.nodeb')
    expect(region.scrollTop).toBe(120)
  })

  test('negative control: a bare innerHTML write drops focus out of the sidebar', () => {
    const { doc, region } = makePaintSandbox()
    region.innerHTML = agentRows()
    region.querySelector('[data-agent="agent-1"]')!.focus({ preventScroll: true })

    region.innerHTML = agentRows()

    expect(doc.activeElement).toBe(doc.body)
  })

  test('focus on a channel row survives a repaint', () => {
    const { doc, region, paintInto } = makePaintSandbox()
    region.innerHTML = channelRows([1, 2, 3])
    region.querySelector('[data-ch="ops-1"]')!.focus({ preventScroll: true })

    paintInto(region, channelRows([4, 5, 6]))

    expect((doc.activeElement as FakeRow).dataset.ch).toBe('ops-1')
  })

  test('focus outside the region is left alone', () => {
    const { doc, region, paintInto } = makePaintSandbox()
    region.innerHTML = agentRows()
    const outside = { id: 'agentSearch' }
    doc.activeElement = outside
    region.scrollTop = 40

    paintInto(region, agentRows())

    expect(doc.activeElement).toBe(outside)
    expect(region.scrollTop).toBe(40)
  })

  test('a focused row that the repaint removes does not throw and keeps the scroll offset', () => {
    const { doc, region, paintInto } = makePaintSandbox()
    region.innerHTML = agentRows()
    region.querySelector('[data-agent="codex-gw"]')!.focus({ preventScroll: true })
    region.scrollTop = 88

    expect(() => paintInto(region, '<div class="agent-empty">No matching agents</div>')).not.toThrow()

    expect(doc.activeElement).toBe(doc.body)
    expect(region.scrollTop).toBe(88)
  })
})

// Task 11607 — the 12s loadPresence() -> renderPresenceList() -> paintInto() cycle rebuilds
// every collapse control. Without a focus key for the toggle itself, a keyboard user on a
// toggle is dropped to <body> on the next repaint.
describe('collapse toggles keep keyboard focus across a presence repaint (task 11607)', () => {
  const CASES = [
    {
      title: 'host collapse toggle',
      lookup: '[data-collapse-toggle]',
      datasetKey: 'host',
      datasetValue: COLLAPSE_HOST,
      key: '[data-collapse-toggle][data-host="nodeb\\.node"]',
    },
    {
      title: 'sub-agent toggle',
      lookup: '[data-sub-toggle]',
      datasetKey: 'primary',
      datasetValue: SUB_PRIMARY,
      key: '[data-sub-toggle][data-primary="agent-code-reviewer"]',
    },
    {
      title: 'offline bucket toggle',
      lookup: '[data-offline-toggle]',
      datasetKey: 'host',
      datasetValue: OFFLINE_HOST,
      key: '[data-offline-toggle][data-host="nodea-45"]',
    },
  ]

  for (const c of CASES) {
    test('a focused ' + c.title + ' survives a repaint', () => {
      const { doc, region, paintInto, sidebarFocusKey } = makePaintSandbox()
      region.innerHTML = presenceFixture()
      const toggle = region.querySelector(c.lookup) as FakeRow
      expect(toggle).not.toBeNull()
      toggle.focus({ preventScroll: true })
      region.scrollTop = 96
      expect(doc.activeElement).toBe(toggle)

      paintInto(region, presenceFixture())

      const active = doc.activeElement as FakeRow
      expect(active).not.toBe(doc.body)
      expect(active).not.toBe(toggle) // the button really was rebuilt
      expect(active.dataset[c.datasetKey]).toBe(c.datasetValue)
      expect(region.scrollTop).toBe(96)
      expect(sidebarFocusKey(region)).toBe(c.key)
    })
  }
})

describe('sidebar batching wiring', () => {
  test('the bus-message path schedules instead of rendering', () => {
    expect(applyPortalEventSrc).toContain('scheduleSidebarRender()')
    expect(applyPortalEventSrc).not.toContain('renderSidebar(')
    expect(applyPortalEventSrc).not.toContain('renderSidebar();if(messageTouchesActive')
    expect(applyPortalSnapshotSrc).toContain('scheduleSidebarRender()')
    expect(applyPortalSnapshotSrc).not.toContain('renderSidebar(')
  })

  test('the scheduler mirrors the message-pane queue/flush pair', () => {
    expect(portalSource).toContain('flushActiveTimer=0, channelRefreshTimer=0, sidebarFrame=0')
    expect(scheduleSrc).toBe('function scheduleSidebarRender(){if(!sidebarFrame)sidebarFrame=requestAnimationFrame(flushSidebarRender)}')
    expect(flushSrc).toBe('function flushSidebarRender(){sidebarFrame=0;renderSidebar()}')
  })

  test('every sidebar region paints through the shared helper', () => {
    expect(renderSidebarSrc).toContain("paintInto($('#channels')")
    expect(renderSidebarSrc).not.toContain('.innerHTML=')
    expect(renderPresenceListSrc).toContain('paintInto(el,')
    expect(renderPresenceListSrc).not.toContain('.innerHTML=')
    expect(paintIntoSrc).toContain('preventScroll:true')
  })

  test('user-initiated navigation still paints synchronously', () => {
    // a click must move the .active highlight in the same task; only the bus path is batched
    expect(declaration('async function open_(name){')).toContain('renderSidebar()')
    expect(declaration('function openHome(){')).toContain('renderSidebar()')
    expect(declaration('async function loadChannels(){')).toContain('renderSidebar()')
  })
})
