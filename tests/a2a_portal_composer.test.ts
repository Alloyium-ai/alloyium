// Structural and state checks for the Portal composer. The browser suite also measures the
// rendered entry line with both sidebar widths and exercises the real controls.
import { expect, test } from 'bun:test'

const source = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()

test('the flexible message field and fixed send target fit independently of the options grid', () => {
  expect(source).toContain('grid-template-columns:minmax(0,auto) minmax(0,1fr) 44px')
  expect(source).toContain('grid-template-columns:minmax(0,30%) minmax(0,1fr) 44px')
  expect(source).toMatch(/\.composer textarea\{[^}]*min-width:0/)
  expect(source).toMatch(/\.composer #sendBtn\{width:44px;height:44px/)
  expect(source).toMatch(/@container \(max-width:800px\)\{\s*\.compose-settings\{grid-template-columns:repeat\(2,minmax\(0,1fr\)\)/)
})


function sendTypeModule(initial: string | null) {
  const start = source.indexOf("  const SEND_TYPE_DEFAULT='request'")
  const end = source.indexOf('  function normalizedSendModeValue(', start)
  expect(start, 'sendType block not found in a2a_portal.ts').toBeGreaterThan(-1)
  expect(end).toBeGreaterThan(start)
  const block = source.slice(start, end)

  const select = { value: 'request', title: '', onchange: null as null | (() => void) }
  const composer = { dataset: {} as Record<string, string> }
  const store = new Map<string, string>()
  const storage = {
    getItem: (key: string) => (store.has(key) ? store.get(key)! : null),
    setItem: (key: string, value: string) => void store.set(key, String(value)),
  }
  const query = (selector: string) => (selector === '#sendType' ? select : null)
  const documentStub = { querySelector: (selector: string) => (selector === '.composer' ? composer : null) }

  // Mirrors the portal's own boot: the stored value (or the default) seeds the variable, then
  // setupSendType() reconciles it with the DOM. Runs the shipped source, not a copy of it.
  const factory = new Function('$', 'document', 'localStorage', 'stored', `
    let sendType = stored || 'request'
${block}
    return { setupSendType, markSendType, isSendTypeDefault, normalizedSendTypeValue, current: () => sendType }
  `)
  const api = factory(query, documentStub, storage, initial)
  return { api, select, composer, store }
}

test('sendType is restored from storage and written back on change', () => {
  const first = sendTypeModule(null)
  first.api.setupSendType()
  expect(first.select.value).toBe('request')
  expect(first.store.has('a2a.portal.sendType')).toBe(false)

  first.select.value = 'msg'
  first.select.onchange!()
  expect(first.store.get('a2a.portal.sendType')).toBe('msg')
  expect(first.api.current()).toBe('msg')

  // Reload: the stored value seeds the next session and reaches the control.
  const reloaded = sendTypeModule(first.store.get('a2a.portal.sendType')!)
  reloaded.api.setupSendType()
  expect(reloaded.select.value).toBe('msg')
  expect(reloaded.api.current()).toBe('msg')
})

test('sendType rejects values that are not offered by the control', () => {
  const tampered = sendTypeModule('SELECT * FROM messages')
  tampered.api.setupSendType()
  expect(tampered.select.value).toBe('request')
  expect(tampered.api.isSendTypeDefault()).toBe(true)

  tampered.select.value = 'msg'
  tampered.select.onchange!()
  tampered.select.value = 'not-a-type'
  tampered.select.onchange!()
  expect(tampered.store.get('a2a.portal.sendType')).toBe('request')
  expect(tampered.select.value).toBe('not-a-type')
  expect(tampered.api.current()).toBe('request')
})

test('a non-default sendType is reported on .composer for a collapsed options chip', () => {
  const session = sendTypeModule(null)
  session.api.setupSendType()
  expect(session.composer.dataset.sendtype).toBe('request')
  expect(session.composer.dataset.sendtypeDefault).toBe('1')
  expect(session.select.title).toBe('Message type')

  session.select.value = 'msg'
  session.select.onchange!()
  expect(session.composer.dataset.sendtype).toBe('msg')
  expect(session.composer.dataset.sendtypeDefault).toBe('0')
  expect(session.select.title).toContain('non-default')

  // The marker is also visible while the options are on screen.
  expect(source).toContain('.composer[data-sendtype-default="0"] #sendType{')
})

test('sendType persistence is wired into portal boot', () => {
  expect(source).toContain("let sendType=localStorage.getItem('a2a.portal.sendType')||'request'")
  expect(source).toMatch(/setupSendType\(\);setupSendMode\(\);setupSendEncryption\(\)/)
})

// ── T2 (taskboard 11603): the collapsed composer ──────────────────────────────────────────────────
//
// The rendered behaviour (collapsed height, dead cells, chip marker) is measured in
// tests/a2a_portal_composer.browser.test.ts. These guards run in the browser-free PR gate and pin
// the two things a regression would have to undo: the CSS that scopes the collapse to a body state
// (so desktop cannot change), and the chip logic, run from the shipped source against DOM stubs.

test('collapsing hides the settings group without removing the entry or the status', () => {
  const start = source.indexOf('<div class="compose-settings"')
  const end = source.indexOf('</div>', start)
  expect(start).toBeGreaterThan(0)
  const panel = source.slice(start, end)
  for (const id of ['sendTo', 'sendType', 'sendMode', 'sendEncryption', 'resetContextBtn', 'enterSend']) {
    expect(panel).toContain('id="' + id + '"')
  }
  for (const id of ['sendBody', 'sendBtn', 'composerOpts', 'sendState']) {
    expect(source.indexOf('id="' + id + '"')).toBeGreaterThan(end)
  }
  expect(source).toContain('aria-controls="composeSettings"')
  expect(source).toContain('body.composer-collapsed .compose-settings{display:none}')
  expect(source).toContain('id="sendState" class="sendstate" role="status"')
})


test('T2: collapse state persists like the other composer settings and boots right after them', () => {
  expect(source).toContain("const COMPOSER_EXPANDED_KEY='a2a.portal.composerExpanded'")
  expect(source).toMatch(/setupSendType\(\);setupSendMode\(\);setupSendEncryption\(\);setupComposerCollapse\(\)/)
})

type StubNode = {
  hidden: boolean; textContent: string; title: string; disabled: boolean; value: string
  attrs: Record<string, string>; style: { height: string }; onclick: null | (() => void); onchange: null | (() => void)
  setAttribute(name: string, value: string): void; addEventListener(): void
}

function composerBarModule() {
  const start = source.indexOf("  const SEND_TYPE_DEFAULT='request'")
  const end = source.indexOf('  function loadChatContexts(', start)
  expect(start, 'composer settings block not found').toBeGreaterThan(-1)
  expect(end).toBeGreaterThan(start)
  const block = source.slice(start, end)

  const node = (extra: Partial<StubNode> = {}): StubNode => ({
    hidden: false, textContent: '', title: '', disabled: false, value: '', attrs: {}, style: { height: '' }, onclick: null, onchange: null,
    setAttribute(name, value) { this.attrs[name] = value }, addEventListener() {}, ...extra,
  })
  const nodes: Record<string, StubNode> = {
    '#composerOpts': node(), '#coptsTarget': node(), '#coptsFlag': node({ hidden: true }),
    '#enterSend': node(), '#deliverySummary': node(), '#deliveryHint': node(),
    '#sendTo': node({ value: '@agent-1' }), '#sendBody': node(), '#sendType': node(), '#sendMode': node(), '#sendEncryption': node(),
  }
  const composer = { dataset: {} as Record<string, string>, addEventListener() {} }
  const classes = new Set<string>()
  const documentStub = {
    querySelector: (selector: string) => (selector === '.composer' ? composer : null),
    body: { classList: { contains: (c: string) => classes.has(c), toggle: (c: string, on: boolean) => { if (on) classes.add(c); else classes.delete(c) } } },
  }
  const store = new Map<string, string>()
  const storage = {
    getItem: (key: string) => (store.has(key) ? store.get(key)! : null),
    setItem: (key: string, value: string) => void store.set(key, String(value)),
  }
  // Runs the shipped source: the settings variables seed as at boot, then the setup functions run.
  const factory = new Function('$', 'document', 'localStorage', 'window', 'isMobileNav', `
    let sendType='request', sendMode='chat', sendEncryption='off'
${block}
    return {
      setup() { setupSendType(); setupSendMode(); setupSendEncryption(); setupComposerCollapse() },
      renderComposerBar, setComposerExpanded, isComposerCollapsed,
      change(type, mode, enc) { sendType = type; sendMode = mode; sendEncryption = enc; markSendType() },
    }
  `)
  const api = factory((selector: string) => nodes[selector] ?? null, documentStub, storage, { innerHeight: 844 }, () => true)
  return { api, nodes, composer, store, classes }
}

test('T2: the chip marker follows type, mode and encryption, and the type comes from the T1 seam', () => {
  const m = composerBarModule()
  m.api.setup()
  expect(m.classes.has('composer-collapsed'), 'mobile default is collapsed').toBe(true)
  expect(m.store.has('a2a.portal.composerExpanded'), 'the width default is not persisted').toBe(false)
  expect(m.nodes['#coptsFlag'].hidden, 'no marker at defaults').toBe(true)
  expect(m.nodes['#coptsTarget'].textContent).toBe('@agent-1')
  expect(m.nodes['#composerOpts'].attrs['aria-expanded']).toBe('false')

  m.api.change('request', 'job', 'off'); m.api.renderComposerBar()
  expect(m.nodes['#coptsFlag'].hidden, 'mode job marks').toBe(false)
  expect(m.nodes['#composerOpts'].title).toContain('mode job')

  m.api.change('request', 'chat', 'required'); m.api.renderComposerBar()
  expect(m.nodes['#coptsFlag'].hidden, 'encryption required marks').toBe(false)
  expect(m.nodes['#composerOpts'].title).toContain('encryption required')

  m.api.change('msg', 'chat', 'off'); m.api.renderComposerBar()
  expect(m.composer.dataset.sendtypeDefault).toBe('0')
  expect(m.nodes['#coptsFlag'].hidden, 'type msg marks via data-sendtype-default').toBe(false)
  expect(m.nodes['#composerOpts'].title).toContain('type msg')

  m.api.change('request', 'chat', 'off'); m.api.renderComposerBar()
  expect(m.nodes['#coptsFlag'].hidden, 'back to defaults clears the marker').toBe(true)
})

test('T2: toggling the composer persists the choice and reports it on the chip', () => {
  const m = composerBarModule()
  m.api.setup()
  m.api.setComposerExpanded(true)
  expect(m.classes.has('composer-collapsed')).toBe(false)
  expect(m.store.get('a2a.portal.composerExpanded')).toBe('1')
  expect(m.nodes['#composerOpts'].attrs['aria-expanded']).toBe('true')
  m.api.setComposerExpanded(false)
  expect(m.classes.has('composer-collapsed')).toBe(true)
  expect(m.store.get('a2a.portal.composerExpanded')).toBe('0')
  expect(m.nodes['#composerOpts'].attrs['aria-expanded']).toBe('false')
  // A stored choice beats the width default on the next boot.
  const again = composerBarModule()
  again.store.set('a2a.portal.composerExpanded', '1')
  again.api.setup()
  expect(again.classes.has('composer-collapsed')).toBe(false)
})
