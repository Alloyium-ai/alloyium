// The browser suite exercises the settings menu. These checks cover its persistent message type.
import { expect, test } from 'bun:test'

const source = await Bun.file(new URL('../a2a_portal.ts', import.meta.url)).text()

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
})

test('sendType persistence is wired into portal boot', () => {
  expect(source).toContain("let sendType=localStorage.getItem('a2a.portal.sendType')||'request'")
  expect(source).toMatch(/setupSendType\(\);setupSendMode\(\);setupSendEncryption\(\)/)
})
