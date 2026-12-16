import test from 'node:test'
import assert from 'node:assert/strict'
import { credentialMatches, scanRuntime } from './log-scan.mjs'
import { markers, nativeRows, runtimeRow, encodeAll } from './test-fixtures.mjs'
const lines = rows => rows.map(row => JSON.stringify(row)).join('\n')

function markerFree(report) {
  let text = JSON.stringify(report)
  for (let depth = 0; depth <= 3; depth++) {
    for (const marker of Object.values(markers)) assert(!text.includes(marker), 'Safe output must omit owned markers')
    try { text = decodeURIComponent(text) } catch { break }
  }
}

test('requires runtime records and all four native login coverage stages', () => {
  for (const text of ['{}', 'null', '[]', '17', '"text"', 'not json', '{"logger":"http.handlers.reverse_proxy"}']) {
    const report = scanRuntime(text, markers)
    assert.equal(report.records, 0)
    assert.equal(report.coverage_complete, false)
  }
  const rows = nativeRows()
  assert.equal(scanRuntime(lines(rows), markers).coverage_complete, true)
  for (let missing = 0; missing < rows.length; missing++) {
    assert.equal(scanRuntime(lines(rows.filter((_, i) => i !== missing)), markers).coverage_complete, false)
  }
  const unrelated = runtimeRow('unrelated.example', '/auth/login')
  assert.equal(scanRuntime(lines([unrelated]), markers).coverage_complete, false)
})

test('rejects incorrect runtime types as native coverage', () => {
  for (const override of [{ ts: '1791936000' }, { level: 'unknown' }, { logger: '' }, { msg: null }]) {
    assert.equal(scanRuntime(lines([{ ...nativeRows()[0], ...override }]), markers).records, 0)
  }
  for (const request of [null, [], { method: 'GET', host: 'gateway.example.invalid', uri: '/auth/login', headers: null }]) {
    const report = scanRuntime(lines([{ ...nativeRows()[0], request }]), markers)
    assert.equal(report.coverage_complete, false)
    assert.equal(report.coverage.app_login, 0)
  }
})

test('checks Referer arrays, arbitrary structured fields and object keys without leaking path values', () => {
  const row = { request: { headers: { Referer: [encodeAll(markers.state), encodeAll(markers.nonce, 3)] } },
    extra: [{ result: markers.nonce }], [markers.state]: { [encodeAll(markers.nonce, 2)]: markers.state } }
  const hits = credentialMatches(row, markers)
  assert.deepEqual(hits.slice(0, 3).map(hit => hit.path), ['/request/headers/Referer/0', '/request/headers/Referer/1', '/extra/0/result'])
  assert.equal(hits.filter(hit => hit.field_kind === 'object_key').length, 2)
  markerFree(hits)
})

test('sanitizes marker-bearing logger, host and encoded keys in safe scan metadata', () => {
  const row = { ...runtimeRow(markers.nonce, '/'), logger: encodeAll(markers.state, 2),
    [encodeAll(markers.nonce, 3)]: markers.state }
  const report = scanRuntime(lines([...nativeRows(), row]), markers)
  assert.equal(report.coverage_complete, true)
  assert(report.hits.some(hit => hit.logger.startsWith('[owned-marker:') && hit.host.startsWith('[owned-marker:')))
  markerFree(report)
})

test('detects genuinely percent-encoded owned markers at each depth 1 through 3', () => {
  for (const depth of [1, 2, 3]) {
    const encoded = encodeAll(markers.state, depth)
    assert(!encoded.includes(markers.state))
    const hits = credentialMatches({ data: encoded }, markers)
    assert.equal(hits.length, 1)
    assert.equal(hits[0].decoding_depth, depth)
    assert.deepEqual(hits[0].marker_types, ['state'])
  }
})

test('detects encoded bytes inside malformed percent input at depths 1 through 3', () => {
  for (const depth of [1, 2, 3]) {
    const report = credentialMatches({ data: '%ZZ%' + encodeAll(markers.nonce, depth) + '%E0%A4%A' }, markers)
    assert.equal(report[0].decoding_depth, depth)
    assert.deepEqual(report[0].marker_types, ['nonce'])
  }
})

test('accepts redacted native coverage and validates the exact owned marker types', () => {
  const rows = nativeRows()
  rows[2].request.headers.Referer = ['/flow?next=REDACTED']
  const report = scanRuntime(lines(rows), markers)
  assert.equal(report.retained_fields, 0)
  assert.equal(report.coverage_complete, true)
  for (const invalid of [null, {}, { state: 'short', nonce: markers.nonce }, { state: 20, nonce: markers.nonce }]) {
    assert.throws(() => scanRuntime('{}', invalid), /Owned markers are required/)
  }
})
