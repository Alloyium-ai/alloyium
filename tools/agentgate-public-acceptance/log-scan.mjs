import { createHash } from 'node:crypto'

const markerNames = ['state', 'nonce']
const levels = new Set(['debug', 'info', 'warn', 'error', 'fatal', 'panic'])
const hash = value => createHash('sha256').update(value).digest('hex')
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value)

function decode(value) {
  try { return decodeURIComponent(value) } catch { return value.replace(/%([0-9a-f]{2})/gi, (_, byte) => String.fromCharCode(parseInt(byte, 16))) }
}

function match(value, markers, maxDepth = 3) {
  let decoded = value
  for (let depth = 0; depth <= maxDepth; depth++) {
    const present = markerNames.filter(name => decoded.includes(markers[name]))
    if (present.length) return { marker_types: present, decoding_depth: depth, value_sha256: hash(value) }
    decoded = decode(decoded)
  }
}

function validateMarkers(markers) {
  if (!object(markers) || markerNames.some(name => typeof markers[name] !== 'string' || markers[name].length < 20)) {
    throw new Error('Owned markers are required')
  }
}

function safeLabel(value, markers) {
  if (typeof value !== 'string') return '[unavailable]'
  return match(value, markers) ? '[owned-marker:' + hash(value) + ']' : value
}

function pointer(key, markers) {
  return safeLabel(key, markers).replaceAll('~', '~0').replaceAll('/', '~1')
}

export function credentialMatches(record, markers, maxDepth = 3) {
  validateMarkers(markers)
  const hits = []
  function check(value, path, fieldKind) {
    const found = match(value, markers, maxDepth)
    if (found) hits.push({ path, field_kind: fieldKind, ...found })
  }
  function walk(value, path) {
    if (typeof value === 'string') check(value, path, 'value')
    else if (Array.isArray(value)) value.forEach((child, i) => walk(child, path + '/' + i))
    else if (object(value)) for (const [key, child] of Object.entries(value)) {
      const childPath = path + '/' + pointer(key, markers)
      check(key, childPath, 'object_key')
      walk(child, childPath)
    }
  }
  walk(record, '')
  return hits
}

function runtimeRecord(row) {
  return object(row) && Number.isFinite(row.ts) && row.ts > 0 && levels.has(row.level) &&
    typeof row.logger === 'string' && row.logger.length > 0 && typeof row.msg === 'string' && row.msg.length > 0
}

function addCoverage(row, coverage) {
  const request = row.request
  if (row.logger !== 'http.handlers.reverse_proxy' || !object(request) || !object(request.headers) ||
      typeof request.method !== 'string' || typeof request.uri !== 'string' || typeof request.host !== 'string') return
  const path = request.uri.split(/[?#]/, 1)[0]
  if (request.host === 'gateway.example.invalid' && path === '/auth/login') coverage.app_login++
  if (request.host !== 'login.example.invalid') return
  if (path === '/application/o/authorize/') coverage.idp_authorize++
  if (path.startsWith('/if/flow/')) coverage.idp_flow++
  if (path.startsWith('/api/v3/flows/executor/')) coverage.idp_executor++
}

export function scanRuntime(text, markers) {
  validateMarkers(markers)
  const hits = [], coverage = { app_login: 0, idp_authorize: 0, idp_flow: 0, idp_executor: 0 }
  let records = 0
  for (const line of text.split('\n').filter(Boolean)) {
    let row
    try { row = JSON.parse(line) } catch { continue }
    if (runtimeRecord(row)) { records++; addCoverage(row, coverage) }
    for (const hit of credentialMatches(row, markers)) hits.push({
      logger: safeLabel(row?.logger, markers), host: safeLabel(row?.request?.host, markers), ...hit,
    })
  }
  return { records, coverage, coverage_complete: Object.values(coverage).every(count => count > 0),
    retained_fields: hits.length, hits }
}
