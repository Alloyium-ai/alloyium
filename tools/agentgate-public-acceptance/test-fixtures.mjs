export const markers = { state: 'synthetic-owned-state-marker-12721', nonce: 'synthetic-owned-nonce-marker-12721' }

export function runtimeRow(host, uri) {
  return { ts: 1791936000, level: 'debug', logger: 'http.handlers.reverse_proxy', msg: 'upstream roundtrip',
    request: { method: 'GET', host, uri, headers: {} } }
}

export function nativeRows() {
  return [runtimeRow('gateway.example.invalid', '/auth/login'),
    runtimeRow('login.example.invalid', '/application/o/authorize/'),
    runtimeRow('login.example.invalid', '/if/flow/default-authentication-flow/'),
    runtimeRow('login.example.invalid', '/api/v3/flows/executor/default-authentication-flow/')]
}

// Encode every byte. encodeURIComponent leaves an OAuth token's common characters unchanged.
export function encodeAll(value, depth = 1) {
  for (let i = 0; i < depth; i++) value = Array.from(value, char => '%' + char.charCodeAt(0).toString(16).padStart(2, '0')).join('')
  return value
}
