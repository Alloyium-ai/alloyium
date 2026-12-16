import { createHash, generateKeyPairSync, randomBytes, sign } from 'node:crypto'
import assert from 'node:assert/strict'
import { publicOrigin } from './native-login.mjs'

export function ownedKey() {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519')
  const seed = privateKey.export({ format: 'der', type: 'pkcs8' }).subarray(-32)
  const publicBytes = publicKey.export({ format: 'der', type: 'spki' }).subarray(-32)
  return { privateKey, publicKey: publicBytes.toString('base64url'), rawPrivate: Buffer.concat([seed, publicBytes]) }
}

export function requestProof(subject, method, path, bytes, key, challenge) {
  assert.equal(challenge.audience, publicOrigin)
  assert(typeof challenge.epoch === 'string' && challenge.epoch.length > 0)
  const claims = { aud: challenge.audience, epoch: challenge.epoch, sub: subject, method, path,
    body_sha256: createHash('sha256').update(bytes).digest('hex'), iat: Math.floor(Date.now() / 1000),
    nonce: randomBytes(32).toString('base64url') }
  const unsigned = Buffer.from('{"alg":"EdDSA","typ":"alloyium-request-proof-v1"}').toString('base64url') + '.' + Buffer.from(JSON.stringify(claims)).toString('base64url')
  return unsigned + '.' + sign(null, Buffer.from(unsigned), key).toString('base64url')
}

export async function machineCall(subject, key, path, method, body, operation) {
  assert(path.startsWith('/api/v1/'))
  const transport = { redirect: 'error', headers: { 'User-Agent': 'Go-http-client/1.1' } }
  const reply = await fetch(publicOrigin + '/api/v1/machine-challenge', transport)
  assert.equal(reply.status, 200)
  const bytes = body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(body))
  const proof = requestProof(subject, method, path, bytes, key, await reply.json())
  const response = await fetch(publicOrigin + path, { method, redirect: 'error',
    headers: { ...transport.headers, 'Content-Type': 'application/json', Authorization: 'Alloyium-Proof ' + proof,
      'X-Request-ID': operation, 'Idempotency-Key': operation }, body: method === 'GET' ? undefined : bytes })
  return { status: response.status, body: await response.json() }
}
