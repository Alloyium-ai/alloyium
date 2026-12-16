import { test } from 'node:test'
import assert from 'node:assert/strict'
import { validateActors, assertHumanSession, publicOrigin, roles } from './native-login.mjs'
import { checkNavigation } from './native-navigation.mjs'
import { ownedKey, requestProof } from './native-machine.mjs'
import { createHash, createPublicKey, verify } from 'node:crypto'

const actors = () => ({ owner: 'fixture', items: roles.map(role => ({ role,
  username: `agentgate-acceptance-fixture-${role}`, password: 'synthetic'.repeat(5) })) })

test('Only the exact owned native role set can enter the public login driver', () => {
  assert.equal(publicOrigin, 'https://gateway.example.invalid')
  assert.equal(validateActors(actors()).length, 7)
  for (const mutate of [a => a.items.pop(), a => a.items[0].role = 'editor',
    a => a.items[0].username = 'unowned', a => a.items[0].password = 'short',
    a => a.items[0].cookies = [], a => a.items[0].session = {}]) {
    const value = actors(); mutate(value); assert.throws(() => validateActors(value))
  }
})

test('Role controls wait for the actual policy route after asynchronous navigation', async () => {
  let rendered = false, route
  const page = { getByRole(role, options) {
    if (role === 'link') return { async click() { route = options.name; rendered = false } }
    if (role === 'heading') return { async waitFor() {
      if (options.name === 'Policies') assert.equal(route, 'Policies')
      rendered = true
    } }
    if (role === 'button') return { async count() { return rendered ? 1 : 0 } }
    throw new Error('Unexpected browser operation')
  } }
  await checkNavigation(page, 'editor', 'private')
  assert(rendered)
})

test('The native session must contain the exact human role and usable subject/CSRF', () => {
  const good = { actor: { kind: 'human', subject: 'actual-native-subject', roles: ['editor'] }, csrf_token: 'private' }
  assertHumanSession(good, 'editor')
  for (const value of [{ ...good, actor: { ...good.actor, kind: 'service' } },
    { ...good, actor: { ...good.actor, subject: '' } }, { ...good, csrf_token: '' }]) {
    assert.throws(() => assertHumanSession(value, 'editor'))
  }
  assert.throws(() => assertHumanSession(good, 'approver'))
})

test('The owned proof signs the exact body, method and URI with a fresh nonce', () => {
  const key = ownedKey(), body = Buffer.from('{"reason":"owned native fixture"}'), challenge = { audience: publicOrigin, epoch: 'current-epoch' }
  const token = requestProof('owned-agent', 'POST', '/api/v1/requests?exact=1', body, key.privateKey, challenge)
  const [header, payload, signature] = token.split('.')
  const claims = JSON.parse(Buffer.from(payload, 'base64url'))
  assert.deepEqual({ method: claims.method, path: claims.path, body: claims.body_sha256 }, {
    method: 'POST', path: '/api/v1/requests?exact=1', body: createHash('sha256').update(body).digest('hex') })
  const publicKey = createPublicKey({ format: 'der', type: 'spki', key: Buffer.concat([
    Buffer.from('302a300506032b6570032100', 'hex'), Buffer.from(key.publicKey, 'base64url')]) })
  assert(verify(null, Buffer.from(header + '.' + payload), publicKey, Buffer.from(signature, 'base64url')))
  assert(!verify(null, Buffer.from(header + '.' + payload + 'changed'), publicKey, Buffer.from(signature, 'base64url')))
  assert.equal(key.rawPrivate.length, 64)
  const second = requestProof('owned-agent', 'POST', claims.path, body, key.privateKey, challenge)
  assert.notEqual(JSON.parse(Buffer.from(second.split('.')[1], 'base64url')).nonce, claims.nonce)
})

test('The proof rejects another audience or missing epoch', () => {
  const key = ownedKey()
  for (const challenge of [{ audience: 'https://other.invalid', epoch: 'epoch' }, { audience: publicOrigin, epoch: '' }]) {
    assert.throws(() => requestProof('owned-agent', 'GET', '/api/v1/policies', Buffer.alloc(0), key.privateKey, challenge))
  }
})
