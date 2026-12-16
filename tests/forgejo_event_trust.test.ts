// Input trust of the consumer, checked against the bridge's own envelope code, so the two cannot drift.
import { describe, expect, test } from 'bun:test'
import {
  buildEnvelope, canonicalEnvelope, createEnvelopeSigner, forgejoEventSubject, signEnvelope, signingKid as bridgeKid,
  type EnvelopeContext, type EventSpec,
} from '../src/forgejo/forgejo_event_envelope.ts'
import { canonicalJson as bridgeCanonical } from '../src/runtime/runtime_config_plane.ts'
import { canonicalJson, prEventSubject, SignerCache, signatureProblem, signingKid, trustedSigners } from '../src/forgejo/forgejo_event_trust.ts'

/** PKCS#8 of an ed25519 key ends with its 32-byte seed (RFC 8410 layout). */
const SEED_BYTES = 32

async function bridgeKeys(publisher = 'forgejo-event-bridge') {
  const pair = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
  const pkcs8 = new Uint8Array(await crypto.subtle.exportKey('pkcs8', pair.privateKey))
  const pub = new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey))
  const signer = await createEnvelopeSigner(publisher, pkcs8.slice(pkcs8.length - SEED_BYTES), pub)
  return { signer, pub, trust: { publisher, publicKeys: [Buffer.from(pub).toString('base64')] } }
}

const CTX: EnvelopeContext = {
  repo: { id: 41, full_name: 'Example-Team/oneshot.sandbox' },
  owner: 'Example-Team',
  name: 'oneshot.sandbox',
  object: 'pr:7',
  observedAt: '2026-12-07T01:00:00Z',
  instance: 'https://forge.example.invalid',
  via: 'webhook',
  delivery: 'd-1',
  publisher: 'forgejo-event-bridge',
}

const PR = {
  number: 7, state: 'open', draft: false, merged: false, author: 'agent-developer', base_ref: 'release-01.12.06a', base_sha: null,
  head_ref: 'feat/14432-x', head_sha: 'a'.repeat(40), merge_commit_sha: null, labels: ['b', 'a'],
}

function spec(kind: string): EventSpec {
  const review = kind === 'review.approved'
    ? { id: 9, state: 'APPROVED' as const, reviewer: 'agent-code-reviewer', commit_id: 'a'.repeat(40), official: true, stale: false, dismissed: false }
    : undefined
  return { kind, discriminator: 'x', occurredAt: '2026-12-07T01:00:00Z', pr: PR, review }
}

const TRIGGER_KINDS = ['pr.opened', 'pr.reopened', 'pr.synchronized', 'pr.draft_changed', 'review.approved']

describe('parity with the bridge', () => {
  test('canonicalJson equals the bridge canonical form of a signed envelope', () => {
    const envelope = buildEnvelope(CTX, spec('review.approved'))
    const { sig: _sig, ...unsigned } = envelope
    expect(canonicalJson(unsigned)).toBe(canonicalEnvelope(envelope))
    const nested = { b: [3, { z: null, a: 'x' }], a: { d: true, c: 1.5 } }
    expect(canonicalJson(nested)).toBe(bridgeCanonical(nested))
  })

  test('signingKid equals the bridge key id', async () => {
    const { pub, signer } = await bridgeKeys()
    expect(signingKid('forgejo-event-bridge', pub)).toBe(bridgeKid('forgejo-event-bridge', pub))
    expect(signingKid('forgejo-event-bridge', pub)).toBe(signer.kid)
  })

  test('prEventSubject equals the bridge subject for each trigger type, mixed case and dots included', () => {
    for (const kind of TRIGGER_KINDS) {
      expect(prEventSubject('forgejo.v1', CTX.repo.full_name, 7, kind), kind).toBe(forgejoEventSubject(CTX.owner, CTX.name, CTX.object, kind))
    }
  })

  test('an envelope the bridge signed is trusted; its live kid is the configured key id', async () => {
    const keys = await bridgeKeys()
    const signers = await trustedSigners(keys.trust)
    expect([...signers.keys()]).toEqual([keys.signer.kid])
    for (const kind of TRIGGER_KINDS) {
      const signed = await signEnvelope(buildEnvelope(CTX, spec(kind)), keys.signer)
      // The consumer reads the bytes off the bus: the JSON round trip is part of the check.
      expect(await signatureProblem(JSON.parse(JSON.stringify(signed)), signers), kind).toBeNull()
    }
  })

  test('the configured bridge key gives the live kid forgejo-event-bridge:f32edd3e9da5', async () => {
    const signers = await trustedSigners({ publisher: 'forgejo-event-bridge', publicKeys: ['Zy8L5q+d/g/YLJbl9g2zIZjN723Q6AqK/Z3btOL6SwM='] })
    expect([...signers.keys()]).toEqual(['forgejo-event-bridge:f32edd3e9da5'])
  })
})

describe('signatureProblem', () => {
  async function signed(kind = 'review.approved') {
    const keys = await bridgeKeys()
    const envelope = JSON.parse(JSON.stringify(await signEnvelope(buildEnvelope(CTX, spec(kind)), keys.signer)))
    return { keys, envelope, signers: await trustedSigners(keys.trust) }
  }

  test('each changed field breaks the signature', async () => {
    const { envelope, signers } = await signed()
    for (const change of [
      (e: any) => { e.pr.head_sha = 'b'.repeat(40) },
      (e: any) => { e.review.reviewer = 'someone' },
      (e: any) => { e.event_type = 'pr.opened' },
      (e: any) => { e.repo.full_name = 'other/repo' },
      (e: any) => { e.extra = 1 },
    ]) {
      const copy = structuredClone(envelope)
      change(copy)
      expect(await signatureProblem(copy, signers)).toBe('signature_invalid')
    }
  })

  test('a missing, malformed or unknown signature is refused with its own code', async () => {
    const { envelope, signers } = await signed()
    const { sig, ...unsigned } = envelope
    expect(await signatureProblem(unsigned, signers)).toBe('signature_missing')
    expect(await signatureProblem({ ...unsigned, sig: null }, signers)).toBe('signature_missing')
    expect(await signatureProblem({ ...unsigned, sig: 'x' }, signers)).toBe('signature_invalid')
    expect(await signatureProblem({ ...unsigned, sig: { ...sig, alg: 'hmac-sha256' } }, signers)).toBe('signature_invalid')
    expect(await signatureProblem({ ...unsigned, sig: { ...sig, value: 7 } }, signers)).toBe('signature_invalid')
    expect(await signatureProblem({ ...unsigned, sig: { ...sig, kid: 'forgejo-event-bridge:000000000000' } }, signers)).toBe('signature_kid_unknown')
    expect(await signatureProblem({ ...unsigned, sig: { ...sig, value: 'AAAA' } }, signers)).toBe('signature_invalid')
    expect(await signatureProblem({ ...unsigned, sig: { ...sig, value: '!!!' } }, signers)).toBe('signature_invalid')
  })

  test('a key of another publisher name does not verify the bridge kid', async () => {
    const { keys, envelope } = await signed()
    const other = await trustedSigners({ publisher: 'other-publisher', publicKeys: keys.trust.publicKeys })
    expect(await signatureProblem(envelope, other)).toBe('signature_kid_unknown')
  })

  test('with two configured keys (rotation), either key verifies', async () => {
    const a = await bridgeKeys()
    const b = await bridgeKeys()
    const signers = await trustedSigners({ publisher: 'forgejo-event-bridge', publicKeys: [...a.trust.publicKeys, ...b.trust.publicKeys] })
    for (const keys of [a, b]) {
      const envelope = JSON.parse(JSON.stringify(await signEnvelope(buildEnvelope(CTX, spec('pr.opened')), keys.signer)))
      expect(await signatureProblem(envelope, signers)).toBeNull()
    }
  })
})

describe('trustedSigners and SignerCache', () => {
  test('a key that is not 32 bytes is left out', async () => {
    const keys = await bridgeKeys()
    const signers = await trustedSigners({ publisher: 'forgejo-event-bridge', publicKeys: ['AAAA', ...keys.trust.publicKeys] })
    expect(signers.size).toBe(1)
  })

  test('the cache imports once per trust value and again after a change', async () => {
    const a = await bridgeKeys()
    const b = await bridgeKeys()
    const cache = new SignerCache()
    const first = await cache.get(a.trust)
    expect(await cache.get({ ...a.trust })).toBe(first)
    const second = await cache.get(b.trust)
    expect(second).not.toBe(first)
    expect([...second.keys()]).toEqual([b.signer.kid])
  })
})
