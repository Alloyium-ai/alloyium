import { describe, expect, test } from 'bun:test'
import {
  FORGEJO_EVENT_SCHEMA,
  buildEnvelope,
  canonicalEnvelope,
  createEnvelopeSigner,
  forgejoEventId,
  forgejoEventSubject,
  isoUtc,
  signEnvelope,
  signingKid,
  verifyEnvelope,
  type EnvelopeContext,
  type EventSpec,
} from '../src/forgejo/forgejo_event_envelope.ts'
import { base64File, generateIdentity } from './_forgejo_event_fixtures.ts'

const b64 = base64File

const CTX: EnvelopeContext = {
  repo: { id: 123, full_name: 'sample-owner/alloyium' },
  owner: 'sample-owner',
  name: 'alloyium',
  object: 'pr:825',
  observedAt: '2026-11-10T03:42:28Z',
  instance: 'forgejo.example',
  via: 'webhook',
  delivery: '5c0cfa7f-0000-4000-8000-000000000001',
  publisher: 'forgejo-event-bridge',
}

const SPEC: EventSpec = {
  kind: 'pr.synchronized',
  discriminator: '0a1b2c',
  occurredAt: '2026-11-10T03:42:27Z',
  pr: { number: 825, state: 'open', draft: false, merged: false, author: 'agent-developer', base_ref: 'release-01.11.05a', base_sha: '86fc', head_ref: 'feat/x', head_sha: '0a1b2c', merge_commit_sha: null, labels: ['foundation'] },
}

describe('times and ids', () => {
  test('isoUtc converts a Forgejo local time with offset to UTC Z with whole seconds', () => {
    expect(isoUtc('2026-11-09T22:42:27-05:00')).toBe('2026-11-10T03:42:27Z')
    expect(isoUtc('not a time')).toBeNull()
  })

  test('event id is a 32 hex content key, stable for the same fact', () => {
    const id = forgejoEventId(123, 'pr:825', 'pr.synchronized', '0a1b2c')
    expect(id).toMatch(/^[0-9a-f]{32}$/)
    expect(forgejoEventId(123, 'pr:825', 'pr.synchronized', '0a1b2c')).toBe(id)
    expect(forgejoEventId(123, 'pr:825', 'pr.synchronized', '0a1b2d')).not.toBe(id)
    expect(forgejoEventId(124, 'pr:825', 'pr.synchronized', '0a1b2c')).not.toBe(id)
  })
})

describe('subjects', () => {
  test('follow the catalog for each family', () => {
    expect(forgejoEventSubject('sample-owner', 'alloyium', 'pr:825', 'pr.opened')).toBe('forgejo.v1.sample-owner.alloyium.pr.825.opened')
    expect(forgejoEventSubject('sample-owner', 'alloyium', 'pr:825', 'pr.draft_changed')).toBe('forgejo.v1.sample-owner.alloyium.pr.825.draft_changed')
    expect(forgejoEventSubject('sample-owner', 'alloyium', 'pr:825', 'review.changes_requested')).toBe('forgejo.v1.sample-owner.alloyium.pr.825.review.changes_requested')
    expect(forgejoEventSubject('sample-owner', 'alloyium', 'ref:refs/heads/feat/a.b', 'ref.pushed')).toBe('forgejo.v1.sample-owner.alloyium.ref.pushed')
    expect(forgejoEventSubject('example-team', 'x', 'release:4', 'release.published')).toBe('forgejo.v1.example-team.x.release.published')
  })

  test('owner and repository tokens are lower case with no dot', () => {
    expect(forgejoEventSubject('sample-org', 'Repo.Name', 'pr:1', 'pr.closed')).toBe('forgejo.v1.sample-org.repo-name.pr.1.closed')
  })
})

describe('envelope', () => {
  test('carries ids, SHAs and states only, with the forgejo.event.v1 shape', () => {
    const envelope = buildEnvelope(CTX, SPEC)
    expect(envelope).toMatchObject({
      schema: FORGEJO_EVENT_SCHEMA,
      event_id: forgejoEventId(123, 'pr:825', 'pr.synchronized', '0a1b2c'),
      event_type: 'pr.synchronized',
      source: { system: 'forgejo', instance: 'forgejo.example', via: 'webhook', publisher: 'forgejo-event-bridge' },
      repo: { id: 123, full_name: 'sample-owner/alloyium' },
      review: null,
      ci: null,
      ref: null,
    })
    expect(JSON.stringify(envelope)).not.toMatch(/title|body|diff/)
  })

  test('the signature verifies, and fails after a change or with another key', async () => {
    const id = await generateIdentity()
    const signer = await createEnvelopeSigner('forgejo-event-bridge', b64(id.seed), b64(id.pub))
    const signed = await signEnvelope(buildEnvelope(CTX, SPEC), signer)
    expect(signed.sig).toMatchObject({ alg: 'ed25519', kid: signingKid('forgejo-event-bridge', id.pub) })
    expect(signed.sig?.value).toMatch(/^[A-Za-z0-9_-]+$/)
    expect(await verifyEnvelope(signed, id.pub)).toBe(true)
    expect(await verifyEnvelope({ ...signed, pr: { ...signed.pr!, head_sha: 'ffff' } }, id.pub)).toBe(false)
    expect(await verifyEnvelope(signed, (await generateIdentity()).pub)).toBe(false)
    const { sig: _sig, ...unsigned } = signed
    expect(await verifyEnvelope(unsigned as any, id.pub)).toBe(false)
  })

  test('the canonical form does not depend on key order', () => {
    const envelope = buildEnvelope(CTX, SPEC)
    const reordered = Object.fromEntries(Object.entries(envelope).reverse()) as typeof envelope
    expect(Object.keys(reordered)[0]).not.toBe(Object.keys(envelope)[0])
    expect(canonicalEnvelope(reordered)).toBe(canonicalEnvelope(envelope))
  })

  test('a seed and a public key of two identities are refused', async () => {
    const a = await generateIdentity()
    const b = await generateIdentity()
    await expect(createEnvelopeSigner('forgejo-event-bridge', a.seed, b.pub)).rejects.toThrow('signing_key_pair_mismatch')
  })
})
