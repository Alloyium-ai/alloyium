#!/usr/bin/env bun
// Verify `forgejo.event.v1` envelopes (ticket 13658 acceptance, design 12 N6).
//
//   nats --creds reader.creds consumer next FORGEJO_EVENTS canary --count 2 \
//     | bun scripts/sdlc-event-verify.ts --pub <publisher public key file>
//
// Each input line that holds a JSON envelope gives one output line: `ok <event_id> <event_type>`
// or `fail <reason>`. Other lines (NATS headers, blank lines) are skipped. The exit code is 1 when
// any envelope fails or none was found.
import { readFileSync } from 'node:fs'
import { FORGEJO_EVENT_SCHEMA, parseEd25519Pub, verifyEnvelope, type ForgejoEventEnvelope } from '../src/forgejo/forgejo_event_envelope.ts'

export async function verifyLine(line: string, pub: Uint8Array): Promise<string | null> {
  const start = line.indexOf('{')
  if (start < 0) return null
  let envelope: ForgejoEventEnvelope
  try { envelope = JSON.parse(line.slice(start)) } catch { return null }
  if (envelope?.schema !== FORGEJO_EVENT_SCHEMA) return 'fail unknown_schema'
  if (!(await verifyEnvelope(envelope, pub))) return 'fail bad_signature'
  if (typeof envelope.event_id !== 'string' || !/^[0-9a-f]{32}$/.test(envelope.event_id)) return 'fail bad_event_id'
  return `ok ${envelope.event_id} ${envelope.event_type}`
}

export async function verifyText(text: string, pub: Uint8Array): Promise<{ lines: string[]; ok: boolean }> {
  const lines: string[] = []
  for (const line of text.split('\n')) {
    const result = await verifyLine(line, pub)
    if (result) lines.push(result)
  }
  return { lines, ok: lines.length > 0 && lines.every((line) => line.startsWith('ok ')) }
}

if (import.meta.main) {
  const index = process.argv.indexOf('--pub')
  const pubPath = index >= 0 ? process.argv[index + 1] : null
  if (!pubPath) {
    process.stderr.write('usage: bun scripts/sdlc-event-verify.ts --pub <public key file> < envelopes\n')
    process.exit(2)
  }
  const result = await verifyText(await new Response(Bun.stdin.stream()).text(), parseEd25519Pub(new Uint8Array(readFileSync(pubPath))))
  for (const line of result.lines) process.stdout.write(`${line}\n`)
  process.exit(result.ok ? 0 : 1)
}
