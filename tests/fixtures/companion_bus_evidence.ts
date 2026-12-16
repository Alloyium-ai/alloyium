import type { JetStreamManager } from 'nats'
import { beatSubject, statusSubject } from '../../src/heartbeat/plane_schemas.ts'

/** Count every publication except the exact core beat and status subjects. */
export async function fixtureInboxPublications(manager: JetStreamManager, stream: string, prefix: string): Promise<number> {
  const filter = `${prefix}>`
  const info = await manager.streams.info(stream, { subjects_filter: filter })
  const state = info?.state, subjects = state?.subjects === undefined ? {} : state.subjects
  const invalid = () => { throw new Error('fixture_stream_evidence_invalid') }
  if (!Number.isSafeInteger(state?.messages) || state.messages < 0
    || typeof subjects !== 'object' || subjects === null || Array.isArray(subjects)) return invalid()
  let count = 0, total = 0
  for (const [subject, messages] of Object.entries(subjects)) {
    if (!subject.startsWith(prefix) || subject.length <= prefix.length || subject.split('.').some(token => !token || /[\s*>]/.test(token))
      || !Number.isSafeInteger(messages) || messages < 0) return invalid()
    total += messages
    if (!Number.isSafeInteger(total) || total > state.messages) return invalid()
    if (subject === beatSubject(prefix) || subject === statusSubject(prefix)) continue
    count += messages
    if (!Number.isSafeInteger(count) || count > state.messages) return invalid()
  }
  if (total !== state.messages) return invalid()
  return count
}
