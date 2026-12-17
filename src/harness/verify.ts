import { resolve, isAbsolute } from 'node:path'
import { parseStrictJSON } from './eval.ts'
import { z } from 'zod'
import { readSource, sha } from './registry.ts'

const hex = z.string().regex(/^(?:sha256:)?[0-9a-f]{64}$/)
const entry = z.strictObject({
  // Local labels, never emit the path or file contents. Optional byte ranges allow
  // a reviewed section within a larger configuration to be checked in place.
  file: z.string().min(1).max(1024),
  sha256: hex,
  start: z.number().int().nonnegative().optional(),
  length: z.number().int().positive().optional(),
})
const lock = z.strictObject({
  schema: z.literal('alloyium.local-lock.v1'),
  sources: z.array(entry).min(1).max(128),
})

export function verifySources(root: string, sources: unknown) {
  const inputs = lock.parse(sources)
  const results = inputs.sources.map(({ file, sha256, start, length }, i) => {
    if (isAbsolute(file) || file.split('/').some(p => !p || p === '.' || p === '..') ||
        /[\r\n\0]/.test(file) || (start === undefined) !== (length === undefined))
      throw new Error('Invalid source selection')
    const expected = sha256.replace(/^sha256:/, '')
    try {
      const data = readSource(resolve(root, file), 4194304)
      const offset = start ?? 0
      const end = offset + (length ?? data.length)
      if (end > data.length) throw new Error('Invalid source range')
      const actual = sha(data.subarray(offset, end))
      return { index: i, status: actual === 'sha256:' + expected ? 'matched' : 'changed' }
    } catch {
      return { index: i, status: 'unavailable' }
    }
  })
  return { schema: 'alloyium.verification.v1', ok: results.every(x => x.status === 'matched'), results }
}

export function verifyLock(root: string, file: string) {
  const bytes = readSource(file)
  const result = verifySources(root, parseStrictJSON(bytes))
  return { ...result, lock_digest: sha(bytes) }
}
