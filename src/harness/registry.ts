import { createHash } from 'node:crypto'
import { closeSync, constants, fstatSync, openSync, readSync, realpathSync } from 'node:fs'
import { resolve } from 'node:path'

export type Provider = 'claude' | 'codex'
export const repoRoot = resolve(import.meta.dir, '../..')
export const sha = (bytes: Buffer | string) => 'sha256:' + createHash('sha256').update(bytes).digest('hex')
const manifestHash = 'sha256:7cdc7375b3cfebc2b12211e0df17ea96332c0eebc55c1ca973259740e89cf01e'
type Block = { id: string, file: string, sha256: string, use: 'reference' | 'opt-in', base?: string }

// Read once from the checked descriptor. No normalization of whitespace, BOM or line endings.
export function readSource(path: string, max = 65536): Buffer {
  const file = resolve(path)
  if (realpathSync(file) !== file) throw new Error('Linked source paths are forbidden')
  const fd = openSync(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const stat = fstatSync(fd)
    if (stat.nlink !== 1) throw new Error('Linked source paths are forbidden')
    if (!stat.isFile() || stat.size < 1 || stat.size > max) throw new Error('Invalid source size or type')
    const data = Buffer.alloc(stat.size + 1)
    let count = 0
    while (count < data.length) {
      const n = readSync(fd, data, count, data.length - count, null)
      if (!n) break
      count += n
    }
    if (count !== stat.size) throw new Error('Source changed during read')
    return data.subarray(0, count)
  } finally { closeSync(fd) }
}

function blocks(root: string): Block[] {
  const data = readSource(resolve(root, 'docs/fleet-prompts/self-learning/manifest.json'))
  // Pin the reviewed table, including provider eligibility and every relative path.
  if (sha(data) !== manifestHash) throw new Error('Learning manifest changed')
  return JSON.parse(data.toString('utf8')).blocks
}

function readBlock(entry: Block, root: string) {
  const bytes = readSource(resolve(root, entry.file))
  const digest = sha(bytes)
  if (digest !== 'sha256:' + entry.sha256) throw new Error('Learning source changed')
  return { id: entry.id, digest, bytes }
}

export function inventory(root = repoRoot) {
  return blocks(root).map(entry => {
    const { digest, bytes } = readBlock(entry, root)
    return { id: entry.id, use: entry.use, file: entry.file, digest, size: bytes.length, base: entry.base }
  })
}

export function resolveProfile(name: string, provider: Provider, root = repoRoot): {id: string, text: string, digest: string, layers: readonly string[]} {
  if (provider !== 'claude' && provider !== 'codex') throw new Error('Unknown provider')
  const entry = blocks(root).find(x => x.id === name && x.use === 'opt-in')
  if (!entry) throw new Error('Unknown or reference-only learning profile')
  const { id, digest, bytes } = readBlock(entry, root)
  const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes)
  if (!text.trim() || text.includes('\0')) throw new Error('Invalid learning profile')
  if (!entry.base) return { id, text, digest, layers: [text] }
  const base = resolveProfile(entry.base, provider, root)
  const combined = base.text + '\n' + text
  return { id, text: combined, digest: sha(combined), layers: [...base.layers, text] }
}

// Only the portable launcher may request a pinned append. Never accept arbitrary text or paths.
export function codexLayers(name?: string, expected?: string) {
  if (!name && !expected) return []
  const block = resolveProfile(name ?? '', 'codex')
  if (block.digest !== expected) throw new Error('Codex learning profile changed')
  return block.layers
}
