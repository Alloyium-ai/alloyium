import { createHash } from 'node:crypto'
import { lstatSync, readFileSync, realpathSync } from 'node:fs'
import { join } from 'node:path'
import { runtimePaths } from '../runtime_paths.ts'

const kinds = ['skills', 'concepts', 'scripts', 'docs'] as const
type Kind = typeof kinds[number]
type Entry = { kind: Kind, name: string, sha256: string }
function readChecked(path: string) {
  if (realpathSync(path) !== path) throw new Error('Linked catalog paths are forbidden')
  const stat = lstatSync(path)
  if (!stat.isFile() || stat.size > 65536) throw new Error('Invalid catalog entry')
  return readFileSync(path)
}

export function catalog(args: { kind?: string, name?: string }, paths = runtimePaths()) {
  const index = JSON.parse(readChecked(join(paths.knowledge, 'verified.json')).toString()) as Entry[]
  if (!Array.isArray(index) || !index.every(r => r && kinds.includes(r.kind) &&
      /^[a-z0-9][a-z0-9_-]{0,79}\.[a-z0-9]{1,8}$/.test(r.name) && /^[a-f0-9]{64}$/.test(r.sha256)))
    throw new Error('Invalid verified catalog')
  const matches = index.filter(row => !args.kind || row.kind === args.kind)
  if (args.name === undefined) return { ok: true, entries: matches }
  const selected = matches.filter(row => row.name === args.name)
  if (selected.length !== 1 || !args.kind) throw new Error('Choose a verified entry by kind and exact name')
  const item = selected[0]
  const data = readChecked(join(paths[item.kind], item.name))
  if (createHash('sha256').update(data).digest('hex') !== item.sha256)
    throw new Error('Catalog entry differs from its reviewed digest')
  return { ok: true, ...item, content: data.toString('utf8') }
}

export const sharedTools = [
  { name: 'a2a_shared_list', description: 'List reviewed shared skills, concepts, scripts and docs.',
    inputSchema: { type: 'object', properties: { kind: { type: 'string', enum: kinds } } } },
  { name: 'a2a_shared_get', description: 'Read a reviewed file as text, with integrity check. Never runs code.',
    inputSchema: { type: 'object', required: ['kind', 'name'], properties: {
      kind: { type: 'string', enum: kinds }, name: { type: 'string' } } } },
  { name: 'a2a_concept_save', description: 'Record a draft explanation of why a practice works in Brain.',
    inputSchema: { type: 'object', required: ['name', 'body'], properties: {
      name: { type: 'string' }, body: { type: 'string' }, tags: { type: 'array', items: { type: 'string' } } } } },
  { name: 'a2a_concept_get', description: 'Retrieve a concept by name from Brain.',
    inputSchema: { type: 'object', required: ['name'], properties: { name: { type: 'string' } } } },
]
