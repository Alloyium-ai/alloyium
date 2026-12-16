import { test, expect } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync, symlinkSync, mkdirSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { runtimePaths, brainCredential } from '../runtime_paths.ts'
import { catalog } from '../portable/catalog.ts'
import { createHash } from 'node:crypto'

test('portable paths respect XDG, explicit roots, spaces and service overrides', () => {
  const home = '/fixture/a b'
  const paths = runtimePaths({ HOME:home, XDG_CONFIG_HOME:'relative', XDG_STATE_HOME:'/state',
    XDG_DATA_HOME:'/data', XDG_RUNTIME_DIR:'/runtime', XDG_CACHE_HOME:'/cache',
    ALLOYIUM_CONFIG_DIR:'/settings', ALLOYIUM_SCRIPTS_DIR:'/reviewed' })
  expect(paths.config).toBe('/settings')
  expect(paths.inbox).toBe('/state/alloyium/a2a-inbox.sqlite3')
  expect(paths.cache).toBe('/cache/alloyium')
  expect(paths.concepts).toBe('/data/alloyium/knowledge/concepts')
  expect(paths.scripts).toBe('/reviewed')
  expect(paths.socket).toBe('/runtime/alloyium/core.sock')
  expect(runtimePaths({HOME:home, XDG_DATA_HOME:'relative'}).data).toBe(home+'/.local/share/alloyium')
  expect(runtimePaths({A2A_INBOX_DB:'/external/db'}).inbox).toBe('/external/db')
  expect(() => runtimePaths({ ALLOYIUM_RUNTIME_DIR:'./run' })).toThrow()
  expect(() => runtimePaths({ ALLOYIUM_DATA_DIR:'/a/../b' })).toThrow()
})

test('Brain never silently falls back to unauthenticated service with an explicit file', () => {
  const dir = mkdtempSync(join(tmpdir(), 'alloyium-'))
  try {
    const file = join(dir, 'input')
    const env = { BRAIN_API_TOKEN_FILE: file }
    expect(() => brainCredential(env)).toThrow()
    writeFileSync(file, '')
    expect(() => brainCredential(env)).toThrow()
    writeFileSync(file, 'fixture\n')
    expect(brainCredential(env)).toBe('fixture')
    expect(() => brainCredential({...env, BRAIN_API_TOKEN:'fixture'})).toThrow()
  } finally { rmSync(dir, { recursive:true }) }
})

test('catalog rejects edits, traversal and linked files', () => {
  const root = mkdtempSync(join(tmpdir(), 'catalog-'))
  const paths = runtimePaths({ ALLOYIUM_KNOWLEDGE_DIR:root })
  try {
    mkdirSync(paths.scripts)
    const request = { kind:'scripts', name:'check.sh' }
    const file = join(paths.scripts, request.name)
    const sha256 = createHash('sha256').update('reviewed').digest('hex')
    writeFileSync(join(root,'verified.json'), JSON.stringify([{...request, sha256}]))
    writeFileSync(file,'reviewed')
    expect(catalog(request, paths).content).toBe('reviewed')
    expect(() => catalog({...request, name:'../verified.json'}, paths)).toThrow()
    writeFileSync(file,'changed')
    expect(() => catalog(request, paths)).toThrow()
    rmSync(file)
    symlinkSync(join(root,'verified.json'), file)
    expect(() => catalog(request, paths)).toThrow()
  } finally { rmSync(root, { recursive:true }) }
})

test('bootstrap refuses missing and mismatched credentials without registering a replacement', async () => {
  // Test without touching a production registry or using a host credential.
  const { bootstrap } = await import('../portable/bootstrap.ts')
  const { readFileSync } = await import('node:fs')
  const root = mkdtempSync(join(tmpdir(), 'alloyium boot-'))
  const env = { ...process.env, HOME:root, ALLOYIUM_STATE_DIR:join(root,'state'),
    ALLOYIUM_RUNTIME_DIR:join(root,'run'), ALLOYIUM_WORKSPACE_DIR:join(root,'work'),
    ALLOYIUM_IDENTITIES_DIR:join(root,'identity'), BRAIN_API_TOKEN_FILE:join(root,'auth','brain'),
    A2A_PORTAL_STORE:join(root,'portal','events.jsonl') }
  const values = new Map<string,string>()
  const redis = {
    async send(_:string, [key,val]:string[]) {
      if (values.has(key)) return null
      values.set(key,val)
      return 'OK'
    },
    async get(key:string) { return values.get(key) },
  } as any
  try {
    await bootstrap(redis,env)
    const seed = join(env.ALLOYIUM_IDENTITIES_DIR,'a2a-portal.seed')
    const key = readFileSync(seed)
    const bearer = readFileSync(env.BRAIN_API_TOKEN_FILE)
    await bootstrap(redis,env)
    expect(readFileSync(seed)).toEqual(key)
    expect(readFileSync(env.BRAIN_API_TOKEN_FILE)).toEqual(bearer)
    rmSync(env.BRAIN_API_TOKEN_FILE)
    await expect(bootstrap(redis,env)).rejects.toThrow('Incomplete')
    writeFileSync(env.BRAIN_API_TOKEN_FILE, '1'.repeat(64))
    await expect(bootstrap(redis,env)).rejects.toThrow('integrity')
    expect(readFileSync(seed)).toEqual(key)
    expect(values.size).toBe(1)
  } finally { rmSync(root, {recursive:true}) }
})
