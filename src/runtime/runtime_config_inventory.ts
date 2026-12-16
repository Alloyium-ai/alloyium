// Read-only inventory of legacy sources. The report contains keys and value fingerprints,
// never environment or policy values.
import { createHash } from 'node:crypto'
import { readBoundedImportFile, readImportJson } from './runtime_config_import_io.ts'
import { isCredentialKeyAtPath, isCredentialMaterial, isCredentialMaterialAtPath } from './runtime_config_import_credentials.ts'
import { boundImportCollection, MAX_IMPORT_NODES, walkImportValue } from './runtime_config_import_walk.ts'
import { parseDotenvEntries, RuntimeConfigImportError } from './runtime_config_import.ts'
import { CODEX_STARTUP_SETTINGS } from '../codex/codex_startup_config.ts'

export type InventorySource = { source_ref: string; path: string; kind: 'env' | 'access-policy' | 'project-map' }
export type InventoryManifest = { sources: InventorySource[] }
export type InventoryEntry = { key: string; classification: 'bootstrap-only' | 'runtime-config-plane-managed'; coverage: 'implemented' | 'gap' | null; sources: string[] }
export type InventoryConflict = { key: string; variants: Array<{ fingerprint: string; sources: string[] }>; proposed_resolution: string }
export type InventoryReport = { sources: string[]; entries: InventoryEntry[]; gaps: string[]; conflicts: InventoryConflict[] }

const MANAGED_KEYS = new Set([
  ...Object.keys(CODEX_STARTUP_SETTINGS),
  'A2A_AGENT_LAUNCH_ALLOWED_IDS', 'A2A_LAUNCH_ALLOWED_IDS', 'CODEX_GW_LAUNCH_REQUESTER_ALLOWLIST',
  'A2A_LAUNCH_REQUESTER_ALLOWLIST', 'CODEX_GW_WRITE_ALLOWLIST', 'A2A_LAUNCH_STANDING_AGENT_IDS',
  'A2A_LAUNCH_PRESENCE_WAIT_MS', 'TASKBOARD_DISPATCH_PROJECT_CWD_MAP',
  'TASKBOARD_DISPATCH_PROJECT_CWD_JSON', 'TASKBOARD_DISPATCH_PROJECT_WORKTREE_MAP',
  'TASKBOARD_DISPATCH_PROJECT_WORKTREE_JSON',
])
const BOOTSTRAP_KEYS = new Set(['CODEX_GW_STARTUP_CONFIG_SOURCE', 'CODEX_GW_ALLOW_WRITE', 'CODEX_GW_CODEX_SANDBOX', 'CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX', 'A2A_ENABLED', 'A2A_TRANSPORT_AUTH', 'A2A_CAN_ACCEPT_JOBS'])

export function classifyFleetKey(key: string): InventoryEntry['classification'] {
  if (MANAGED_KEYS.has(key)) return 'runtime-config-plane-managed'
  if (BOOTSTRAP_KEYS.has(key) || isCredentialMaterial(key, 'key')
    || /(?:^|_)(?:URL|HOST|PORT|PATH|FILE|DIR|ROOT|SOCK|BIN|DIGEST|VERSION|REVISION|COMMIT|UID|GID|IMAGE|AGENT_ID)(?:_|$)/i.test(key)) return 'bootstrap-only'
  return 'runtime-config-plane-managed'
}

function fingerprint(value: unknown): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex').slice(0, 16)
}

type KeyComponent = string | number
type InventoryValue = { value: unknown; sensitive: boolean; components: KeyComponent[] }
type InventoryVariant = { value: unknown; sources: string[] }
type InventoryKey = { components: KeyComponent[]; kind: InventorySource['kind']; sensitive: boolean; variants: Map<string, InventoryVariant> }

/** JSON tuples distinguish raw property names, array indices, nesting and source kinds. */
function keyIdentity(kind: InventorySource['kind'], components: KeyComponent[]): string {
  return JSON.stringify([kind, components])
}

function safeKeyComponent(key: string, index: number): string {
  // A dot must be a path separator only, never part of a displayed property name.
  const unsafe = isCredentialMaterial(key, 'key') || !/^[A-Za-z0-9_:*\/-]{1,192}$/.test(key)
  return unsafe ? `<key#${index}>` : key
}

function flatten(value: unknown, prefix: string, out: Map<string, InventoryValue>, kind: InventorySource['kind']): void {
  const paths = new Map<string, { components: KeyComponent[]; sensitive: boolean }>()
  for (const visit of walkImportValue(value)) {
    const split = visit.path.lastIndexOf(visit.key === undefined ? '[' : '.<key#')
    const parent = paths.get(visit.path.slice(0, split)) ?? { components: [prefix], sensitive: false }
    const index = Number(/(?:<key#|\[)(\d+)/.exec(visit.path.slice(split))?.[1] ?? 0)
    const components = visit.path === '$' ? [prefix] : [...parent.components, visit.key ?? index]
    const sensitive = parent.sensitive || (visit.key !== undefined && isCredentialKeyAtPath(visit.key, visit.logicalPath))
    paths.set(visit.path, { components, sensitive })
    if (Array.isArray(visit.value) && !visit.value.length || visit.value === null || typeof visit.value !== 'object') {
      out.set(keyIdentity(kind, components), { components, value: visit.value,
        sensitive: sensitive || typeof visit.value === 'string' && isCredentialMaterialAtPath(visit.value, visit.logicalPath, false, kind === 'project-map' ? 'project-map' : 'access-policy') })
    }
  }
}

function readSource(source: InventorySource): Map<string, InventoryValue> {
  const raw = readBoundedImportFile(source.path)
  const out = new Map<string, InventoryValue>()
  if (source.kind === 'env') {
    let index = 0
    for (const [key, value] of parseDotenvEntries(raw, true)) {
      if (++index > MAX_IMPORT_NODES) throw new RuntimeConfigImportError('import_node_limit')
      const components = [key]
      out.set(keyIdentity(source.kind, components), { components, value,
        sensitive: isCredentialMaterial(key, 'key') || isCredentialMaterial(value) })
    }
  } else {
    let data: unknown
    try { data = JSON.parse(raw) } catch { throw new RuntimeConfigImportError('inventory_source_bad_json') }
    const object = data !== null && typeof data === 'object' && !Array.isArray(data)
    if (!object || source.kind === 'project-map' && !Array.isArray((data as { projects?: unknown }).projects)) {
      throw new RuntimeConfigImportError('bad_inventory_source_shape')
    }
    flatten(data, source.kind === 'access-policy' ? 'policy' : 'projects', out, source.kind)
  }
  return out
}

/** Allocate display handles once per raw sibling across all sources, in stable order. */
function displayKeys(keys: Map<string, InventoryKey>): Map<string, string> {
  const siblings = new Map<string, Set<string>>()
  for (const entry of keys.values()) {
    entry.components.forEach((component, index) => {
      if (typeof component !== 'string') return
      const parent = keyIdentity(entry.kind, entry.components.slice(0, index))
      const names = siblings.get(parent) ?? new Set<string>()
      names.add(component)
      siblings.set(parent, names)
    })
  }
  const handles = new Map<string, Map<string, string>>()
  for (const [parent, names] of siblings) {
    let index = 0
    const rendered = new Map<string, string>()
    for (const name of [...names].sort()) {
      const display = safeKeyComponent(name, index)
      if (display.startsWith('<key#')) index++
      rendered.set(name, display)
    }
    handles.set(parent, rendered)
  }
  const displays = new Map<string, string>()
  for (const [identity, entry] of keys) {
    const display = entry.components.map((component, index) => {
      if (typeof component === 'number') return `[${component}]`
      return (index ? '.' : '') + handles.get(keyIdentity(entry.kind, entry.components.slice(0, index)))!.get(component)!
    }).join('')
    displays.set(identity, display)
  }
  return displays
}

function resolution(key: string): string {
  if (key === 'CODEX_GW_WRITE_ALLOWLIST') return 'Compare exact legacy write grants with the reviewed write ACL; do not copy launch requester wildcards into write admission.'
  if (key.includes('LAUNCH_REQUESTER_ALLOWLIST')) return 'Review the requester union per consumer; do not copy wildcard grants to write admission.'
  if (key.startsWith('policy.')) return 'Select one reviewed access policy copy before import.'
  if (key.startsWith('projects.')) return 'Confirm the taskboard project record and repository map before import.'
  if (/(?:VERSION|REVISION|COMMIT|DIGEST)/.test(key)) return 'Render the value from the selected release manifest.'
  if (/(?:STATE|ANCHOR|TRUST|SOCK|PATH|FILE)/.test(key)) return 'Keep a distinct value when each consumer needs its own path; review other differences.'
  return 'Choose a reviewed canonical value, or document a required host override.'
}

export function inventoryLegacySources(manifest: InventoryManifest): InventoryReport {
  if (!manifest || !Array.isArray(manifest.sources) || !manifest.sources.length) throw new RuntimeConfigImportError('inventory_sources_required')
  boundImportCollection(manifest.sources, true)
  const refs = new Set<string>()
  const refsByKind = new Map<InventorySource['kind'], string[]>()
  const byKey = new Map<string, InventoryKey>()
  let entryCount = 0
  for (const source of manifest.sources) {
    if (!source || typeof source.source_ref !== 'string' || !source.source_ref || isCredentialMaterial(source.source_ref)
      || typeof source.path !== 'string' || !source.path || !/^[A-Za-z0-9][A-Za-z0-9._:/-]{0,191}$/.test(source.source_ref) || refs.has(source.source_ref)
      || !['env', 'access-policy', 'project-map'].includes(source.kind)) throw new RuntimeConfigImportError('bad_inventory_source')
    refs.add(source.source_ref)
    refsByKind.set(source.kind, [...(refsByKind.get(source.kind) ?? []), source.source_ref])
    for (const [identity, value] of readSource(source)) {
      if (++entryCount > MAX_IMPORT_NODES) throw new RuntimeConfigImportError('import_node_limit')
      const entry = byKey.get(identity) ?? { components: value.components, kind: source.kind, sensitive: false, variants: new Map<string, InventoryVariant>() }
      // Aggregate every source's sensitivity before any value is fingerprinted.
      entry.sensitive ||= value.sensitive
      const valueIdentity = JSON.stringify(value.value)
      const variant = entry.variants.get(valueIdentity) ?? { value: value.value, sources: [] }
      variant.sources.push(source.source_ref)
      entry.variants.set(valueIdentity, variant)
      byKey.set(identity, entry)
    }
  }
  const displays = displayKeys(byKey)
  const entries: InventoryEntry[] = []
  const conflicts: InventoryConflict[] = []
  for (const [identity, entry] of [...byKey].sort(([a], [b]) => displays.get(a)!.localeCompare(displays.get(b)!))) {
    const key = displays.get(identity)!
    const classification = entry.kind === 'env' ? classifyFleetKey(String(entry.components[0])) : 'runtime-config-plane-managed'
    const variants = [...entry.variants.values()].sort((a, b) => [...a.sources].sort().join().localeCompare([...b.sources].sort().join()))
    const sources = variants.flatMap(item => item.sources).sort()
    entries.push({ key, classification, coverage: classification === 'bootstrap-only' ? null : MANAGED_KEYS.has(key) || key.startsWith('policy.agent_roles') || key.startsWith('policy.launcher.allowed_creators') || key.startsWith('projects.') ? 'implemented' : 'gap', sources })
    const seen = new Set(sources)
    const absent = (refsByKind.get(entry.kind) ?? []).filter(ref => !seen.has(ref))
    if (variants.length > 1 || absent.length) {
      const rendered = variants.map(item => ({ fingerprint: entry.sensitive ? '[redacted]' : fingerprint(item.value), sources: item.sources.sort() }))
      if (absent.length) rendered.push({ fingerprint: '[absent]', sources: absent.sort() })
      conflicts.push({ key, variants: rendered, proposed_resolution: resolution(key) })
    }
  }
  return { sources: [...refs].sort(), entries, gaps: entries.filter(entry => entry.coverage === 'gap').map(entry => entry.key), conflicts }
}

export function readInventoryManifest(path: string): InventoryManifest {
  return readImportJson(path) as InventoryManifest
}
