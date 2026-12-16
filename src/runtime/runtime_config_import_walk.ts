import { RuntimeConfigImportError } from './runtime_config_import_error.ts'

export const MAX_IMPORT_DEPTH = 24
export const MAX_IMPORT_NODES = 100_000
export const MAX_IMPORT_ERRORS = 32
export const MAX_IMPORT_COLLECTION = 10_000
export const MAX_IMPORT_SOURCES = 256
export const MAX_IMPORT_STRING_BYTES = 8 * 1024 * 1024

export type ImportVisit = { value: unknown; path: string; key?: string; logicalPath: string; configKey?: string }
type Frame = ImportVisit & { depth: number; leave?: object }

/** Walk JSON iteratively. Error paths contain indices, never input property names. */
export function* walkImportValue(value: unknown): Generator<ImportVisit> {
  const stack: Frame[] = [{ value, path: '$', logicalPath: '$', depth: 0 }]
  const active = new WeakSet<object>()
  let nodes = 1
  let stringBytes = 0
  while (stack.length) {
    const frame = stack.pop()!
    if (frame.leave) { active.delete(frame.leave); continue }
    if (frame.depth > MAX_IMPORT_DEPTH) throw new RuntimeConfigImportError('import_depth_limit', [frame.path])
    const current = frame.value
    stringBytes += (frame.key === undefined ? 0 : Buffer.byteLength(frame.key))
      + (typeof current === 'string' ? Buffer.byteLength(current) : 0)
    if (stringBytes > MAX_IMPORT_STRING_BYTES) throw new RuntimeConfigImportError('import_string_limit')
    if (current !== null && typeof current === 'object') {
      if (active.has(current)) throw new RuntimeConfigImportError('import_cycle', [frame.path])
      const keys = Object.keys(current)
      nodes += keys.length
      if (nodes > MAX_IMPORT_NODES) throw new RuntimeConfigImportError('import_node_limit', [frame.path])
      if (Array.isArray(current) && current.length > MAX_IMPORT_COLLECTION) throw new RuntimeConfigImportError('import_collection_limit', [frame.path])
      if (!Array.isArray(current) && Object.getPrototypeOf(current) !== Object.prototype && Object.getPrototypeOf(current) !== null) {
        throw new RuntimeConfigImportError('bad_import_value_type', [frame.path])
      }
      active.add(current)
      stack.push({ ...frame, leave: current })
      const keyDescriptor = /^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]$/.test(frame.logicalPath)
        ? Object.getOwnPropertyDescriptor(current, 'key') : undefined
      const configKey = keyDescriptor && 'value' in keyDescriptor && typeof keyDescriptor.value === 'string'
        ? keyDescriptor.value : frame.configKey
      for (let index = keys.length - 1; index >= 0; index--) {
        const key = keys[index]
        const descriptor = Object.getOwnPropertyDescriptor(current, key)!
        if (!('value' in descriptor)) throw new RuntimeConfigImportError('bad_import_value_type', [frame.path])
        stack.push({ value: descriptor.value, key: Array.isArray(current) ? undefined : key, depth: frame.depth + 1, configKey,
          path: Array.isArray(current) ? `${frame.path}[${index}]` : `${frame.path}.<key#${index}>`,
          // Only actual field components can form a trusted schema path. A literal
          // dotted/bracketed property name must not impersonate nested fields.
          logicalPath: Array.isArray(current) ? `${frame.logicalPath}[${index}]`
            : `${frame.logicalPath}.${/^[A-Za-z_][A-Za-z0-9_-]*$/.test(key) ? key : `<key#${index}>`}` })
      }
    } else if (typeof current !== 'string' && typeof current !== 'boolean' && !(typeof current === 'number' && Number.isFinite(current)) && current !== null && current !== undefined) {
      throw new RuntimeConfigImportError('bad_import_value_type', [frame.path])
    }
    yield frame
  }
}

/** Enforce collection and source limits before consumers sort or iterate them. */
export function boundImportCollection(value: unknown, sources = false): void {
  if (!Array.isArray(value)) throw new RuntimeConfigImportError('bad_import_shape')
  if (value.length > (sources ? MAX_IMPORT_SOURCES : MAX_IMPORT_COLLECTION)) {
    throw new RuntimeConfigImportError(sources ? 'import_source_limit' : 'import_collection_limit')
  }
}
