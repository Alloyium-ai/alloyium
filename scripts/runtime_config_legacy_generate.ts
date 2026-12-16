// `runtime-config legacy generate`: the offline half of the legacy import. It reads the host
// sources named on the command line, builds the import document with every registered surface
// pinned, prints the report and the diff against a previous document, and writes the document
// to `--out`. It never opens a database, Redis, or a credential, and it never reads an env key
// outside `LEGACY_IMPORT_ENV_KEYS`.
import { chmod, open, realpath } from 'node:fs/promises'
import { DEFAULT_LAUNCH_REQUESTER_ALLOWLIST } from '../src/launch/launch_requester_defaults.ts'
import { boundImportCollection } from '../src/runtime/runtime_config_import_walk.ts'
import { inventoryLegacySources, readInventoryManifest, type InventoryReport } from '../src/runtime/runtime_config_inventory.ts'
import { REGISTERED_RUNTIME_CONFIG_SURFACES, type MigrationMode } from '../src/runtime/runtime_config_plane.ts'
import {
  LEGACY_IMPORT_ENV_KEYS,
  RuntimeConfigImportError,
  buildLegacyImportDocument,
  diffLegacyImportDocuments,
  importDiffIsEmpty,
  parseIdList,
  readAccessPolicy,
  readAgentEnvDirectory,
  readAgentEnvSource,
  readEnvSource,
  readLegacyImportDocument,
  readProjectMap,
  secretMaterialPaths,
  type ImportDiff,
  type ImportReport,
  type LegacyImportDocument,
  type LegacyImportInputs,
} from '../src/runtime/runtime_config_import.ts'

type Flags = Map<string, string | true>

export const LEGACY_GENERATE_FLAGS: readonly string[] = [
  '--deployment <id>   or ALLOYIUM_DEPLOYMENT_ID',
  '--core-env <path>   core env file (launch tool allowlist)',
  '--launcher-env <path>   launcher env file (creator fallback, standing ids, presence wait)',
  '--agent-env <path[,path...]>   agent env files (launch requester lists)',
  '--agent-env-dir <dir>   every *.env file in the directory',
  '--access-policy <path>   access policy JSON (creators, agent roles)',
  '--legacy-source <path>   reviewed write-surface document; its rules are copied',
  '--project-map <path>   reviewed taskboard project-to-repository JSON',
  '--inventory-manifest <path>   read-only source inventory with env and policy copies',
  '--authorization-stale-ms <ms>   default: the legacy source freshness',
  '--configuration-stale-ms <ms>   default: the legacy source freshness',
  '--mode <surface=mode[,...]>   pin a surface to another mode; default: every surface legacy',
  '--project-mode <legacy|shadow|intersection|store>   default: legacy',
  '--no-code-defaults   import env lists only; omit the built-in launch requester list',
  '--against <path>   previous document for the dry-run diff',
  '--out <path>   write the document; omit for a dry run',
  '--force   overwrite an existing --out file',
  '--recorded-at <iso>   provenance timestamp; default: now',
]

const MODES: readonly MigrationMode[] = ['legacy', 'shadow', 'intersection', 'store']

export type LegacyGenerateResult = {
  ok: true
  action: 'legacy.generate'
  dry_run: boolean
  out: string | null
  report: ImportReport
  inventory: InventoryReport | null
  diff: ImportDiff | null
  diff_empty: boolean | null
  document: LegacyImportDocument | null
}

export async function runLegacyGenerate(flags: Flags, env: Record<string, string | undefined> = process.env): Promise<LegacyGenerateResult> {
  const inputs = inputsFromFlags(flags, env)
  const { document, report } = buildLegacyImportDocument(inputs)
  const againstPath = stringFlag(flags, 'against')
  const against = againstPath ? readLegacyImportDocument(againstPath).document : null
  const diff = againstPath ? diffLegacyImportDocuments(against, document) : null
  const inventoryPath = stringFlag(flags, 'inventory-manifest')
  const inventory = inventoryPath ? inventoryLegacySources(readInventoryManifest(inventoryPath)) : null
  const out = stringFlag(flags, 'out') ?? null
  const result: LegacyGenerateResult = { ok: true, action: 'legacy.generate', dry_run: out === null, out, report, inventory, diff, diff_empty: diff ? importDiffIsEmpty(diff) : null, document: out ? null : document }
  // The document was scanned when it was built; the report and the diff are scanned here so
  // nothing secret-shaped reaches stdout or the file, whatever path it took to get there.
  const leaks = secretMaterialPaths({ report, inventory, diff, document }, true, 'import-report')
  if (leaks.length) throw new RuntimeConfigImportError('secret_material_refused', leaks)
  if (out) await writeDocument(out, document, flags.has('force'), inputPaths(flags))
  return result
}

/**
 * Write the document with `wx` (create only, no symlink follow) unless `--force`, in which
 * case the file is truncated in place and its mode is re-asserted to 0600. An input path is
 * refused as the output so a source is never overwritten.
 */
async function writeDocument(out: string, document: LegacyImportDocument, force: boolean, inputs: string[]): Promise<void> {
  const target = await realpath(out).catch(() => out)
  for (const input of inputs) {
    if (await realpath(input).catch(() => input) === target) throw new RuntimeConfigImportError('out_is_an_input')
  }
  const handle = await open(out, force ? 'w' : 'wx', 0o600).catch((error: NodeJS.ErrnoException) => {
    throw new RuntimeConfigImportError(error.code === 'EEXIST' ? 'out_exists' : 'out_unwritable', [error.code ?? 'error'])
  })
  try {
    await handle.writeFile(`${JSON.stringify(document, null, 2)}\n`)
  } finally {
    await handle.close()
  }
  await chmod(out, 0o600)
}

function inputPaths(flags: Flags): string[] {
  return ['core-env', 'launcher-env', 'access-policy', 'legacy-source', 'project-map', 'inventory-manifest', 'against'].map((name) => stringFlag(flags, name)).filter((value): value is string => !!value)
    .concat(parseIdList(stringFlag(flags, 'agent-env')))
}

export function inputsFromFlags(flags: Flags, env: Record<string, string | undefined>): LegacyImportInputs {
  const deploymentId = stringFlag(flags, 'deployment') ?? env.ALLOYIUM_DEPLOYMENT_ID
  if (!deploymentId) throw new RuntimeConfigImportError('deployment_required')
  const legacySourcePath = stringFlag(flags, 'legacy-source')
  const legacySource = legacySourcePath ? readLegacyImportDocument(legacySourcePath) : undefined
  const freshness = freshnessFromFlags(flags, legacySource?.document)
  const agentPaths = parseIdList(stringFlag(flags, 'agent-env'))
  boundImportCollection(agentPaths, true)
  const agents = [
    ...agentPaths.map(readAgentEnvSource),
    ...(stringFlag(flags, 'agent-env-dir') ? readAgentEnvDirectory(stringFlag(flags, 'agent-env-dir')!) : []),
  ]
  boundImportCollection(agents, true)
  const corePath = stringFlag(flags, 'core-env')
  const launcherPath = stringFlag(flags, 'launcher-env')
  const policyPath = stringFlag(flags, 'access-policy')
  const projectMapPath = stringFlag(flags, 'project-map')
  return {
    deployment_id: deploymentId,
    freshness,
    modes: modesFromFlag(stringFlag(flags, 'mode')),
    project_registry_mode: modeValue(stringFlag(flags, 'project-mode') ?? 'legacy', 'project-mode'),
    ...(corePath ? { core: readEnvSource(corePath, LEGACY_IMPORT_ENV_KEYS.core) } : {}),
    ...(launcherPath ? { launcher: readEnvSource(launcherPath, LEGACY_IMPORT_ENV_KEYS.launcher) } : {}),
    agents,
    ...(policyPath ? { access_policy: readAccessPolicy(policyPath) } : {}),
    ...(projectMapPath ? { project_map: readProjectMap(projectMapPath) } : {}),
    ...(legacySource ? { legacy_source: legacySource } : {}),
    ...(flags.has('no-code-defaults') ? {} : { code_defaults: { source_ref: 'src/launch/launch_requester_defaults.ts:DEFAULT_LAUNCH_REQUESTER_ALLOWLIST', launch_requesters: parseIdList(DEFAULT_LAUNCH_REQUESTER_ALLOWLIST) } }),
    ...(stringFlag(flags, 'recorded-at') ? { recorded_at: stringFlag(flags, 'recorded-at') } : {}),
  }
}

function freshnessFromFlags(flags: Flags, legacy: Pick<LegacyImportDocument, 'freshness'> | undefined): LegacyImportInputs['freshness'] {
  const authorization = nonNegativeInt(flags, 'authorization-stale-ms') ?? legacy?.freshness?.authorization_stale_after_ms
  const configuration = nonNegativeInt(flags, 'configuration-stale-ms') ?? legacy?.freshness?.configuration_stale_after_ms
  if (authorization == null || configuration == null) throw new RuntimeConfigImportError('freshness_required', ['--authorization-stale-ms', '--configuration-stale-ms'])
  return { authorization_stale_after_ms: authorization, configuration_stale_after_ms: configuration }
}

export function modesFromFlag(raw: string | undefined): Partial<Record<string, MigrationMode>> {
  const modes: Partial<Record<string, MigrationMode>> = {}
  for (const pair of parseIdList(raw)) {
    const [surface, mode, ...rest] = pair.split('=')
    if (!surface || !mode || rest.length) throw new RuntimeConfigImportError('bad_mode')
    if (!(surface in REGISTERED_RUNTIME_CONFIG_SURFACES)) throw new RuntimeConfigImportError('unknown_surface', ['<surface-key>'])
    modes[surface] = modeValue(mode, 'mode')
  }
  return modes
}

function modeValue(raw: string, flag: string): MigrationMode {
  if (!MODES.includes(raw as MigrationMode)) throw new RuntimeConfigImportError(`bad_${flag.replaceAll('-', '_')}`, ['<mode-value>'])
  return raw as MigrationMode
}

function nonNegativeInt(flags: Flags, name: string): number | null {
  const raw = stringFlag(flags, name)
  if (raw == null) return null
  const value = Number(raw)
  if (!Number.isInteger(value) || value < 0 || value > 2_147_483_647) throw new RuntimeConfigImportError(`bad_${name.replaceAll('-', '_')}`)
  return value
}

function stringFlag(flags: Flags, name: string): string | undefined {
  const value = flags.get(name)
  return typeof value === 'string' ? value : undefined
}
