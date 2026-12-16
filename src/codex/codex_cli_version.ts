import { readFileSync } from 'node:fs'
import { join } from 'node:path'

/**
 * The newest released Codex CLI. CI resolves it once per build and passes it to the
 * codex-gw image as the exact `CODEX_CLI_VERSION`, so the image label, the image ENV and the image
 * tag name the installed CLI. There is no version floor and no version gate anywhere (operator
 * decision 2026-10-12): this module only selects the newest stable release from the registry.
 *
 * Errors carry reason codes only. They never include a local path or a registry URL.
 */

/**
 * ONE version grammar for the resolver and the build-argument check (a format invariant, not a
 * tunable). The core is `x.y.z` with no leading zeros; each component fits a safe integer.
 */
const VERSION_CORE = String.raw`(0|[1-9][0-9]{0,14})\.(0|[1-9][0-9]{0,14})\.(0|[1-9][0-9]{0,14})`
const VERSION_SUFFIX = String.raw`(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?`

/** A released `x.y.z`: what the resolver selects. Prereleases and platform builds do not match. */
const STABLE_VERSION = new RegExp(`^${VERSION_CORE}$`)

/**
 * A literal version: `x.y.z`, an optional prerelease and optional build metadata. Every version that
 * the resolver can return matches it. A URL, an `npm:` alias, a git, tarball or file spec, a path,
 * a range and a dist-tag do not, so CODEX_CLI_VERSION cannot change the install source.
 */
const LITERAL_VERSION = new RegExp(`^${VERSION_CORE}${VERSION_SUFFIX}$`)

// npm's exact-version rules (CR review 6461). The image installs the CLI with the npm release pinned
// in config/codex-cli.json `npm_parser.npm`; its bundled npm-package-arg is `npm_parser.npm_package_arg`
// and its bundled node-semver is `npm_parser.semver` (SA review 6469). The rules below are copied from
// those releases; only the config holds the release numbers. npm reads an install spec with
// npm-package-arg, lib/npa.js: resolve() treats a tarball-like spec as a file, and fromRegistry() gives
// `type: version` only when `semver.valid(spec, true)` accepts the spec. node-semver rejects a version
// longer than MAX_LENGTH, so npm reads a longer literal as a range or a tag. Both are npm protocol
// invariants, not tunables. The other limits in node-semver internal/constants.js follow from
// MAX_LENGTH and VERSION_CORE, so they need no separate check:
//   MAX_SAFE_BUILD_LENGTH = MAX_LENGTH - 6 bounds one identifier; a 256-character spec cannot
//     exceed it (the shortest core plus a separator is 6 characters);
//   MAX_SAFE_INTEGER bounds each core component; VERSION_CORE allows at most 15 digits;
//   MAX_SAFE_COMPONENT_LENGTH = 16 is used only by the COERCE tokens in internal/re.js.
// tests/helpers/npm_spec_type.ts holds the vendored npm rule that the tests compare against.

/**
 * node-semver `npm_parser.semver` (bundled with npm `npm_parser.npm`, config/codex-cli.json),
 * internal/constants.js `MAX_LENGTH = 256`, enforced by classes/semver.js before the version match.
 * npm's limit, not ours: do not change it alone.
 */
export const NPM_SEMVER_MAX_LENGTH = 256
/**
 * npm-package-arg `npm_parser.npm_package_arg` (bundled with npm `npm_parser.npm`,
 * config/codex-cli.json), lib/npa.js `isFileType`, checked in resolve() before fromRegistry(). Copied
 * as written (the unescaped `.` in `tar.gz` is npm's): a spec that matches is a file to npm, not a
 * version.
 */
const NPM_TARBALL_SPEC = /[.](?:tgz|tar.gz|tar)$/i

/** npm package-name grammar (lower case, optional scope). A naming invariant, not a tunable. */
const NPM_PACKAGE_NAME = /^(?:@[a-z0-9][a-z0-9._-]*\/)?[a-z0-9][a-z0-9._-]*$/

/** Validation bounds for `npm_registry_timeout_ms`. The value itself comes from the config. */
export const CODEX_CLI_REGISTRY_TIMEOUT_BOUNDS = { min: 1_000, max: 300_000 } as const

/** npm registry protocol media type for abbreviated package metadata (a protocol invariant). */
const NPM_ABBREVIATED_METADATA = 'application/vnd.npm.install-v1+json'

export const CODEX_CLI_CONFIG_DEFAULT_FILE = join(import.meta.dir, '../..', 'config', 'codex-cli.json')

export type StableVersion = readonly [number, number, number]

export type CodexCliConfig = {
  npm_package: string
  npm_registry: string
  npm_registry_timeout_ms: number
}

/**
 * True for a literal version that npm also reads as one exact version (see LITERAL_VERSION and the
 * npm limits above). It compares nothing: there is no version gate.
 */
export function isLiteralCodexCliVersion(value: unknown): value is string {
  return typeof value === 'string' && value.length <= NPM_SEMVER_MAX_LENGTH
    && LITERAL_VERSION.test(value) && !NPM_TARBALL_SPEC.test(value)
}

export function parseStableVersion(value: unknown): StableVersion | null {
  if (typeof value !== 'string') return null
  const match = STABLE_VERSION.exec(value)
  return match ? [Number(match[1]), Number(match[2]), Number(match[3])] : null
}

export function compareStableVersions(a: StableVersion, b: StableVersion): number {
  for (let i = 0; i < 3; i++) {
    if (a[i] !== b[i]) return a[i] - b[i]
  }
  return 0
}

function configField<T>(raw: Record<string, unknown> | null, name: keyof CodexCliConfig, valid: (value: unknown) => value is T): T {
  const value = raw?.[name]
  if (!valid(value)) throw new Error(`codex_cli_config_invalid_${name}`)
  return value
}

const isNpmPackageName = (value: unknown): value is string => typeof value === 'string' && NPM_PACKAGE_NAME.test(value)
const isBoundedTimeout = (value: unknown): value is number => Number.isInteger(value)
  && (value as number) >= CODEX_CLI_REGISTRY_TIMEOUT_BOUNDS.min && (value as number) <= CODEX_CLI_REGISTRY_TIMEOUT_BOUNDS.max

/**
 * The URL parser drops tabs and newlines, so reject whitespace first: a value must fit one line.
 * The build log names the registry, so a registry URL must not carry userinfo, a query or a
 * fragment, where a credential could hide.
 */
function isHttpsUrl(value: unknown): value is string {
  if (typeof value !== 'string' || /\s/.test(value)) return false
  try {
    const url = new URL(value)
    return url.protocol === 'https:' && !url.username && !url.password && !url.search && !url.hash
  } catch { return false }
}

/** Validate every field. A missing or invalid field names itself in the reason code. */
export function parseCodexCliConfig(value: unknown): CodexCliConfig {
  const raw = value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
  return {
    npm_package: configField(raw, 'npm_package', isNpmPackageName),
    npm_registry: configField(raw, 'npm_registry', isHttpsUrl),
    npm_registry_timeout_ms: configField(raw, 'npm_registry_timeout_ms', isBoundedTimeout),
  }
}

/** Pure loader so the read is injectable. */
export function loadCodexCliConfig(path: string, readFile: (path: string) => string): CodexCliConfig {
  let text: string
  try { text = readFile(path) } catch { throw new Error('codex_cli_config_unreadable') }
  let parsed: unknown
  try { parsed = JSON.parse(text) } catch { throw new Error('codex_cli_config_invalid_json') }
  return parseCodexCliConfig(parsed)
}

export function loadDefaultCodexCliConfig(): CodexCliConfig {
  return loadCodexCliConfig(CODEX_CLI_CONFIG_DEFAULT_FILE, (path) => readFileSync(path, 'utf8'))
}

/**
 * The newest released version. npm semver ranges exclude prereleases, and so does this: the
 * registry lists platform builds such as `0.162.1-linux-x64` and alphas as prerelease versions,
 * and none of them may become the image CLI.
 */
export function selectNewestCliVersion(versions: readonly string[]): string {
  const eligible = versions
    .map((text) => ({ text, parsed: parseStableVersion(text) }))
    .filter((entry): entry is { text: string; parsed: StableVersion } => entry.parsed !== null)
  if (!eligible.length) throw new Error('codex_cli_resolve_no_released_versions')
  eligible.sort((a, b) => compareStableVersions(b.parsed, a.parsed))
  return eligible[0].text
}

/** Registry document URL. A scoped name keeps its `@` and encodes the `/` (npm protocol). */
export function packumentUrl(registry: string, npmPackage: string): string {
  return `${registry.replace(/\/+$/, '')}/${npmPackage.replace('/', '%2f')}`
}

export function versionsFromPackument(document: unknown): string[] {
  const versions = document && typeof document === 'object' ? (document as Record<string, unknown>).versions : undefined
  if (!versions || typeof versions !== 'object' || Array.isArray(versions)) throw new Error('codex_cli_resolve_missing_versions')
  return Object.keys(versions)
}

export type RegistryResponse = { ok: boolean; status: number; json(): Promise<unknown> }
export type RegistryFetch = (url: string, init: { headers: Record<string, string>; signal: AbortSignal }) => Promise<RegistryResponse>

/** The error class name only (for example `TimeoutError`). The message can hold a URL. */
function errorKind(error: unknown): string {
  return error instanceof Error && /^[A-Za-z]{1,64}$/.test(error.name) ? error.name : 'unknown'
}

async function fetchPackument(config: CodexCliConfig, fetchImpl: RegistryFetch): Promise<unknown> {
  let response: RegistryResponse
  try {
    response = await fetchImpl(packumentUrl(config.npm_registry, config.npm_package), {
      headers: { accept: NPM_ABBREVIATED_METADATA },
      signal: AbortSignal.timeout(config.npm_registry_timeout_ms),
    })
  } catch (error) {
    throw new Error(`codex_cli_resolve_fetch_failed:${errorKind(error)}`)
  }
  if (!response.ok) throw new Error(`codex_cli_resolve_http_${response.status}`)
  try { return await response.json() } catch { throw new Error('codex_cli_resolve_invalid_json') }
}

/** CI resolver: the exact newest released CLI. */
export async function resolveCodexCliVersion(config: CodexCliConfig, fetchImpl: RegistryFetch): Promise<string> {
  return selectNewestCliVersion(versionsFromPackument(await fetchPackument(config, fetchImpl)))
}

/**
 * The CI image build argument as a `KEY=VALUE` line (CI appends it to the job environment).
 * CODEX_CLI_VERSION is the only Codex CLI build argument; the image reads the package and the
 * registry from config/codex-cli.json. A build argument never carries a credential.
 */
export function codexCliBuildArgs(version: string): string[] {
  return [`CODEX_CLI_VERSION=${version}`]
}

/** The build argument, or a reason code that names the field and never the value. */
function literalBuildArgVersion(value: string): string {
  if (!isLiteralCodexCliVersion(value)) throw new Error('codex_cli_build_arg_invalid_CODEX_CLI_VERSION')
  return value
}

/**
 * What the image installs, as `KEY=VALUE` lines for scripts/install-codex-cli.sh. The package and
 * the registry come only from the validated config. A missing version is resolved from that same
 * package and registry, so the lookup and npm use one source. A set version must be a literal
 * version and is installed as given: there is no version gate (operator decision 2026-10-12).
 */
export async function codexCliInstallArgs(config: CodexCliConfig, version: string, fetchImpl: RegistryFetch): Promise<string[]> {
  const exact = version ? literalBuildArgVersion(version) : await resolveCodexCliVersion(config, fetchImpl)
  return [`CODEX_CLI_VERSION=${exact}`, `CODEX_CLI_PACKAGE=${config.npm_package}`, `CODEX_CLI_REGISTRY=${config.npm_registry}`]
}

/** The npm that installs the CLI, and the parser it bundles (config `npm_parser`, SA review 6469). */
export type NpmParserPin = { npm: string; npm_package_arg: string; semver: string }

const NPM_PARSER_FIELDS = ['npm', 'npm_package_arg', 'semver'] as const

/** Validate config `npm_parser`: three exact `x.y.z` releases. The reason code names the field. */
export function parseNpmParserPin(value: unknown): NpmParserPin {
  const raw = value && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>).npm_parser : undefined
  const pin = raw && typeof raw === 'object' && !Array.isArray(raw) ? raw as Record<string, unknown> : null
  for (const field of NPM_PARSER_FIELDS) {
    if (parseStableVersion(pin?.[field]) === null) throw new Error(`codex_cli_config_invalid_npm_parser_${field}`)
  }
  return { npm: pin!.npm as string, npm_package_arg: pin!.npm_package_arg as string, semver: pin!.semver as string }
}

export function loadDefaultNpmParserPin(): NpmParserPin {
  let parsed: unknown
  try { parsed = JSON.parse(readFileSync(CODEX_CLI_CONFIG_DEFAULT_FILE, 'utf8')) } catch { throw new Error('codex_cli_config_unreadable') }
  return parseNpmParserPin(parsed)
}

/** `KEY=VALUE` lines for scripts/install-npm-parser.sh: the pinned npm and the configured registry. */
export function npmParserInstallArgs(config: CodexCliConfig, pin: NpmParserPin): string[] {
  return [`NPM_VERSION=${pin.npm}`, `NPM_REGISTRY=${config.npm_registry}`]
}

/** What the build observed: `npm --version`, and the versions read from the package files. */
export type NpmParserObserved = { npm: string; npm_package: string; npm_package_arg: string; semver: string }

/** Each observed version that differs from the pin, as `field=observed!=pinned`. Versions are not secrets. */
export function npmParserMismatches(pin: NpmParserPin, observed: NpmParserObserved): string[] {
  const pairs: Array<[string, string, string]> = [
    ['npm', observed.npm, pin.npm],
    ['npm_package', observed.npm_package, pin.npm],
    ['npm_package_arg', observed.npm_package_arg, pin.npm_package_arg],
    ['semver', observed.semver, pin.semver],
  ]
  return pairs.filter(([, seen, pinned]) => seen !== pinned).map(([field, seen, pinned]) => `${field}=${seen}!=${pinned}`)
}

function packageVersion(readText: (path: string) => string, path: string, field: string): string {
  let parsed: unknown
  try { parsed = JSON.parse(readText(path)) } catch { throw new Error(`codex_cli_npm_parser_unreadable:${field}`) }
  const version = parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>).version : undefined
  if (typeof version !== 'string') throw new Error(`codex_cli_npm_parser_unreadable:${field}`)
  return version
}

/**
 * Read the versions of the npm in `npmDir` and of the parser it loads: npm-package-arg from npm's
 * node_modules, and the semver that npm-package-arg resolves (its own node_modules first).
 */
export function readNpmParser(npmVersion: string, npmDir: string, readText: (path: string) => string): NpmParserObserved {
  const npa = join(npmDir, 'node_modules', 'npm-package-arg')
  let semver: string
  try { semver = packageVersion(readText, join(npa, 'node_modules', 'semver', 'package.json'), 'semver') } catch {
    semver = packageVersion(readText, join(npmDir, 'node_modules', 'semver', 'package.json'), 'semver')
  }
  return {
    npm: npmVersion.trim(),
    npm_package: packageVersion(readText, join(npmDir, 'package.json'), 'npm_package'),
    npm_package_arg: packageVersion(readText, join(npa, 'package.json'), 'npm_package_arg'),
    semver,
  }
}
