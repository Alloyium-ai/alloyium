#!/usr/bin/env bun
// Codex CLI resolver command (ticket 12624). The logic lives in codex_cli_version.ts; this file only
// parses arguments and wires real I/O, so every decision is unit-tested there.
//
//   bun scripts/codex-cli-version.ts build-args  print the CODEX_CLI_VERSION line (CI)
//   bun scripts/codex-cli-version.ts resolve     print the newest released Codex CLI
//   bun scripts/codex-cli-version.ts install-args --version <v>
//       print the CODEX_CLI_VERSION/PACKAGE/REGISTRY lines that the image installs. The package and
//       the registry come from the config. An empty version means "not set": the newest release of
//       that package in that registry is the version. A set version must be a literal version
//       (scripts/install-codex-cli.sh)
//   bun scripts/codex-cli-version.ts npm-parser-args
//       print the NPM_VERSION/NPM_REGISTRY lines: the npm that config `npm_parser` pins
//       (scripts/install-npm-parser.sh, SA review 6469)
//   bun scripts/codex-cli-version.ts check-npm-parser --npm-version <v> --npm-dir <dir>
//       compare `npm --version` and the npm, npm-package-arg and semver package files under <dir>
//       with config `npm_parser`; exit 1 with codex_cli_npm_parser_mismatch on any difference
//
// All of them read config/codex-cli.json, so the resolved version and the installed package have
// one source. Exit 0 on success, 1 on a failure (a reason code on stderr), 2 on bad usage.
import { readFileSync } from 'node:fs'
import {
  codexCliBuildArgs,
  codexCliInstallArgs,
  loadDefaultCodexCliConfig,
  loadDefaultNpmParserPin,
  npmParserInstallArgs,
  npmParserMismatches,
  readNpmParser,
  resolveCodexCliVersion,
  type CodexCliConfig,
  type NpmParserPin,
  type RegistryFetch,
} from '../src/codex/codex_cli_version.ts'

export const CODEX_CLI_VERSION_USAGE = 'usage: codex-cli-version.ts build-args | resolve | install-args --version <v> | npm-parser-args | check-npm-parser --npm-version <v> --npm-dir <dir>'

export type CodexCliCommandDeps = {
  loadConfig: () => CodexCliConfig
  fetch: RegistryFetch
  out: (line: string) => void
  err: (line: string) => void
  /** config `npm_parser`; the default reads config/codex-cli.json. */
  loadNpmParserPin?: () => NpmParserPin
  /** Package-file reader for check-npm-parser; the default reads the file system. */
  readText?: (path: string) => string
}

export type CodexCliCommand =
  | { kind: 'build-args' | 'resolve' | 'npm-parser-args' }
  | { kind: 'install-args'; version: string }
  | { kind: 'check-npm-parser'; npmVersion: string; npmDir: string }

/** `install-args --version <v>`: the version, which may be empty, or null on bad usage. */
export function parseInstallArgsArgv(rest: readonly string[]): string | null {
  return rest.length === 2 && rest[0] === '--version' ? rest[1] : null
}

/** One command from argv, or null on bad usage. */
export function parseCodexCliCommand(argv: readonly string[]): CodexCliCommand | null {
  const [command, ...rest] = argv
  if (command === 'build-args' || command === 'resolve' || command === 'npm-parser-args') return rest.length ? null : { kind: command }
  if (command === 'install-args') {
    const version = parseInstallArgsArgv(rest)
    return version === null ? null : { kind: 'install-args', version }
  }
  if (command === 'check-npm-parser' && rest.length === 4 && rest[0] === '--npm-version' && rest[2] === '--npm-dir' && rest[3]) {
    return { kind: 'check-npm-parser', npmVersion: rest[1], npmDir: rest[3] }
  }
  return null
}

function checkNpmParser(command: { npmVersion: string; npmDir: string }, deps: CodexCliCommandDeps): string[] {
  const pin = (deps.loadNpmParserPin ?? loadDefaultNpmParserPin)()
  const observed = readNpmParser(command.npmVersion, command.npmDir, deps.readText ?? ((path) => readFileSync(path, 'utf8')))
  const mismatches = npmParserMismatches(pin, observed)
  if (mismatches.length) throw new Error(`codex_cli_npm_parser_mismatch:${mismatches.join(',')}`)
  return [`npm parser: npm=${observed.npm} npm-package-arg=${observed.npm_package_arg} semver=${observed.semver} (config npm_parser)`]
}

async function commandOutput(command: CodexCliCommand, deps: CodexCliCommandDeps): Promise<string[]> {
  if (command.kind === 'check-npm-parser') return checkNpmParser(command, deps)
  const config = deps.loadConfig()
  if (command.kind === 'npm-parser-args') return npmParserInstallArgs(config, (deps.loadNpmParserPin ?? loadDefaultNpmParserPin)())
  if (command.kind === 'install-args') return codexCliInstallArgs(config, command.version, deps.fetch)
  const resolved = await resolveCodexCliVersion(config, deps.fetch)
  return command.kind === 'resolve' ? [resolved] : codexCliBuildArgs(resolved)
}

export async function runCodexCliVersionCommand(argv: readonly string[], deps: CodexCliCommandDeps): Promise<number> {
  const command = parseCodexCliCommand(argv)
  if (!command) {
    deps.err(CODEX_CLI_VERSION_USAGE)
    return 2
  }
  try {
    for (const line of await commandOutput(command, deps)) deps.out(line)
    return 0
  } catch (error) {
    deps.err(`ERROR: ${error instanceof Error ? error.message : 'codex_cli_resolve_failed'}`)
    return 1
  }
}

if (import.meta.main) {
  const code = await runCodexCliVersionCommand(process.argv.slice(2), {
    loadConfig: loadDefaultCodexCliConfig,
    fetch: (url, init) => fetch(url, init),
    out: (line) => process.stdout.write(`${line}\n`),
    err: (line) => process.stderr.write(`${line}\n`),
  })
  process.exit(code)
}
