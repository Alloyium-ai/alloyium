/**
 * Test oracle (CR review 6461): a pure copy of how npm classifies the spec in `<package>@<spec>`.
 * No package is downloaded at test time. Vendored from the npm release pinned in
 * config/codex-cli.json `npm_parser.npm` (read on nodea on 2026-10-13); only the config holds the
 * release numbers:
 *   - npm-package-arg `npm_parser.npm_package_arg`, lib/npa.js: isFileSpec(), isAliasSpec(),
 *     resolve() and fromRegistry() (POSIX branch);
 *   - semver `npm_parser.semver`, internal/constants.js (MAX_LENGTH, MAX_SAFE_BUILD_LENGTH,
 *     MAX_SAFE_INTEGER), internal/re.js (the safeRe LOOSE expression after makeSafeRegex) and
 *     classes/semver.js (the length check, the LOOSE match and the component checks, in that order).
 * The codex-gw image installs exactly these releases: scripts/install-npm-parser.sh installs the
 * pinned npm and checks it and its bundled parser at build time (SA review 6469).
 * hosted-git-info is not copied. A hosted shortcut or URL needs `:` or `/`, which LOOSE never
 * matches, so that branch cannot produce `version`; this oracle reports it as `git-url-or-path`.
 */

/** semver internal/constants.js. */
export const NPM_SEMVER_MAX_LENGTH = 256
export const NPM_SEMVER_MAX_SAFE_BUILD_LENGTH = NPM_SEMVER_MAX_LENGTH - 6
export const NPM_SEMVER_MAX_SAFE_INTEGER = Number.MAX_SAFE_INTEGER

/** npm-package-arg lib/npa.js (POSIX). */
const IS_POSIX_FILE = /^(?:[.]|~[/]|[/]|[a-zA-Z]:)/
const IS_URL = /^(?:git[+])?[a-z]+:/i
const HAS_SLASHES = /[/]/
const IS_FILE_TYPE = /[.](?:tgz|tar.gz|tar)$/i

/** semver internal/re.js: safeRe[t.LOOSE], with `\d` bounded by MAX_LENGTH and the letter class by MAX_SAFE_BUILD_LENGTH. */
const LETTER_DASH_NUMBER = '[a-zA-Z0-9-]'
const NUMERIC_LOOSE = `\\d{1,${NPM_SEMVER_MAX_LENGTH}}`
const NON_NUMERIC = `\\d{0,${NPM_SEMVER_MAX_LENGTH}}[a-zA-Z-]${LETTER_DASH_NUMBER}{0,${NPM_SEMVER_MAX_SAFE_BUILD_LENGTH}}`
const MAIN_LOOSE = `(${NUMERIC_LOOSE})\\.(${NUMERIC_LOOSE})\\.(${NUMERIC_LOOSE})`
const PRERELEASE_ID_LOOSE = `(?:${NON_NUMERIC}|${NUMERIC_LOOSE})`
const PRERELEASE_LOOSE = `(?:-?(${PRERELEASE_ID_LOOSE}(?:\\.${PRERELEASE_ID_LOOSE})*))`
const BUILD_ID = `${LETTER_DASH_NUMBER}{1,${NPM_SEMVER_MAX_SAFE_BUILD_LENGTH}}`
const BUILD = `(?:\\+(${BUILD_ID}(?:\\.${BUILD_ID})*))`
const LOOSE = new RegExp(`^[v=\\s]*${MAIN_LOOSE}${PRERELEASE_LOOSE}?${BUILD}?$`)

/** `semver.valid(version, true) !== null` (classes/semver.js constructor). */
export function npmSemverValidLoose(version: string): boolean {
  if (version.length > NPM_SEMVER_MAX_LENGTH) return false
  const match = version.trim().match(LOOSE)
  if (!match) return false
  return [match[1], match[2], match[3]].every((part) => Number(part) <= NPM_SEMVER_MAX_SAFE_INTEGER)
}

export type NpmSpecType = 'file' | 'alias' | 'git-url-or-path' | 'version' | 'range-or-tag'

/** The npm-package-arg type of `<package>@<spec>`: resolve(), then fromRegistry(). */
export function npmSpecType(spec: string): NpmSpecType {
  if (spec.toLowerCase().startsWith('file:') || IS_POSIX_FILE.test(spec)) return 'file'
  if (spec.toLowerCase().startsWith('npm:')) return 'alias'
  if (IS_URL.test(spec) || HAS_SLASHES.test(spec)) return 'git-url-or-path'
  if (IS_FILE_TYPE.test(spec)) return 'file'
  return npmSemverValidLoose(spec.trim()) ? 'version' : 'range-or-tag'
}
