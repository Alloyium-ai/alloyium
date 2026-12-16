import contract from '../../config/pm-access-parity.dev.json'

/** The configured PM namespace has one positive decimal instance number. */
export function validPmIdentity(id: string, pattern: string): boolean {
  if (!pattern.endsWith('-*')) return false
  const prefix = pattern.slice(0, -1)
  return id.startsWith(prefix) && /^[1-9][0-9]*$/.test(id.slice(prefix.length))
}

/** Keep worker identities outside the configured PM namespace's authority. */
export function subjectIdentityAllowed(id: string): boolean {
  const prefix = contract.subject_pattern.slice(0, -1)
  return !id.startsWith(prefix) || validPmIdentity(id, contract.subject_pattern)
}

/** Namespace changes require coordinated consumer support, not only a signed row. */
export function supportedPmNamespace(pattern: unknown): boolean {
  return pattern === contract.subject_pattern
}
