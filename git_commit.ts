/** A canonical full Git object id. Abbreviations and ref names are not source pins. */
export function isFullGitCommit(value: unknown): value is string {
  return typeof value === 'string' && (value.length === 40 || value.length === 64) && !/[^a-f0-9]/.test(value)
}

/** A signed publication target stays a named release branch. */
export function isSignedWorkflowBase(value: unknown): value is string {
  return typeof value === 'string' && /^release-\d{2}\.\d{2}\.\d{2}[a-z]*$/.exec(value)?.[0] === value
}
