/**
 * Managed-host and Codex runtime settings that an inherited shell can carry into a test.
 * A fixture that depends on a default (effort, startup source, deployment contract) must not
 * read these from the operator's environment.
 */
const INHERITED_RUNTIME_KEY = /^(?:ALLOYIUM_|CODEX_GW_|CODEX_AGENT_|CODEX_LOCAL_MODEL_|A2A_LOCAL_MODEL_|RUNTIME_CONFIG_)|^CODEX_MODEL_DEFAULTS_FILE$/

/** Return the inherited runtime keys present in `env`. */
export function inheritedRuntimeKeys(env: Record<string, string | undefined> = process.env): string[] {
  return Object.keys(env).filter(key => INHERITED_RUNTIME_KEY.test(key))
}

/** Return a copy of `env` without inherited managed-host and Codex runtime settings. */
export function isolatedEnv(env: Record<string, string | undefined> = process.env): Record<string, string> {
  const copy: Record<string, string> = {}
  for (const [key, value] of Object.entries(env)) {
    if (value !== undefined && !INHERITED_RUNTIME_KEY.test(key)) copy[key] = value
  }
  return copy
}

/** Run `body` with the inherited runtime keys removed from process.env, then restore them. */
export async function withIsolatedProcessEnv<T>(body: () => Promise<T>): Promise<T> {
  const saved = Object.fromEntries(inheritedRuntimeKeys().map(key => [key, process.env[key]]))
  for (const key of Object.keys(saved)) delete process.env[key]
  try {
    return await body()
  } finally {
    Object.assign(process.env, saved)
  }
}
