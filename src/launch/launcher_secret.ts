import { lstatSync, readFileSync } from 'node:fs'

/** Read an owner-only Vault file; symlinks and empty/whitespace credentials fail closed. */
export function readPrivateSecretFile(path: string): string {
  const file = lstatSync(path)
  if (!file.isFile() || (file.mode & 0o077) !== 0) throw new Error('secret_file_not_private')
  const value = readFileSync(path, 'utf8').trim()
  if (!value || /\s/.test(value)) throw new Error('secret_file_invalid')
  return value
}

/** Read a Vault-provisioned bearer token afresh, allowing rotation without restarting. */
export function launcherSecretToken(env: Record<string, string | undefined> = process.env): string {
  if (env.A2A_LAUNCHER_TOKEN_FILE) {
    try { return readPrivateSecretFile(env.A2A_LAUNCHER_TOKEN_FILE) }
    catch (error) {
      if ((error as Error).message === 'secret_file_not_private') throw new Error('launcher_token_file_not_private')
      if ((error as Error).message === 'secret_file_invalid') throw new Error('launcher_token_file_invalid')
      throw error
    }
  }
  // Compatibility with existing deployments; public configuration never stores inline tokens.
  return env.A2A_LAUNCHER_TOKEN ?? env.A2A_LAUNCHER_BEARER_TOKEN ?? ''
}
