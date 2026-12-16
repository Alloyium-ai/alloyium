import { existsSync, lstatSync, readFileSync } from 'node:fs'
import { join } from 'node:path'

/** The peer owns a native login and its refresh state. Shared gateway caches never seed this peer. */
export function requireResearchCodexLogin(codexHome: string): { authMode: 'chatgpt' } {
  const path = join(codexHome, 'auth.json')
  if (!existsSync(path)) throw new Error('research_codex_independent_login_required')
  const stat = lstatSync(path)
  if (!stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0 || stat.size > 65536) throw new Error('research_codex_login_custody_invalid')
  let login: any
  try { login = JSON.parse(readFileSync(path, 'utf8')) } catch { throw new Error('research_codex_login_invalid') }
  if (!login || typeof login !== 'object' || Array.isArray(login) || login.auth_mode !== 'chatgpt' || login.OPENAI_API_KEY
    || typeof login.tokens?.access_token !== 'string' || !login.tokens.access_token
    || typeof login.tokens?.refresh_token !== 'string' || !login.tokens.refresh_token) throw new Error('research_codex_login_invalid')
  return { authMode: 'chatgpt' }
}
