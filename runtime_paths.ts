import { homedir } from 'node:os'
import { isAbsolute, join, normalize } from 'node:path'
import { lstatSync, readFileSync } from 'node:fs'

type Environment = Record<string, string | undefined>

/** Portable host defaults. Ignore relative XDG values, reject ambiguous explicit overrides. */
export function runtimePaths(env: Environment = process.env) {
  const home = env.HOME || homedir()
  function absolute(key: string, fallback: string): string {
    const value = env[key] || fallback
    if (!isAbsolute(value) || value.split('/').includes('..') || /[\r\n\0]/.test(value))
      throw new Error(`${key} requires an absolute path without parent segments`)
    return normalize(value)
  }
  function xdg(key: string, fallback: string) {
    const dir = env[key]
    return join(dir && isAbsolute(dir) ? dir : join(home, fallback), 'alloyium')
  }
  const config = absolute('ALLOYIUM_CONFIG_DIR', xdg('XDG_CONFIG_HOME', '.config'))
  const data = absolute('ALLOYIUM_DATA_DIR', xdg('XDG_DATA_HOME', '.local/share'))
  const state = absolute('ALLOYIUM_STATE_DIR', xdg('XDG_STATE_HOME', '.local/state'))
  const cache = absolute('ALLOYIUM_CACHE_DIR', xdg('XDG_CACHE_HOME', '.cache'))
  const run = absolute('ALLOYIUM_RUNTIME_DIR', env.XDG_RUNTIME_DIR && isAbsolute(env.XDG_RUNTIME_DIR)
    ? join(env.XDG_RUNTIME_DIR, 'alloyium') : join(state, 'run'))
  const workspace = absolute('ALLOYIUM_WORKSPACE_DIR', join(data, 'workspaces'))
  const knowledge = absolute('ALLOYIUM_KNOWLEDGE_DIR', join(data, 'knowledge'))
  const catalog = {
    skills: absolute('ALLOYIUM_SKILLS_DIR', join(knowledge, 'skills')),
    concepts: absolute('ALLOYIUM_CONCEPTS_DIR', join(knowledge, 'concepts')),
    scripts: absolute('ALLOYIUM_SCRIPTS_DIR', join(knowledge, 'scripts')),
    docs: absolute('ALLOYIUM_DOCS_DIR', join(knowledge, 'docs')),
  }
  return { config, data, state, cache, run, workspace, knowledge, ...catalog,
    identities: absolute('ALLOYIUM_IDENTITIES_DIR', join(config, 'identities')),
    inbox: env.A2A_INBOX_DB || env.A2A_MSG_STORE_DB || join(state, 'a2a-inbox.sqlite3'),
    portal: env.A2A_PORTAL_STORE || join(state, 'a2a_portal.jsonl'),
    socket: env.A2A_UDS_SOCKET_PATH || env.A2A_CORE_SOCK || join(run, 'core.sock') }
}

export function brainCredential(env: Environment = process.env): string | undefined {
  const path = env.BRAIN_API_TOKEN_FILE
  if (!path) return env.BRAIN_API_TOKEN || undefined
  if (env.BRAIN_API_TOKEN) throw new Error('Choose one Brain credential source')
  if (!isAbsolute(path) || !lstatSync(path).isFile()) throw new Error('Invalid Brain credential path')
  const value = readFileSync(path, 'utf8').trim()
  if (!value || /\s/.test(value)) throw new Error('Invalid Brain credential file')
  return value
}

if (import.meta.main) console.log(JSON.stringify(runtimePaths(), null, 2))
