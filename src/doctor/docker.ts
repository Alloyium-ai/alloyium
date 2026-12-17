import { spawnSync } from 'node:child_process'

export type Target = 'core' | 'full-codex'
export type Env = Record<string, string | undefined>
export type Docker = (args: string[]) => string | null
export type Service = { state: string; exit: number; health: string; localQueue: boolean }
export type Inventory = Map<string, Service>
export type Snapshot = {
  engine: boolean
  compose: boolean
  build: boolean
  services?: Inventory
  error?: 'remote_context' | 'engine_unavailable' | 'inventory_unavailable' | 'project_mismatch'
}

// Project metadata inside Docker. Never return raw inspect output, env, health logs or mounts.
// The boolean is true only for the stock queue endpoint, even if the URL contains credentials.
const projection =
  `{"project":{{json (index .Config.Labels "com.docker.compose.project")}},` +
  `"root":{{json (index .Config.Labels "com.docker.compose.project.working_dir")}},` +
  `"service":{{json (index .Config.Labels "com.docker.compose.service")}},` +
  `"oneoff":{{json (index .Config.Labels "com.docker.compose.oneoff")}},` +
  `"state":{{json .State.Status}},"exit":{{.State.ExitCode}},` +
  `"health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}""{{end}},` +
  `"queue":"{{range .Config.Env}}{{if eq . "PORTAL_ONESHOT_REDIS_URL=redis://queue:6379"}}local{{end}}{{end}}"}`

export function localDocker(args: string[]): string | null {
  const result = spawnSync('docker', args, {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'ignore'],
    timeout: 2500,
    killSignal: 'SIGKILL',
    maxBuffer: 65536,
    env: { PATH: process.env.PATH, HOME: process.env.HOME },
  })
  return result.status === 0 && !result.error ? result.stdout.trim() : null
}

export function snapshot(root: string, target: Target, env: Env, run: Docker, hostOnly: boolean): Snapshot {
  const socket = env.DOCKER_HOST || 'unix:///var/run/docker.sock'
  if ((env.DOCKER_CONTEXT && env.DOCKER_CONTEXT !== 'default') || !/^unix:\/\/\/[^\r\n\0]+$/.test(socket)) {
    return { engine: false, compose: false, build: false, error: 'remote_context' }
  }
  // Pin a local endpoint even if the user's Docker configuration selects a remote daemon.
  const docker = (...args: string[]) => run(['--host', socket, ...args])
  const state: Snapshot = {
    engine: !!docker('version', '--format', '{{.Server.Version}}'),
    compose: !!docker('compose', 'version', '--short'),
    build: !!docker('buildx', 'version'),
  }
  if (!state.engine) return { ...state, error: 'engine_unavailable' }
  if (hostOnly) return state

  const project = env.COMPOSE_PROJECT_NAME || (target === 'core' ? 'alloyium-workspace' : 'alloyium-providers')
  if (!/^[a-z0-9][a-z0-9_-]*$/.test(project)) return { ...state, error: 'project_mismatch' }
  const raw = docker('ps', '-aq', '--no-trunc', '--filter', 'label=com.docker.compose.project=' + project)
  const ids = raw?.split(/\s+/).filter(Boolean)
  if (!ids || ids.length > 128 || ids.some((id) => !/^[a-f0-9]{64}$/.test(id)))
    return { ...state, error: 'inventory_unavailable' }
  const services: Inventory = new Map()
  if (!ids.length) return { ...state, services }
  const rows = docker('inspect', '--type', 'container', '--format', projection, ...ids)?.split('\n')
  if (rows?.length !== ids.length) return { ...state, error: 'inventory_unavailable' }
  try {
    for (const line of rows) {
      const row = JSON.parse(line)
      if (row.project !== project || row.root !== root) return { ...state, error: 'project_mismatch' }
      if (row.oneoff === 'True' || row.oneoff === 'true') continue
      if (!row.service || typeof row.service !== 'string' || services.has(row.service))
        return { ...state, error: 'project_mismatch' }
      if (typeof row.state !== 'string' || typeof row.health !== 'string' || !Number.isInteger(row.exit)) {
        return { ...state, error: 'inventory_unavailable' }
      }
      services.set(row.service, { state: row.state, exit: row.exit, health: row.health, localQueue: row.queue === 'local' })
    }
  } catch {
    return { ...state, error: 'inventory_unavailable' }
  }
  return { ...state, services }
}
