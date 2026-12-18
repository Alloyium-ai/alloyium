import { lstatSync, readlinkSync, realpathSync, accessSync, constants } from 'node:fs'
import { join, isAbsolute } from 'node:path'
import { resolveAgentProfile } from '../agents/agent_profile.ts'
import { harnessPlan } from '../harness/plan.ts'
import { resolveProfile, readSource, inventory, sha } from '../harness/registry.ts'
import { catalog } from '../../portable/catalog.ts'
import { runtimePaths } from '../../runtime_paths.ts'
import { snapshot, localDocker, type Docker, type Env, type Target } from './docker.ts'

export const groups = [
  'source',
  'host',
  'services',
  'fabric',
  'storage',
  'review',
  'queue',
  'prompts',
  'learning',
  'budgets',
  'history',
  'companion',
] as const
type Group = (typeof groups)[number]
export type Options = { target: Target; group: Group | 'all'; strict: boolean }
type Status = 'pass' | 'fail' | 'unverified' | 'skip' | 'warn'
type Check = {
  id: string
  required: boolean
  status: Status
  code: string
  next: keyof typeof actions | null
  scope: 'local' | 'workspace' | 'client'
  duration_ms: number
}
export const actions = {
  inspect_source: 'Check the release files against SHA256SUMS in a clean checkout.',
  review_profile: 'Review the selected profile and the portable launch instructions in docs/doctor.md.',
  check_prompt: 'Check the declared prompt path, role and file permissions.',
  check_delivery: 'Confirm the applied instructions in a fresh, authorized session.',
  docker: 'Check local Docker access, Compose and Buildx. Remote contexts are unsupported.',
  project: 'Check COMPOSE_PROJECT_NAME and the checkout used to start this project.',
  service: 'Inspect service status in the selected Compose project. See docs/doctor.md.',
  verify: 'Use bin/alloyium verify separately for active integrated checks.',
  configure_queue_runtime: 'Configure a compatible one-shot dispatcher and worker before submitting builds.',
  queue_binding: 'Verify the portal queue endpoint and execution capacity with its operator.',
  companion: 'Check the dedicated Companion directory and the setup guide in docs/companion.md.',
  discovery: 'Confirm the tool catalog and allowed peers in the intended workspace.',
  enforcement: 'Require a budget authority before relying on fleet-wide enforcement.',
  history: 'Check an authorized task history in My work and its event coverage.',
}
const localGroups = new Set<Group>(['source', 'learning', 'prompts', 'budgets', 'history'])
const coreSetup = ['core-setup', 'setup', 'identity', 'forge-init', 'project', 'migrate']
const providers = ['codex-gw', 'claude-gw', 'claude-agent', 'claude-agent-b', 'codex-gw-b', 'alloyium-cortex']
function catalogEntry(root: string, kind: string, name: string) {
  const entry = catalog({ kind, name }, runtimePaths({ ALLOYIUM_KNOWLEDGE_DIR: join(root, 'knowledge') }))
  return 'content' in entry && !!entry.content
}

function regular(path: string) {
  try {
    const stat = lstatSync(path)
    return stat.isFile() && stat.size > 0 && realpathSync(path) === path
  } catch {
    return false
  }
}
// Verify an explicitly supplied portable launch plan without executing, sourcing or printing it.
// A receipt and its script can both be replaced by the same user. This catches drift only.
function receiptMatches(dir: string, profile: string | undefined, root: string) {
  if (!profile || !isAbsolute(dir) || realpathSync(dir) !== dir) return false
  const receipt = JSON.parse(readSource(join(dir, 'learning-receipt.json')).toString('utf8'))
  if (
    receipt.schema !== 'alloyium.launch-receipt.v1' ||
    receipt.scope !== 'launch-plan' ||
    receipt.profile !== profile ||
    receipt.delivery !== (receipt.provider === 'codex' ? 'requested' : 'attached') ||
    receipt.provider_confirmed !== false ||
    typeof receipt.dry_run !== 'boolean'
  )
    return false
  const { plan } = harnessPlan(receipt.provider, profile, receipt.mode, root)
  if (
    receipt.harness_digest !== plan.harness_digest ||
    receipt.block_digest !== plan.block_digest ||
    receipt.script_digest !== sha(readSource(join(dir, 'launch.sh')))
  )
    return false
  if (receipt.provider === 'claude') {
    const path = join(dir, 'learning-' + plan.block_digest.slice(7) + '.md')
    if (sha(readSource(path)) !== plan.block_digest || sha(readSource(join(dir, '.mcp.json'))) !== receipt.mcp_digest)
      return false
  }
  return true
}

function companionInputs(dir: string) {
  const privatePath = (path: string, folder: boolean) => {
    const st = lstatSync(path)
    return (
      st.uid === process.getuid?.() &&
      (st.mode & 0o7777) === (folder ? 0o700 : 0o600) &&
      (folder ? st.isDirectory() : st.isFile() && st.size > 0 && st.nlink === 1)
    )
  }
  if (!isAbsolute(dir) || realpathSync(dir) !== dir || !privatePath(dir, true)) return false
  const current = join(dir, 'current')
  const name = readlinkSync(current)
  if (!/^inputs\.[A-Za-z0-9]{10}$/.test(name)) return false
  const generation = join(dir, name)
  if (!privatePath(generation, true)) return false
  for (const file of ['runtime-access', 'peers', 'tunnel-id']) {
    if (!privatePath(join(generation, file), false)) return false
  }
  const reviews = join(generation, 'reviews.json')
  if (lstatSync(reviews, { throwIfNoEntry: false }) && !privatePath(reviews, false)) return false
  // Never open runtime-access. Limit reads BEFORE loading the non-secret settings.
  const read = (file: string) => {
    const path = join(generation, file)
    return readSource(path, 8192).toString('utf8').replace(/\n$/, '')
  }
  const peers = read('peers').split('\n')
  return (
    /^tunnel_[a-f0-9]{32}$/.test(read('tunnel-id')) &&
    peers.length <= 64 &&
    peers.every((p) => /^[a-z0-9-]{1,64}$/.test(p)) &&
    new Set(peers).size === peers.length &&
    readlinkSync(current) === name
  )
}

export function diagnose(options: Options, root: string, env: Env, docker: Docker = localDocker) {
  const { target, group, strict } = options
  const checks: Check[] = []
  const observed_at = new Date().toISOString()
  const core = target === 'core'
  const selected = (name: Group) => group === 'all' || group === name
  const add = (
    id: string,
    status: Status,
    code: string,
    next: Check['next'] = null,
    required = status !== 'skip',
    scope: Check['scope'] = 'local',
    duration_ms = 0,
  ) => {
    checks.push({ id, status, code, next, required, scope, duration_ms })
  }
  // Only literals and registry keys cross this boundary. Exceptions can contain secrets.
  const validate = (id: string, run: () => boolean, yes: string, no: string, action: Check['next']) => {
    const before = performance.now()
    let ok = false
    try {
      ok = run()
    } catch {}
    add(id, ok ? 'pass' : 'fail', ok ? yes : no, ok ? null : action, true, 'local', Math.round(performance.now() - before))
  }

  if (selected('source')) {
    const files = core
      ? ['compose.yaml', 'portable/check.ts', 'enterprise/sdlc/compose.yaml']
      : ['compose.providers.yaml', 'compose.presets/full-codex.yaml', 'a2a_launcher.ts']
    validate(
      'source.layout',
      () => [...files, 'a2a_core.ts', 'a2a_portal.ts', 'portable/launch.ts'].every((p) => regular(join(root, p))),
      'entry_points_present',
      'release_incomplete',
      'inspect_source',
    )
    validate(
      'source.catalog',
      () => {
        const paths = runtimePaths({ ALLOYIUM_KNOWLEDGE_DIR: join(root, 'knowledge') })
        const entries = catalog({}, paths).entries!
        return entries.length > 0 && entries.every(({ kind, name }) => catalogEntry(root, kind, name))
      },
      'catalog_digests_match',
      'catalog_invalid',
      'inspect_source',
    )
  }
  if (group === 'source' || selected('queue')) add('queue.distribution', 'skip', 'executor_not_bundled')
  if (selected('learning') || group === 'source') {
    const name = env.ALLOYIUM_LEARNING_PROFILE
    validate(
      'learning.registry',
      () => inventory(root).length > 0,
      'manifest_digests_match',
      'registry_invalid',
      'review_profile',
    )
    if (group !== 'source') {
      if (name === 'off') add('learning.selection', 'skip', 'explicit_opt_out')
      else if (name) {
        validate(
          'learning.selection',
          () => !!resolveProfile(name, 'claude', root).digest && !!resolveProfile(name, 'codex', root).digest,
          'portable_profile_selected',
          'selection_invalid',
          'review_profile',
        )
      } else
        validate(
          'learning.selection',
          () => catalogEntry(root, 'docs', 'self-learning.md'),
          'bundled_catalog_available',
          'guide_invalid',
          'inspect_source',
        )
      const dir = env.ALLOYIUM_DOCTOR_LAUNCH_DIR
      if (dir)
        validate(
          'learning.receipt',
          () => receiptMatches(dir, name, root),
          'plan_digests_match',
          'plan_mismatch',
          'review_profile',
        )
      if (name !== 'off') add('learning.applied', 'unverified', 'session_not_observed', 'check_delivery', false)
    }
  }
  if (selected('prompts')) {
    const claude = env.CLAUDE_APPEND_SYSTEM_PROMPT_FILE
    if (claude)
      validate(
        'prompts.claude',
        () => {
          if (!regular(claude)) return false
          accessSync(claude, constants.R_OK)
          return true
        },
        'append_file_readable',
        'unsafe_or_missing_file',
        'check_prompt',
      )
    else add('prompts.claude', 'skip', claude === '' ? 'explicit_opt_out' : 'host_default_not_inspected')
    const required = /^(1|true|yes)$/i.test(env.CODEX_AGENT_PROFILE_REQUIRED || '')
    if (!required && /^(0|false|no)$/i.test(env.CODEX_AGENT_PROFILE_ENABLED || ''))
      add('prompts.codex', 'skip', 'explicit_opt_out')
    else if (env.CODEX_AGENT_ROLE || env.CODEX_AGENT_PROFILE_PATH || env.CODEX_AGENT_SOUL_PATH || required) {
      validate(
        'prompts.codex',
        () => resolveAgentProfile({ env, cwd: root, channelsDir: env.CHANNELS ?? root }).enabled,
        'profile_resolved',
        'profile_unresolved',
        'check_prompt',
      )
    } else add('prompts.codex', 'skip', 'no_explicit_profile')
    add('prompts.applied', 'unverified', 'session_not_observed', 'check_delivery', group === 'prompts')
  }
  if (selected('budgets')) {
    if (group === 'budgets') add('budgets.enforcement', 'fail', 'authority_not_bundled', 'enforcement')
    else add('budgets.enforcement', 'skip', 'authority_not_bundled')
  }
  if (selected('history')) {
    validate(
      'history.source',
      () => regular(join(root, 'enterprise/src/history.ts')),
      'reader_present',
      'reader_missing',
      'inspect_source',
    )
    add('history.coverage', 'unverified', 'task_evidence_required', 'history', group === 'history')
  }

  if (group === 'all' || !localGroups.has(group)) {
    const before = performance.now()
    const state = snapshot(root, target, env, docker, group === 'host')
    if (selected('host') || state.error) {
      add(
        'host.docker',
        state.engine ? 'pass' : 'fail',
        state.engine ? 'engine_reachable' : state.error!,
        state.engine ? null : 'docker',
        true,
        'local',
        Math.round(performance.now() - before),
      )
      if (selected('host')) {
        add(
          'host.compose',
          state.compose ? 'pass' : 'fail',
          state.compose ? 'available' : 'unavailable',
          state.compose ? null : 'docker',
        )
        add(
          'host.buildx',
          state.build ? 'pass' : 'fail',
          state.build ? 'available' : 'unavailable',
          state.build ? null : 'docker',
        )
      }
    }
    const services = state.services
    if (state.engine && state.error) add('services.project', 'fail', state.error, 'project')
    const service = (group: Group, name: string, setup = false, needsHealth = true) => {
      const row = services?.get(name)
      const id = name === 'queue' ? 'queue.storage' : name === 'companion' ? 'companion.client' : group + '.' + name
      const scope = name === 'companion' ? 'client' : 'local'
      if (!services) add(id, 'unverified', 'inventory_blocked', null, true, scope)
      else if (!row) add(id, 'fail', 'service_missing', 'project', true, scope)
      else if (setup && row.state === 'exited' && row.exit === 0) add(id, 'pass', 'setup_complete')
      else if ((setup && row.state === 'running') || row.health === 'starting')
        add(id, 'unverified', 'starting', 'service', true, scope)
      else if (setup || row.state !== 'running')
        add(id, 'fail', setup ? 'setup_failed' : 'not_running', 'service', true, scope)
      else if (row.health === 'healthy') add(id, 'pass', 'docker_health_passed', null, true, scope)
      else if (!row.health && !needsHealth) add(id, 'pass', 'running_only')
      else if (!row.health) add(id, 'unverified', 'healthcheck_missing', 'service', true, scope)
      else add(id, 'fail', 'healthcheck_failed', 'service', true, scope)
    }
    if (selected('services')) {
      const setup = core ? coreSetup : ['a2a-portal', ...providers].map((x) => 'onboard-' + x)
      for (const name of setup) service('services', name, true)
      for (const name of core
        ? ['db', 'idp-db', 'authentik', 'worker', 'forgejo', 'alloyium']
        : ['a2a-launcher', ...providers, 'tei'])
        service('services', name, false, name !== 'tei')
      if (!core) add('services.dynamic_peer', 'unverified', 'launched_peer_not_in_compose', 'service', false)
    }
    if (selected('fabric')) for (const name of ['nats', 'redis', 'a2a-core', 'a2a-portal']) service('fabric', name)
    if (selected('storage')) for (const name of ['brain', 'vault']) service('storage', name)
    if (selected('review') && core) {
      for (const name of ['forge-events', 'sdlc-review']) service('review', name)
      add('review.readiness', 'unverified', 'progress_not_observed', 'verify', group === 'review')
    }
    if (selected('queue')) {
      const portal = services?.get('a2a-portal')
      if (group === 'queue') service('queue', 'a2a-portal')
      if (!portal?.localQueue) {
        add('queue.storage', 'unverified', portal ? 'custom_queue_binding' : 'binding_unavailable', 'queue_binding')
        add('queue.runtime', 'unverified', 'runtime_unknown', 'queue_binding', group === 'queue')
      } else {
        service('queue', 'queue')
        add('queue.binding', 'pass', 'stock_binding')
        add('queue.runtime', group === 'queue' ? 'fail' : 'skip', 'runtime_absent', 'configure_queue_runtime')
      }
    }
    if (selected('companion') && core) {
      const dir = env.ALLOYIUM_COMPANION_DIR || join(env.HOME || '', '.config/alloyium/companion-local')
      let configured =
        group === 'companion' ||
        !!env.ALLOYIUM_COMPANION_DIR ||
        [...(services?.keys() ?? [])].some((k) => k.startsWith('companion'))
      try {
        lstatSync(dir)
        configured = true
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== 'ENOENT') configured = true
      }
      if (!configured) add('companion.settings', 'skip', 'not_configured')
      else {
        validate(
          'companion.settings',
          () => dir !== root && !dir.startsWith(root + '/') && companionInputs(dir),
          'private_inputs_present',
          'settings_invalid',
          'companion',
        )
        for (const name of ['companion-init', 'companion-authority', 'companion-core', 'companion'])
          service('companion', name, name === 'companion-init')
        add('companion.generation', 'unverified', 'active_settings_not_observed', 'companion', false)
        add('companion.workspace', 'unverified', 'independent_discovery_required', 'discovery', false, 'workspace')
      }
    }
  }
  const failed = checks.some(
    (c) => c.status === 'fail' || (c.status === 'unverified' && (c.required || strict)) || (strict && c.status === 'warn'),
  )
  return { schema: 'alloyium.doctor.v1', target, group, strict, observed_at, checks, exit_code: failed ? 1 : 0 }
}
