import { z } from 'zod'
import { stringify } from 'yaml'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export const RUNNER_PROFILE_KEY = 'forgejo-runner.profile'
const identifier = z.string().regex(/^[a-z0-9][a-z0-9-]{0,63}$/)
const path = z.string().regex(/^\/[a-zA-Z0-9_./-]+$/).refine(value =>
  !value.endsWith('/') && !value.includes('//') && !value.split('/').some(part => part === '.' || part === '..'))
const positive = z.number().int().positive().safe()
export const runnerProfileSchema = z.strictObject({
  schema: z.literal('alloyium.forgejo-runner.profile.v1'),
  name: identifier,
  image_repository: z.string().regex(/^[a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9._/-]+$/),
  image_artifact: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/),
  state_root: path,
  storage_mount: path,
  registry_auth_file: path,
  outer_lock_type: z.enum(['file', 'shm']),
  outer_network_mode: z.enum(['pasta', 'slirp4netns']).optional(),
  masked_devices: z.array(path.refine(value => value.startsWith('/dev/'))).nonempty(),
  instance_url: z.string().url().refine(value => {
    const url = new URL(value)
    return ['https:', 'http:'].includes(url.protocol) && !url.username && !url.password
  }),
  capacity: z.literal(1),
  labels: z.array(z.string().regex(/^[a-zA-Z0-9._-]+:host$/)).nonempty(),
  cpus: z.number().positive().finite(),
  memory_bytes: positive,
  pids: positive,
  host_memory_reserve_bytes: positive,
  timeout_seconds: positive,
  restart_seconds: positive,
  housekeeping: z.strictObject({
    interval_seconds: z.number().int().min(30).max(3600),
    docker_ready_timeout_seconds: z.number().int().min(10).max(900),
    prune_until_hours: z.number().int().min(1).max(720),
    routine_prune_interval_hours: z.number().int().min(1).max(720),
    workspace_max_age_hours: z.number().int().min(1).max(720),
    min_free_gib: z.number().int().min(10).max(800),
    pause_free_gib: z.number().int().min(5).max(800),
  }),
  daemon: z.strictObject({
    'log-driver': z.literal('json-file'),
    'log-opts': z.strictObject({ 'max-size': z.string().regex(/^[1-9][0-9]*[kmg]$/), 'max-file': z.string().regex(/^[1-9][0-9]*$/) }),
    'default-address-pools': z.array(z.strictObject({ base: z.string().regex(/^\d+\.\d+\.\d+\.\d+\/\d+$/), size: z.number().int().min(1).max(32) })).nonempty(),
  }),
}).superRefine((value, ctx) => {
  const error = (message: string) => ctx.addIssue({ code: 'custom', message })
  if (!value.state_root.startsWith(`${value.storage_mount}/`)) error('state_root must reside below storage_mount')
  if (value.registry_auth_file.startsWith(`${value.state_root}/`)) error('registry authentication must stay outside runner state')
  if (value.housekeeping.pause_free_gib >= value.housekeeping.min_free_gib) error('disk resume threshold must exceed pause threshold')
  if (value.housekeeping.workspace_max_age_hours * 3600 <= value.timeout_seconds) error('workspace retention must exceed job timeout')
  if (new Set(value.labels).size !== value.labels.length) error('duplicate labels')
})

/** Read a fresh exact-subject profile through the existing signed consumer. */
export async function verifiedRunnerProfile(resolver: RuntimeConfigResolver, subject: string, now = Date.now()) {
  identifier.parse(subject)
  const read = await resolver.verifiedConfig({ requester: bindDirectRequester(subject), key: RUNNER_PROFILE_KEY, target: subject })
  if (!read.found || read.source !== 'redis' || read.stale || read.fallback || read.wildcard_match ||
      !read.effective_revision || !read.projection_sha256 || !read.authoritative_until_ms || read.authoritative_until_ms <= now) {
    throw new Error('runner_profile_unavailable')
  }
  const profile = runnerProfileSchema.parse(read.value)
  const digest = read.artifact_digests?.[profile.image_artifact]
  if (!digest || !/^[a-f0-9]{64}$/.test(digest)) throw new Error('runner_image_artifact_unavailable')
  return { profile, image: `${profile.image_repository}@sha256:${digest}`, revision: read.effective_revision,
    projection_sha256: read.projection_sha256, authoritative_until_ms: read.authoritative_until_ms }
}

/** Render a separate rootless outer container; nested Docker owns all build state. */
export function renderRunnerBundle(value: Awaited<ReturnType<typeof verifiedRunnerProfile>>) {
  const { image, revision, projection_sha256 } = value
  const p = runnerProfileSchema.parse(value.profile)
  const config = `${p.state_root}/config`
  const memoryFloorKiB = Math.ceil((p.memory_bytes + p.host_memory_reserve_bytes) / 1024)
  const quadlet = [
    '[Unit]', `Description=Bounded Forgejo runner ${p.name}`, `RequiresMountsFor=${p.storage_mount}`, '',
    '[Container]', `ContainerName=${p.name}`, `HostName=${p.name}`, `Image=${image}`,
    `GlobalArgs=--root=${p.state_root}/outer --runroot=%t/${p.name}`,
    ...(p.outer_network_mode ? [`Network=${p.outer_network_mode}`] : []),
    'Pull=never', 'PodmanArgs=--cap-add=ALL', 'SecurityLabelDisable=true',
    // Nested Docker needs systemd cgroup mounts; Bash PID1 traps TERM, not SIGRTMIN+3.
    'PodmanArgs=--systemd=always --stop-signal=SIGTERM',
    'PodmanArgs=--security-opt=seccomp=unconfined --security-opt=apparmor=unconfined --security-opt=unmask=ALL',
    `PodmanArgs=--security-opt=mask=${p.masked_devices.join(':')}`, `StopTimeout=${p.timeout_seconds}`,
    `PodmanArgs=--cpus=${p.cpus} --memory=${p.memory_bytes} --memory-swap=${p.memory_bytes} --pids-limit=${p.pids}`,
    `Volume=${config}:/etc/forgejo-runner:ro`, `Volume=${p.state_root}/data:/data`,
    `Volume=${p.state_root}/docker:/var/lib/docker`, 'Environment=HOME=/data',
    'Environment=DOCKER_TLS_CERTDIR=', `Label=alloyium.runner.config.revision=${revision}`,
    `Label=alloyium.runner.config.sha256=${projection_sha256}`, '', '[Service]',
    // Rootless Podman is required. A rootful invocation would expose host authority.
    'ExecCondition=/usr/bin/test %U -ne 0',
    `Environment=CONTAINERS_CONF_OVERRIDE=${config}/containers.conf`,
    `ExecCondition=/usr/bin/awk '/^MemAvailable:/ {found=1; exit ($$2 < ${memoryFloorKiB})} END {if (!found) exit 1}' /proc/meminfo`,
    `CPUQuota=${p.cpus * 100}%`, `MemoryMax=${p.memory_bytes}`, 'MemorySwapMax=0', `TasksMax=${p.pids}`,
    'Restart=on-failure', `RestartSec=${p.restart_seconds}`, `TimeoutStopSec=${p.timeout_seconds + p.restart_seconds}`,
    '', '[Install]', 'WantedBy=default.target', '',
  ].join('\n')
  const runner = { log: { level: 'info', job_level: 'info' }, runner: {
    file: '.runner', capacity: p.capacity, timeout: `${p.timeout_seconds}s`, shutdown_timeout: `${p.timeout_seconds}s`,
    insecure: false, labels: p.labels,
  }, cache: { enabled: true }, container: { privileged: false, valid_volumes: [], docker_host: '-' } }
  return { schema: 'alloyium.forgejo-runner.bundle.v1', revision, projection_sha256,
    authoritative_until_ms: value.authoritative_until_ms, image, registry_auth_file: p.registry_auth_file,
    state_root: p.state_root, storage_mount: p.storage_mount,
    files: { [`${p.name}.container`]: quadlet, 'config.yaml': stringify(runner),
      'containers.conf': `[engine]\nlock_type="${p.outer_lock_type}"\n`,
      'housekeeping.json': JSON.stringify(p.housekeeping, null, 2), 'daemon.json': JSON.stringify(p.daemon, null, 2),
      'registration.json': JSON.stringify({ instance_url: p.instance_url, name: p.name }, null, 2) } }
}
