import { workerSettingsSchema } from '../workers/worker_runtime_config.ts'
import { spawnSync } from 'node:child_process'
import { existsSync, lstatSync, mkdirSync, realpathSync, statSync } from 'node:fs'
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path'
import { stringify } from 'yaml'
import { z } from 'zod'
import { RedisClient } from 'bun'
import { buildWorkerDrainIntent, validWorkerQueueLimit } from '../workers/worker_lifecycle.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from './runtime_config_plane.ts'

// Service names and document keys are the public stack's wire contract, not tunable defaults.
export { PUBLIC_LOCAL_STACK_KEY } from './public_local_paths.ts'
import { PUBLIC_LOCAL_STACK_KEY } from './public_local_paths.ts'
const requiredServices = ['nats', 'redis', 'a2a-core', 'a2a-portal', 'a2a-launcher', 'codex-gw', 'codex-rt-gw', 'claude-gw', 'alloyium-cortex']
// Node's synchronous process timeout and JS timers use signed 32-bit milliseconds.
const milliseconds = z.number().int().positive().max(2 ** 31 - 1)
const absolutePath = z.string().refine((value) => isAbsolute(value) && resolve(value) === value && !/[\p{Cc}\p{Cf}\p{Cs}]/u.test(value))
export const publicDecryptionKeyringSchema = z.object({
  // JS can represent integer capacities exactly only through MAX_SAFE_INTEGER.
  maxPreviousKeys: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  historyFiles: z.array(absolutePath).refine(paths => new Set(paths).size === paths.length),
}).strict().refine(value => value.historyFiles.length <= value.maxPreviousKeys)
const httpUrl = z.url().refine((value) => {
  const url = new URL(value)
  return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password
})
const image = z.string().regex(/^[^\s@]+@sha256:[a-f0-9]{64}$/)
// Digests belong to signed publication metadata, where the config plane validates hashes.
const imageReference = z.object({
  repository: z.string().regex(/^[a-z0-9][a-z0-9.-]*(?::[0-9]+)?\/(?:[a-z0-9]+(?:[._-][a-z0-9]+)*\/)*[a-z0-9]+(?:[._-][a-z0-9]+)*$/),
  artifact: z.string().regex(/^[a-z0-9][a-z0-9._-]*$/),
}).strict()
// A2A principal ids are limited to 64 characters by the launcher protocol.
const principalId = z.string().regex(/^[a-z0-9-]{1,64}$/)
// The TCP listener port is an unsigned 16-bit protocol field; zero cannot be advertised.
const tcpPort = z.number().int().min(1).max(2 ** 16 - 1)

/** Service roles identify the closed CI image ABI, including additional standing peers. */
export function publicPeerKind(name: string): 'codex' | 'claude' | 'cortex' | 'portal' | undefined {
  if (/^codex-(?:rt-)?gw(?:-(?:[a-z]|[0-9]+))?$/.test(name)) return 'codex'
  if (/^claude-gw(?:-(?:[a-z]|[0-9]+))?$/.test(name)) return 'claude'
  if (name === 'alloyium-cortex') return 'cortex'
  if (name === 'a2a-portal') return 'portal'
}

// File-reference slots map to existing credential protocols. Only paths enter the DB.
const fileVariables = {
  runtimeBootstrap: 'RUNTIME_CONFIG_BOOTSTRAP_FILE', launcherAccess: 'A2A_LAUNCHER_TOKEN_FILE',
  brainAccess: 'BRAIN_API_TOKEN_FILE', forgejoAccess: 'FORGEJO_TOKEN_PATH',
  taskboardAccess: 'TASKBOARD_API_TOKEN_FILE', taskboardV2Access: 'TASKBOARD_V2_API_TOKEN_FILE',
  kaiAccess: 'KAI_TOKEN_PATH', a2aIdentity: 'A2A_SIGNING_KEY',
  natsAccess: 'A2A_CREDS', natsSigning: 'A2A_NKEY',
} as const
const fileReferences = z.object(Object.fromEntries(Object.keys(fileVariables).map((key) => [key, absolutePath.optional()]))).strict()

// Credential bundle members are relative to one peer's private provisioned directory.
const bundlePath = z.string().min(1).refine(value => !isAbsolute(value)
  && value.split('/').every(part => part !== '' && part !== '.' && part !== '..')
  && !/[:\\\p{Cc}\p{Cf}\p{Cs}]/u.test(value))
const workerCredentialFiles = z.object({
  runtimeBootstrap: bundlePath,
  natsAccess: bundlePath.optional(), natsSigning: bundlePath.optional(),
  brainAccess: bundlePath.optional(), forgejoAccess: bundlePath.optional(),
  taskboardAccess: bundlePath.optional(), taskboardV2Access: bundlePath.optional(), kaiAccess: bundlePath.optional(),
}).strict()
const workerCredentials = z.object({
  source: absolutePath, target: absolutePath,
  files: z.object({ codex: workerCredentialFiles, claude: workerCredentialFiles }).strict(),
  stateDirectory: bundlePath, anchorDirectory: bundlePath,
}).strict().refine(value => !pathContains(value.stateDirectory, value.anchorDirectory)
  && !pathContains(value.anchorDirectory, value.stateDirectory)
  && Object.values(value.files).every(files => Object.values(files).every(file =>
    file === undefined || !pathContains(value.stateDirectory, file) && !pathContains(value.anchorDirectory, file))),
  'Writable enrollment directories must be separate from credential files')

// Executable names are the closed service ABI of CI images, never arbitrary shell commands.
const serviceCommands: Record<string, readonly string[]> = {
  nats: ['-js'], 'a2a-core': ['bun', 'a2a_core.ts'], 'a2a-portal': ['bun', 'a2a_portal.ts'],
  'a2a-launcher': ['bun', 'a2a_launcher.ts'], 'codex-gw': ['bun', 'codex_gateway.ts'],
  'codex-rt-gw': ['bun', 'codex_gateway.ts'], 'claude-gw': ['bun', 'claude_gateway.ts'],
  'alloyium-cortex': ['bun', 'src/fusion/fusion_service.ts'],
}
// Docker names/user syntax and absolute paths are validated API fields, not defaults.
const workerRuntime = z.object({
  network: z.string().regex(/^[a-zA-Z0-9_.-]+$/),
  user: z.string().regex(/^[0-9]+:[0-9]+$/).refine(value => value.split(':').every(part => Number(part) > 0 && Number.isSafeInteger(Number(part)))),
  workingDirectory: absolutePath, homeDirectory: absolutePath, worktreeRoot: absolutePath,
  coreSocketPath: absolutePath, codexLoginPath: absolutePath,
  claudeLoginPath: absolutePath, claudeConfigPath: absolutePath,
  identityDirectory: z.object({ source: absolutePath, target: absolutePath, launcherPath: absolutePath }).strict(),
  enrollment: workerCredentials,
}).strict()

// Linux uid_t/gid_t are unsigned 32-bit identifiers; all-ones is the invalid sentinel.
const unixId = z.string().regex(/^(?:0|[1-9][0-9]*)$/).refine(value => Number(value) < 2 ** 32 - 1)
const launcherUser = z.union([z.literal('root'), z.string().refine(value => {
  const ids = value.split(':')
  return ids.length === 2 && ids.every(id => unixId.safeParse(id).success)
})])

// These bounds are representation limits, not deployment defaults. A deadline must
// cover all sequential attempts and input resolution; administrators supply the slack.
const capacity = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
export const publicFusionPolicySchema = z.object({
  panelLegTimeoutMs: milliseconds, judgeTimeoutMs: milliseconds,
  // ECMAScript Date must represent the terminal reply's absolute deadline.
  jobDeadlineMs: z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
    .refine(value => Number.isFinite(new Date(Date.now() + value).getTime())),
  inputReadTimeoutMs: milliseconds,
  legMaxRetries: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER - 1),
  claudeCeilingMs: milliseconds, codexCeilingMs: milliseconds,
  codexLegCwd: z.union([z.literal(''), absolutePath]),
  promptMaxBytes: capacity, inputMaxBytes: capacity, dispatchMaxBytes: capacity, retiredLegMax: capacity, previewBytes: capacity,
  busJoinWaitMs: milliseconds, busJoinPollMs: milliseconds,
}).strict().refine(value => value.busJoinPollMs <= value.busJoinWaitMs
  && value.jobDeadlineMs > value.inputReadTimeoutMs + (value.legMaxRetries + 1)
    * (value.panelLegTimeoutMs + value.judgeTimeoutMs), 'Deadline must cover all attempts and input resolution')

export const publicReaperPolicySchema = z.object({
  enabled: z.boolean(), intervalMs: milliseconds,
  maxLifetimeMs: milliseconds, graceMs: milliseconds, boundedIdleMaxMs: milliseconds,
  orphanGraceMs: milliseconds, drainAckMaxMs: milliseconds,
  // Redis expiry is seconds; keep conversion to JS milliseconds exactly representable.
  drainIntentTtlSeconds: z.number().int().positive().max(Math.floor(Number.MAX_SAFE_INTEGER / 1000)),
  presenceAbsenceTrackerMax: capacity, gcQueueWarnDepth: capacity,
  standingAgentIds: z.array(principalId).refine(ids => new Set(ids).size === ids.length),
}).strict().refine(value => value.drainIntentTtlSeconds * 1000 > Math.max(value.graceMs, value.drainAckMaxMs),
  'Drain intent must survive the configured acknowledgement and grace windows')

const service = z.object({
  // A principal is immutable deployment topology; the role is a live admission policy.
  principalId: principalId.optional(),
  gatewayRole: z.enum(['job', 'session', 'hybrid']).optional(),
  workerSettings: workerSettingsSchema.optional(),
  fileReferences: fileReferences.optional(),
  decryptionKeyring: publicDecryptionKeyringSchema.optional(),
  image: imageReference,
  workerImages: z.object({ codex: imageReference, claude: imageReference }).strict().optional(),
  workerIds: z.array(principalId).nonempty().optional(),
  workerRuntime: workerRuntime.optional(),
  portalListener: z.object({
    hostname: z.ipv4().refine(value => !value.startsWith('127.')),
    port: tcpPort, refreshMs: milliseconds,
    // Bun's HTTP idle timeout accepts integer seconds from zero through 255.
    idleTimeoutSeconds: z.number().int().min(0).max(255),
  }).strict().optional(),
  portalData: z.object({
    store: absolutePath, archive: absolutePath, events: absolutePath, outbox: absolutePath, refreshMs: milliseconds,
  }).strict().refine(value => new Set([value.store, value.archive, value.events, value.outbox]).size === 4).optional(),
  fusionPolicy: publicFusionPolicySchema.optional(),
  fusionIngress: z.object({
    // An empty policy deliberately closes admission; there are no wildcard principals.
    requesterAllowlist: z.array(principalId).refine(ids => new Set(ids).size === ids.length),
  }).strict().optional(),
  build: z.never().optional(),
  profiles: z.never().optional(),
  env_file: z.never().optional(),
  develop: z.never().optional(),
  environment: z.record(z.string(), z.string()).optional(),
  // These fields define immutable container/network topology, never service tunables.
  user: launcherUser.optional(),
  group_add: z.array(unixId).refine(ids => new Set(ids).size === ids.length).optional(),
  dockerSocket: absolutePath.optional(),
  container_name: z.string().regex(/^[a-zA-Z0-9_.-]+$/).optional(),
  gpus: z.literal('all').optional(),
  labels: z.record(z.string(), z.string()).optional(),
  networks: z.array(z.string().regex(/^[a-zA-Z0-9_.-]+$/)).optional(),
  depends_on: z.array(z.string().regex(/^[a-zA-Z0-9_.-]+$/)).optional(),
  // Role validation below closes this array against the CI image service ABI.
  command: z.array(z.string()).nonempty().optional(),
  // TCP/UDP ports are unsigned 16-bit protocol fields; zero is not a published port.
  ports: z.array(z.object({
    target: z.number().int().min(1).max(2 ** 16 - 1),
    published: z.string().regex(/^[1-9][0-9]*$/).refine(value => Number(value) < 2 ** 16),
    host_ip: z.ipv4(),
    protocol: z.enum(['tcp', 'udp']),
  }).strict()).optional(),
  volumes: z.array(z.object({
    type: z.enum(['bind', 'volume', 'tmpfs']),
    source: z.string().optional(),
    target: absolutePath,
    read_only: z.boolean().optional(),
    bind: z.object({ create_host_path: z.boolean().optional() }).strict().optional(),
  }).strict()).optional(),
}).strict()

const targetSchema = z.object({
  name: z.string().regex(/^[a-z0-9_-]+$/),
  services: z.record(z.string(), service),
  networks: z.record(z.string(), z.object({
    name: z.string().optional(), internal: z.boolean().optional(), external: z.boolean().optional(),
  }).strict()).optional(),
  volumes: z.record(z.string(), z.object({
    name: z.string().optional(), external: z.boolean().optional(),
  }).strict()).optional(),
}).strict()

export const publicLocalStackSchema = z.object({
  transportAuth: z.enum(['none', 'nkey', 'creds']),
  transportRefreshMs: milliseconds,
  stateDirectory: absolutePath,
  commandTimeoutMs: milliseconds,
  requestTimeoutMs: milliseconds,
  commandOutputBytes: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  portalUrl: httpUrl,
  peerId: principalId,
  peerContainer: z.string().regex(/^[a-zA-Z0-9_.-]+$/),
  launch: z.object({
    listener: z.object({
      hostname: z.ipv4().refine(value => !value.startsWith('127.')),
      port: tcpPort,
      refreshMs: milliseconds,
    }).strict(),
    containerFiles: z.object({ launcherAccessFile: absolutePath, creatorIdentityFile: absolutePath }).strict(),
    launcherUrl: httpUrl,
    launcherAccessFile: absolutePath,
    creatorIdentityFile: absolutePath,
    assertionAgeMs: milliseconds,
    startupTimeoutMs: milliseconds,
    startupPollMs: milliseconds,
    request: z.object({
      agent_id: principalId,
      created_by: principalId,
      mode: z.literal('shim'),
      worktree: z.string().regex(/^(?:https:\/\/|ssh:\/\/|git@)[^\s]+@[^\s]+$/),
      job_id: z.string().min(1),
      base_ref: z.string().min(1),
      target_branch: z.string().min(1),
      cleanup_policy: z.string().min(1),
      policy: z.object({
        allow_write: z.literal(true), sandbox: z.literal('danger-full-access'),
        model: z.string().min(1), effort: z.string().min(1),
      }).strict(),
    }).strict(),
  }).strict().refine(value => value.startupPollMs <= value.startupTimeoutMs),
  // Lifecycle and drain slots share the worker control protocol namespace.
  lifecycle: z.object({
    reaper: publicReaperPolicySchema,
    staticWorkers: z.object({
      maxQueue: z.number().int().positive().refine(validWorkerQueueLimit),
      ttlSeconds: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    }).strict(),
    redisUrl: z.url().refine((value) => ['redis:', 'rediss:'].includes(new URL(value).protocol)),
    keyPrefix: z.string().min(1),
    drainKeyPrefix: z.string().min(1),
    drainTimeoutMs: milliseconds,
    drainPollMs: milliseconds,
    containerPrefix: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/),
    protectedAgentIds: z.array(principalId).nonempty(),
    scanCount: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    scanIterations: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  }).strict().refine(value => value.keyPrefix.endsWith('lifecycle:')
    && value.drainKeyPrefix === `${value.keyPrefix.slice(0, -'lifecycle:'.length)}drain:`),
  targets: z.object({
    core: targetSchema,
    'full-codex': targetSchema,
  }).strict(),
}).strict().refine(value => value.launch.startupTimeoutMs < value.commandTimeoutMs)

type PublicLocalDefinition = z.infer<typeof publicLocalStackSchema>
type ResolvedService = Omit<PublicLocalDefinition['targets']['core']['services'][string], 'image' | 'environment' | 'workerImages'> & {
  image: string; workerImages?: { codex: string; claude: string }; environment?: Record<string, string>
}
export type PublicLocalStack = Omit<PublicLocalDefinition, 'targets'> & {
  targets: Record<'core' | 'full-codex', Omit<PublicLocalDefinition['targets']['core'], 'services'> & { services: Record<string, ResolvedService> }>
}
export type LocalTarget = 'core' | 'full-codex'

/** Test directory containment on path component boundaries, including the root. */
function pathContains(directory: string, path: string): boolean {
  const suffix = relative(directory, path)
  return suffix === '' || suffix !== '..' && !suffix.startsWith(`..${sep}`) && !isAbsolute(suffix)
}

/** Resolve aliases through the deepest existing ancestor, even before a socket exists. */
function canonicalHostPath(path: string): string {
  const absolute = resolve(path)
  let ancestor = absolute
  while (!existsSync(ancestor)) {
    // Broken links cannot establish a safe host binding.
    try { if (lstatSync(ancestor).isSymbolicLink()) throw new Error('public_local_bind_alias_invalid') }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error }
    const parent = dirname(ancestor)
    if (parent === ancestor) return absolute
    ancestor = parent
  }
  return resolve(realpathSync(ancestor), relative(ancestor, absolute))
}

/** Build file references for the peer's own Vault-provisioned enrollment bundle. */
export function publicWorkerCredentialEnvironment(config: PublicLocalStack, kind: 'codex' | 'claude', agentId: string): Record<string, string> {
  principalId.parse(agentId)
  const credentials = config.targets['full-codex'].services['a2a-launcher'].workerRuntime!.enrollment
  return Object.fromEntries(Object.entries(credentials.files[kind]).flatMap(([key, path]) => path === undefined ? [] :
    [[fileVariables[key as keyof typeof fileVariables], join(credentials.target, agentId, path)]]))
}

/** Keep all standing credentials, including previous signing keys, out of worker binds. */
export function assertPublicWorkerBindSource(config: PublicLocalStack, source: string): void {
  assertPublicDataBindSource(config, source)
  const candidate = canonicalHostPath(source)
  const check = (path: string): void => {
    if (pathContains(candidate, canonicalHostPath(path))) throw new Error('public_local_worker_signing_bind_refused')
  }
  check(config.launch.creatorIdentityFile)
  check(config.targets['full-codex'].services['a2a-launcher'].workerRuntime!.identityDirectory.source)
  for (const target of Object.values(config.targets)) for (const entry of Object.values(target.services)) {
    for (const path of [entry.environment?.A2A_SIGNING_KEY, ...(entry.decryptionKeyring?.historyFiles ?? [])]) {
      if (!path) continue
      // Every covering source is sensitive, even if another target shadows it in Docker.
      for (const mount of entry.volumes ?? []) {
        if (mount.type === 'bind' && mount.source && pathContains(mount.target, path)) {
          check(join(mount.source, relative(mount.target, path)))
        }
      }
    }
  }
  const checkCredential = (path: string): void => {
    if (pathContains(candidate, canonicalHostPath(path))) throw new Error('public_local_worker_credential_bind_refused')
  }
  checkCredential(config.launch.launcherAccessFile)
  for (const target of Object.values(config.targets)) for (const [name, entry] of Object.entries(target.services)) {
    const references = Object.values(fileVariables).flatMap(variable => entry.environment?.[variable] ? [entry.environment[variable]] : [])
    if (name === 'a2a-launcher') references.push(...Object.values(config.launch.containerFiles))
    for (const path of references) for (const mount of entry.volumes ?? []) {
      // Inspect every covering source: a read-only secret mount does not protect
      // that same host file from a writable worker mount of an ancestor or alias.
      if (mount.type === 'bind' && mount.source && pathContains(mount.target, path)) {
        checkCredential(join(mount.source, relative(mount.target, path)))
      }
    }
  }
}

// /app is the immutable gateway image ABI (WORKDIR and COPY), not a job cwd tunable.
export const PUBLIC_IMAGE_WORKING_DIRECTORY = '/app'

/** Keep gateway startup in the image; jobs use their separate worktree cwd metadata. */
export function assertPublicWorkerStartupDirectory(path: string): void {
  if (path !== PUBLIC_IMAGE_WORKING_DIRECTORY) throw new Error('public_local_worker_startup_directory_refused')
}

/** Protect the closed Linux CI image ABI against every mount driver and worker slot. */
export function assertPublicImageDataTarget(target: string): void {
  // These image directories own code, loaders and configuration (including Chromium).
  // /app/data and /app/config are the image ABI's declared non-executable data slots.
  if (target === '/' || /^\/(?:app|usr|bin|sbin|opt|lib|lib64|etc|ms-playwright)(?:\/|$)/.test(target)
    && !/^\/app\/(?:data|config)(?:\/|$)/.test(target)) {
    throw new Error('public_local_runtime_mount_refused')
  }
}

/** Resolve and validate the execution data mounts shared by both public worker builders. */
export function publicWorkerDataMounts(config: PublicLocalStack, kind: 'codex' | 'claude'): NonNullable<ResolvedService['volumes']> {
  const services = config.targets['full-codex'].services
  const runtime = services['a2a-launcher'].workerRuntime!
  const gateway = services[`${kind}-gw`]
  for (const mount of gateway.volumes ?? []) {
    assertPublicImageDataTarget(mount.target)
    if (mount.type !== 'bind' || !mount.source) throw new Error('public_local_worker_bind_required')
    assertPublicDataBindSource(config, mount.source)
  }
  // /workspace and .ssh are the image's shared job-data and SSH login ABI.
  const dataPaths = kind === 'codex'
    ? ['/workspace', runtime.coreSocketPath, runtime.codexLoginPath]
    : ['/workspace', runtime.claudeLoginPath, runtime.claudeConfigPath]
  const sshPath = join(runtime.homeDirectory, '.ssh')
  const sshMount = gateway.volumes?.find(mount => mount.target === sshPath)
  if (sshMount) {
    if (!sshMount.read_only) throw new Error('public_local_ssh_must_be_read_only')
    dataPaths.push(sshPath)
  }
  return dataPaths.map(path => {
    const mount = gateway.volumes?.filter(mount => pathContains(mount.target, path))
      .sort((left, right) => right.target.length - left.target.length)[0]
    if (!mount) throw new Error('public_local_worker_data_mount_required')
    assertPublicWorkerBindSource(config, mount.source!)
    return mount
  })
}

/** Require separate worker enrollment storage that standing peers cannot mount. */
export function assertPublicWorkerCredentials(config: PublicLocalStack): void {
  const runtime = config.targets['full-codex'].services['a2a-launcher'].workerRuntime!
  assertPublicWorkerStartupDirectory(runtime.workingDirectory)
  assertPublicImageDataTarget(runtime.identityDirectory.target)
  assertPublicImageDataTarget(runtime.enrollment.target)
  workerCredentials.parse(runtime.enrollment)
  assertPublicWorkerBindSource(config, runtime.enrollment.source)
  // The CI image ABI owns executable directories; credentials never overlay its code.
  if (pathContains(runtime.enrollment.target, runtime.identityDirectory.target)
    || pathContains(runtime.identityDirectory.target, runtime.enrollment.target)
    || /^\/(?:app|usr|bin|sbin|opt)(?:\/|$)/.test(runtime.enrollment.target)) {
    throw new Error('public_local_worker_credentials_target_invalid')
  }
  const source = canonicalHostPath(runtime.enrollment.source)
  const identitySource = canonicalHostPath(runtime.identityDirectory.source)
  if (pathContains(source, identitySource) || pathContains(identitySource, source)) throw new Error('public_local_worker_credentials_shared_refused')
  for (const target of Object.values(config.targets)) for (const [name, entry] of Object.entries(target.services)) {
    if (name === 'a2a-launcher') continue
    for (const mount of entry.volumes ?? []) {
      if (mount.source) assertPublicDataBindSource(config, mount.source)
      if (mount.source && (pathContains(canonicalHostPath(mount.source), source)
        || pathContains(source, canonicalHostPath(mount.source)))) throw new Error('public_local_worker_credentials_shared_refused')
      if (['codex-gw', 'claude-gw'].includes(name) && (pathContains(mount.target, runtime.enrollment.target)
        || pathContains(runtime.enrollment.target, mount.target))) throw new Error('public_local_worker_credentials_target_invalid')
    }
  }
  for (const kind of ['codex', 'claude'] as const) {
    const files = runtime.enrollment.files[kind]
    if (config.transportAuth !== 'none' && !files[config.transportAuth === 'nkey' ? 'natsSigning' : 'natsAccess']) {
      throw new Error('public_local_worker_transport_file_required')
    }
  }
}

/** Reject deployment from working trees, including symlinked ancestors. Job data stays separate. */
export function assertRegistryPackage(path: string): void {
  let current = resolve(path)
  for (;;) {
    if (lstatSync(current).isSymbolicLink() || existsSync(join(current, '.git'))) {
      throw new Error('public_local_registry_package_required')
    }
    const parent = dirname(current)
    if (parent === current) return
    current = parent
  }
}

/** Require directory mount coverage using Docker's deepest-mount semantics. */
export function assertPortalDataMounts(data: NonNullable<PublicLocalStack['targets']['full-codex']['services'][string]['portalData']>,
  volumes: PublicLocalStack['targets']['full-codex']['services'][string]['volumes']): void {
  for (const path of [data.store, data.archive, data.events, data.outbox]) {
    // SQLite creates sidecars in its parent. File mounts cannot provide that directory.
    const mount = volumes?.filter(volume => path === volume.target || path.startsWith(`${volume.target}/`))
      .sort((left, right) => right.target.length - left.target.length)[0]
    if (!mount || mount.read_only || path === mount.target) throw new Error('public_local_portal_writable_mount_required')
  }
}

/** Require a reachable listener and the published port used by the public portal URL. */
export function assertPortalListenerTopology(
  listener: NonNullable<PublicLocalStack['targets']['full-codex']['services'][string]['portalListener']>,
  portalUrl: string,
  ports: PublicLocalStack['targets']['full-codex']['services'][string]['ports'],
): void {
  const url = new URL(portalUrl)
  // Absent URL ports mean HTTP 80 or HTTPS 443 by protocol definition.
  const published = Number(url.port || (url.protocol === 'https:' ? 443 : 80))
  if (url.protocol !== 'http:' || !ports?.some(port => port.protocol === 'tcp' && port.target === listener.port
    && Number(port.published) === published
    && (port.host_ip === '0.0.0.0' || port.host_ip === url.hostname
      || port.host_ip === '127.0.0.1' && url.hostname === 'localhost'))) {
    throw new Error('public_local_portal_listener_mismatch')
  }
}

/** Confine host API sockets to the launcher, including source aliases and absent declared paths. */
export function assertPublicDataBindSource(config: PublicLocalStack, source: string): void {
  const candidate = canonicalHostPath(source)
  for (const target of Object.values(config.targets)) {
    const launcher = target.services['a2a-launcher']
    if (!launcher?.dockerSocket) continue
    const socketPaths = [launcher.dockerSocket, ...(launcher.volumes ?? [])
      .filter(mount => mount.type === 'bind' && mount.target === launcher.dockerSocket)
      .flatMap(mount => mount.source ? [mount.source] : [])]
    if (socketPaths.some(path => pathContains(candidate, canonicalHostPath(path)))) throw new Error('public_local_socket_bind_refused')
  }
  // Follow data/secret symlinks too: lstat alone would permit a socket alias.
  if (existsSync(source) && (lstatSync(source).isSocket() || statSync(source).isSocket())) {
    throw new Error('public_local_socket_bind_refused')
  }
}

/** Validate the complete administrative deployment definition without borrowing shell defaults. */
export function validatePublicLocalStack(value: unknown, artifacts: Record<string, string>): PublicLocalStack {
  const definition = publicLocalStackSchema.parse(value)
  const pinnedImage = (reference: z.infer<typeof imageReference>): string =>
    image.parse(`${reference.repository}@sha256:${artifacts[reference.artifact]}`)
  const targets = Object.fromEntries(Object.entries(definition.targets).map(([name, target]) => [name, {
    ...target, services: Object.fromEntries(Object.entries(target.services).map(([serviceName, raw]) => {
      const { fileReferences: references, ...entry } = raw
      const files = Object.fromEntries(Object.entries(references ?? {}).map(([key, path]) => [fileVariables[key as keyof typeof fileVariables], path]))
      for (const variable of Object.keys(files)) {
        if (entry.environment?.[variable] !== undefined) throw new Error('public_local_file_reference_conflict')
      }
      return [serviceName, {
        ...entry, image: pinnedImage(entry.image),
        ...(entry.workerImages ? { workerImages: { codex: pinnedImage(entry.workerImages.codex), claude: pinnedImage(entry.workerImages.claude) } } : {}),
        environment: { ...files, ...entry.environment },
      }]
    })),
  }])) as PublicLocalStack['targets']
  const config: PublicLocalStack = { ...definition, targets }
  const full = config.targets['full-codex'].services
  if (config.launch.request.agent_id !== config.peerId) throw new Error('public_local_peer_identity_mismatch')
  if (config.peerContainer !== `${config.lifecycle.containerPrefix}${config.peerId}`) throw new Error('public_local_peer_container_mismatch')
  if (!config.lifecycle.protectedAgentIds.includes(config.peerId)) throw new Error('public_local_lifecycle_coverage_required')
  for (const name of requiredServices) if (!full[name]) throw new Error('public_local_service_missing')
  for (const target of Object.values(config.targets)) {
    const principals = new Set<string>()
    for (const [serviceName, entry] of Object.entries(target.services)) {
      // Replica suffixes retain the shared-core/launcher image ABI and live enrollment contract.
      const role = serviceName.replace(/-(?:[a-z]|[0-9]+)$/, '')
      const kind = publicPeerKind(serviceName)
      if (['a2a-core', 'a2a-launcher'].includes(role)) {
        if (!entry.environment?.RUNTIME_CONFIG_BOOTSTRAP_FILE) throw new Error('public_local_consumer_required')
        if (!entry.environment?.A2A_LAUNCHER_TOKEN_FILE) {
          throw new Error(role === 'a2a-core' ? 'public_local_core_launcher_file_required' : 'public_local_launcher_file_required')
        }
      }
      if (kind) {
        if (!entry.principalId || principals.has(entry.principalId)) throw new Error('public_local_peer_principal_required')
        principals.add(entry.principalId)
        if (!entry.environment?.RUNTIME_CONFIG_BOOTSTRAP_FILE || !entry.environment?.A2A_SIGNING_KEY) {
          throw new Error('public_local_peer_consumer_required')
        }
        if (!entry.decryptionKeyring) throw new Error('public_local_decryption_keyring_required')
        if (kind === 'codex' && !entry.gatewayRole) throw new Error('public_local_gateway_role_required')
        if (kind !== 'codex' && entry.gatewayRole) throw new Error('public_local_gateway_role_refused')
      } else if (entry.principalId || entry.gatewayRole || entry.decryptionKeyring) throw new Error('public_local_peer_principal_refused')
      if (kind === 'codex' || kind === 'claude') {
        if (entry.workerSettings?.kind !== kind) throw new Error('public_local_worker_settings_required')
      } else if (entry.workerSettings) throw new Error('public_local_worker_settings_refused')
      if (kind === 'portal') {
        if (!entry.portalListener) throw new Error('public_local_portal_listener_required')
        assertPortalListenerTopology(entry.portalListener, config.portalUrl, entry.ports)
        if (!entry.portalData) throw new Error('public_local_portal_data_required')
        assertPortalDataMounts(entry.portalData, entry.volumes)
      } else if (entry.portalData || entry.portalListener) throw new Error('public_local_portal_settings_refused')
      if (serviceName === 'a2a-launcher') {
        if (!entry.user || !entry.dockerSocket) throw new Error('public_local_launcher_socket_access_required')
        if (!entry.volumes?.some(mount => mount.type === 'bind' && mount.source && mount.target === entry.dockerSocket && !mount.read_only)) {
          throw new Error('public_local_launcher_socket_mount_required')
        }
      } else {
        if (entry.group_add || entry.dockerSocket) throw new Error('public_local_launcher_socket_access_refused')
        // Static services share private host-owned data and Vault files. Numeric, non-root
        // ownership is immutable container topology, just like the launcher's socket user.
        if ((kind || role === 'a2a-core') && !entry.user) throw new Error('public_local_service_user_required')
        if (entry.user && (entry.user === 'root' || entry.user.split(':').some(id => Number(id) === 0))) {
          throw new Error('public_local_service_user_must_be_non_root')
        }
      }
      if (kind === 'cortex') {
        if (!entry.fusionPolicy) throw new Error('public_local_fusion_policy_required')
        if (!entry.fusionIngress) throw new Error('public_local_fusion_ingress_required')
      } else if (entry.fusionIngress || entry.fusionPolicy) throw new Error('public_local_fusion_ingress_refused')
      const expectedCommand = serviceCommands[serviceName] ?? serviceCommands[role]
      if (expectedCommand && !entry.command) throw new Error('public_local_startup_command_required')
      if (entry.command && JSON.stringify(entry.command) !== JSON.stringify(expectedCommand)) throw new Error('public_local_startup_command_refused')
      if (entry.workerRuntime && serviceName !== 'a2a-launcher') throw new Error('public_local_worker_runtime_refused')
      for (const [key, value] of Object.entries(entry.environment ?? {})) {
        // Public launch authority belongs exclusively to the audited live ACL plane.
        if (['A2A_AGENT_LAUNCH_ALLOWED_IDS', 'A2A_LAUNCH_ALLOWED_IDS'].includes(key)) {
          throw new Error('public_local_startup_launch_acl_refused')
        }
        // Only bootstrap connections, Vault file paths and the full-node's invariant
        // write/GPU policy belong in process startup. Tunables use typed live entries.
        if (['NATS_URL', 'REDIS_URL'].includes(key)) {
          const url = new URL(value)
          const protocols = key === 'NATS_URL' ? ['nats:', 'tls:'] : ['redis:', 'rediss:']
          if (!protocols.includes(url.protocol) || !url.hostname || !tcpPort.safeParse(Number(url.port)).success || url.username || url.password) throw new Error('public_local_bootstrap_connection_invalid')
        } else if (Object.values(fileVariables).includes(key as any)) {
          absolutePath.parse(value)
        } else if (key === 'CODEX_GW_ALLOW_WRITE' && value === '1' || key === 'A2A_LAUNCH_GPUS' && value === 'all') {
          // Write access and all-GPU exposure are mandatory full-node contract invariants.
        } else {
          throw new Error('public_local_startup_setting_refused')
        }
        if (/TOKEN$|PASSWORD$|SECRET$|API_KEY$/.test(key) && value) throw new Error('public_local_inline_secret_refused')
        if (/\$\{/.test(value)) throw new Error('public_local_unresolved_config')
      }
      // These service roles are the public image ABI's bus clients. Explicit bootstrap
      // connections prevent accepted definitions from falling through to legacy host defaults.
      if ((kind || ['a2a-core', 'a2a-launcher'].includes(role))
        && ['NATS_URL', 'REDIS_URL'].some(key => !entry.environment?.[key]?.trim())) {
        throw new Error('public_local_bootstrap_connection_required')
      }
      if (['1', 'true', 'yes', 'on'].includes(entry.environment?.A2A_DEV_NO_AUTH?.toLowerCase() ?? '')) {
        throw new Error('public_local_auth_bypass_refused')
      }
      const mountTargets = (entry.volumes ?? []).map(volume => volume.target)
      if (new Set(mountTargets).size !== mountTargets.length) throw new Error('public_local_duplicate_mount_target')
      for (const path of [...Object.values(fileVariables).map(variable => entry.environment?.[variable]),
        ...(entry.decryptionKeyring?.historyFiles ?? [])]) {
        const effectiveMount = path ? entry.volumes?.filter(volume => path === volume.target || path.startsWith(`${volume.target}/`))
          .sort((left, right) => right.target.length - left.target.length)[0] : undefined
        if (path && !effectiveMount?.read_only) {
          throw new Error('public_local_read_only_secret_mount_required')
        }
      }
      for (const volume of entry.volumes ?? []) {
        assertPublicImageDataTarget(volume.target)
        if (volume.type === 'bind') {
          if (!volume.source || !isAbsolute(volume.source) || /[:\p{Cc}\p{Cf}\p{Cs}]/u.test(volume.source) || volume.target.includes(':')) throw new Error('public_local_absolute_mount_required')
          if (serviceName !== 'a2a-launcher') assertPublicDataBindSource(config, volume.source)
          if (volume.target.endsWith('/.ssh') && !volume.read_only) throw new Error('public_local_ssh_must_be_read_only')
        }
      }
    }
  }
  for (const name of ['codex-gw', 'codex-rt-gw', 'a2a-launcher']) {
    if (full[name].environment?.CODEX_GW_ALLOW_WRITE !== '1') throw new Error('public_local_write_policy_required')
    if (!full[name].volumes?.some((mount) => mount.target === '/workspace' && !mount.read_only)) {
      throw new Error('public_local_writable_workspace_required')
    }
  }
  for (const name of ['codex-gw', 'codex-rt-gw']) {
    if (full[name].gpus !== 'all') throw new Error('public_local_gpu_policy_required')
  }
  if (full['a2a-launcher'].environment?.A2A_LAUNCH_GPUS !== 'all') throw new Error('public_local_gpu_policy_required')
  for (const role of ['codex', 'claude'] as const) image.parse(full['a2a-launcher'].workerImages?.[role])
  const runtime = full['a2a-launcher'].workerRuntime
  if (!runtime) throw new Error('public_local_worker_runtime_required')
  assertPublicWorkerCredentials(config)
  const bindMount = (name: string, path: string) => full[name].volumes?.find(mount => mount.type === 'bind'
    && mount.source && (path === mount.target || path.startsWith(`${mount.target}/`)))
  const coreMount = bindMount('a2a-core', runtime.coreSocketPath)
  const codexCoreMount = bindMount('codex-gw', runtime.coreSocketPath)
  if (!coreMount || !codexCoreMount || coreMount.source !== codexCoreMount.source || coreMount.target !== codexCoreMount.target) {
    throw new Error('public_local_worker_core_mount_required')
  }
  for (const [name, paths] of [['codex-gw', [runtime.codexLoginPath]],
    ['claude-gw', [runtime.claudeLoginPath, runtime.claudeConfigPath]]] as const) {
    for (const path of paths) if (!bindMount(name, path)) throw new Error('public_local_worker_login_mount_required')
  }
  const launcherWorkspace = bindMount('a2a-launcher', '/workspace')
  for (const name of ['codex-gw', 'claude-gw'] as const) {
    publicWorkerDataMounts(config, name === 'codex-gw' ? 'codex' : 'claude')
    if (full[name].volumes?.some(mount => mount.type !== 'bind')) throw new Error('public_local_worker_bind_required')
    const workspace = bindMount(name, '/workspace')
    if (!workspace || workspace.read_only || workspace.source !== launcherWorkspace?.source || workspace.target !== '/workspace') {
      throw new Error('public_local_worker_workspace_mount_required')
    }
    if (!full[name].networks?.some(key => config.targets['full-codex'].networks?.[key]?.name === runtime.network)) {
      throw new Error('public_local_worker_network_required')
    }
  }
  if (!launcherWorkspace?.source || !runtime.worktreeRoot.startsWith(`${launcherWorkspace.source}/`)) {
    throw new Error('public_local_worker_worktree_root_invalid')
  }
  const identityMount = bindMount('a2a-launcher', runtime.identityDirectory.launcherPath)
  if (!identityMount || identityMount.read_only || identityMount.source !== runtime.identityDirectory.source
    || identityMount.target !== runtime.identityDirectory.launcherPath) throw new Error('public_local_worker_identity_mount_required')
  for (const path of Object.values(config.launch.containerFiles)) {
    const mount = full['a2a-launcher'].volumes?.filter(volume => path === volume.target || path.startsWith(`${volume.target}/`))
      .sort((left, right) => right.target.length - left.target.length)[0]
    if (mount?.type !== 'bind' || !mount.read_only) throw new Error('public_local_launch_secret_mount_required')
  }
  if (full['a2a-launcher'].environment?.A2A_LAUNCHER_TOKEN_FILE !== config.launch.containerFiles.launcherAccessFile) {
    throw new Error('public_local_launch_token_reference_mismatch')
  }
  // A core in another container must reach the listener through the declared shared network.
  if (!full['a2a-core'].networks?.some(key => full['a2a-launcher'].networks?.includes(key))) {
    throw new Error('public_local_launcher_network_required')
  }
  const launcherUrl = new URL(config.launch.launcherUrl)
  // HTTP's absent port denotes 80 in the URL protocol, not a service default.
  if (launcherUrl.protocol !== 'http:' || Number(launcherUrl.port || 80) !== config.launch.listener.port
    || !['a2a-launcher', full['a2a-launcher'].container_name].includes(launcherUrl.hostname)) throw new Error('public_local_launcher_listener_mismatch')
  for (const target of Object.values(config.targets)) {
    for (const [name, entry] of Object.entries(target.services)) {
      const kind = publicPeerKind(name)
      if (kind === 'codex' || kind === 'claude' || kind === 'cortex') {
        if (entry.workerIds?.length !== 1 || entry.workerIds[0] !== entry.principalId) throw new Error('public_local_static_worker_coverage_required')
      }
      if (config.transportAuth !== 'none' && (kind || name.replace(/-(?:[a-z]|[0-9]+)$/, '') === 'a2a-core')) {
        const variable = config.transportAuth === 'nkey' ? 'A2A_NKEY' : 'A2A_CREDS'
        if (!entry.environment?.[variable]) throw new Error('public_local_transport_file_required')
      }
      for (const id of entry.workerIds ?? []) {
        if (!config.lifecycle.protectedAgentIds.includes(id)) throw new Error('public_local_static_worker_coverage_required')
      }
    }
  }
  return config
}

/** Re-read signed Redis projection; the existing DB plane owns actor/reason/revision/rollback. */
async function readPublicLocalStackRevision(resolver: RuntimeConfigResolver, requesterId: string) {
  const result = await resolver.config({ requester: bindDirectRequester(requesterId), key: PUBLIC_LOCAL_STACK_KEY })
  if (!result.found || result.stale || result.fallback) throw new Error('public_local_live_config_required')
  return { config: validatePublicLocalStack(result.value, result.artifact_digests ?? {}), revision: result.effective_revision! }
}

/** Read values and revision from the same authenticated projection. */
export async function readPublicLocalStack(resolver: RuntimeConfigResolver, requesterId: string): Promise<PublicLocalStack> {
  return (await readPublicLocalStackRevision(resolver, requesterId)).config
}

export type PublicLauncherGrantConfiguration = {
  keyPrefix: string; timeoutMs: number; namespaceKey: string; revision: number;
}

// These key suffixes, operation names and Lua argument positions are the launcher
// grant protocol. Operational namespaces, revisions, TTLs and bounds are live config.
const PUBLIC_LAUNCHER_GRANT_SCRIPT = `
local root=redis.call('HGET',KEYS[1],'root')
local revision=tonumber(redis.call('HGET',KEYS[1],'revision') or '0')
local candidate=ARGV[1]
local nextRevision=tonumber(ARGV[2])
local function move(source,target)
  if source==target then return end
  -- Only indexed launches are visited, once on a namespace transition: O(workers).
  -- The whole transfer and authority switch are atomic with every grant operation.
  for _,id in ipairs(redis.call('SMEMBERS',source..'index')) do
    local key=source..'agent:'..id
    local value=redis.call('GET',key)
    local ttl=redis.call('PTTL',key)
    if value~=false and (ttl>0 or ttl==-1) then
      if ttl>0 then redis.call('SET',target..'agent:'..id,value,'PX',ttl)
      else redis.call('SET',target..'agent:'..id,value) end
      redis.call('SADD',target..'index',id)
    end
    redis.call('DEL',key)
  end
  redis.call('DEL',source..'index')
end
if root==false then root=candidate
elseif nextRevision>revision then move(root,candidate); root=candidate
elseif nextRevision==revision and root~=candidate then
  return redis.error_reply('public_local_grant_revision_conflict')
end
if nextRevision>=revision then
  redis.call('HSET',KEYS[1],'root',root,'revision',ARGV[2])
else
  -- A launch may capture an old revision before another process switches roots.
  -- It cannot roll back authority; its write/removal follows the winning root.
  move(candidate,root)
end
local key=root..'agent:'..ARGV[4]
local index=root..'index'
if ARGV[3]=='get' then return redis.call('GET',key)
elseif ARGV[3]=='set' then
  local ttl=tonumber(ARGV[6])
  if ttl>0 then redis.call('SET',key,ARGV[5],'EX',ttl)
  else redis.call('SET',key,ARGV[5]) end
  redis.call('SADD',index,ARGV[4])
elseif ARGV[3]=='delete' then
  redis.call('DEL',key); redis.call('SREM',index,ARGV[4])
end
return root
`

/** Serialize grant reads, writes, removals and namespace switches across processes. */
export async function publicLauncherGrantOperation(redis: Pick<RedisClient, 'send'>, config: PublicLauncherGrantConfiguration,
  operation: { kind: 'sync' | 'get' | 'set' | 'delete'; agentId?: string; value?: string; ttlSeconds?: number }): Promise<string | null> {
  if (!config.keyPrefix || !config.namespaceKey || !Number.isSafeInteger(config.revision) || config.revision <= 0
    || !milliseconds.safeParse(config.timeoutMs).success || (operation.kind !== 'sync' && !/^[a-z0-9-]{1,64}$/.test(operation.agentId ?? ''))
    || (operation.kind === 'set' && (typeof operation.value !== 'string' || (operation.ttlSeconds !== undefined
      && (!Number.isSafeInteger(operation.ttlSeconds) || operation.ttlSeconds <= 0))))) throw new Error('public_local_grant_configuration_invalid')
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const result = await Promise.race([
      redis.send('EVAL', [PUBLIC_LAUNCHER_GRANT_SCRIPT, '1', config.namespaceKey, config.keyPrefix, String(config.revision),
        operation.kind, operation.agentId ?? '', operation.value ?? '', String(operation.ttlSeconds ?? 0)]),
      new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('public_local_grant_timeout')), config.timeoutMs) }),
    ])
    return result === null || result === false ? null : String(result)
  } finally { if (timer) clearTimeout(timer) }
}

function launcherGrantNamespaceKey(deploymentId: string): string {
  return `alloyium:runtime-config:${deploymentId}:launcher-grants`
}

/** A Portal read may observe a namespace switch, but must never migrate or modify grants. */
export async function readCurrentPublicLauncherGrant(redis: Pick<RedisClient, 'send'>, deploymentId: string,
  prefix: string, agentId: string): Promise<string | null> {
  if (!prefix || !/^[a-z0-9-]{1,64}$/.test(agentId)) return null
  const value = await redis.send('EVAL_RO', [
    "if redis.call('HGET',KEYS[1],'root') == ARGV[1] then return redis.call('GET',KEYS[2]) end return false",
    '2', launcherGrantNamespaceKey(deploymentId), `${prefix}agent:${agentId}`, prefix,
  ])
  return typeof value === 'string' ? value : null
}

/** Register each observed signed revision before any launcher consumer changes roots. */
export async function readPublicLauncherGrantConfiguration(redis: Pick<RedisClient, 'send'>, resolver: RuntimeConfigResolver,
  requesterId: string, deploymentId: string): Promise<PublicLauncherGrantConfiguration> {
  const { config, revision } = await readPublicLocalStackRevision(resolver, requesterId)
  // The deployment-specific metadata key is a stable protocol address on the bus;
  // lifecycle namespaces remain configurable and follow the audited signed revision.
  const grantConfig = { keyPrefix: config.lifecycle.keyPrefix.slice(0, -'lifecycle:'.length), timeoutMs: config.requestTimeoutMs,
    namespaceKey: launcherGrantNamespaceKey(deploymentId), revision }
  await publicLauncherGrantOperation(redis, grantConfig, { kind: 'sync' })
  return grantConfig
}

/** Serialize resolved values literally so Compose cannot capture host environment variables. */
export function localComposeDocument(config: PublicLocalStack, target: LocalTarget): string {
  const topology = config.targets[target]
  const services = Object.fromEntries(Object.entries(topology.services).map(([name, entry]) => {
    const { workerImages, workerIds, workerRuntime, workerSettings, principalId, gatewayRole, portalData, portalListener, dockerSocket, fusionIngress, fusionPolicy, decryptionKeyring, ...compose } = entry
    return [name, compose]
  }))
  return stringify({ ...topology, services }).replaceAll('$', () => '$$')
}

/** Prepare only declared data mounts, with owner-only access to sockets and project metadata. */
export function prepareLocalDirectories(config: PublicLocalStack): void {
  const prepareDirectory = (path: string): void => {
    mkdirSync(path, { recursive: true, mode: 0o700 })
    const directory = lstatSync(path)
    // Owner-only directory mode is the filesystem authentication boundary, not a tunable.
    // Never change permissions under a running agent: existing unsafe directories fail closed.
    if (!directory.isDirectory() || directory.isSymbolicLink() || (directory.mode & 0o777) !== 0o700
      || directory.uid !== process.getuid?.()) throw new Error('public_local_directory_not_private')
  }
  prepareDirectory(config.stateDirectory)
  assertRegistryPackage(config.stateDirectory)
  for (const target of Object.values(config.targets)) {
    for (const [name, service] of Object.entries(target.services)) {
      // Mode 0700/0600 remains the authentication boundary. Refuse a mismatched
      // container owner rather than chown/chmod files used by a running peer.
      if (name !== 'a2a-launcher' && service.user
        && Number(service.user.split(':')[0]) !== process.getuid?.()) {
        throw new Error('public_local_service_owner_mismatch')
      }
      if (service.workerRuntime && Number(service.workerRuntime.user.split(':')[0]) !== process.getuid?.()) {
        throw new Error('public_local_worker_owner_mismatch')
      }
      for (const volume of service.volumes ?? []) {
        if (volume.type !== 'bind' || !volume.source || volume.read_only) continue
        if (volume.target === service.dockerSocket) {
          // A Docker API socket is pre-provisioned topology, never a generated directory.
          const socket = lstatSync(volume.source)
          if (!socket.isSocket() || socket.isSymbolicLink()) throw new Error('public_local_launcher_socket_required')
          const [uid, gid] = service.user === 'root' ? [0, 0] : service.user!.split(':').map(Number)
          const groups = new Set([gid, ...(service.group_add ?? []).map(Number)])
          const permissions = uid === socket.uid ? socket.mode >> 6 : groups.has(socket.gid) ? socket.mode >> 3 : socket.mode
          // Unix sockets require read/write access; uid zero is the Linux privilege boundary.
          if (uid !== 0 && (permissions & 0o6) !== 0o6) throw new Error('public_local_launcher_socket_permission_denied')
          continue
        }
        if (!service.user) throw new Error('public_local_service_user_required')
        if (service.user !== 'root' && Number(service.user.split(':')[0]) !== process.getuid?.()) {
          throw new Error('public_local_service_owner_mismatch')
        }
        // Pre-provisioned files/sockets are never chmod'd as though they were directories.
        if (existsSync(volume.source)) {
          const source = lstatSync(volume.source)
          if (source.isSymbolicLink()) throw new Error('public_local_symlink_mount_refused')
          if (!source.isDirectory()) continue
        }
        prepareDirectory(volume.source)
      }
    }
  }
}

/** Run Compose from a separate state directory and only CI-built, digest-pinned images. */
export function runLocalCompose(config: PublicLocalStack, target: LocalTarget, args: string[]) {
  // /dev/null is the POSIX null device: Compose must never auto-load an env-file here.
  return spawnSync('docker', ['compose', '--env-file', '/dev/null', '--project-directory', config.stateDirectory, '-f', '-', ...args], {
    input: localComposeDocument(config, target), cwd: config.stateDirectory,
    env: { PATH: process.env.PATH, HOME: process.env.HOME, DOCKER_HOST: process.env.DOCKER_HOST },
    encoding: 'utf8', timeout: config.commandTimeoutMs, maxBuffer: config.commandOutputBytes,
  })
}

/** Verify the actual launched peer's immutable runtime, shim tools, write mount and GPU policy. */
export function verifyLocalPeer(config: PublicLocalStack, presence: unknown, inspection: unknown): void {
  const peers = (presence as { presence?: { id: string }[] })?.presence
  if (!Array.isArray(peers) || !peers.some((peer) => peer.id === config.peerId)) throw new Error('public_local_peer_missing')
  const container = (inspection as any[])?.[0]
  if (!container?.State?.Running) throw new Error('public_local_peer_not_running')
  image.parse(container?.Config?.Image)
  if (container.Config.Image !== config.targets['full-codex'].services['a2a-launcher'].workerImages?.codex) {
    throw new Error('public_local_peer_image_mismatch')
  }
  const environment = Object.fromEntries((container.Config.Env ?? []).map((entry: string) => {
    const equals = entry.indexOf('=')
    return [entry.slice(0, equals), entry.slice(equals + 1)]
  }))
  const request = config.launch.request
  const cwd = environment.A2A_LAUNCH_WORKTREE_CWD
  // /workspace is the shared full-node mount protocol; the launcher narrows build
  // authority to the isolated job CWD inside it. Keep that boundary intact.
  const roots = environment.CODEX_BUILD_CWD_ROOTS?.split(',').map((value: string) => value.trim()) ?? []
  const plannedJob = typeof cwd === 'string' && cwd.startsWith('/workspace/') && resolve(cwd) === cwd
    && environment.A2A_LAUNCH_WORKTREE === request.worktree
    && environment.A2A_LAUNCH_JOB_ID === request.job_id
    && environment.A2A_LAUNCH_WORKTREE_BASE_REF === request.base_ref
    && environment.A2A_LAUNCH_WORKTREE_TARGET_BRANCH === request.target_branch
    && environment.A2A_LAUNCH_WORKTREE_CLEANUP_POLICY === request.cleanup_policy
    && (roots.includes(cwd) || roots.includes('/workspace'))
  if (environment.CODEX_GW_ENABLE_A2A_TOOLS !== '1' || environment.CODEX_GW_A2A_TOOLS_REQUIRED !== '1'
    || environment.CODEX_GW_A2A_TOOLS_MODE !== 'shim' || environment.CODEX_GW_ALLOW_WRITE !== '1'
    || !plannedJob) throw new Error('public_local_peer_policy_invalid')
  if (!container.Mounts?.some((mount: any) => mount.Destination === '/workspace' && mount.RW === true)) {
    throw new Error('public_local_peer_workspace_invalid')
  }
  // Docker's GPU device API uses Count=-1 for all devices; that encoding is invariant.
  if (!container.HostConfig?.DeviceRequests?.some((request: any) => request.Count === -1 && request.Capabilities?.flat().includes('gpu'))) {
    throw new Error('public_local_peer_gpu_invalid')
  }
}

/** Drain admission and stop workers before clearing work-free records while Redis remains available.
 * The callback stops every selected Compose service and the guarded static workers except Redis. The caller may
 * complete Compose down only after this function succeeds; failures retain drains.
 */
export async function stopLocalWorkers(config: PublicLocalStack, dependencies?: {
  target?: LocalTarget
  redis?: Pick<RedisClient, 'get' | 'send' | 'close'>
  docker?: typeof spawnSync
  stopCompose?: (workerServices: string[]) => void
}): Promise<void> {
  const redis = dependencies?.redis ?? new RedisClient(config.lifecycle.redisUrl)
  const docker = dependencies?.docker ?? spawnSync
  const bounded = async <T>(operation: Promise<T>): Promise<T> => {
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
      return await Promise.race([operation, new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('public_local_lifecycle_timeout')), config.requestTimeoutMs)
      })])
    } finally { if (timer) clearTimeout(timer) }
  }
  const target = dependencies?.target ?? 'full-codex'
  const inventory = (): Set<string> => {
    const listed = docker('docker', ['ps', '-a', '--filter', `name=${config.lifecycle.containerPrefix}`,
      '--filter', `label=com.docker.compose.project=${config.targets[target].name}`, '--format', '{{.Names}}'], {
      encoding: 'utf8', timeout: config.commandTimeoutMs, maxBuffer: config.commandOutputBytes,
    })
    if (listed.status !== 0) throw new Error('public_local_worker_inventory_failed')
    return new Set(String(listed.stdout).split('\n').filter((name) => name.startsWith(config.lifecycle.containerPrefix)))
  }
  try {
    const containers = inventory()
    const keys = new Set<string>()
    // Lifecycle keys have no project ownership. Only enrolled static peers and
    // project-labelled containers authorize a drain; a bus-wide SCAN does not.
    const selectedIds = target === 'full-codex' ? config.lifecycle.protectedAgentIds
      : Object.values(config.targets[target].services).flatMap(service => service.workerIds ?? [])
    for (const id of selectedIds) keys.add(`${config.lifecycle.keyPrefix}${id}`)
    const runningStaticWorkers = (): Set<string> => {
      if (target === 'full-codex') return new Set(selectedIds)
      const listed = docker('docker', ['ps', '--filter', `label=com.docker.compose.project=${config.targets[target].name}`,
        '--format', '{{.Label "com.docker.compose.service"}}'], {
        encoding: 'utf8', timeout: config.commandTimeoutMs, maxBuffer: config.commandOutputBytes,
      })
      if (listed.status !== 0) throw new Error('public_local_worker_inventory_failed')
      return new Set(String(listed.stdout).split('\n').flatMap(name => config.targets['full-codex'].services[name]?.workerIds ?? []))
    }
    const staticWorkers = runningStaticWorkers()
    for (const id of staticWorkers) keys.add(`${config.lifecycle.keyPrefix}${id}`)
    for (const name of containers) keys.add(`${config.lifecycle.keyPrefix}${name.slice(config.lifecycle.containerPrefix.length)}`)
    const intent = buildWorkerDrainIntent('operator')
    // Persistent operator drains do not expire while waiting or doing Docker work.
    // Workers consume the intent at admission as well as on their heartbeat.
    for (const key of keys) {
      const id = key.slice(config.lifecycle.keyPrefix.length)
      if (!key.startsWith(config.lifecycle.keyPrefix) || !/^[a-z0-9-]+$/.test(id)) throw new Error('public_local_lifecycle_invalid')
      await bounded(redis.send('SET', [`${config.lifecycle.drainKeyPrefix}${id}`, JSON.stringify(intent)]))
    }
    const idle = async (key: string, stopped = false): Promise<string> => {
      const raw = await bounded(redis.get(key))
      if (!raw && stopped) return '' // A stopped worker's reaper may already have cleared its record.
      const lifecycle = raw ? JSON.parse(raw) : null
      const acknowledged = lifecycle?.drain_requested_at === intent.requested_at
        || ['terminal', 'error'].includes(lifecycle?.state)
      if (!lifecycle || !['idle', 'draining', 'terminal', 'error'].includes(lifecycle.state)
        || !acknowledged || lifecycle.can_accept_jobs !== false
        || lifecycle.queue_count !== 0 || lifecycle.active_count !== 0
        || lifecycle.last_terminal?.delivered === false || lifecycle.delivery_debt?.delivered === false) {
        throw new Error('public_local_worker_busy')
      }
      return raw!
    }
    const deadline = Date.now() + config.lifecycle.drainTimeoutMs
    for (;;) {
      try {
        for (const key of keys) await idle(key)
        break
      } catch (error) {
        if (!(error instanceof Error) || error.message !== 'public_local_worker_busy' || Date.now() >= deadline) throw error
        await Bun.sleep(Math.min(config.lifecycle.drainPollMs, Math.max(0, deadline - Date.now())))
      }
    }
    for (const key of keys) {
      const id = key.slice(config.lifecycle.keyPrefix.length)
      const container = `${config.lifecycle.containerPrefix}${id}`
      if (!containers.has(container)) continue
      // No earlier read authorizes this removal.
      await idle(key)
      const result = docker('docker', ['rm', '-f', container], {
        encoding: 'utf8', timeout: config.commandTimeoutMs, maxBuffer: config.commandOutputBytes,
      })
      if (result.status !== 0) throw new Error('public_local_worker_stop_failed')
    }
    // A concurrent launch invalidates the shutdown inventory. Preserve its container.
    for (const name of inventory()) if (!containers.has(name)) throw new Error('public_local_worker_inventory_changed')
    for (const id of runningStaticWorkers()) if (!staticWorkers.has(id)) throw new Error('public_local_worker_inventory_changed')
    // Keep static peers drained throughout dynamic removals, then read every lifecycle
    // record again at the actual Compose stop. The caller cannot stop from a snapshot.
    for (const key of keys) await idle(key)
    if (dependencies?.stopCompose) {
      const workerServices = Object.entries(config.targets['full-codex'].services)
        .filter(([, service]) => service.workerIds?.some(id => staticWorkers.has(id)))
        .map(([name]) => name)
      dependencies.stopCompose(workerServices)
      // Redis remains up until cleanup completes. Compare both values atomically
      // so a concurrent lifecycle publication or a newer operator drain is never erased.
      const clearStoppedWorker = `
        if (redis.call('GET', KEYS[1]) or '') ~= ARGV[1]
          or (redis.call('GET', KEYS[2]) or '') ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[1], KEYS[2])
        return 1
      `
      for (const key of keys) {
        const raw = await idle(key, true)
        const drainKey = `${config.lifecycle.drainKeyPrefix}${key.slice(config.lifecycle.keyPrefix.length)}`
        const drainRaw = await bounded(redis.get(drainKey))
        if (drainRaw && drainRaw !== JSON.stringify(intent)) throw new Error('public_local_worker_drain_changed')
        // EVAL's key count is fixed by the script's two-key compare contract.
        const cleared = await bounded(redis.send('EVAL', [clearStoppedWorker, '2', key, drainKey, raw, drainRaw ?? '']))
        if (Number(cleared) !== 1) throw new Error('public_local_worker_cleanup_changed')
      }
    }
  } finally { redis.close() }
}
