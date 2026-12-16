import { launcherSecretToken, readPrivateSecretFile } from './launcher_secret.ts'
// Gated A2A agent launcher tools.
//
// This module exposes the operator/orchestrator action for launching persistent,
// identity-bearing Codex peers. It deliberately stays outside A2AChannel:
// messaging and presence belong there; provisioning/process launch belongs to the
// host/Kubernetes launcher layer.
import { dirname } from 'node:path'
import { buildProfileEnv, defaultProfileRoot, parseProfileLaunchRefs, type ProfileLaunchRefs } from '../agents/agent_profile_refs.ts'
import {
  badCodexWriteRequesters,
  codexLaunchPolicyPayloadValid,
  managedWorkerRequestPolicyIssue,
  resolveLaunchedCodexSandbox,
  resolveLaunchedWorkspaceWriteCodexSandbox,
} from '../../a2a_launcher.ts'
import {
  createFileLaunchCreatorAssertion,
  createLaunchCreatorAssertion,
  type LaunchCreatorAssertion,
} from './launcher_creator_assertion.ts'
import { deploymentContractRequired } from '../../deployment_contract.ts'
import { defaultCwdRefForAgent } from '../codex/codex_build_authz.ts'
import { authorizeRuntimeCapability } from '../runtime/runtime_config_consumer.ts'
import { subjectPatternMatches, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { runtimeConfigLegacySourceRef } from '../runtime/runtime_config_legacy_source.ts'
import {
  CODEX_THINKING_LEVELS,
  codexPolicyMetadata,
  codexUltraLimitsFromEnvironment,
  parseCodexThinkingLevel,
  resolveCodexPolicy,
  validateUltraTurnTimeout,
  type CodexPolicySelection,
  type CodexThinkingLevel,
} from '../codex/codex_model_policy.ts'

type ToolResult = { content: { type: 'text'; text: string }[]; isError?: boolean }

export type LaunchMode = 'shim' | 'webhook'

export type LauncherConfiguration = {
  launcherUrl: string; launcherAccessFile: string; timeoutMs: number; assertionAgeMs: number;
}

export interface AgentLauncherToolsOpts {
  /** The authenticated A2A identity for this MCP session. */
  agentId: string
  /** Identities allowed to launch peers. Defaults to A2A_AGENT_LAUNCH_ALLOWED_IDS or an empty set. */
  allowedAgentIds?: string[]
  /** Absolute path to a2a-launch.sh. Defaults to CHANNELS/a2a-launch.sh. */
  launcherPath?: string
  /** Default MCP transport mode for launched peers. Defaults to A2A_AGENT_LAUNCH_MODE or shim. */
  defaultMode?: LaunchMode
  /** Optional spawn backend for tests or future orchestrators. */
  spawnImpl?: SpawnImpl
  /** Remote launcher API base URL. When set, launch requests go there instead of local shell. */
  launcherUrl?: string
  /** An enrolled session reads the authenticated endpoint and bounds for every call. */
  readConfiguration?: () => Promise<LauncherConfiguration>
  /** Optional fetch backend for tests. */
  fetchImpl?: FetchImpl
  /** Additional environment passed to the launcher process. */
  launchEnv?: Record<string, string | undefined>
  timeoutMs?: number
  /** Optional id allocator for tests or future orchestrators. */
  allocateAgentId?: (ctx: { parentAgentId: string; label?: string }) => string
  /** Request-time runtime configuration resolver. The legacy set remains the staged fallback. */
  runtimeConfigResolver?: RuntimeConfigResolver | null
  /** Sign with the authenticated shared-core session identity. */
  externalSign?: (canonical: string) => Promise<string>
  /** Local A2A signing seed path for a standalone gateway. */
  signingKeyPath?: string
  /** Clock source for signed launcher assertions. */
  nowMs?: () => number
}

export interface SpawnResult {
  exitCode: number | null
  stdout: string
  stderr: string
  timedOut?: boolean
}

export type SpawnImpl = (cmd: string[], opts: { env: Record<string, string | undefined>; timeoutMs: number }) => Promise<SpawnResult>
export type FetchImpl = (url: string, init: RequestInit) => Promise<Response>

const AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
const ROLE_SCOPE_RE = /^[A-Za-z0-9:_./*@+=-]{1,256}$/
const DEFAULT_TIMEOUT_MS = 60_000

type LaunchPolicy = {
  allowWrite?: boolean
  sandbox?: string
  effort?: CodexThinkingLevel
  model?: string
  turnTimeoutMs?: number
  roleScopes?: string[]
  writeRequesters?: string[]
}

type LaunchWorktreeMetadata = {
  jobId?: string
  baseRef?: string
  targetBranch?: string
  cleanupPolicy?: string
}

export class AgentLauncherTools {
  private readonly agentId: string
  private readonly allowedAgentIds: Set<string>
  private readonly launcherPath: string
  private readonly defaultMode: LaunchMode
  private readonly spawnImpl: SpawnImpl
  private readonly readConfiguration?: () => Promise<LauncherConfiguration>
  private readonly launcherUrl?: string
  private get launcherToken(): string { return launcherSecretToken() }
  private readonly fetchImpl: FetchImpl
  private readonly launchEnv: Record<string, string | undefined>
  private readonly timeoutMs?: number
  private readonly allocateAgentId: (ctx: { parentAgentId: string; label?: string }) => string
  private readonly runtimeConfigResolver: RuntimeConfigResolver | null
  private readonly externalSign?: (canonical: string) => Promise<string>
  private readonly signingKeyPath?: string
  private readonly nowMs: () => number

  static readonly TOOL_NAMES = ['a2a_launch_codex_agent'] as const

  static readonly INSTRUCTIONS =
    ' Authorized orchestrators also have an A2A peer launch tool: ' +
    'a2a_launch_codex_agent launches a persistent Codex A2A peer with a unique ' +
    'agent identity and signing key, normally using the shared-core shim. Omit ' +
    'agent_id to allocate a child identity automatically. Use it when parallel ' +
    'work needs a first-class peer instead of an inherited Codex sub-agent identity.'

  constructor(opts: AgentLauncherToolsOpts) {
    this.agentId = opts.agentId
    this.allowedAgentIds = new Set((opts.allowedAgentIds ?? allowedIdsFromEnv()).filter(Boolean))
    this.launcherPath = opts.launcherPath ?? `${stripSlash(process.env.CHANNELS ?? dirname(dirname(import.meta.dir)))}/a2a-launch.sh`
    this.defaultMode = parseMode(opts.defaultMode ?? process.env.A2A_AGENT_LAUNCH_MODE, 'shim')
    this.spawnImpl = opts.spawnImpl ?? defaultSpawn
    this.readConfiguration = opts.readConfiguration
    this.launcherUrl = opts.readConfiguration ? undefined : stripSlash(opts.launcherUrl ?? process.env.A2A_LAUNCHER_URL ?? '') || undefined
    this.fetchImpl = opts.fetchImpl ?? fetch
    this.launchEnv = opts.launchEnv ?? process.env
    const configuredTimeout = opts.timeoutMs ?? (Number(process.env.A2A_AGENT_LAUNCH_TIMEOUT_MS ?? DEFAULT_TIMEOUT_MS) || DEFAULT_TIMEOUT_MS)
    this.timeoutMs = opts.readConfiguration ? undefined : Math.max(1000, configuredTimeout)
    this.allocateAgentId = opts.allocateAgentId ?? ((ctx) => allocateChildAgentId(ctx.parentAgentId, ctx.label))
    this.runtimeConfigResolver = opts.runtimeConfigResolver ?? null
    this.externalSign = opts.externalSign
    this.signingKeyPath = opts.signingKeyPath ?? process.env.A2A_SIGNING_KEY
    this.nowMs = opts.nowMs ?? Date.now
  }

  handles(name: string): boolean {
    return (AgentLauncherTools.TOOL_NAMES as readonly string[]).includes(name)
  }

  listTools(): any[] {
    if (!this.runtimeConfigResolver && !this.isLegacyAuthorized()) return []
    return [
      {
        name: 'a2a_launch_codex_agent',
        description:
          'Launch a persistent Codex A2A peer with a unique identity. This calls the configured host launcher, onboards the id if needed, and starts a real codex gateway peer. Gated to authorized orchestrator identities.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            agent_id: { type: 'string', description: 'New peer agent id, matching ^[a-z0-9-]{1,64}$.' },
            label: { type: 'string', description: 'Optional short label used when agent_id is omitted, e.g. "review" or "smoke".' },
            mode: { enum: ['shim', 'webhook'], default: this.defaultMode, description: 'MCP transport mode for the launched peer. Prefer shim.' },
            worktree: { type: 'string', description: 'Optional REPO@BASE worktree argument passed to a2a-launch.sh.' },
            role: { type: 'string', description: 'Optional role id for a file-backed agent profile, matching ^[a-z0-9-]{1,64}$.' },
            profile_id: { type: 'string', description: 'Optional profile id, matching ^[a-z0-9-]{1,64}$.' },
            soul_ref: { type: 'string', description: 'Optional relative SOUL/profile ref such as roles/developer. Raw Markdown, newlines, absolute paths, and traversal are rejected.' },
            profile_required: { type: 'boolean', description: 'Require profile loading for this launch. Defaults true when role/profile refs are supplied.' },
            job_id: { type: 'string', description: 'Optional write-job id used to derive an isolated launcher worktree.' },
            base_ref: { type: 'string', description: 'Optional git base ref for isolated write-job worktree creation. Overrides REPO@BASE.' },
            target_branch: { type: 'string', description: 'Optional target branch checked out only inside the isolated worktree.' },
            cleanup_policy: { type: 'string', description: 'Optional sanitized cleanup policy label for worktree lifecycle tracking.' },
            policy: {
              type: 'object',
              additionalProperties: false,
              description: 'Optional runtime policy for the launched Codex peer. Contains no credential material.',
              properties: {
                allow_write: { type: 'boolean', description: 'Start the worker write-enabled. The requester must still pass gateway write authz.' },
                sandbox: { type: 'string', description: 'Codex execution sandbox setting for the worker gateway.' },
                effort: { enum: [...CODEX_THINKING_LEVELS], description: 'Optional explicit Codex thinking level. Omit it to use the launcher policy: an enrolled launcher applies its audited role defaults and rejects conflicting overrides; a legacy launcher uses the signed agent override or deployment default. Unsupported model/effort pairs are rejected; values are never downgraded.' },
                model: { type: 'string', description: 'Optional explicit Codex model. Omit it to use the launcher policy: an enrolled launcher applies its audited role defaults and rejects conflicting overrides; a legacy launcher uses the signed agent override or deployment default. The provider rejects an unknown model.' },
                turn_timeout_ms: { type: 'integer', minimum: 1, description: 'Worker turn timeout in milliseconds.' },
                role_scopes: {
                  type: 'array',
                  maxItems: 32,
                  items: { type: 'string' },
                  description: 'Sanitized role/scope names the worker may request from scoped-access tooling.',
                },
                write_requesters: {
                  type: 'array',
                  maxItems: 32,
                  items: { type: 'string' },
                  description: 'Additional A2A requester identities allowed to drive full-access jobs on this worker.',
                },
              },
            },
            dry_run: { type: 'boolean', default: false, description: 'Return the launcher command without executing it.' },
          },
        },
      },
    ]
  }

  async callTool(name: string, args: Record<string, any> = {}): Promise<ToolResult> {
    try {
      if (!this.handles(name)) return this.result({ ok: false, error: 'unknown_tool', detail: name }, true)
      if (!this.runtimeConfigResolver && !this.isLegacyAuthorized()) return this.result({ ok: false, error: 'unauthorized', detail: `agent ${this.agentId} may not launch peers` }, true)
      return await this.launchCodex(args)
    } catch (e) {
      return this.result({ ok: false, error: 'launcher_error', detail: errMsg(e) }, true)
    }
  }

  private async launchCodex(args: Record<string, any>): Promise<ToolResult> {
    const label = this.parseLabel(args.label)
    if (label === false) return this.result({ ok: false, error: 'bad_label' }, true)

    const explicitAgentId = String(args.agent_id ?? '').trim()
    const agentId = explicitAgentId || this.allocateAgentId({ parentAgentId: this.agentId, label })
    if (!AGENT_ID_RE.test(agentId)) return this.result({ ok: false, error: 'bad_agent_id' }, true)
    if (agentId === this.agentId) return this.result({ ok: false, error: 'self_launch_refused' }, true)
    if (!await this.isAuthorizedFor(agentId)) return this.result({ ok: false, error: 'unauthorized', detail: `agent ${this.agentId} may not launch ${agentId}` }, true)

    const configuration = this.readConfiguration ? await this.readConfiguration() : undefined
    const mode = parseMode(args.mode, this.defaultMode)
    const profileRefs = parseProfileLaunchRefs(args)
    if (!profileRefs.ok) return this.result({ ok: false, error: profileRefs.error }, true)
    const profileEnv = buildProfileEnv(profileRefs.refs, this.profileRoot())
    const parsedPolicy = parseLaunchPolicy(args.policy)
    if (parsedPolicy === false) return this.result({ ok: false, error: 'bad_policy' }, true)
    const worktreeMetadata = parseLaunchWorktreeMetadata(args)
    if (worktreeMetadata === false) return this.result({ ok: false, error: 'bad_worktree_metadata' }, true)
    if (args.worktree != null) {
      if (typeof args.worktree !== 'string' || args.worktree.length > 512 || /[\r\n]/.test(args.worktree)) {
        return this.result({ ok: false, error: 'bad_worktree' }, true)
      }
    }
    if (configuration) {
      // An enrolled launcher owns the audited role defaults and safeguards. Preserve
      // omitted fields so its policy gate can distinguish defaults from overrides.
      if (badCodexWriteRequesters(parsedPolicy?.writeRequesters ?? [], agentId).length) return this.result({ ok: false, error: 'bad_policy' }, true)
      return this.remoteLaunchCodex({ agentId, label, mode, profileRefs: profileRefs.refs,
        worktree: args.worktree, worktreeMetadata, dryRun: args.dry_run === true, policy: parsedPolicy }, configuration)
    }
    // The core boundary validates the child request only, not this tool host's gateway settings.
    const managedPolicyIssue = managedWorkerRequestPolicyIssue({
      allowWrite: parsedPolicy?.allowWrite,
      sandbox: parsedPolicy?.sandbox,
    }, this.launchEnv)
    if (managedPolicyIssue) {
      return this.result({ ok: false, error: 'managed_worker_contract_violation', detail: managedPolicyIssue }, true)
    }
    const managed = deploymentContractRequired(this.launchEnv)
    const ultraLimits = codexUltraLimitsFromEnvironment(this.launchEnv)
    const codexPolicy = resolveCodexPolicy({ model: parsedPolicy?.model, effort: parsedPolicy?.effort }, undefined, ultraLimits)
    if (!codexPolicy.ok) return this.result({ ok: false, error: codexPolicy.error, detail: codexPolicy.detail }, true)
    const policy: LaunchPolicy = {
      ...(parsedPolicy ?? {}),
      ...(managed ? { allowWrite: true, sandbox: 'danger-full-access' } : {}),
      model: codexPolicy.selection.effective.model,
      effort: codexPolicy.selection.effective.effort,
    }
    if (badCodexWriteRequesters(policy.writeRequesters ?? [], agentId).length) {
      return this.result({ ok: false, error: 'bad_policy' }, true)
    }
    if (policy.effort === 'ultra' && policy.turnTimeoutMs == null) policy.turnTimeoutMs = ultraLimits.maxTurnTimeoutMs
    const ultraTimeoutError = validateUltraTurnTimeout(policy.effort, policy.turnTimeoutMs, ultraLimits)
    if (ultraTimeoutError) return this.result({ ok: false, error: 'ultra_safeguard_violation', detail: ultraTimeoutError }, true)
    const cmd = ['bash', this.launcherPath, agentId, 'codex', mode === 'shim' ? '--shim' : '--webhook']

    if (args.worktree != null) cmd.push('--worktree', args.worktree)

    if (configuration || this.launcherUrl) {
      return this.remoteLaunchCodex({
        agentId,
        label,
        mode,
        profileRefs: profileRefs.refs,
        worktree: typeof args.worktree === 'string' ? args.worktree : undefined,
        worktreeMetadata,
        dryRun: args.dry_run === true,
        // Forward only explicit model/effort so the launcher applies signed fleet defaults.
        policy: { ...policy, model: parsedPolicy?.model, effort: parsedPolicy?.effort },
      }, configuration)
    }

    if (args.dry_run === true) {
      return this.result({ ok: true, dry_run: true, agent_id: agentId, parent_agent_id: this.agentId, kind: 'codex', mode, cmd, profile_refs: profileRefs.refs, ...(worktreeMetadata ? { worktree_metadata: worktreeMetadata } : {}), policy: policyForResponse(policy), codex_policy: codexPolicyMetadata(codexPolicy.selection) })
    }

    const r = await this.spawnImpl(cmd, {
      env: {
        ...this.launchEnv,
        CHANNELS: this.launchEnv.CHANNELS ?? dirname(this.launcherPath),
        A2A_MODE: mode,
        A2A_PARENT_AGENT_ID: this.agentId,
        A2A_LAUNCH_AGENT_LABEL: label || undefined,
        CODEX_GW_A2A_TOOLS_MODE: mode,
        ...profileEnv,
        ...policyEnv(policy, this.agentId, this.launchEnv, codexPolicy.selection),
        ...(managed ? { CODEX_GW_APPROVAL_POLICY: 'never' } : {}),
        // This child's settings come from the authorized launch request above, as for the
        // digest-pinned launcher. Boot then skips the signed standing-worker startup load.
        CODEX_GW_STARTUP_CONFIG_SOURCE: 'launcher-request',
      },
      timeoutMs: this.timeoutMs!,
    })

    if (r.timedOut) return this.result({ ok: false, error: 'launcher_timeout', agent_id: agentId, mode, stderr: trimText(r.stderr), stdout: trimText(r.stdout) }, true)
    if (r.exitCode !== 0) return this.result({ ok: false, error: 'launcher_failed', agent_id: agentId, mode, exit_code: r.exitCode, stderr: trimText(r.stderr), stdout: trimText(r.stdout) }, true)

    // a2a-launch.sh emits the REGISTERED launch cwd as a machine-readable stdout line
    // (`A2A_LAUNCH_RESULT {json}`). Surface it as worktree_path/cwd so the brokered launch-result reply
    // carries the real cwd — without this the local backend returned no cwd and every requester had to
    // reconstruct the worktree from the slug/Redis (the exact reconstruction #10794 kills).
    const marker = parseLaunchResultMarker(r.stdout)
    return this.result({
      ok: true,
      agent_id: agentId,
      parent_agent_id: this.agentId,
      kind: 'codex',
      mode,
      session: `a2a-${agentId}`,
      cwd_ref: defaultCwdRefForAgent(agentId),
      codex_policy: codexPolicyMetadata(codexPolicy.selection),
      ...(marker?.worktree_path ? { worktree_path: marker.worktree_path, cwd: marker.cwd ?? marker.worktree_path } : {}),
      stdout: trimText(r.stdout),
      stderr: trimText(r.stderr),
    })
  }

  private async remoteLaunchCodex(args: { agentId: string; label?: string; mode: LaunchMode; profileRefs: ProfileLaunchRefs; worktree?: string; worktreeMetadata?: LaunchWorktreeMetadata; dryRun?: boolean; policy?: LaunchPolicy }, configuration?: LauncherConfiguration): Promise<ToolResult> {
    const headers: Record<string, string> = { 'content-type': 'application/json' }
    const token = configuration ? readPrivateSecretFile(configuration.launcherAccessFile) : this.launcherToken
    if (token) headers.authorization = `Bearer ${token}`
    const policy = args.policy ? policyForLauncher(args.policy) : undefined
    const payload: Record<string, unknown> = {
      agent_id: args.agentId,
      label: args.label,
      mode: args.mode,
      created_by: this.agentId,
      role: args.profileRefs.role,
      profile_id: args.profileRefs.profileId,
      soul_ref: args.profileRefs.soulRef,
      profile_required: args.profileRefs.profileRequired,
      worktree: args.worktree,
      ...(args.worktreeMetadata?.jobId ? { job_id: args.worktreeMetadata.jobId } : {}),
      ...(args.worktreeMetadata?.baseRef ? { base_ref: args.worktreeMetadata.baseRef } : {}),
      ...(args.worktreeMetadata?.targetBranch ? { target_branch: args.worktreeMetadata.targetBranch } : {}),
      ...(args.worktreeMetadata?.cleanupPolicy ? { cleanup_policy: args.worktreeMetadata.cleanupPolicy } : {}),
      dry_run: args.dryRun === true,
      ...(policy ? { policy } : {}),
    }
    const creatorAssertion = await this.createCreatorAssertion(payload, configuration?.assertionAgeMs)
    if (!creatorAssertion) {
      return this.result({ ok: false, error: 'launcher_creator_signer_unavailable', agent_id: args.agentId, mode: args.mode }, true)
    }
    payload.creator_assertion = creatorAssertion
    const res = await this.fetchImpl(`${stripSlash(configuration?.launcherUrl ?? this.launcherUrl!)}/v1/agents/codex`, {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(configuration?.timeoutMs ?? this.timeoutMs!),
    })
    let body: any = null
    try { body = await res.json() } catch { body = { ok: false, error: 'bad_launcher_response' } }
    if (!res.ok || !body?.ok) {
      return this.result({
        ok: false,
        error: body?.error ?? 'remote_launcher_failed',
        status: res.status,
        detail: body?.detail,
      }, true)
    }
    return this.result({
      ...body,
      agent_id: body.agent_id ?? args.agentId,
      parent_agent_id: body.parent_agent_id ?? this.agentId,
      kind: body.kind ?? 'codex',
      mode: body.mode ?? args.mode,
    })
  }

  private async createCreatorAssertion(payload: Record<string, unknown>, assertionAgeMs?: number): Promise<LaunchCreatorAssertion | null> {
    const maxAgeMs = assertionAgeMs ?? positiveInteger(this.launchEnv.A2A_LAUNCH_CREATOR_ASSERTION_MAX_AGE_MS, 30_000)
    if (this.externalSign) {
      return createLaunchCreatorAssertion(payload, {
        principalId: this.agentId,
        sign: this.externalSign,
        nowMs: this.nowMs,
        maxAgeMs,
      })
    }
    if (!this.signingKeyPath) return null
    return createFileLaunchCreatorAssertion(payload, {
      principalId: this.agentId,
      signingKeyPath: this.signingKeyPath,
      nowMs: this.nowMs,
      maxAgeMs,
    })
  }

  private isLegacyAuthorized(): boolean {
    return AGENT_ID_RE.test(this.agentId) && this.agentId.trim() === this.agentId
      && [...this.allowedAgentIds].some(pattern => subjectPatternMatches(this.agentId, pattern))
  }

  private async isAuthorizedFor(targetAgentId: string): Promise<boolean> {
    const decision = await authorizeRuntimeCapability({
      resolver: this.runtimeConfigResolver,
      requesterId: this.agentId,
      capability: 'agent.launch.tool',
      target: `agent:${targetAgentId}`,
      surface: 'a2a-core.launch-tool',
      legacyAllowed: this.isLegacyAuthorized(),
    })
    return decision.allowed
  }

  private result(obj: unknown, isError = false): ToolResult {
    return { content: [{ type: 'text', text: JSON.stringify(obj) }], isError }
  }

  private parseLabel(value: unknown): string | undefined | false {
    if (value == null || value === '') return undefined
    if (typeof value !== 'string' || value.length > 128 || /[\r\n]/.test(value)) return false
    return value
  }

  private profileRoot(): string {
    return this.launchEnv.CODEX_AGENT_PROFILE_ROOT
      ?? this.launchEnv.A2A_LAUNCH_PROFILE_ROOT
      ?? defaultProfileRoot(this.launchEnv.CHANNELS ?? dirname(this.launcherPath))
  }
}

function positiveInteger(value: string | undefined, fallback: number): number {
  const selected = Number(value ?? fallback)
  return Number.isInteger(selected) && selected > 0 && selected <= 2_147_483_647 ? selected : fallback
}

export function allocateChildAgentId(parentAgentId: string, label?: string, opts: { now?: number; randomHex?: string } = {}): string {
  const tailParts = [
    'sub',
    slugPart(label, ''),
    (opts.now ?? Date.now()).toString(36),
    (opts.randomHex ?? crypto.randomUUID().replace(/-/g, '')).toLowerCase().replace(/[^a-f0-9]/g, '').slice(0, 8) || '00000000',
  ].filter(Boolean)
  const tail = tailParts.join('-')
  const parent = slugPart(parentAgentId, 'agent')
  const maxParent = Math.max(1, 64 - tail.length - 1)
  const prefix = trimDashes(parent.slice(0, maxParent)) || 'agent'
  const id = trimDashes(`${prefix}-${tail}`.slice(0, 64))
  return AGENT_ID_RE.test(id) ? id : `agent-sub-${tail}`.slice(0, 64).replace(/-+$/, '')
}

function allowedIdsFromEnv(): string[] {
  const raw = process.env.A2A_AGENT_LAUNCH_ALLOWED_IDS ?? ''
  return raw.split(',').map((s) => s.trim()).filter(Boolean)
}

function parseLaunchPolicy(value: unknown): LaunchPolicy | undefined | false {
  if (value === undefined) return undefined
  if (!codexLaunchPolicyPayloadValid(value)) return false
  const o = value as Record<string, unknown>
  const policy: LaunchPolicy = {}

  if (o.allow_write != null) {
    if (typeof o.allow_write !== 'boolean') return false
    policy.allowWrite = o.allow_write
  }
  if (o.sandbox != null) {
    const sandbox = safeString(o.sandbox, 64)
    if (!sandbox) return false
    policy.sandbox = sandbox
  }
  if (o.effort != null) {
    const effort = parseCodexThinkingLevel(o.effort)
    if (!effort) return false
    policy.effort = effort
  }
  if (o.model != null) {
    const model = safeString(o.model, 128)
    if (!model) return false
    policy.model = model
  }
  if (o.turn_timeout_ms != null) {
    if (!Number.isInteger(o.turn_timeout_ms) || o.turn_timeout_ms <= 0) return false
    policy.turnTimeoutMs = o.turn_timeout_ms
  }
  if (o.role_scopes != null) {
    const roleScopes = safeStringList(o.role_scopes, ROLE_SCOPE_RE)
    if (!roleScopes) return false
    policy.roleScopes = roleScopes
  }
  if (o.write_requesters != null) {
    const writeRequesters = safeStringList(o.write_requesters, AGENT_ID_RE)
    if (!writeRequesters) return false
    policy.writeRequesters = writeRequesters
  }

  return Object.keys(policy).length ? policy : undefined
}

function parseLaunchWorktreeMetadata(args: Record<string, any>): LaunchWorktreeMetadata | undefined | false {
  const meta: LaunchWorktreeMetadata = {}
  if (args.job_id != null) {
    const jobId = safeString(args.job_id, 128)
    if (!jobId) return false
    meta.jobId = jobId
  }
  if (args.base_ref != null) {
    const baseRef = safeString(args.base_ref, 256)
    if (!baseRef) return false
    meta.baseRef = baseRef
  }
  if (args.target_branch != null) {
    const targetBranch = safeString(args.target_branch, 256)
    if (!targetBranch) return false
    meta.targetBranch = targetBranch
  }
  if (args.cleanup_policy != null) {
    const cleanupPolicy = safeString(args.cleanup_policy, 64)
    if (!cleanupPolicy) return false
    meta.cleanupPolicy = cleanupPolicy
  }
  return Object.keys(meta).length ? meta : undefined
}

function safeString(value: unknown, maxLen: number): string | null {
  if (typeof value !== 'string') return null
  const s = value.trim()
  if (!s || s.length > maxLen || /[\r\n]/.test(s)) return null
  return s
}

function safeStringList(value: unknown, re: RegExp): string[] | null {
  if (!Array.isArray(value) || value.length > 32) return null
  const out: string[] = []
  for (const item of value) {
    if (typeof item !== 'string') return null
    const s = item.trim()
    if (!re.test(s) || /[\r\n]/.test(s)) return null
    if (!out.includes(s)) out.push(s)
  }
  return out
}

function policyForLauncher(policy: LaunchPolicy): Record<string, unknown> {
  return {
    ...(policy.allowWrite !== undefined ? { allow_write: policy.allowWrite } : {}),
    ...(policy.sandbox ? { sandbox: policy.sandbox } : {}),
    ...(policy.effort ? { effort: policy.effort } : {}),
    ...(policy.model ? { model: policy.model } : {}),
    ...(policy.turnTimeoutMs ? { turn_timeout_ms: policy.turnTimeoutMs } : {}),
    ...(policy.roleScopes?.length ? { role_scopes: policy.roleScopes } : {}),
    ...(policy.writeRequesters?.length ? { write_requesters: policy.writeRequesters } : {}),
  }
}

function policyForResponse(policy: LaunchPolicy): Record<string, unknown> {
  return policyForLauncher(policy)
}

function policyEnv(
  policy: LaunchPolicy | undefined,
  _parentAgentId: string,
  baseEnv: Record<string, string | undefined>,
  codexPolicy?: CodexPolicySelection,
): Record<string, string | undefined> {
  if (!policy) return {}
  const out: Record<string, string | undefined> = {}
  if (policy.allowWrite !== undefined) out.CODEX_GW_ALLOW_WRITE = policy.allowWrite ? '1' : '0'
  if (policy.sandbox) {
    const logicalHost = baseEnv.A2A_LOGICAL_HOST ?? process.env.A2A_LOGICAL_HOST
    const defaultSandbox = baseEnv.CODEX_GW_CODEX_SANDBOX ?? process.env.CODEX_GW_CODEX_SANDBOX
    out.CODEX_GW_CODEX_SANDBOX = resolveLaunchedCodexSandbox(policy.sandbox, defaultSandbox, logicalHost)
    const workspaceWriteSandbox = resolveLaunchedWorkspaceWriteCodexSandbox(
      !!policy.allowWrite,
      policy.sandbox,
      baseEnv.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX ?? process.env.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX,
      logicalHost,
      defaultSandbox,
    )
    if (policy.allowWrite && workspaceWriteSandbox) out.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX = workspaceWriteSandbox
  }
  if (policy.effort) out.CODEX_GW_EFFORT = policy.effort
  if (policy.model) out.CODEX_GW_MODEL = policy.model
  if (codexPolicy) {
    out.CODEX_GW_REQUESTED_MODEL = codexPolicy.requested.model
    out.CODEX_GW_REQUESTED_EFFORT = codexPolicy.requested.effort
    out.CODEX_GW_EFFECTIVE_MODEL = codexPolicy.effective.model
    out.CODEX_GW_EFFECTIVE_EFFORT = codexPolicy.effective.effort
    out.CODEX_CLI_VERSION = codexPolicy.cli.version
    out.CODEX_GW_CATALOG_SOURCE = codexPolicy.catalog.source
    if (codexPolicy.safeguards?.ultra) {
      out.CODEX_GW_ULTRA_MAX_THREADS = String(codexPolicy.safeguards.ultra.maxThreads)
      out.CODEX_GW_ULTRA_MAX_DEPTH = String(codexPolicy.safeguards.ultra.maxDepth)
      out.CODEX_GW_ULTRA_JOB_MAX_RUNTIME_SECONDS = String(codexPolicy.safeguards.ultra.jobMaxRuntimeSeconds)
      out.CODEX_GW_ULTRA_MAX_TURN_TIMEOUT_MS = String(codexPolicy.safeguards.ultra.maxTurnTimeoutMs)
    }
  }
  if (policy.turnTimeoutMs) out.CODEX_GW_TURN_TIMEOUT_MS = String(policy.turnTimeoutMs)
  if (policy.roleScopes?.length) out.A2A_REQUESTED_ROLE_SCOPES = JSON.stringify(policy.roleScopes)
  if (policy.allowWrite) {
    out.RUNTIME_CONFIG_LEGACY_SOURCE_FILE = runtimeConfigLegacySourceRef({
      RUNTIME_CONFIG_LEGACY_SOURCE_FILE: baseEnv.RUNTIME_CONFIG_LEGACY_SOURCE_FILE
        ?? process.env.RUNTIME_CONFIG_LEGACY_SOURCE_FILE,
    })
  }
  return out
}

function parseMode(value: unknown, fallback: LaunchMode): LaunchMode {
  return value === 'webhook' || value === 'shim' ? value : fallback
}

function slugPart(value: unknown, fallback: string): string {
  if (typeof value !== 'string') return fallback
  const s = trimDashes(value.toLowerCase().replace(/[^a-z0-9]+/g, '-')).slice(0, 24)
  return trimDashes(s) || fallback
}

function trimDashes(s: string): string {
  return s.replace(/^-+|-+$/g, '')
}

async function defaultSpawn(cmd: string[], opts: { env: Record<string, string | undefined>; timeoutMs: number }): Promise<SpawnResult> {
  const proc = Bun.spawn(cmd, { stdout: 'pipe', stderr: 'pipe', env: opts.env })
  let timedOut = false
  const timer = setTimeout(() => {
    timedOut = true
    try { proc.kill() } catch {}
  }, opts.timeoutMs)
  try {
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ])
    return { exitCode, stdout, stderr, timedOut }
  } finally {
    clearTimeout(timer)
  }
}

// parse the `A2A_LAUNCH_RESULT {json}` line a2a-launch.sh emits on stdout, carrying the agent's
// registered launch cwd (worktree_path/cwd). Returns null when absent/unparseable so the caller simply
// omits the cwd fields (no throw). Exported for unit tests.
export function parseLaunchResultMarker(stdout: string | undefined): { worktree_path?: string; cwd?: string; session?: string; worktree?: boolean } | null {
  if (typeof stdout !== 'string' || !stdout) return null
  const m = /^A2A_LAUNCH_RESULT[ \t]+(\{.*\})[ \t]*$/m.exec(stdout)
  if (!m) return null
  try {
    const parsed = JSON.parse(m[1])
    return parsed && typeof parsed === 'object' ? parsed : null
  } catch {
    return null
  }
}

function stripSlash(s: string): string {
  return s.replace(/\/+$/, '')
}

function trimText(s: string): string {
  const trimmed = s.trim()
  return trimmed.length <= 4000 ? trimmed : `${trimmed.slice(0, 4000)}...[truncated]`
}

function errMsg(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}
