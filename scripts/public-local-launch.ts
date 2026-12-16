#!/usr/bin/env bun
import { openLiveConfig } from '../src/runtime/live_config_bootstrap.ts'
import { readPublicLocalStack, type PublicLocalStack } from '../src/runtime/public_local_stack.ts'
import { createFileLaunchCreatorAssertion } from '../src/launch/launcher_creator_assertion.ts'
import { launcherSecretToken } from '../src/launch/launcher_secret.ts'
import { readPublicSecretFile } from '../src/runtime/public_peer_runtime.ts'

// Launcher protocol error codes raised before launch admission. Only these, with
// HTTP 401, mean "creator key not enrolled yet"; every other failure is final.
const ENROLLMENT_PENDING_ERRORS = new Set(['creator_assertion_unknown_principal', 'creator_assertion_registry_unavailable'])
// Bun and Node expose different names for the same socket refusal.
const CONNECTION_REFUSED_CODES = new Set(['ConnectionRefused', 'ECONNREFUSED'])
// Launcher status protocol values: 'ready' means the launched peer joined presence within
// the launcher's presence wait; a dry run plans without launching and reports 'planned'.
const READY_STATUS = 'ready'
const DRY_RUN_STATUS = 'planned'

type LaunchAttempt = { launched: true; agentId?: string } | { launched: false; reason: string }
type LaunchBody = { ok?: boolean; agent_id?: string; error?: string; status?: string }

/** The helper executes inside the launcher; host CLI paths are a different namespace. */
export function publicLaunchFiles(config: PublicLocalStack) {
  return config.launch.containerFiles
}

/** Milliseconds left in the signed startup window that began at `started`. */
function startupRemainingMs(config: PublicLocalStack, started: number) {
  return config.launch.startupTimeoutMs - (performance.now() - started)
}

/**
 * Bound for one launch request. The startup deadline decides only whether an
 * attempt starts: an attempt in flight ends with its own response, so a refusal
 * or enrollment error is always classified. The request keeps its configured
 * timeout and never outlives the helper's command deadline.
 */
export function launchRequestTimeoutMs(config: PublicLocalStack, started: number) {
  return Math.ceil(Math.min(config.requestTimeoutMs, config.commandTimeoutMs - (performance.now() - started)))
}

/**
 * Map one launcher response to success, a retryable enrollment state or a final error.
 * Admission alone is not success: an admitted launch whose peer is not ready fails as
 * `public_local_launch_not_ready:<status>` without a retry, at any time in the startup window.
 */
export function classifyLaunchResponse(status: number, body: LaunchBody, dryRun = false): LaunchAttempt {
  if (status >= 200 && status < 300 && body.ok) {
    if (body.status !== (dryRun ? DRY_RUN_STATUS : READY_STATUS)) throw new Error(`public_local_launch_not_ready:${body.status ?? 'unknown'}`)
    return { launched: true, agentId: body.agent_id }
  }
  if (status === 401 && ENROLLMENT_PENDING_ERRORS.has(body.error ?? '')) return { launched: false, reason: body.error! }
  throw new Error(`public_local_launch_failed:${body.error ?? status}`)
}

function startupTimeout(reason: string) {
  return new Error(`public_local_launch_startup_timeout:${reason}`)
}

/** POST one signed launch request; only a refused socket proves the launcher saw nothing. */
async function postLaunch(config: PublicLocalStack, body: Record<string, unknown>, token: string, started: number): Promise<LaunchAttempt> {
  let response: Response
  try {
    response = await fetch(new URL('/v1/agents/codex', config.launch.launcherUrl), {
      method: 'POST', headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(launchRequestTimeoutMs(config, started)),
    })
  } catch (error) {
    // A timeout/reset can occur after admission, so propagate it instead of
    // risking a duplicate launch.
    if (!CONNECTION_REFUSED_CODES.has((error as { code?: string })?.code ?? '')) throw error
    return { launched: false, reason: 'listener_unavailable' }
  }
  // Signed requests cannot carry dry_run; only an explicit planning request expects 'planned'.
  return classifyLaunchResponse(response.status, await response.json() as LaunchBody, body.dry_run === true)
}

/** Launch after bounded listener/enrollment startup, rereading the signed plane on each attempt. */
export async function launchPublicLocalPeer(readConfiguration: () => Promise<PublicLocalStack>) {
  const started = performance.now()
  let lastFailure = 'listener_unavailable'
  while (true) {
    const config = await readConfiguration()
    if (startupRemainingMs(config, started) <= 0) throw startupTimeout(lastFailure)
    const files = publicLaunchFiles(config)
    readPublicSecretFile(files.creatorIdentityFile)
    const payload = { ...config.launch.request }
    // Every attempt signs the current request and key with a new nonce; retries
    // must never reuse a consumed or expired assertion after live rotation.
    const assertion = await createFileLaunchCreatorAssertion(payload, {
      principalId: payload.created_by,
      signingKeyPath: files.creatorIdentityFile,
      maxAgeMs: config.launch.assertionAgeMs,
    })
    if (!assertion) throw new Error('public_local_launch_signer_unavailable')
    const token = launcherSecretToken({ A2A_LAUNCHER_TOKEN_FILE: files.launcherAccessFile })
    if (startupRemainingMs(config, started) <= 0) throw startupTimeout(lastFailure)
    const attempt = await postLaunch(config, { ...payload, creator_assertion: assertion }, token, started)
    if (attempt.launched) return { ok: true, agent_id: attempt.agentId }
    lastFailure = attempt.reason
    const next = await readConfiguration()
    const waitRemaining = startupRemainingMs(next, started)
    if (waitRemaining <= 0) throw startupTimeout(lastFailure)
    await Bun.sleep(Math.min(next.launch.startupPollMs, waitRemaining))
  }
}

if (import.meta.main) {
  const bootstrap = process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE
  if (!bootstrap) throw new Error('public_local_bootstrap_file_required')
  const consumer = openLiveConfig(bootstrap)
  try {
    console.log(JSON.stringify(await launchPublicLocalPeer(() => readPublicLocalStack(consumer.resolver, consumer.requesterId))))
  } finally { consumer.close() }
}
