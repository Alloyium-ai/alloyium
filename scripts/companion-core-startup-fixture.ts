#!/usr/bin/env bun
import { waitForFixtureRevision } from '../tests/fixtures/companion_revision_wait.ts'
import { tunnelShimSettingsSchema } from '../src/companion/tunnel_shim_config.ts'
import { checkDedicatedDirectAdmission } from './companion-core-direct-fixture.ts'
import { FIXTURE_CAPTURE_WRITE_ERROR, fixtureDispatchEvidence, fixturePolicyEvidence, fixtureReplyFrame, isCoreToolRefusal,
  isShimConfigRefusal, readFixtureCapture } from '../tests/fixtures/companion_rpc_evidence.ts'
import { openCompanionCoreReader } from '../src/companion/companion_core_runtime_config.ts'
// Execute the actual core entrypoint and compiled stdio/Rust shim in a network-none fixture namespace.
import { hostname } from 'node:os'
import { readdir, readFile, mkdir, rename, writeFile, stat, unlink } from 'node:fs/promises'
import { RedisClient } from 'bun'
import { dedicatedSettings, dedicatedPolicy, dedicatedEnrollment, fixtureRoot, fixtureSocket, fixtureSource, fixtureShimTiming } from '../tests/fixtures/companion_core_fixture.ts'
import { projectClientSettings } from '../src/companion/companion_runtime_config.ts'
import { containerCoreBootstrap, containerCoreEnv, openContainerCore, writeCoreTunnelBootstrap } from '../src/companion/companion_container.ts'
import { FileProjectionConsumerStateStore } from '../src/runtime/runtime_config_consumer.ts'
import { emptyRuntimeConfigSnapshot, validateRuntimeConfigSnapshot } from '../src/runtime/runtime_config_plane.ts'
import { Ed25519ProjectionSigner, Ed25519ProjectionVerifier, RedisRuntimeConfigProjection, parsePointer, runtimeConfigActiveKey } from '../src/runtime/runtime_config_projection.ts'
import { signSourceObservation, sourceObservationKey } from '../src/runtime/runtime_config_source_observation.ts'
import { publicFingerprint, sha256, tunnelEnrollmentKey } from '../src/companion/tunnel_policy.ts'
import { connect } from 'nats'
import { DEPLOYMENT_DEFINITIONS, resolveDeploymentContract, ensureNatsDeploymentSentinel, ensureRedisDeploymentSentinel } from '../deployment_contract.ts'
import { readLifecycle, writeLifecycle, requestDrain } from '../src/companion/companion_lifecycle.ts'
import { checkScopedSender } from './companion-send-startup-fixture.ts'
import { openService } from '../src/companion/companion_service.ts'
import { renderClientProfile } from '../src/companion/companion_runtime_config.ts'
import { renderContainerCompose } from '../src/companion/companion_container.ts'
import { checkDurableReceiver } from './companion-receiver-startup-fixture.ts'

const assert = (value: unknown, code: string) => { if (!value) throw new Error(code) }
// A core start runs two flock processes and writes one synced owner record before it serves. A loaded runner needs
// more than five seconds for that start (task 43206). The bounds only limit a wait that fails.
async function waitFor(check: () => Promise<boolean>, code: string, timeout = 20000): Promise<void> {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) { if (await check()) return; await Bun.sleep(25) }
  throw new Error(code)
}
async function bounded<T>(promise: Promise<T>, code: string, ms = 20000): Promise<T> {
  let timer: ReturnType<typeof setTimeout>
  try { return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(code)), ms) })]) }
  finally { clearTimeout(timer!) }
}
async function privateFile(path: string, content: string): Promise<void> {
  await mkdir(path.slice(0, path.lastIndexOf('/')), { recursive: true, mode: 0o700 }); await writeFile(path, content, { mode: 0o600 })
}
async function keypair() {
  const keys = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']) as CryptoKeyPair
  return { keys, publicKey: Buffer.from(await crypto.subtle.exportKey('raw', keys.publicKey)).toString('base64'),
    seed: Buffer.from(await crypto.subtle.exportKey('pkcs8', keys.privateKey)).subarray(-32).toString('base64') }
}
async function bootstrap(role: 'core' | 'peer', trust: string): Promise<Record<string, string>> {
  const root = `${fixtureRoot}/${role}`
  const references = { trust_file: `${root}/trust.json`, state_file: `${root}/state.json`, state_key_file: `${root}/state.key`,
    anchor_file: `${root}/anchor.json`, anchor_key_file: `${root}/anchor.key` }
  await privateFile(references.trust_file, trust)
  await new FileProjectionConsumerStateStore(references.state_file, references.state_key_file, {
    anchorPath: references.anchor_file, anchorKeyPath: references.anchor_key_file, allowBootstrap: false }).enroll({ create: true })
  return references
}
function rpc(child: ReturnType<typeof Bun.spawn>) {
  let sequence = 0, text = '', ended = false
  const pending = new Map<number, { resolve(v: any): void; reject(e: Error): void }>()
  void (async () => { try { for await (const bytes of child.stdout as ReadableStream<Uint8Array>) {
    text += new TextDecoder().decode(bytes)
    while (text.includes('\n')) {
      const newline = text.indexOf('\n'), line = text.slice(0, newline); text = text.slice(newline + 1)
      if (!line.trim()) continue
      const value = JSON.parse(line), request = pending.get(value.id)
      if (request) { pending.delete(value.id); request.resolve(value) }
    }
  } } finally { ended = true; for (const value of pending.values()) value.reject(new Error('fixture_stdio_closed')) } })()
  return async (method: string, params: unknown) => {
    assert(!ended, 'fixture_stdio_ended')
    const id = ++sequence
    const result = new Promise<any>((resolve, reject) => pending.set(id, { resolve, reject }))
    ;(child.stdin as any).write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`)
    await (child.stdin as any).flush()
    return bounded(result, 'fixture_rpc_timeout')
  }
}

async function fixtureEvents(name: string): Promise<any[]> {
  return readFixtureCapture(() => readFile(`/fixture-output/${name}.jsonl`, 'utf8'), name === 'dispatch-observed' ? 'dispatch' : 'policy')
}

async function fixtureCaptureHealthy(): Promise<boolean> {
  try { return !(await readFile('/fixture-output/core.err', 'utf8')).includes(FIXTURE_CAPTURE_WRITE_ERROR) }
  catch { return false }
}

async function main(): Promise<void> {
  // This check runs before any connection. The helper has only loopback, no host networking or LAN route.
  assert(process.env.COMPANION_TEST_STARTUP_FIXTURE === '1', 'fixture_explicit_opt_in_required')
  assert(JSON.stringify((await readdir('/sys/class/net')).sort()) === '["lo"]', 'fixture_network_none_required')
  assert((await readFile('/proc/net/route', 'utf8')).trim().split('\n').length === 1, 'fixture_external_route_refused')
  assert(process.getuid?.() === 1000 && process.getgid?.() === 1000, 'fixture_nonroot_required')
  assert(hostname() === 'nodeb', 'fixture_physical_hostname_required')
  const status = await readFile('/proc/self/status', 'utf8')
  assert(/^NoNewPrivs:\s+1$/m.test(status), 'fixture_no_new_privileges_required')
  for (const kind of ['CapEff', 'CapPrm', 'CapInh', 'CapBnd', 'CapAmb']) assert(new RegExp(`^${kind}:\\s+0+$`, 'm').test(status), 'fixture_capability_not_dropped')
  const profile = dedicatedSettings(), peer = await keypair(), coreKey = await keypair(), projectionKey = await keypair()
  const policy = dedicatedPolicy(sha256(Buffer.from(peer.publicKey, 'base64'))), enrollment = dedicatedEnrollment(sha256(Buffer.from(peer.publicKey, 'base64')))
  const signer = new Ed25519ProjectionSigner('fixture-projector', projectionKey.keys.privateKey)
  const verifier = new Ed25519ProjectionVerifier(new Map([['fixture-projector', projectionKey.keys.publicKey]]))
  const trust = JSON.stringify({ schema: 'alloyium.runtime-config.trust.v1', projection_writers: { 'fixture-projector': projectionKey.publicKey },
    admin_issuers: {}, admin_max_clock_skew_ms: 0 })
  for (const path of ['core/scratch', 'peer', 'audit', 'client/scratch', 'state/client', 'state/core']) await mkdir(`${fixtureRoot}/${path}`, { recursive: true, mode: 0o700 })
  await mkdir(fixtureSocket, { recursive: true, mode: 0o700 })
  const own = await bootstrap('core', trust), consumer = await bootstrap('peer', trust)
  await privateFile(`${fixtureRoot}/core/signing.seed`, coreKey.seed)
  await privateFile(`${fixtureRoot}/peer/signing.seed`, peer.seed)
  await privateFile(`${fixtureRoot}/core/bootstrap.json`, JSON.stringify({ redis_url: DEPLOYMENT_DEFINITIONS.dev.redisUrl,
    deployment_id: 'dev', requester_id: profile.core.agent_id, ...own }))
  await privateFile(`${fixtureRoot}/peer/bootstrap.json`, JSON.stringify({ schema: 'alloyium.mcp.tunnel.bootstrap.v1',
    redis_url: DEPLOYMENT_DEFINITIONS.dev.redisUrl, deployment_id: 'dev', subject: profile.peer_id,
    capsule_file: `${fixtureRoot}/peer/capsule.json`, source_observation_required: true, ...consumer }))
  await privateFile(`${fixtureRoot}/core/container-bootstrap.json`, JSON.stringify(containerCoreBootstrap(profile)))
  await privateFile(`${fixtureRoot}/audit/digest-key.json`, JSON.stringify({ schema: 'alloyium.mcp.tunnel.audit-key.v1',
    key_id: 'fixture-audit', key_b64: Buffer.alloc(32, 7).toString('base64') }))
  await privateFile(profile.control_plane.access_file, 'fixture-runtime-reference')
  const manifestSha = sha256(await Bun.file(`${profile.package_dir}/install-manifest.json`).bytes())
  const serviceBootstrap = `${fixtureRoot}/client/service-bootstrap.json`
  await privateFile(serviceBootstrap, JSON.stringify({ schema: 'alloyium.companion.service-bootstrap.v1',
    package_dir: profile.package_dir, manifest_sha256: manifestSha, tunnel_bootstrap_file: profile.bootstrap_file }))
  const binary = `${profile.package_dir}/bin/a2a-shim`, redis = new RedisClient(DEPLOYMENT_DEFINITIONS.dev.redisUrl)
  const publisher = new RedisRuntimeConfigProjection(redis, 'dev', signer, verifier)
  let revision = 0, lastSnapshot: any
  // Publish the signed pointer and snapshot. Until observe() runs, the pointer leads the signed source observation.
  const project = async (mutation: (snapshot: any) => void = () => {}) => {
    const committed = new Date(Date.now() - 360000).toISOString()
    const snapshot = emptyRuntimeConfigSnapshot('dev', { actor_id: 'fixture', reason: 'isolated actual core startup', recorded_at: committed },
      { freshness: { authorization_stale_after_ms: 300000, configuration_stale_after_ms: 600000 }, project_registry_mode: 'store' })
    snapshot.parent_revision = revision || null; snapshot.revision = revision + 1
    const entry = (entry_id: string, key: string, value: unknown) => ({ entry_id, key, value, subject_pattern: profile.peer_id,
      target_pattern: profile.peer_id, provenance: { actor_id: 'fixture', reason: 'isolated actual core startup', recorded_at: committed } })
    snapshot.config = [entry('client', 'mcp.tunnel.client', projectClientSettings(profile)), entry('policy', 'mcp.tunnel.policy', structuredClone(policy)),
      entry('shim', 'mcp.tunnel.shim', { schema: 'alloyium.mcp.tunnel.shim.v1', core_sock: `${fixtureSocket}/core.sock`,
        access_file: `${fixtureRoot}/peer/signing.seed`, subscriptions: DEPLOYMENT_DEFINITIONS.dev.silentSubsKey, lease_ms: fixtureShimTiming.lease_ms,
        artifact: { path: `alloyium:companion:${publicFingerprint(fixtureSource)}`, sha256_fingerprint: publicFingerprint(sha256(await Bun.file(binary).bytes())), max_bytes: 16777216 },
        timers: { hello_timeout_ms: 1000, request_timeout_ms: 1000, mcp_request_timeout_ms: 2000, connect_timeout_ms: 1000,
          reconnect_min_ms: 100, reconnect_max_ms: 250, ping_interval_ms: 1000, inbox_wait_grace_ms: 100, inbox_wait_max_ms: 1000 },
        limits: { poll_ms: fixtureShimTiming.poll_ms, stdin_queue: 8, uds_queue: 8, max_pending: 8, max_message_bytes: 65536, max_header_bytes: 4096, reconnect_attempts: 2 },
        proto: { protocol_version: '1.0.14', a2a: { min: 1, max: 1 }, features: [], app: { name: 'companion-fixture', version: '12620' } } })]
    mutation(snapshot)
    assert(validateRuntimeConfigSnapshot(snapshot).length === 0, 'fixture_snapshot_invalid')
    await publisher.publish(snapshot, snapshot.parent_revision)
    revision = snapshot.revision
    lastSnapshot = snapshot
  }
  const observe = async () => { await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now(), signer)) }
  const publish = async (mutation: (snapshot: any) => void = () => {}) => { await project(mutation); await observe() }
  // The stdio bridge rewrites this capsule on each refresh. A failed refresh read writes a revoked capsule.
  const capsuleFile = `${fixtureRoot}/peer/capsule.json`
  const waitForApplied = (expected: number | null, code: string) => {
    const entry = lastSnapshot.config.find((entry: any) => entry.key === 'mcp.tunnel.shim')
    const settings = tunnelShimSettingsSchema.parse(entry?.value)
    return waitForFixtureRevision(capsuleFile, expected, settings.lease_ms, code, settings.limits.poll_ms)
  }
  const env = { PATH: '/usr/local/bin:/usr/bin:/bin', ...DEPLOYMENT_DEFINITIONS.dev.namespace,
    COMPANION_SOURCE_SHA: fixtureSource, NODE_EXTRA_CA_CERTS: '/fixture-output/callback.crt' }
  let processCore: ReturnType<typeof Bun.spawn> | undefined, shim: ReturnType<typeof Bun.spawn> | undefined
  const start = () => Bun.spawn(['bun', '--preload', '/app/tests/fixtures/companion_capture_preload.ts', '/app/scripts/companion-core.ts', `${fixtureRoot}/core/container-bootstrap.json`],
    { env, stdin: 'ignore', stdout: Bun.file('/fixture-output/core.log'), stderr: Bun.file('/fixture-output/core.err') })
  const captureExtra = async (phase: string, call: ReturnType<typeof rpc>, refused: (reply: any) => boolean = isCoreToolRefusal) => {
    const before = await fixtureEvents('dispatch-observed')
    const reply = await call('tools/call', { name: 'a2a_send', arguments: {} })
    const pointer = await parsePointer(await redis.get(runtimeConfigActiveKey('dev')) ?? '', 'dev', verifier)
    const evidence = { phase, requested_tool: 'a2a_send', expected_revision: lastSnapshot.revision,
      reply: fixtureReplyFrame(reply), ...fixturePolicyEvidence(pointer, await fixtureEvents('policy-observed')),
      dispatch: fixtureDispatchEvidence(before, await fixtureEvents('dispatch-observed'), !await fixtureCaptureHealthy()) }
    await privateFile(`/fixture-output/extra-tool-${phase}.json`, JSON.stringify(evidence, null, 2))
    if (!refused(reply)) console.error(`fixture_rpc_failure_evidence:${JSON.stringify(evidence)}`)
    return { reply, evidence }
  }
  try {
    await redis.send('FLUSHDB', []) // This command is gated by network-none and explicit opt-in above.
    // The fixture owns this isolated surrogate bus. The candidate receives existing markers and no bootstrap privilege.
    const setupContract = resolveDeploymentContract({ ...DEPLOYMENT_DEFINITIONS.dev.namespace,
      ALLOYIUM_CONTRACT_REQUIRED: '1', ALLOYIUM_DEPLOYMENT_ID: 'dev', ALLOYIUM_BUS_ID: DEPLOYMENT_DEFINITIONS.dev.busId,
      ALLOYIUM_HOST_ID: 'nodea', NATS_URL: DEPLOYMENT_DEFINITIONS.dev.natsUrl, REDIS_URL: DEPLOYMENT_DEFINITIONS.dev.redisUrl })!
    const setupNats = await connect({ servers: DEPLOYMENT_DEFINITIONS.dev.natsUrl })
    try {
      await ensureNatsDeploymentSentinel(setupNats, setupContract, { bootstrapIfMissing: true })
      const manager = await setupNats.jetstreamManager()
      await manager.streams.add({ name: DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_STREAM,
        subjects: [`${DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_SUBJECT_PREFIX}>`], storage: 'file', retention: 'limits',
        discard: 'old', max_bytes: 2097152, max_msg_size: 65536, max_msgs: 1000 } as any)
    }
    finally { await setupNats.close() }
    await ensureRedisDeploymentSentinel(redis, setupContract, { bootstrapIfMissing: true })
    assert(!('ALLOYIUM_BUS_SENTINEL_BOOTSTRAP' in env), 'fixture_candidate_bootstrap_privilege_refused')

    await redis.set(enrollment.public_registry_key, peer.publicKey)
    await redis.set(tunnelEnrollmentKey(profile.peer_id), JSON.stringify(enrollment))
    await redis.set('alloyium:a2a:presence:allowed', JSON.stringify({ version: 'fixture', last_seen: Date.now() }))
    await publish()
    try {
      await openContainerCore(`${fixtureRoot}/core/container-bootstrap.json`, env)
      console.log('fixture_core_private_preflight_ok')
      const config = containerCoreBootstrap(profile)
      await writeCoreTunnelBootstrap(config)
      const reader = await openCompanionCoreReader(config)
      try { await reader.read(); console.log('fixture_core_signed_reader_ok') } finally { reader.close() }
    } catch (error) { throw new Error(`fixture_preflight_${error instanceof Error ? error.message : 'unknown'}`) }
    const directReader = await openCompanionCoreReader(containerCoreBootstrap(profile))
    Object.assign(process.env, containerCoreEnv(containerCoreBootstrap(profile)))
    await checkDedicatedDirectAdmission(directReader, redis, `${fixtureRoot}/peer/signing.seed`,
      async () => { await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now(), signer)) },
      async () => { await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now() - 300001, signer)) },
      async () => { await redis.del(sourceObservationKey('dev')) })
    const expiredProofFile = '/fixture-output/expired-observation.json'
    const checkCleanup = async (mode: string) => {
      await privateFile(expiredProofFile, await signSourceObservation(lastSnapshot, Date.now() - 300001, signer))
      await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now(), signer))
      const child = Bun.spawn(['bun', '/app/scripts/companion-core-failure-fixture.ts', `${fixtureRoot}/core/container-bootstrap.json`, mode, expiredProofFile],
        { env: { ...env, COMPANION_TEST_STARTUP_FIXTURE: '1' }, stdin: 'ignore', stdout: 'pipe', stderr: Bun.file(`/fixture-output/cleanup-${mode}.err`) })
      const output = new Response(child.stdout).text()
      try {
        assert(await bounded(child.exited, `fixture_cleanup_${mode}_child_did_not_exit`) === 1, 'fixture_cleanup_child_exit')
        const evidence = (await output).trim().split('\n').find(line => line.startsWith('{"cleanup_mode"'))
        assert(evidence, `fixture_cleanup_${mode}_not_verified`)
        console.log(evidence)
      } finally {
        if (child.exitCode === null) child.kill('SIGKILL')
        await privateFile(`/fixture-output/cleanup-${mode}.out`, await output)
      }
    }
    for (const mode of ['expired-socket', 'expired-mount', 'binding', 'uid', 'occupied', 'attach-before', 'attach-after', 'close-error']) {
      if (mode === 'occupied') await privateFile(`${fixtureSocket}/core.sock`, 'occupied fixture file')
      await checkCleanup(mode)
      if (mode === 'occupied') await unlink(`${fixtureSocket}/core.sock`)
    }
    await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now(), signer))
    await redis.del(sourceObservationKey('dev'))
    processCore = start()
    assert(await bounded(processCore.exited, 'fixture_boot_source_timeout') !== 0, 'fixture_boot_without_source')
    assert(await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === null, 'fixture_boot_source_latched')
    await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now(), signer))
    processCore = start()
    await waitFor(async () => await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'running', 'fixture_core_not_running')
    assert((await stat(`${fixtureSocket}/core.sock`)).isSocket(), 'fixture_uds_not_served')
    shim = Bun.spawn([`${profile.package_dir}/bin/tunnel-stdio`, '--bootstrap', `${fixtureRoot}/peer/bootstrap.json`,
      '--lifecycle-file', profile.lifecycle_file], { env: { PATH: env.PATH }, stdin: 'pipe', stdout: 'pipe', stderr: Bun.file('/fixture-output/shim.err') })
    const call = rpc(shim)
    const initialized = await call('initialize', { protocolVersion: '2024-11-05', clientInfo: { name: 'fixture', version: '1' }, capabilities: {} })
    assert(initialized.result?.serverInfo, 'fixture_initialize_failed')
    const catalog = await call('tools/list', {})
    assert(catalog.result.tools.map((tool: any) => tool.name).sort().join(',') === 'a2a_peer_capabilities,a2a_peer_detail,a2a_peers', 'fixture_catalog_scope')
    for (const name of ['a2a_peers', 'a2a_peer_detail', 'a2a_peer_capabilities']) {
      const result = await call('tools/call', { name, arguments: name === 'a2a_peers' ? {} : { agent_id: 'allowed' } })
      assert(!result.result?.isError && !result.error, 'fixture_peer_read_failed')
    }
    const extra = await captureExtra('initial', call)
    assert(isCoreToolRefusal(extra.reply), 'fixture_extra_tool_admitted')
    assert(extra.evidence.dispatch.probe_live && extra.evidence.dispatch.send_dispatch_delta === 0, 'fixture_extra_dispatch_unverified')
    await checkScopedSender(redis, policy, profile, peer.publicKey, call, async transportOverride => {
      await publish(snapshot => {
        if (transportOverride === null) delete snapshot.config[0].value.core.transport_limits
        else if (transportOverride) snapshot.config[0].value.core.transport_limits = transportOverride
      })
      await waitForApplied(lastSnapshot.revision, 'fixture_sender_revision_not_applied')
    }, async input => {
      const write = async (message: unknown) => {
        ;(shim!.stdin as any).write(`${JSON.stringify(message)}\n`); await (shim!.stdin as any).flush()
      }
      const observed = async (state: string) => (await readFile('/fixture-output/cancellation-observed.jsonl', 'utf8').catch(() => ''))
        .trim().split('\n').some(line => line && JSON.parse(line).state === state)
      await write({ jsonrpc: '2.0', id: 10000, method: 'tools/call', params: { name: 'a2a_send', arguments: input } })
      await waitFor(() => observed('signed-and-held'), 'fixture_cancel_signer_not_held')
      await write({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 10000, reason: 'Cancel the fixture send.' } })
      await waitFor(() => observed('sdk-aborted'), 'fixture_cancel_sdk_signal_not_aborted')
      await privateFile('/fixture-output/release-signer', 'release')
      await waitFor(() => observed('guard-settled'), 'fixture_cancel_guard_not_settled')
    }, async denied => {
      if (denied) {
        let refused = false
        try { await openService(serviceBootstrap, true, 'client') }
        catch (error) { refused = error instanceof Error && error.message === 'companion_initial_scope' }
        assert(refused, 'fixture_client_optional_surface_not_denied'); return
      }
      const service = await openService(serviceBootstrap, true, 'client')
      assert(service.selection.enabled === policy.enabled, 'fixture_client_startup_sender_selection')
      assert(renderClientProfile(service.selection.settings).profile.includes('/bin/tunnel-stdio'), 'fixture_enabled_sender_renderer')
      if (!service.selection.enabled) {
        const manifest = service.manifest
        if (manifest.schema !== 'alloyium.companion.install.v1') throw new Error('fixture_registry_required')
        const compose = renderContainerCompose(service.selection, manifest, { schema: 'alloyium.companion.compose-completion.v1',
          source_sha: profile.source_sha, core_source_sha: profile.source_sha, client_source_sha: profile.source_sha,
          install_manifest_sha256: manifestSha, service_archive_sha256: manifest.service_archive.sha256,
          core_image: manifest.core_image, client_image: `forge.example.invalid/sample-owner/companion-client@sha256:${'b'.repeat(64)}`,
          upstream_version: 'v0.0.16', released: true }, manifestSha)
        assert(compose.includes('read_only: true') && !compose.includes('A2A_MAX_SEND_BYTES'), 'fixture_sender_compose_renderer')
      }
    }, async fresh => {
      await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, fresh ? Date.now() : Date.now() - 300001, signer))
      await waitForApplied(fresh ? lastSnapshot.revision : null, 'fixture_capacity_source_state')
    })
    policy.tools.push({ name: 'a2a_send' }); await project()
    // Source lag: the pointer leads the signed source observation. The bridge must revoke the capsule, and the Rust
    // shim must refuse the call itself, so nothing reaches the core.
    await waitForApplied(null, 'fixture_source_lag_not_revoked')
    const lagged = await captureExtra('source-lag', call, isShimConfigRefusal)
    assert(isShimConfigRefusal(lagged.reply), 'fixture_source_lag_admitted')
    assert(lagged.evidence.dispatch.probe_live && lagged.evidence.dispatch.send_dispatch_delta === 0, 'fixture_source_lag_dispatch_unverified')
    await observe()
    // Probe the core only after the bridge applies the new revision. A bridge refresh that overlaps a publish revokes
    // the capsule until its next poll, and a probe in that window gets the shim refusal, not the core refusal.
    await waitForApplied(lastSnapshot.revision, 'fixture_client_revision_not_applied')
    const expanded = await call('tools/list', {})
    assert(expanded.error || expanded.result?.tools?.length === 0, 'fixture_live_scope_expanded')
    const liveExtra = await captureExtra('live', call)
    assert(isCoreToolRefusal(liveExtra.reply), 'fixture_live_extra_tool_admitted')
    assert(liveExtra.evidence.dispatch.probe_live && liveExtra.evidence.dispatch.send_dispatch_delta === 0, 'fixture_live_extra_dispatch_unverified')
    policy.tools = policy.tools.filter(tool => tool.name !== 'a2a_send'); await publish()
    // Copy an applied capsule. A revoked copy would make the foreign and ordinary denials below pass for the wrong reason.
    await waitForApplied(lastSnapshot.revision, 'fixture_client_revision_not_applied')
    const capsule = JSON.parse(await readFile(capsuleFile, 'utf8'))
    const foreign = await keypair()
    await privateFile(`${fixtureRoot}/peer/foreign.seed`, foreign.seed)
    await redis.set('alloyium:a2a:pubkey:foreign', foreign.publicKey)
    for (const [name, changed] of [
      ['foreign', { agent_id: 'foreign', signing_key_path: `${fixtureRoot}/peer/foreign.seed` }],
      ['ordinary', { tool_only: false, inbox_db_path: `${fixtureRoot}/peer/ordinary-inbox.sqlite` }],
    ] as const) {
      const deniedPath = `${fixtureRoot}/peer/${name}-capsule.json`
      await privateFile(deniedPath, JSON.stringify({ ...capsule, config: { ...capsule.config, ...changed },
        limits: { ...capsule.limits, reconnect_attempts: 0 } }))
      const denied = Bun.spawn([binary, '--tunnel-config', deniedPath], { env: {}, stdin: 'pipe', stdout: 'pipe', stderr: 'ignore' })
      ;(denied.stdin as any).write(`${JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: {} })}\n`)
      await (denied.stdin as any).end()
      const output = new Response(denied.stdout).text()
      await bounded(denied.exited, `fixture_${name}_handshake_timeout`)
      assert(!(await output).includes('serverInfo'), `fixture_${name}_session_admitted`)
    }

    policy.enabled = false; policy.review_evidence = null; await publish()
    processCore.kill('SIGTERM')
    await bounded(requestDrain(profile.lifecycle_file, profile.lifecycle), 'fixture_supported_drain_timeout')
    await bounded(shim.exited, 'fixture_stdio_drain_timeout')
    assert(await readLifecycle(profile.lifecycle_file) === 'drained', 'fixture_client_not_drained')
    assert(await bounded(processCore.exited, 'fixture_core_stop_timeout') === 0, 'fixture_core_stop_failed')
    assert(await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'drained', 'fixture_core_not_drained')
    policy.enabled = true; policy.review_evidence = dedicatedPolicy().review_evidence; await publish()
    processCore = start()
    await waitFor(async () => await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'running', 'fixture_receiver_core_not_running')
    await checkDurableReceiver(redis, profile, policy, peer.publicKey, publish, async beforeStart => {
      processCore!.kill('SIGTERM')
      assert(await bounded(processCore!.exited, 'fixture_receiver_restart_stop') === 0, 'fixture_receiver_restart_stop_failed')
      await beforeStart?.()
      processCore = start()
      await waitFor(async () => await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'running', 'fixture_receiver_restart_start')
    }, {
      waitForApplied: () => waitForApplied(lastSnapshot.revision, 'fixture_receiver_revision_not_applied'),
      checkTransition: async probe => {
        await project()
        await waitForApplied(null, 'fixture_receiver_source_transition_not_revoked')
        await probe()
        await observe()
        await waitForApplied(lastSnapshot.revision, 'fixture_receiver_source_transition_not_applied')
      },
    })
    policy.enabled = false; policy.review_evidence = null; await publish()
    processCore.kill('SIGTERM')
    assert(await bounded(processCore.exited, 'fixture_receiver_final_stop') === 0, 'fixture_receiver_final_stop_failed')
    const restartResults: Array<{ exit_code: number; signal: string | null }> = []
    for (let attempt = 0; attempt < 8; attempt++) {
      processCore = start()
      await waitFor(async () => await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'running', 'fixture_clean_restart_failed')
      // Send SIGTERM immediately after readiness. No delay masks a signal-registration window.
      processCore.kill('SIGTERM')
      const restartExit = await bounded(processCore.exited, 'fixture_restart_stop_timeout')
      restartResults.push({ exit_code: restartExit, signal: processCore.signalCode })
      await privateFile('/fixture-output/restart-exit.json', JSON.stringify({ attempts: restartResults.length, results: restartResults }))
      assert(restartExit === 0, `fixture_restart_stop_failed:${restartExit}:${processCore.signalCode}`)
      assert(await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'drained', 'fixture_restart_marker_not_drained')
    }
    // Failed source/scope candidates never open a listener; their crash marker remains as evidence.
    for (const [name, mutation] of [
      ['missing', (snapshot: any) => { snapshot.config = snapshot.config.filter((entry: any) => entry.key !== 'mcp.tunnel.client') }],
      ['foreign', (snapshot: any) => { snapshot.config[0].value.source_fingerprint = publicFingerprint('b'.repeat(40)) }],
      ['extra', (snapshot: any) => { snapshot.config[1].value.tools.push({ name: 'a2a_send' }) }],
    ] as const) {
      await publish(mutation); await writeLifecycle(`${fixtureRoot}/state/core/lifecycle.json`, 'drained')
      processCore = start(); assert(await bounded(processCore.exited, `fixture_${name}_not_denied`) !== 0, `fixture_${name}_admitted`)
      assert(await readLifecycle(`${fixtureRoot}/state/core/lifecycle.json`) === 'drained', 'fixture_preflight_changed_settlement')
    }
    await publish(); await writeLifecycle(`${fixtureRoot}/state/core/lifecycle.json`, 'drained')
    await checkCleanup('entry-expired')
    const coreMarker = `${fixtureRoot}/state/core/lifecycle.json`
    const errorLog = async (file: string) => { try { return await readFile(file, 'utf8') } catch (error: any) { if (error.code === 'ENOENT') return ''; throw error } }
    assert(await readLifecycle(coreMarker) === 'starting', 'fixture_crash_marker_missing')
    // The failed owner ended and released its kernel lock. The next start proves that and recovers alone.
    // The failure fixture left an expired source proof. Recovery of the marker needs no operator; the start needs fresh authority.
    await redis.set(sourceObservationKey('dev'), await signSourceObservation(lastSnapshot, Date.now(), signer))
    processCore = start()
    await waitFor(async () => await readLifecycle(coreMarker) === 'running', 'fixture_crash_marker_not_recovered')
    const coreState = `${fixtureRoot}/state/core`
    const archives = async () => (await readdir(coreState)).filter(name => name.startsWith('lifecycle.json.stale.'))
    const health = async (...pid: string[]) => await bounded(Bun.spawn(['bun', '/app/scripts/companion-core.ts', '--health', coreMarker, ...pid],
      { env, stdin: 'ignore', stdout: 'ignore', stderr: 'ignore' }).exited, 'fixture_health_timeout')
    const kept = await archives()
    assert(kept.length === 1 && JSON.parse(await readFile(`${coreState}/${kept[0]}`, 'utf8')).state === 'starting', 'fixture_crash_evidence_lost')
    // Health is the readiness of one process. This core serves; the init process of the fixture container does not.
    assert(await health(String(processCore.pid)) === 0, 'fixture_recovered_core_unhealthy')
    assert(await health() !== 0, 'fixture_other_process_healthy')
    await waitFor(async () => (await errorLog('/fixture-output/core.err')).includes('"event":"companion_lifecycle_reconciled","role":"core","state":"starting"'),
      'fixture_crash_recovery_unreported')
    // A second core cannot take the place of a live owner. It waits in process and changes nothing.
    const second = Bun.spawn(['bun', '/app/scripts/companion-core.ts', `${fixtureRoot}/core/container-bootstrap.json`],
      { env, stdin: 'ignore', stdout: 'ignore', stderr: Bun.file('/fixture-output/second-core.err') })
    try {
      await waitFor(async () => (await errorLog('/fixture-output/second-core.err')).includes('"reason":"companion_lifecycle_owner_live"'), 'fixture_second_core_not_refused')
      assert(second.exitCode === null, 'fixture_second_core_exited')
      assert(await readLifecycle(coreMarker) === 'running', 'fixture_second_core_changed_marker')
      // The waiting core sees the running marker of the first core. Its own health stays unhealthy.
      assert(await health(String(second.pid)) !== 0, 'fixture_waiting_core_healthy')
      second.kill('SIGTERM')
      // A stop signal ends the wait. The entrypoint then exits with status 1.
      assert(await bounded(second.exited, 'fixture_second_core_stop_timeout') === 1, 'fixture_second_core_stop')
    } finally { if (second.exitCode === null) second.kill('SIGKILL') }
    processCore.kill('SIGTERM')
    assert(await bounded(processCore.exited, 'fixture_recovered_core_stop_timeout') === 0, 'fixture_recovered_core_stop_failed')
    assert(await readLifecycle(coreMarker) === 'drained', 'fixture_recovered_core_not_drained')
    // An unreadable marker is unknown state. The core stays up, reports once, changes nothing, and is unhealthy.
    await privateFile(coreMarker, '{"schema":"alloyium.companion.lifecycle.v1","state":"runn')
    const unreadable = await readFile(coreMarker, 'utf8')
    processCore = start()
    await waitFor(async () => (await errorLog('/fixture-output/core.err')).includes('"reason":"companion_lifecycle_invalid"'), 'fixture_unreadable_marker_unreported')
    assert(processCore.exitCode === null, 'fixture_unreadable_marker_exited')
    assert(await readFile(coreMarker, 'utf8') === unreadable, 'fixture_unreadable_marker_changed')
    assert(await health(String(processCore.pid)) !== 0, 'fixture_degraded_core_healthy')
    // The runbook action moves the marker aside. The waiting core continues by itself.
    await rename(coreMarker, `${coreMarker}.operator`)
    await waitFor(async () => await readLifecycle(coreMarker) === 'running', 'fixture_degraded_core_not_resumed')
    assert((await errorLog('/fixture-output/core.err')).split('"event":"companion_lifecycle_degraded"').length === 2, 'fixture_degraded_report_count')
    assert(processCore.exitCode === null, 'fixture_resumed_core_exited')
    assert(await health(String(processCore.pid)) === 0, 'fixture_resumed_core_unhealthy')
    // The second recovery keeps the first archive. No start replaces evidence.
    assert((await archives()).length === 1 && (await archives())[0] === kept[0], 'fixture_archive_changed')
    console.log(JSON.stringify({ actual_entrypoint: true, uds_served: true, rust_stdio_initialized: true, exact_three_reads: true,
      old_commit_renewed: true, clean_restart: true, missing_foreign_expired_extra_denied: true, ordinary_foreign_sessions_denied: true,
      crash_marker_recovers_alone: true, second_core_refused: true, unreadable_marker_degraded: true, full_fleet_descriptor: false }))
  } finally {
    try { await (shim?.stdin as any)?.end() } catch {}
    if (processCore && processCore.exitCode === null) {
      processCore.kill('SIGTERM')
      try { await bounded(processCore.exited, 'fixture_cleanup_timeout', 2000) } catch { processCore.kill('SIGKILL') }
    }
    if (shim && shim.exitCode === null) shim.kill('SIGKILL')
    redis.close()
  }
}
main().catch(error => { console.error(error instanceof Error ? error.message : 'fixture_startup_failed'); process.exitCode = 1 })
