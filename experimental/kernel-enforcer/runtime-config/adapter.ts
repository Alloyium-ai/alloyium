// SPDX-License-Identifier: AGPL-3.0-only
import { createInterface } from 'node:readline'
import { bindDirectRequester, RuntimeConfigResolver } from '../../../src/runtime/runtime_config_plane.ts'
import { openTunnelBootstrap, tunnelBootstrapSchema } from '../../../src/companion/tunnel_bootstrap.ts'
import { readTunnelSecretFile } from '../../../src/companion/tunnel_secret_file.ts'

import { SUBJECT, TARGET, SETTINGS_KEY, DEPLOYMENT_KEY, CONTROL_IMAGE_REPOSITORY, settingsSchema, deploymentSchema } from '../../../src/agents/agentgate_config_contract.ts'
export { SUBJECT, TARGET, SETTINGS_KEY, DEPLOYMENT_KEY, CONTROL_IMAGE_REPOSITORY, settingsSchema, deploymentSchema } from '../../../src/agents/agentgate_config_contract.ts'

export async function verifiedSettings(resolver: RuntimeConfigResolver, subject: string, deployment: string, now = Date.now()) {
  if (subject !== SUBJECT || deployment !== 'dev') throw new Error('agentgate_config_binding_invalid')
  const value = await resolver.verifiedConfig({ requester: bindDirectRequester(subject), key: SETTINGS_KEY, target: TARGET })
  if (!value.found || value.source !== 'redis' || value.stale || value.fallback || value.wildcard_match || !value.effective_revision ||
      !value.projection_sha256 || !value.authoritative_until_ms || value.authoritative_until_ms <= now) throw new Error('agentgate_config_unavailable')
  return { schema: 'agentgate.verified-settings.v1', subject, deployment_id: deployment, target: TARGET, key: SETTINGS_KEY,
    revision: value.effective_revision, snapshot_sha256: value.projection_sha256, authoritative_until_ms: value.authoritative_until_ms,
    settings: settingsSchema.parse(value.value) }
}

export async function renderDeployment(resolver: RuntimeConfigResolver, subject: string, deployment: string) {
  const settings = await verifiedSettings(resolver, subject, deployment)
  const value = await resolver.verifiedConfig({ requester: bindDirectRequester(subject), key: DEPLOYMENT_KEY, target: TARGET })
  if (!value.found || value.stale || value.fallback || value.source !== 'redis' || value.wildcard_match || value.effective_revision !== settings.revision ||
      value.projection_sha256 !== settings.snapshot_sha256 || !value.authoritative_until_ms || value.authoritative_until_ms <= Date.now()) throw new Error('agentgate_deployment_unavailable')
  const plan = deploymentSchema.parse(value.value)
  const digest = value.artifact_digests?.[plan.image_artifact]
  if (!digest || !/^[a-f0-9]{64}$/.test(digest)) throw new Error('agentgate_deployment_artifact_invalid')
  const port = settings.settings.listen.split(':')[1]
  if (!settings.settings.listen.startsWith('0.0.0.0:')) throw new Error('agentgate_container_listen_required')
  return { name: 'agentgate', services: { control: {
    image: `${CONTROL_IMAGE_REPOSITORY}@sha256:${digest}`, restart: 'unless-stopped', user: '10001:10001', read_only: true,
    cap_drop: ['ALL'], security_opt: ['no-new-privileges:true'], pids_limit: 128, mem_limit: '1g', cpus: 2,
    ports: [`${plan.host_bind}:${plan.host_port}:${port}`],
    environment: { RUNTIME_CONFIG_BOOTSTRAP_FILE: '/run/agentgate/bootstrap.json', OIDC_CLIENT_SECRET_FILE: '/run/agentgate/client-secret' },
    volumes: [`${plan.volume_name}:/var/lib/alloyium-control`, './private/bootstrap:/run/agentgate:ro', './private/consumer:/var/lib/agentgate-consumer', './private/anchor:/var/lib/agentgate-anchor'],
    labels: { 'agentgate.config.revision': String(settings.revision), 'agentgate.config.sha256': settings.snapshot_sha256, ...(value.source_commit ? { 'agentgate.config.source.commit': value.source_commit } : {}) },
  } }, volumes: { [plan.volume_name]: { external: true } } }
}

async function main() {
  const path = process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE
  if (!path) throw new Error('agentgate_bootstrap_required')
  const bootstrap = tunnelBootstrapSchema.parse(JSON.parse(await readTunnelSecretFile(path)))
  if (bootstrap.subject !== SUBJECT || bootstrap.deployment_id !== 'dev') throw new Error('agentgate_config_binding_invalid')
  const opened = await openTunnelBootstrap(path, undefined, { requireLiveSourceObservation: true })
  try {
    if (process.argv[2] === 'render') { console.log(JSON.stringify(await renderDeployment(opened.resolver, bootstrap.subject, bootstrap.deployment_id), null, 2)); return }
    if (process.argv.length > 2) throw new Error('agentgate_adapter_command_invalid')
    for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
      try {
        if (line !== '{"operation":"settings"}') throw new Error('agentgate_adapter_request_invalid')
        console.log(JSON.stringify({ ok: true, value: await verifiedSettings(opened.resolver, bootstrap.subject, bootstrap.deployment_id) }))
      } catch { console.log(JSON.stringify({ ok: false, error: 'agentgate_config_unavailable' })) }
    }
  } finally { opened.redis.close() }
}
if (import.meta.main) main().catch(() => { console.error('agentgate_config_adapter_failed'); process.exitCode = 1 })
