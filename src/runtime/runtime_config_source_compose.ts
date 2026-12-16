import { stringify } from 'yaml'
import { sourceObserverMountPaths } from './runtime_config_source_paths.ts'
import { sourceObserverBootstrapSchema, type SourceObserverBootstrap } from './runtime_config_source_bootstrap.ts'
import { composeCompletionSchema, type ComposeCompletion } from '../companion/companion_container_release.ts'
import { digest, type InstallManifest } from '../companion/companion_package.ts'

/** The observer uses the same reviewed source and core digest as the two runtime services. */
export function renderSourceObserverCompose(config: SourceObserverBootstrap, bootstrapFile: string,
  manifest: InstallManifest, completion: ComposeCompletion, manifestSha: string): string {
  sourceObserverBootstrapSchema.parse(config); composeCompletionSchema.parse(completion); digest.parse(manifestSha)
  if (config.source_sha !== manifest.source_sha || completion.source_sha !== manifest.source_sha
    || completion.install_manifest_sha256 !== manifestSha || completion.core_image !== manifest.core_image
    || completion.service_archive_sha256 !== manifest.service_archive.sha256
    || config.read_timeout_ms >= config.interval_ms) throw new Error('runtime_config_source_compose_binding')
  const mount = (path: string, readOnly: boolean) => ({ type: 'bind', source: path, target: path,
    read_only: readOnly, bind: { create_host_path: false } })
  const { files, writable } = sourceObserverMountPaths(config, bootstrapFile)
  return stringify({ name: 'alloyium-companion-source', services: { observer: {
    image: completion.core_image, hostname: config.host_id, user: `${config.user_id}:${config.group_id}`,
    network_mode: 'host', read_only: true, cap_drop: ['ALL'], security_opt: ['no-new-privileges:true'],
    restart: 'unless-stopped', cpus: config.cpus, mem_limit: config.memory_bytes, pids_limit: config.pids_limit,
    stop_signal: 'SIGTERM', stop_grace_period: `${Math.ceil(config.read_timeout_ms / 1000) + 3}s`,
    entrypoint: ['bun', '--smol', '/app/scripts/runtime-config-source-observer.ts'], command: [bootstrapFile],
    environment: { COMPANION_SOURCE_SHA: config.source_sha, TMPDIR: config.temp_dir,
      NODE_USE_SYSTEM_CA: '1', NODE_OPTIONS: '--use-openssl-ca', NODE_EXTRA_CA_CERTS: config.database_ca_file,
      SSL_CERT_FILE: config.database_ca_file },
    volumes: [...files.map(path => mount(path, true)), ...writable.map(path => mount(path, false))],
    healthcheck: { test: ['CMD', 'bun', '--smol', '/app/scripts/runtime-config-source-observer.ts', '--health', config.health_file],
      interval: '10s', timeout: '2s', retries: 3 },
    logging: { driver: 'json-file', options: { 'max-size': '10m', 'max-file': '3' } },
  } } })
}
