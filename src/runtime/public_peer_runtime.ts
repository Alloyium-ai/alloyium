import { codexWorkerSettingsSchema, claudeWorkerSettingsSchema, codexWorkerCapacity } from '../workers/worker_runtime_config.ts'
import type { RedisClient } from 'bun'
import { createPrivateKey, createPublicKey } from 'node:crypto'
import { lstatSync, readFileSync, realpathSync } from 'node:fs'
import { dirname, isAbsolute, resolve, sep } from 'node:path'
import { credsAuthenticator, nkeyAuthenticator, type Authenticator } from 'nats'
import { openLiveConfig } from './live_config_bootstrap.ts'
import { assertPortalDataMounts, assertPortalListenerTopology, publicPeerKind, publicWorkerCredentialEnvironment, readPublicLocalStack, type PublicLocalStack } from './public_local_stack.ts'

export type PublicTransportConfiguration = {
  transportAuth: PublicLocalStack['transportAuth']
  credsPath?: string
  nkeyPath?: string
  refreshMs: number
  maxSendBytes?: number
  launcherKeyPrefix?: string
  launcherControlTimeoutMs?: number
  signingIdentity?: { path: string; requestTimeoutMs: number; decryptionKeyring: NonNullable<PublicLocalStack['targets']['full-codex']['services'][string]['decryptionKeyring']> }
  workerCredentialRevision?: number
  workerCapacity?: { maxActive: number; maxQueue: number }
  staticWorker?: PublicLocalStack['lifecycle']['staticWorkers'] & { maxActive?: number }
}

/** Enforce the filesystem boundary on a Vault file before reading any secret material. */
export function readPublicSecretFile(path: string): Buffer {
  const file = lstatSync(path)
  if (!file.isFile() || (file.mode & 0o077) !== 0 || file.uid !== process.getuid?.()) {
    throw new Error('public_local_secret_file_not_private')
  }
  return readFileSync(path)
}

/** Derive the verification key from the exact private material this revision signs with. */
export function readPublicSigningIdentity(path: string): { seed: Uint8Array; publicKey: string } {
  if (realpathSync(path) !== path) throw new Error('public_local_signing_file_not_physical')
  const bytes = readPublicSecretFile(path)
  const text = bytes.toString('utf8').trim()
  const seed = bytes.length === 32 ? bytes : Buffer.from(text, 'base64')
  // A 32-byte seed encodes as canonical 44-character standard base64 (RFC 4648).
  if (bytes.length !== 32 && (!/^[A-Za-z0-9+/]{43}=$/.test(text) || seed.toString('base64') !== text)) {
    throw new Error('public_local_signing_seed_invalid')
  }
  // Ed25519 seeds and raw public keys are exactly 32 bytes (RFC 8032).
  if (seed.length !== 32) throw new Error('public_local_signing_seed_invalid')
  // RFC 8410's PKCS8 Ed25519 header is a wire-format invariant, not configuration.
  const header = Buffer.from('302e020100300506032b657004220420', 'hex')
  const privateKey = createPrivateKey({ key: Buffer.concat([header, seed]), format: 'der', type: 'pkcs8' })
  const publicKey = createPublicKey(privateKey).export({ format: 'jwk' }).x!
  return { seed: new Uint8Array(seed), publicKey: Buffer.from(publicKey, 'base64url').toString('base64') }
}

/** A live reference must remain within a read-only mount of the running peer. */
export function assertPublicSigningMount(path: string, volumes: PublicLocalStack['targets']['full-codex']['services'][string]['volumes'], bootstrapPath?: string): void {
  const mount = volumes?.filter(volume => path === volume.target || path.startsWith(volume.target.endsWith(sep) ? volume.target : `${volume.target}${sep}`))
    .sort((left, right) => right.target.length - left.target.length)[0]
  if (!mount?.read_only) throw new Error('public_local_signing_mount_required')
  if (bootstrapPath) {
    const directory = dirname(bootstrapPath)
    if (!path.startsWith(directory.endsWith(sep) ? directory : `${directory}${sep}`)) {
      throw new Error('public_local_signing_directory_required')
    }
  }
}

/** A revised UDS reference must be reachable through the original container mount. */
export function assertPublicCoreSocketMount(path: string, volumes: PublicLocalStack['targets']['full-codex']['services'][string]['volumes']): void {
  const mount = volumes?.filter(value => value.type === 'bind'
    && (path === value.target || path.startsWith(value.target.endsWith(sep) ? value.target : `${value.target}${sep}`)))
    .sort((left, right) => right.target.length - left.target.length)[0]
  if (resolve(path) !== path || !mount) throw new Error('public_local_core_socket_mount_changed')
  for (let current = path;; current = dirname(current)) {
    try {
      if (lstatSync(current).isSymbolicLink()) throw new Error('public_local_core_socket_mount_changed')
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error }
    if (current === mount.target) break
  }
}

export type PublicSigningReference = { path: string; publicKey: string }

/** Read only the reference committed alongside this identity's verification key. */
export async function readActivePublicSigningReference(redis: Pick<RedisClient, 'get'>, publicKeyKey: string): Promise<PublicSigningReference | undefined> {
  // The suffix is an enrollment protocol field in the existing public-key namespace.
  const raw = await redis.get(`${publicKeyKey}:signing-reference`)
  if (!raw) return undefined // Existing unmanaged identities retain their file bootstrap.
  const reference = JSON.parse(raw) as PublicSigningReference
  if (!reference || typeof reference.path !== 'string' || !isAbsolute(reference.path)
    || typeof reference.publicKey !== 'string' || Object.keys(reference).sort().join(',') !== 'path,publicKey'
    || await redis.get(publicKeyKey) !== reference.publicKey) {
    throw new Error('public_local_signing_reference_invalid')
  }
  return reference
}

/** Read Vault-provisioned private files at authentication time, including reconnects. */
export function publicTransportAuthenticator(read: () => PublicTransportConfiguration): Authenticator {
  return nonce => {
    const config = read()
    if (config.transportAuth === 'none') return {}
    const path = config.transportAuth === 'nkey' ? config.nkeyPath : config.credsPath
    if (!path) throw new Error('public_local_transport_file_required')
    const bytes = readPublicSecretFile(path)
    return config.transportAuth === 'nkey'
      ? nkeyAuthenticator(new TextEncoder().encode(bytes.toString('utf8').trim()))(nonce)
      : credsAuthenticator(bytes)(nonce)
  }
}

/** Resolve the static peer by its enrolled identity rather than an operational env override. */
export function publicPeerService(config: PublicLocalStack, principalId: string, kind: NonNullable<ReturnType<typeof publicPeerKind>>) {
  const matches = Object.entries(config.targets['full-codex'].services)
    .filter(([name, service]) => service.principalId === principalId && publicPeerKind(name) === kind)
  if (matches.length !== 1) throw new Error('public_local_enrolled_principal_mismatch')
  return matches[0][1]
}

/** Open the role's authenticated live reader before the actual gateway initializes. */
export async function openPublicPeerRuntime(kind: NonNullable<ReturnType<typeof publicPeerKind>>, bootstrapFile: string | undefined, workerPrincipalId?: string) {
  if (!bootstrapFile) return undefined
  const consumer = openLiveConfig(bootstrapFile)
  const read = async () => {
    const config = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
    return { config, service: publicPeerService(config, consumer.requesterId, kind) }
  }
  try {
    const initial = await read()
    // Runtime workers inherit their role's enrolled reader and carry the launcher-validated id.
    if (workerPrincipalId && !/^[a-z0-9-]{1,64}$/.test(workerPrincipalId)) throw new Error('public_local_worker_principal_invalid')
    const principalId = workerPrincipalId ?? initial.service.principalId!
    const initialCredentialFiles = workerPrincipalId && (kind === 'codex' || kind === 'claude')
      ? publicWorkerCredentialEnvironment(initial.config, kind, workerPrincipalId) : initial.service.environment!
    const readPublicTransport = async (): Promise<PublicTransportConfiguration> => {
      const { config, service } = await read()
      const credentialFiles = workerPrincipalId && (kind === 'codex' || kind === 'claude')
        ? publicWorkerCredentialEnvironment(config, kind, workerPrincipalId) : service.environment!
      const signingPath = service.environment!.A2A_SIGNING_KEY
      if (!workerPrincipalId) assertPublicSigningMount(signingPath, initial.service.volumes, initial.service.environment!.A2A_SIGNING_KEY)
      if (!workerPrincipalId) for (const path of service.decryptionKeyring!.historyFiles) {
        assertPublicSigningMount(path, initial.service.volumes, initial.service.environment!.A2A_SIGNING_KEY)
      }
      return { launcherKeyPrefix: config.lifecycle.keyPrefix.slice(0, -'lifecycle:'.length),
        launcherControlTimeoutMs: config.requestTimeoutMs,
        ...(!workerPrincipalId ? { signingIdentity: { path: signingPath, requestTimeoutMs: config.requestTimeoutMs, decryptionKeyring: service.decryptionKeyring! } } : {}), ...(service.workerSettings ? { maxSendBytes: service.workerSettings.maxBytes } : {}), transportAuth: config.transportAuth, refreshMs: config.transportRefreshMs,
        credsPath: credentialFiles.A2A_CREDS, nkeyPath: credentialFiles.A2A_NKEY,
        ...(kind === 'codex' ? { workerCapacity: codexWorkerCapacity(codexWorkerSettingsSchema.parse(service.workerSettings)),
          workerCredentialRevision: codexWorkerSettingsSchema.parse(service.workerSettings).credentialRevision ?? 0 } : {}),
        ...(!workerPrincipalId && (kind === 'codex' || kind === 'claude' || kind === 'cortex') ? { staticWorker: config.lifecycle.staticWorkers } : {}) }
    }
    return {
      principalId,
      deploymentId: consumer.deploymentId,
      resolver: consumer.resolver,
      gatewayRole: initial.service.gatewayRole,
      workerSettings: initial.service.workerSettings,
      readCodexWorkerSettings: async () => codexWorkerSettingsSchema.parse((await read()).service.workerSettings),
      readClaudeWorkerSettings: async () => claudeWorkerSettingsSchema.parse((await read()).service.workerSettings),
      portalData: initial.service.portalData,
      portalListener: initial.service.portalListener,
      readPortalListener: async () => {
        const { config, service } = await read()
        const listener = service.portalListener!
        // Port publishing is container topology. Rebind only to ports already published
        // at startup; adding a port in Redis cannot change an existing Docker container.
        assertPortalListenerTopology(listener, config.portalUrl, initial.service.ports)
        return listener
      },
      readPortalData: async () => {
        const data = (await read()).service.portalData!
        // A live path revision cannot create a mount in an already running container.
        assertPortalDataMounts(data, initial.service.volumes)
        return data
      },
      readFusionConfig: async () => {
        const { service } = await read()
        return { ...service.fusionPolicy!, ingressRequesterAllowlist: service.fusionIngress!.requesterAllowlist }
      },
      readFusionIngressRequesterAllowlist: async () => (await read()).service.fusionIngress!.requesterAllowlist,
      readGatewayRole: async () => (await read()).service.gatewayRole!,
      workingDirectory: initial.config.targets['full-codex'].services['a2a-launcher'].workerRuntime!.workingDirectory,
      readCoreSocketPath: async () => {
        const { config } = await read()
        const path = config.targets['full-codex'].services['a2a-launcher'].workerRuntime!.coreSocketPath
        assertPublicCoreSocketMount(path, initial.service.volumes)
        return path
      },
      gatewayPrincipals: {
        codex: initial.config.targets['full-codex'].services['codex-gw'].principalId!,
        realtime: initial.config.targets['full-codex'].services['codex-rt-gw'].principalId!,
        claude: initial.config.targets['full-codex'].services['claude-gw'].principalId!,
      },
      channelOptions: {
        ...(initial.service.workerSettings ? { maxSendBytes: initial.service.workerSettings.maxBytes } : {}),
        agentId: principalId, sigAlg: 'ed25519' as const, devNoAuth: false,
        launcherKeyPrefix: initial.config.lifecycle.keyPrefix.slice(0, -'lifecycle:'.length),
        transportAuth: initial.config.transportAuth,
        signingKeyPath: workerPrincipalId ? process.env.A2A_SIGNING_KEY : initial.service.environment!.A2A_SIGNING_KEY,
        credsPath: initialCredentialFiles.A2A_CREDS, nkeyPath: initialCredentialFiles.A2A_NKEY,
        readPublicTransport,
        readPublicVerificationTimeoutMs: async () => (await read()).config.requestTimeoutMs,
      },
      close: consumer.close,
    }
  } catch (error) { consumer.close(); throw error }
}
