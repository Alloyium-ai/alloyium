import { integrationRecord } from '../../portable/settings.ts'
import { isCredentialMaterial } from './runtime_config_import_credentials.ts'

// This key and these field names are the versioned public deployment wire schema.
export const PUBLIC_LOCAL_STACK_KEY = 'public-local-stack.v1'
const fileSlots = new Set(['runtimeBootstrap', 'launcherAccess', 'brainAccess', 'forgejoAccess', 'taskboardAccess', 'taskboardV2Access', 'kaiAccess', 'a2aIdentity', 'natsAccess', 'natsSigning'])
// These literal file labels describe references, never credential contents.
const referenceLabels = new Set(['token', 'tokens', 'secret', 'secrets', 'seed', 'key', 'credentials'])

/** Inspect structured references without joining unrelated host and path components. */
function safeReferenceParts(parts: string[]): boolean {
  return parts.every(part => referenceLabels.has(part) || !isCredentialMaterial(part))
}

/** TCP ports are unsigned 16-bit wire fields; zero cannot name a configured listener. */
function isConfiguredPort(value: string): boolean {
  return /^[0-9]+$/.test(value) && Number(value) > 0 && Number(value) <= 65535
}

/** Recognize only the closed deployment/integration URI fields, never arbitrary text. */
function isConfiguredUri(value: string, fields: readonly (string | number)[], key?: string): boolean {
  const publicDefinition = key === PUBLIC_LOCAL_STACK_KEY
  const service = publicDefinition && fields[0] === 'targets'
    && ['core', 'full-codex'].includes(String(fields[1])) && fields[2] === 'services'
    && /^[a-zA-Z0-9_.-]+$/.test(String(fields[3]))
  const repository = service && (fields.length === 6 && fields[4] === 'image' && fields[5] === 'repository'
    || fields.length === 7 && fields[4] === 'workerImages'
      && ['codex', 'claude'].includes(String(fields[5])) && fields[6] === 'repository'
    || fields.length === 7 && fields[4] === 'environment'
      && ['A2A_LAUNCH_CODEX_IMAGE', 'A2A_LAUNCH_CLAUDE_IMAGE'].includes(String(fields[5])) && fields[6] === 'repository')
  if (repository) return /^[a-z0-9][a-z0-9.:-]*\/[a-z0-9._/-]+$/.test(value)
    && safeReferenceParts(value.split(/[\/.:]/))
  const publicUrl = publicDefinition && (fields.length === 1 && fields[0] === 'portalUrl'
    || fields.length === 2 && (fields[0] === 'launch' && fields[1] === 'launcherUrl'
      || fields[0] === 'lifecycle' && fields[1] === 'redisUrl'))
  const worktree = publicDefinition && fields.length === 3
    && fields[0] === 'launch' && fields[1] === 'request' && fields[2] === 'worktree'
  const integrationUrl = key === integrationRecord
    && ['brain', 'kai', 'forgejo', 'taskboard'].includes(String(fields[0]))
    && (fields.length === 2 && ['brainUrl', 'httpUrl', 'wsUrl', 'forgejoUrl', 'taskboardUrl'].includes(String(fields[1]))
      || fields.length === 3 && fields[1] === 'gitAllowedOrigins' && typeof fields[2] === 'number')
  if (!(publicUrl || worktree || integrationUrl)) return false
  // URL normalization must never erase credential material or raw controls before inspection.
  if (/[\p{Cc}\p{Cf}\p{Cs}\\]/u.test(value)) return false
  try {
    const delimiter = value.lastIndexOf('@')
    const reference = worktree ? value.slice(0, delimiter) : value
    const revision = worktree ? value.slice(delimiter + 1) : ''
    const url = new URL(reference)
    if (!['http:', 'https:', 'ws:', 'wss:', 'redis:', 'rediss:', 'ssh:'].includes(url.protocol)
      || url.password || !worktree && url.username) return false
    const rawParts = value.split('/')
    const authority = rawParts[2] ?? ''
    const authorityDelimiter = authority.lastIndexOf(':')
    // Inspect the original URI before normalization can erase material. Only its
    // validated decimal port is structural, so incidental binary decoding cannot
    // turn an ordinary listener port into a credential finding.
    if (authorityDelimiter >= 0 && isConfiguredPort(authority.slice(authorityDelimiter + 1))) rawParts[2] = authority.slice(0, authorityDelimiter)
    if (!safeReferenceParts(rawParts) || url.port && !isConfiguredPort(url.port)) return false
    return safeReferenceParts([...url.hostname.split('.'), url.username,
      ...url.pathname.split('/'), url.search, url.hash, ...revision.split('/')])
  } catch { return false }
}

/** Validate known absolute path fields by component, avoiding opaque checks across slashes. */
export function isPublicLocalReference(value: string, fields: readonly (string | number)[], configurationKey?: string): boolean {
  if (isConfiguredUri(value, fields, configurationKey)) return true
  if (configurationKey !== PUBLIC_LOCAL_STACK_KEY) return false
  const top = fields.length === 1 && fields[0] === 'stateDirectory'
  const launch = fields.length === 2 && fields[0] === 'launch'
    && ['launcherAccessFile', 'creatorIdentityFile'].includes(String(fields[1]))
    || fields.length === 3 && fields[0] === 'launch' && fields[1] === 'containerFiles'
      && ['launcherAccessFile', 'creatorIdentityFile'].includes(String(fields[2]))
  const service = fields[0] === 'targets' && ['core', 'full-codex'].includes(String(fields[1]))
    && fields[2] === 'services' && /^[a-zA-Z0-9_.-]+$/.test(String(fields[3]))
  if (service && fields.length === 7 && fields[4] === 'ports' && typeof fields[5] === 'number' && fields[6] === 'published') {
    return isConfiguredPort(value)
  }
  const mount = service && fields.length === 7 && fields[4] === 'volumes'
    && typeof fields[5] === 'number' && ['source', 'target'].includes(String(fields[6]))
  const file = service && fields.length === 6 && fields[4] === 'fileReferences' && fileSlots.has(String(fields[5]))
  const decryptionSeed = service && fields.length === 7 && fields[4] === 'decryptionKeyring'
    && fields[5] === 'historyFiles' && typeof fields[6] === 'number'
  const workerPath = service && fields[4] === 'workerRuntime'
    && (fields.length === 6 && ['workingDirectory', 'homeDirectory', 'worktreeRoot', 'coreSocketPath', 'codexLoginPath', 'claudeLoginPath', 'claudeConfigPath'].includes(String(fields[5]))
      || fields.length === 7 && fields[5] === 'identityDirectory' && ['source', 'target', 'launcherPath'].includes(String(fields[6]))
      || fields.length === 7 && fields[5] === 'enrollment' && ['source', 'target'].includes(String(fields[6])))
  const portalPath = service && fields[3] === 'a2a-portal' && fields.length === 6
    && fields[4] === 'portalData' && ['store', 'archive', 'events', 'outbox'].includes(String(fields[5]))
  const fusionCwd = service && fields[3] === 'alloyium-cortex' && fields.length === 6
    && fields[4] === 'fusionPolicy' && fields[5] === 'codexLegCwd'
  const dockerSocket = service && fields[3] === 'a2a-launcher' && fields.length === 5 && fields[4] === 'dockerSocket'
  const environment = service && fields.length === 6 && fields[4] === 'environment'
    && /_(?:PATH|DIR|FILE|ROOT|ROOTS)$/.test(String(fields[5]))
  if (!(top || launch || mount || file || decryptionSeed || workerPath || portalPath || fusionCwd || dockerSocket || environment)) return false
  const paths = environment && String(fields[5]).endsWith('_ROOTS') ? value.split(',') : [value]
  return paths.every(path => path.startsWith('/') && !/[\p{Cc}\p{Cf}\p{Cs}\\]/u.test(path)
    && path.split('/').every(part => part !== '.' && part !== '..'
      && safeReferenceParts([part])))
}
