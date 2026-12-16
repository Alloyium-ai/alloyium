import { readFile, readlink } from 'node:fs/promises'
import { hostname } from 'node:os'

/**
 * The identity of one process incarnation, as recorded by a lock owner or a lease owner.
 *
 * `boot_id` and `container_id` are optional. An owner record without them proves less, and
 * every rule below then keeps the owner alive.
 */
export type ProcessIncarnation = {
  pid: number
  host: string
  namespace: string
  boot_id?: string
  container_id?: string
}

/** Kernel format of a PID namespace link, for example `pid:[4026531836]`. */
const PID_NAMESPACE = /^pid:\[[1-9][0-9]*\]$/
/** Kernel format of /proc/sys/kernel/random/boot_id. */
const BOOT_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/
/** Docker and Podman container ids are 64 lower-case hex characters. */
const CONTAINER_ID = /^[0-9a-f]{64}$/
/** Docker names a default container hostname with the first 12 characters of the id. */
const DOCKER_SHORT_ID_LENGTH = 12

/**
 * Read the container id from the `/etc/hostname` bind mount in mountinfo.
 *
 * Docker mounts `.../containers/<id>/hostname`; Podman mounts
 * `.../overlay-containers/<id>/userdata/hostname`. Any other layout returns undefined.
 */
export function parseMountinfoContainerId(mountinfo: string): string | undefined {
  for (const line of mountinfo.split('\n')) {
    const fields = line.split(' ')
    // mountinfo(5): field 4 is the root of the mount, field 5 is the mount point.
    if (fields[4] !== '/etc/hostname') continue
    const match = /\/([0-9a-f]{64})\/(?:userdata\/)?hostname$/.exec(fields[3] ?? '')
    if (match) return match[1]
  }
  return undefined
}

async function readOptional(path: string): Promise<string | undefined> {
  try { return await readFile(path, 'utf8') } catch { return undefined }
}

let cachedHostFacts: Promise<{ boot_id?: string; container_id?: string }> | undefined

/** Boot id and container id do not change for the life of a process, so read them once. */
export function processHostFacts(): Promise<{ boot_id?: string; container_id?: string }> {
  cachedHostFacts ??= (async () => {
    const [bootRaw, mountinfo] = await Promise.all([
      readOptional('/proc/sys/kernel/random/boot_id'),
      readOptional('/proc/self/mountinfo'),
    ])
    const bootId = bootRaw?.trim()
    const containerId = mountinfo === undefined ? undefined : parseMountinfoContainerId(mountinfo)
    return {
      ...(bootId && BOOT_ID.test(bootId) ? { boot_id: bootId } : {}),
      ...(containerId ? { container_id: containerId } : {}),
    }
  })()
  return cachedHostFacts
}

/** The incarnation of this process, or null when the PID namespace cannot be read. */
export async function currentProcessIncarnation(): Promise<ProcessIncarnation | null> {
  let namespace: string
  try { namespace = await readlink('/proc/self/ns/pid') } catch { return null }
  if (!PID_NAMESPACE.test(namespace)) return null
  return { pid: process.pid, host: hostname(), namespace, ...await processHostFacts() }
}

/** Parse an untrusted owner record. Unknown or malformed fields make the record invalid. */
export function parseProcessIncarnation(value: unknown): ProcessIncarnation | null {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null
  const owner = value as Record<string, unknown>
  if (!Number.isSafeInteger(owner.pid) || (owner.pid as number) < 1) return null
  if (typeof owner.host !== 'string' || owner.host === '' || owner.host.length > 255) return null
  if (typeof owner.namespace !== 'string' || !PID_NAMESPACE.test(owner.namespace)) return null
  if (owner.boot_id !== undefined && (typeof owner.boot_id !== 'string' || !BOOT_ID.test(owner.boot_id))) return null
  if (owner.container_id !== undefined && (typeof owner.container_id !== 'string' || !CONTAINER_ID.test(owner.container_id))) return null
  return {
    pid: owner.pid as number, host: owner.host, namespace: owner.namespace,
    ...(owner.boot_id ? { boot_id: owner.boot_id as string } : {}),
    ...(owner.container_id ? { container_id: owner.container_id as string } : {}),
  }
}

/**
 * True when the owner ran in this container. A record from before `container_id` existed
 * matches only through the Docker default hostname, which is derived from this container id.
 */
export function sameContainer(owner: ProcessIncarnation, self: ProcessIncarnation): boolean {
  if (!self.container_id) return false
  if (owner.container_id) return owner.container_id === self.container_id
  return owner.host === self.host && self.host === self.container_id.slice(0, DOCKER_SHORT_ID_LENGTH)
}

/**
 * True only when the owner process provably no longer runs.
 *
 * - A different kernel boot of the same host or container ended every process of that boot.
 * - A container runs one incarnation at a time. A restart starts a new PID namespace, and the
 *   kernel kills every process of the old namespace when its init exits. So an owner in this
 *   container with a different PID namespace belongs to an incarnation that ended.
 *
 * Call this only from the first process of an incarnation, before it starts any child that
 * could enter a nested PID namespace. Everything else stays alive: other hosts, other
 * containers, unknown layouts, and this namespace (the PID liveness check covers that case).
 */
export function incarnationEnded(owner: ProcessIncarnation, self: ProcessIncarnation): boolean {
  const container = sameContainer(owner, self)
  const host = !self.container_id && !owner.container_id && owner.host === self.host
  if (!container && !host) return false
  if (owner.boot_id && self.boot_id && owner.boot_id !== self.boot_id) return true
  return container && owner.namespace !== self.namespace
}

/** Test seam: forget the cached host facts. */
export function resetProcessHostFactsForTest(): void {
  cachedHostFacts = undefined
}
