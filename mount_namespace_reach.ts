/**
 * Mount namespace reach: can a process reach a path at all? (kernel ABI, see proc(5)).
 *
 * `/proc/<pid>/cwd`, `fd/` and `maps` need ptrace read access, which a non-dumpable process
 * (sshd, setuid and file-capability programs such as a containerised caddy) refuses to an
 * unprivileged reader. `/proc/<pid>/mountinfo` has no ptrace check. A process can hold a
 * cwd, an fd or a mapping in a directory only through a mount of the directory's filesystem
 * whose root is at, above or below the directory; with no such mount in its namespace, it
 * cannot use the directory. Same rules as disk-retention `lib/mountns.mjs`.
 *
 * Every function fails closed: what the data cannot prove is "unknown".
 */
import { readFileSync, statSync } from 'node:fs'

export type MountEntry = { id: string; parentId: string; devId: string; root: string; mountPoint: string }

/** Major number of the kernel's unnamed devices (admin-guide/devices.txt, major 0): tmpfs, overlay, NFS, FUSE, btrfs. */
const UNNAMED_MAJOR = 0n
/** Suffix that the kernel adds to a mountinfo root whose directory was removed (dentry_path). */
const DELETED_ROOT_SUFFIX = '//deleted'
const GONE = new Set(['ENOENT', 'ESRCH'])

function unescapeOctal(s: string): string {
  return s.replace(/\\([0-7]{3})/g, (_m, o) => String.fromCharCode(Number.parseInt(o, 8)))
}

/** Parse mountinfo text into device, root and mount point, in kernel order. */
export function parseMountinfo(text: string): MountEntry[] {
  const out: MountEntry[] = []
  for (const line of text.split('\n')) {
    const sep = line.indexOf(' - ')
    if (sep < 0) continue
    const left = line.slice(0, sep).split(' ')
    if (left.length < 5) continue
    out.push({ id: left[0]!, parentId: left[1]!, devId: left[2]!, root: unescapeOctal(left[3]!), mountPoint: unescapeOctal(left[4]!) })
  }
  return out
}

/** Split a stat device number into `major:minor` (glibc gnu_dev_major / gnu_dev_minor). */
export function deviceId(dev: bigint): string {
  const major = ((dev >> 8n) & 0xfffn) | ((dev >> 32n) & 0xfffff000n)
  const minor = (dev & 0xffn) | ((dev >> 12n) & 0xffffff00n)
  return `${major}:${minor}`
}

/** True when a mountinfo device id names a block device (major is not 0). */
export function isBlockDeviceId(devId: string | undefined): boolean {
  const m = /^([0-9]+):([0-9]+)$/.exec(devId ?? '')
  return Boolean(m) && BigInt(m![1]!) !== UNNAMED_MAJOR
}

/** A mount root without the kernel's "removed" suffix. */
export function cleanRoot(root: string): string {
  if (!root.endsWith(DELETED_ROOT_SUFFIX)) return root
  return root.slice(0, -DELETED_ROOT_SUFFIX.length) || '/'
}

/** True when `child` equals `parent` or lies below it. */
export function isUnder(child: string, parent: string): boolean {
  return child === parent || child.startsWith(parent === '/' ? '/' : `${parent}/`)
}

/** The path inside the filesystem: the mount root plus the part of the target below the mount point. */
export function joinRoot(root: string, target: string, mountPoint: string): string {
  if (target === mountPoint) return root
  const rest = mountPoint === '/' ? target : target.slice(mountPoint.length)
  return root === '/' ? rest : `${root}${rest}`
}

export type Location = { ok: true; devId: string; fsPath: string } | { ok: false; error: string }

/**
 * The mount that shows a path in one namespace, by walking the mount tree (parent ids) the way
 * path lookup crosses mount points: from the namespace root, into the child mount with the
 * shortest mount point that holds the path, until none does. List order is not mount order on a
 * real host (/dev can precede /), so it is never used. Unknown without a single namespace root
 * or when two children share the next mount point.
 */
export function visibleMount(target: string, mounts: MountEntry[]): { ok: true; mount: MountEntry } | { ok: false; error: string } {
  const ids = new Set(mounts.map((m) => m.id))
  const roots = mounts.filter((m) => m.mountPoint === '/' && (!ids.has(m.parentId) || m.parentId === m.id))
  if (roots.length !== 1) return { ok: false, error: `no single namespace root (${roots.length}) for ${target}` }
  let current = roots[0]!
  for (let depth = 0; depth < mounts.length; depth += 1) {
    const children = mounts.filter((m) => m.parentId === current.id && m.id !== current.id && isUnder(target, m.mountPoint))
    if (children.length === 0) return { ok: true, mount: current }
    const shortest = Math.min(...children.map((m) => m.mountPoint.length))
    const next = children.filter((m) => m.mountPoint.length === shortest)
    if (next.length > 1) return { ok: false, error: `two mounts on ${next[0]!.mountPoint}` }
    current = next[0]!
  }
  return { ok: false, error: `the mount tree of ${target} has a cycle` }
}

/**
 * Map a path as another mount namespace sees it to its device and the path inside that
 * filesystem, through that namespace's own mount table (the source of each mount, not the name).
 */
export function mapPath(target: string, mounts: MountEntry[]): Location {
  const v = visibleMount(target, mounts)
  if (!v.ok) return v
  return { ok: true, devId: v.mount.devId, fsPath: joinRoot(cleanRoot(v.mount.root), target, v.mount.mountPoint) }
}

/**
 * Where a path lives: the block device and the path inside that filesystem. Unknown when the
 * mount tree does not resolve the path (`visibleMount`), the device is not a block device, or
 * stat reports another device.
 */
export function pathLocation(target: string, mounts: MountEntry[] | null, statDev: (p: string) => bigint): Location {
  if (!mounts) return { ok: false, error: 'own mounts are unknown' }
  const v = visibleMount(target, mounts)
  if (!v.ok) return v
  const m = v.mount
  if (!isBlockDeviceId(m.devId)) return { ok: false, error: `${m.mountPoint} is on device ${m.devId}, not a block device` }
  let statId: string
  try { statId = deviceId(statDev(target)) } catch (e) { return { ok: false, error: `stat ${target}: ${(e as NodeJS.ErrnoException).code ?? e}` } }
  if (statId !== m.devId) return { ok: false, error: `stat device ${statId} is not mount device ${m.devId}` }
  return { ok: true, devId: m.devId, fsPath: joinRoot(cleanRoot(m.root), target, m.mountPoint) }
}

/** The first mount of a namespace that shows any part of the location. */
export function reachingMount(mounts: MountEntry[], loc: { devId: string; fsPath: string }): MountEntry | null {
  return mounts.find((m) => m.devId === loc.devId && (isUnder(loc.fsPath, cleanRoot(m.root)) || isUnder(cleanRoot(m.root), loc.fsPath))) ?? null
}

/** Read the mounts of a process (`self` for the caller). */
export function readMounts(procRoot: string, pid: string): { mounts: MountEntry[] } | { gone: true } | { error: string } {
  let text: string
  try { text = readFileSync(`${procRoot}/${pid}/mountinfo`, 'utf8') } catch (e) {
    const code = (e as NodeJS.ErrnoException).code ?? String(e)
    return GONE.has(code) ? { gone: true } : { error: code }
  }
  const mounts = parseMountinfo(text)
  return mounts.length > 0 ? { mounts } : { error: 'empty mountinfo' }
}

/** stat device of a path as a bigint (node:fs). */
export function statDevice(path: string): bigint {
  return statSync(path, { bigint: true }).dev
}
