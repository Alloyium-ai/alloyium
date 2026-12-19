import type { Portfolio } from "./project-types.ts"
import type { Development } from "./development.ts"
import { createHash, randomBytes, randomUUID } from "node:crypto"
import roles from "../config/roles.json" with { type: "json" }
import { z } from "zod"

export const id = (): string => randomUUID()
export const token = () => randomBytes(32).toString("base64url")
export const hash = (s: string) => createHash("sha256").update(s).digest("hex")
export const digest = (x: unknown): string =>
  hash(
    JSON.stringify(x, (_, v) =>
      v && typeof v === "object" && !Array.isArray(v)
        ? Object.fromEntries(
            Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
          )
        : v,
    ),
  )
export class Fault extends Error {
  status: number
  constructor(message = "Resource unavailable", status = 404) {
    super(message)
    this.status = status
  }
}
export function must(
  ok: unknown,
  message?: string,
  status?: number,
): asserts ok {
  if (!ok) throw new Fault(message, status)
}
export const conflict = (ok: unknown) => must(ok, "Refresh and try again", 409)
export const kinds = [
  "skill",
  "concept",
  "script",
  "code",
  "snippet",
  "document",
] as const
export type Kind = (typeof kinds)[number]
export const capabilities: Record<string, string[]> = roles.role_capabilities
export const protectedRoles = roles.protected_roles
export const key = z.string().regex(/^[a-zA-Z0-9_-]{1,96}$/)
export const label = z.string().trim().min(1).max(120)
export const keys = z.array(key).max(32)
export const scope = z.strictObject({
  unit: key,
  descendants: z.boolean(),
  groups: keys,
  jobs: keys,
  visibility: z.enum(["restricted", "department_shared"]),
  responsible: key,
})
export type Scope = z.infer<typeof scope>
export interface Unit {
  id: string
  name: string
  parent: string | null
  kind: string
}
export interface Seat {
  source?: string
  unit: string
  groups: string[]
  jobs: string[]
}
export interface Member {
  managed?: boolean
  disabled?: boolean
  id: string
  identity: string
  name: string
  active: boolean
  seats: Seat[]
  denies: string[]
}
export interface Grant {
  exact?: boolean
  id: string
  member: string
  unit: string
  role: string
  by: string
  approved?: string
  expires: number
  source: string
}
export interface Agent {
  id: string
  owner: string
  name: string
  publicKey: string
  enabled: boolean
}
export interface Delegation {
  id: string
  owner: string
  agent: string
  task: string
  units: string[]
  actions: string[]
  resources: string[]
  until: number
  epoch: number
  recipient: string
  purpose: string
}
export interface Actor {
  member: string
  delegation?: Delegation
}
// Only the system records provenance. The source task, private outcome and
// execution inputs stay out of the submitted snapshot.
export interface Learning {
  source: "task" | "report"
  // Captures made before source commitments were introduced have no digest.
  sourceDigest?: string
  checkpoints: string[]
  dependency?: string
  forkOf?: string
}
export interface Content {
  learning?: Learning
  title: string
  body: string
  kind: Kind
  refs: string[]
  project?: number
}
export interface Draft extends Content {
  id: string
  owner: string
  etag: string
  logical: string
  updated: number
  parent?: string
  origin?: string
  // Only the original private draft can open the learning source commitment.
  sourceSalt?: string
}
export interface Snapshot extends Content {
  restoredFrom?: string
  id: string
  logical: string
  owner: string
  scope: Scope
  reviewer: string
  evidence: string
  submitted: number
  parent?: string
  dependencies: string[]
}
export interface Release extends Snapshot {
  decided?: number
  digest: string
  status:
    "review" | "verified" | "active" | "rejected" | "withdrawn" | "superseded"
  decision?: string
  omissions?: { phrase: string; reason: string }[]
  verified?: number
  published?: number
  publishedTrialChecksum?: string
  ended?: number
  publisher?: string
}
export interface Task extends Development {
  projectId?: string
  id: string
  title: string
  owner: string
  agent?: string
  unit: string
  state: "open" | "running" | "done" | "cancelled"
  created: number
  due?: number
  release?: string
  result?: string
  template?: string
}
export interface Room {
  id: string
  name: string
  unit: string
  messages: Array<{
    id: string
    by: string
    body: string
    time: number
    refs: string[]
  }>
}
export interface Template extends Development {
  projectId?: string
  id: string
  name: string
  unit: string
  title: string
  owner: string
  release?: string
  agent?: string
}
export interface Schedule {
  id: string
  template: string
  owner: string
  cron: string
  zone: string
  next: number
  enabled: boolean
  epoch: number
}
export interface Receipt {
  beforeMinutes?: number
  afterMinutes?: number
  outcome?: string
  id: string
  by: string
  release: string
  task: string
  when: number
  ok: boolean
  basis: string
  unit: string
  run?: string
}
export interface Trial {
  automation?: {
    runner: string
    suite: string
    required: string[]
    inherited: string[]
    restorationBaseline?: string
    excluded?: string[]
    checksum: string
  }
  id: string
  by: string
  candidate: string
  digest: string
  cases: { name: string; base?: boolean; pass: boolean }[]
  evidence: string
  passed: boolean
  at: number
}
export interface Event {
  id: string
  time: number
  action: string
  actor: string
  agent?: string
  ref: string
  unit: string
  prev: string
  hash: string
}
export interface Board {
  project: number
  unit: string
  epic: number
  tasks: { id: number; status: string; blockedBy: number[] }[]
}
export interface Run {
  started?: number
  // Stable across reads and distinct from the private, short-lived worker lease.
  attempt?: string
  cancellation?: "requested" | "access_changed"
  lease?: string
  failure?: string
  finished?: number
  id: string
  actor: Actor
  revision: string
  inputs: { project_id: number; epic_id: number }
  key: string
  request: string
  state: "queued" | "running" | "completed" | "cancelled" | "failed"
  time: number
  result?: unknown
  reads?: number
  digest?: string
  epoch: number
}
export interface Space {
  portfolio?: Portfolio
  directoryRevision?: number
  unavailable?: boolean
  directoryUntil?: number
  id: string
  name: string
  epoch: number
  units: Unit[]
  members: Member[]
  grants: Grant[]
  agents: Agent[]
  delegations: Delegation[]
  drafts: Draft[]
  releases: Release[]
  events: Event[]
  receipts: Receipt[]
  trials: Trial[]
  tasks: Task[]
  rooms: Room[]
  templates: Template[]
  schedules: Schedule[]
  runs: Run[]
  boards: Board[]
  split: boolean
}
export function blank(name: string, units: Unit[]): Space {
  return {
    id: id(),
    name,
    epoch: 1,
    units,
    members: [],
    grants: [],
    agents: [],
    delegations: [],
    drafts: [],
    releases: [],
    events: [],
    receipts: [],
    trials: [],
    tasks: [],
    rooms: [],
    templates: [],
    schedules: [],
    runs: [],
    boards: [],
    split: false,
  }
}
export function get<T extends { id: string }>(xs: T[], ref: string) {
  const x = xs.find((r) => r.id === ref)
  must(x)
  return x
}
export function audit(
  s: Space,
  a: Actor,
  action: string,
  ref: string,
  unit: string,
) {
  const e = {
    id: id(),
    time: Date.now(),
    action,
    actor: a.member,
    agent: a.delegation?.agent,
    ref,
    unit,
    prev: s.events.at(-1)?.hash ?? "genesis",
  }
  s.events.push({ ...e, hash: digest(e) })
}
export function bump(s: Space) {
  s.epoch++
  for (const r of s.runs) cancelRun(r, "access_changed")
}
export function cancelRun(r: Run, reason: NonNullable<Run["cancellation"]>) {
  if (r.state !== "queued" && r.state !== "running") return
  r.state = "cancelled"
  r.finished = Date.now()
  r.cancellation = reason
  delete r.lease
}
export function safeBody(body: string) {
  must(
    !/(?:-----BEGIN [^-\n]*PRIVATE KEY|(?:password|api[_-]?key|secret|authorization|bearer|token)\s*[:= ]\s*\S{6,}|(?:ghp_|github_pat_|sk-|AKIA)[a-zA-Z0-9_-]{12,}|:\/\/[^/\s]+:[^/\s]+@|\x00)/i.test(
      body,
    ),
    "Remove credentials or binary data",
    422,
  )
}
