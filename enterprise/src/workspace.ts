import { efforts, alias, modelName } from "./development.ts"
import { adoption, outcomes } from "./metrics.ts"
import { createPublicKey } from "node:crypto"
import { CronExpressionParser } from "cron-parser"
import { z } from "zod"
import {
  audit,
  bump,
  capabilities,
  conflict,
  digest,
  get,
  id,
  key,
  keys,
  kinds,
  label,
  must,
  protectedRoles,
  safeBody,
  type Actor,
  type Space,
  type Task,
} from "./model.ts"
import {
  canRead,
  ceiling,
  has,
  human,
  live,
  person,
  privateRead,
  publishable,
  reviewable,
  root,
  sourceUpdate,
  teammate,
  under,
} from "./policy.ts"
import { recipe } from "./knowledge.ts"
import { canLearn, learnTask, procedure } from "./learning.ts"
import { automatic, canCheck, checksCurrent } from "./skill-checks.ts"
import { learningMetrics } from "./learning-metrics.ts"
import {
  checkProjectGrant,
  projectBrief,
  taskMilestone,
  taskProjectIndex,
  taskProjectVisible,
  visibleTask,
  type ProjectIndex,
} from "./project-worker.ts"

const developmentFields = {
  development_mode: z.enum(["self", "queued"]).optional(),
  execution: z
    .strictObject({
      backend: z.enum(["pi", "codex"]).optional(),
      effort: z.enum(efforts).optional(),
      model: z
        .string()
        .regex(modelName)
        .refine((s) => !s.includes("://"))
        .optional(),
      endpoint: z.string().regex(alias).optional(),
    })
    .nullable()
    .optional(),
}
const taskFields = {
  ...developmentFields,
  unit: key,
  title: label,
  agent: key.optional(),
  release: key.optional(),
  projectId: key.optional(),
}
export const workspace = {
  unit: z.strictObject({
    name: label,
    parent: key,
    kind: z.enum(["department", "branch", "team"]),
  }),
  seat: z.strictObject({
    member: key,
    unit: key,
    groups: keys,
    jobs: keys,
    remove: z.boolean().default(false),
  }),
  suspend: z.strictObject({ member: key, active: z.boolean() }),
  grant: z.strictObject({
    member: key,
    role: key,
    unit: key,
    days: z.int().min(1).max(365),
    reason: label,
  }),
  authorize: z.strictObject({ id: key }),
  revoke: z.strictObject({ id: key }),
  register: z.strictObject({
    name: label,
    publicKey: z.string().min(32).max(300),
  }),
  disable: z.strictObject({ id: key }),
  delegate: z.strictObject({
    task: key,
    units: keys.min(1),
    resources: keys.min(1),
    actions: z
      .array(
        z.enum([
          "knowledge.read",
          "knowledge.discover",
          "knowledge.cite",
          "private.manage_own",
          "compute.read",
          "script.run",
          "task.complete",
          "learning.propose",
          "project.read",
          "project.checkpoint",
        ]),
      )
      .min(1),
    minutes: z.int().min(1).max(60),
    purpose: label,
  }),
  task: z.strictObject(taskFields),
  taskSettings: z.strictObject({ id: key, ...developmentFields }),
  finish: z.strictObject({
    procedure: procedure.optional(),
    id: key,
    result: label,
    cancel: z.boolean().default(false),
  }),
  room: z.strictObject({ name: label, unit: key }),
  message: z.strictObject({
    id: key,
    body: z.string().min(1).max(4000),
    refs: keys,
  }),
  template: z.strictObject({ ...taskFields, name: label }),
  launch: z.strictObject({ id: key }),
  schedule: z.strictObject({ template: key, cron: label, zone: label }),
  pause: z.strictObject({ id: key }),
  query: z.strictObject({ text: z.string().max(180).default("") }),
  insights: z.strictObject({
    unit: key,
    months: z.int().min(1).max(24).default(6),
  }),
}
type Request = {
  [K in keyof typeof workspace]: { op: K } & z.infer<(typeof workspace)[K]>
}[keyof typeof workspace]
function checkTask(
  s: Space,
  a: Actor,
  t: Pick<Task, "unit" | "release" | "agent" | "projectId">,
  viewing?: ProjectIndex,
) {
  return (
    teammate(s, a, t.unit) &&
    taskProjectVisible(s, a, t, viewing) &&
    (!t.agent ||
      s.agents.some(
        (g) => g.id === t.agent && g.enabled && g.owner === a.member,
      )) &&
    (!t.release || canRead(s, a, get(s.releases, t.release)))
  )
}
function createTask(
  s: Space,
  a: Actor,
  t: Pick<
    Task,
    | "title"
    | "unit"
    | "release"
    | "agent"
    | "execution"
    | "development_mode"
    | "projectId"
  >,
  template?: string,
) {
  must(checkTask(s, a, t))
  safeBody(t.title)
  const row: Task = {
    id: id(),
    owner: a.member,
    title: t.title,
    development_mode: t.development_mode,
    execution: t.execution,
    agent: t.agent,
    unit: t.unit,
    release: t.release,
    projectId: t.projectId,
    state: "open",
    created: Date.now(),
    template,
  }
  s.tasks.push(row)
  audit(s, a, "task.created", row.id, t.unit)
  taskMilestone(s, a, row, "created")
  return row
}
function next(cron: string, zone: string, from: number) {
  try {
    must(cron.split(/\s+/).length === 5)
    new Intl.DateTimeFormat("en", { timeZone: zone })
    return CronExpressionParser.parse(cron, {
      tz: zone,
      currentDate: new Date(from),
    })
      .next()
      .getTime()
  } catch {
    must(false, "Use a five-field cron expression and IANA time zone", 422)
  }
}
export function tick(s: Space, now = Date.now()) {
  for (const v of s.schedules) {
    if (!v.enabled || v.next > now) continue
    const a = { member: v.owner },
      t = get(s.templates, v.template)
    if (v.epoch !== s.epoch || !checkTask(s, a, t)) {
      v.enabled = false
      audit(s, a, "schedule.suspended", v.id, t.unit)
      continue
    }
    createTask(s, a, t, t.id)
    v.next = next(v.cron, v.zone, now)
  }
}
export function report(
  s: Space,
  a: Actor,
  unit: string,
  months = 6,
  now = Date.now(),
) {
  must(!a.delegation && has(s, a, "analytics.growth", unit))
  const reuse = has(s, a, "analytics.reuse", unit)
  const date = new Date(now)
  const firstSubmission = new Map<string, number>()
  for (const r of s.releases)
    firstSubmission.set(
      r.logical,
      Math.min(r.submitted, firstSubmission.get(r.logical) ?? Infinity),
    )
  const published = s.releases.filter(
    (r) =>
      r.published &&
      under(s, r.scope.responsible, unit) &&
      has(s, a, "analytics.growth", r.scope.responsible),
  )
  const initial = new Map<string, number>()
  for (const r of published)
    initial.set(
      r.logical,
      Math.min(r.published!, initial.get(r.logical) ?? Infinity),
    )
  return Array.from({ length: months }, (_, i) => {
    const start = Date.UTC(
        date.getUTCFullYear(),
        date.getUTCMonth() - months + i + 1,
        1,
      ),
      end = Math.min(
        now + 1,
        Date.UTC(date.getUTCFullYear(), date.getUTCMonth() - months + i + 2, 1),
      )
    const rows = published.filter((r) => r.published! < end)
    const revisions = new Map(rows.map((r) => [r.id, r]))
    const stock = rows.filter((r) => !r.ended || r.ended >= end)
    const byKind = Object.fromEntries(
      kinds.map((k) => [
        k,
        new Set(stock.filter((r) => r.kind === k).map((r) => r.logical)).size,
      ]),
    )
    const department = (u: string) =>
      s.units.find((v) => v.kind === "department" && under(s, u, v.id))?.id
    const observations = reuse
      ? s.receipts.flatMap((x) => {
          if (
            !x.ok ||
            x.when < start ||
            x.when >= end ||
            !has(s, a, "analytics.reuse", x.unit)
          )
            return []
          const r = revisions.get(x.release)
          if (
            !r ||
            r.published! > x.when ||
            (r.ended && r.ended < x.when) ||
            !has(s, a, "analytics.reuse", r.scope.responsible)
          )
            return []
          if (r.kind === "script" && !x.run) return []
          return [
            {
              kind: r.kind,
              logical: r.logical,
              author: r.owner,
              origin: department(r.scope.responsible),
              unit: department(x.unit),
              task: x.task,
              consumer: x.by,
              outcome: x.outcome ?? outcomes[r.kind],
            },
          ]
        })
      : []
    const decisions = s.releases.filter(
      (r) =>
        r.decided &&
        r.decided >= start &&
        r.decided < end &&
        under(s, r.scope.responsible, unit) &&
        has(s, a, "analytics.growth", r.scope.responsible) &&
        firstSubmission.get(r.logical) === r.submitted,
    )
    const minutes = decisions
      .map((r) => (r.decided! - r.submitted) / 60000)
      .sort((a, b) => a - b)
    const mid = Math.floor(minutes.length / 2)
    const quality = {
      firstDecisions: minutes.length,
      firstPassRate: minutes.length
        ? decisions.filter((r) => r.verified).length / minutes.length
        : null,
      medianMinutes: minutes.length
        ? (minutes[mid] + minutes[Math.floor((minutes.length - 1) / 2)]) / 2
        : null,
    }
    return {
      month: new Date(start).toISOString().slice(0, 7),
      stock: new Set(stock.map((r) => r.logical)).size,
      byKind,
      firstPublished: [...initial.values()].filter((t) => t >= start && t < end)
        .length,
      quality,
      learning: learningMetrics(s, a, unit, start, end),
      ...(reuse
        ? adoption(
            stock.map((r) => r.logical),
            observations,
          )
        : {}),
    }
  })
}
export function projection(s: Space, a: Actor, text = "") {
  must(live(s, a))
  const match = (r: { title: string; body: string }) =>
    (r.title + "\n" + r.body).toLowerCase().includes(text.toLowerCase())
  const releases = s.releases
    .filter(
      (r) =>
        canRead(s, a, r) && canRead(s, a, r, "knowledge.discover") && match(r),
    )
    .map((r) => ({
      id: r.id,
      kind: r.kind,
      title: r.title,
      body: r.body,
      refs: r.refs,
      digest: r.digest,
      unit: r.scope.responsible,
      published: r.published,
      visibility: r.scope.visibility,
      project: r.project,
      learning: r.learning && {
        source: r.learning.source,
        dependency: r.learning.dependency,
        forkOf: r.learning.forkOf,
      },
    }))
  const drafts = s.drafts.filter((d) => privateRead(s, a, d) && match(d))
  if (a.delegation) {
    const task = get(s.tasks, a.delegation.task)
    must(!task.release || canRead(s, a, get(s.releases, task.release)))
    return {
      releases,
      drafts,
      task: visibleTask(s, a, task),
      ...(a.delegation.actions.includes("project.read")
        ? { projectBrief: projectBrief(s, a) }
        : {}),
    }
  }
  const m = human(s, a)
  // These indexes are local to the current transaction. They narrow the input
  // to the same policy evaluator and carry no decisions across requests.
  const grantsByMember = new Map<string, Space["grants"]>()
  for (const g of s.grants) {
    const grants = grantsByMember.get(g.member) ?? []
    grants.push(g)
    grantsByMember.set(g.member, grants)
  }
  const subject = (member: Space["members"][number]): Space => ({
    ...s,
    members: [member],
    grants: grantsByMember.get(member.id) ?? [],
  })
  const own = subject(m)
  const eligible = new Set(
    own.grants.flatMap((g) => capabilities[g.role] ?? []),
  )
  const possible = Object.values(capabilities)
    .flat()
    .filter((op) => eligible.has(op))
  const units = s.units.map((u) => ({
    ...u,
    member: teammate(s, a, u.id),
    actions: possible.filter((op) => has(own, a, op, u.id)),
  }))
  const admin = has(s, a, "role_grant.manage", root(s))
  const candidates = s.releases
    .filter(
      (r) =>
        r.owner === m.id ||
        reviewable(s, a, r) ||
        (r.status === "verified" &&
          canCheck(s, a, r) &&
          !checksCurrent(s, r)) ||
        publishable(s, a, r),
    )
    .map((r) => {
      const update = r.owner === m.id ? sourceUpdate(s, a, r) : undefined
      return {
        ...r,
        trial: s.trials.findLast((t) => t.candidate === r.id),
        sourceUpdate:
          update && releases.some((x) => x.id === update) ? update : undefined,
        automatic: automatic(r),
        checksCurrent: checksCurrent(s, r),
      }
    })
  const reviewUnits = (member: Space["members"][number]) => {
    if (
      !grantsByMember
        .get(member.id)
        ?.some((g) => capabilities[g.role]?.includes("review.decide"))
    )
      return []
    const view = subject(member)
    return units
      .filter((u) => has(view, { member: member.id }, "review.decide", u.id))
      .map((u) => u.id)
  }
  const people = s.members
    .filter((x) => admin || x.active)
    .map((x) => ({
      id: x.id,
      name: x.name,
      reviewUnits: reviewUnits(x),
      ...(admin ? { active: x.active, seats: x.seats } : {}),
    }))
  const canSee = (r: { release?: string }) =>
    !r.release || releases.some((x) => x.id === r.release)
  // A query needs the identity and unit only. Avoid synchronizing every
  // workspace board once per linked task when rendering a long work list.
  const projects = taskProjectIndex(s)
  const templates = s.templates.filter(
    (t) => t.owner === m.id && checkTask(s, a, t, projects),
  )
  const rooms = s.rooms
    .filter((r) => teammate(s, a, r.unit))
    .map((r) => ({
      ...r,
      messages: r.messages.filter((x) =>
        x.refs.every((ref) => canRead(s, a, get(s.releases, ref))),
      ),
    }))
  const charts = units
    .filter(
      (u) =>
        u.actions.includes("analytics.growth") &&
        (u.kind === "organization" ||
          u.kind === "department" ||
          !units
            .find((v) => v.id === u.parent)
            ?.actions.includes("analytics.growth")),
    )
    .map((u) => ({ id: u.id, name: u.name, series: report(own, a, u.id) }))
  return {
    id: s.id,
    name: s.name,
    me: m.id,
    canLearn: canLearn(s, a),
    epoch: s.epoch,
    units,
    people,
    roles: Object.keys(capabilities),
    grants: admin ? s.grants : [],
    recipe,
    releases,
    drafts,
    candidates,
    agents: s.agents.filter((g) => g.owner === m.id),
    tasks: s.tasks
      .filter((t) => t.owner === m.id && teammate(s, a, t.unit) && canSee(t))
      .map((t) => visibleTask(s, a, t, projects)),
    rooms,
    templates,
    schedules: s.schedules.filter((v) =>
      templates.some((t) => t.id === v.template),
    ),
    charts,
    events: s.events
      .filter((e) => e.actor === m.id || has(s, a, "audit.read", e.unit))
      .slice(-60)
      .reverse(),
    feedback: s.receipts
      .filter((x) => get(s.releases, x.release).owner === a.member)
      .map(({ id, release, when, ok }) => ({ id, release, when, ok })),
  }
}
export function operate(s: Space, a: Actor, q: Request) {
  const who = person(s, a)
  must(who && live(s, a))
  if (q.op === "query") return projection(s, a, q.text)
  if (q.op === "finish") {
    const t = get(s.tasks, q.id)
    must(
      t.owner === a.member &&
        teammate(s, { member: a.member }, t.unit) &&
        (!a.delegation ||
          (a.delegation.task === t.id &&
            ceiling(s, a, "task.complete", t.unit))) &&
        (!t.release || canRead(s, a, get(s.releases, t.release))),
    )
    conflict(["open", "running"].includes(t.state))
    safeBody(q.result)
    if (q.procedure) {
      must(!q.cancel, "Cancelled tasks cannot propose a skill", 422)
      learnTask(s, a, t, q.procedure)
    }
    // A completed task invalidates its delegation. Check and record its
    // project milestone before closing the task, in the same transaction.
    taskMilestone(s, a, t, q.cancel ? "cancelled" : "completed")
    const result = visibleTask(s, a, t)
    t.state = q.cancel ? "cancelled" : "done"
    t.result = q.result
    audit(s, a, "task." + t.state, t.id, t.unit)
    return { ...result, state: t.state, result: t.result }
  }
  human(s, a)
  const admin = (unit: string) => must(has(s, a, "role_grant.manage", unit))
  const log = (ref: string, unit = root(s), invalidate = false) => {
    if (invalidate) bump(s)
    audit(s, a, q.op, ref, unit)
    return { id: ref }
  }
  switch (q.op) {
    case "insights":
      return report(s, a, q.unit, q.months)
    case "unit": {
      must(has(s, a, "directory.manage", q.parent))
      const parent = get(s.units, q.parent)
      must(
        { department: "organization", branch: "department", team: "branch" }[
          q.kind
        ] === parent.kind,
      )
      const row = { name: q.name, parent: q.parent, kind: q.kind, id: id() }
      s.units.push(row)
      return log(row.id, row.id, true)
    }
    case "seat": {
      admin(q.unit)
      must(q.member !== who.id)
      const m = get(s.members, q.member)
      get(s.units, q.unit)
      m.seats = m.seats.filter((x) => x.source || x.unit !== q.unit)
      if (!q.remove)
        m.seats.push({ unit: q.unit, groups: q.groups, jobs: q.jobs })
      return log(m.id, q.unit, true)
    }
    case "suspend": {
      admin(root(s))
      must(q.member !== who.id)
      get(s.members, q.member).active = q.active
      return log(q.member, root(s), true)
    }
    case "grant": {
      admin(q.unit)
      must(
        Object.hasOwn(capabilities, q.role) &&
          q.role !== "member" &&
          q.member !== who.id &&
          get(s.members, q.member).active,
      )
      if (protectedRoles.includes(q.role))
        must(has(s, a, "administration.delegate", q.unit))
      const g = {
        id: id(),
        member: q.member,
        unit: q.unit,
        role: q.role,
        by: who.id,
        approved: protectedRoles.includes(q.role) ? undefined : who.id,
        expires: Date.now() + q.days * 86400000,
        source: "manual/" + digest(q.reason),
      }
      s.grants.push(g)
      return log(g.id, q.unit, true)
    }
    case "authorize": {
      const g = get(s.grants, q.id)
      admin(g.unit)
      must(
        !g.approved &&
          g.member !== who.id &&
          g.by !== who.id &&
          has(s, a, "administration.delegate", g.unit) &&
          has(s, { member: g.by }, "role_grant.manage", g.unit) &&
          has(s, { member: g.by }, "administration.delegate", g.unit),
      )
      g.approved = who.id
      return log(g.id, g.unit, true)
    }
    case "revoke": {
      const g = get(s.grants, q.id)
      admin(g.unit)
      g.expires = Date.now()
      return log(g.id, g.unit, true)
    }
    case "register": {
      must(
        q.publicKey.startsWith("-----BEGIN PUBLIC KEY-----") &&
          createPublicKey(q.publicKey).asymmetricKeyType === "ed25519",
      )
      conflict(!s.agents.some((g) => g.publicKey === q.publicKey))
      const g = {
        id: id(),
        owner: who.id,
        name: q.name,
        publicKey: q.publicKey,
        enabled: true,
      }
      s.agents.push(g)
      return log(g.id)
    }
    case "disable": {
      const g = get(s.agents, q.id)
      must(g.owner === who.id)
      g.enabled = false
      return log(g.id, root(s), true)
    }
    case "delegate": {
      const t = get(s.tasks, q.task)
      must(
        !q.actions.includes("learning.propose") ||
          q.actions.includes("task.complete"),
        "Allow task completion before skill proposals",
        422,
      )
      must(
        t.owner === who.id &&
          t.agent &&
          checkTask(s, a, t) &&
          t.state === "open" &&
          t.development_mode !== "self" &&
          (!t.release || q.resources.includes(t.release)),
      )
      for (const u of q.units) get(s.units, u)
      checkProjectGrant(s, a, t, q)
      for (const ref of q.resources)
        must(
          ref === t.projectId ||
            s.releases.some((r) => r.id === ref && canRead(s, a, r)) ||
            s.drafts.some((r) => r.id === ref && privateRead(s, a, r)),
        )
      const d = {
        id: id(),
        owner: who.id,
        agent: t.agent,
        task: t.id,
        units: q.units,
        resources: q.resources,
        actions: q.actions,
        until: Date.now() + q.minutes * 60000,
        epoch: s.epoch,
        recipient: who.id,
        purpose: q.purpose,
      }
      s.delegations.push(d)
      t.state = "running"
      for (const ref of q.resources) {
        const acting = { member: a.member, delegation: d }
        must(
          ref === t.projectId ||
            s.releases.some((r) => r.id === ref && canRead(s, acting, r)) ||
            s.drafts.some((r) => r.id === ref && privateRead(s, acting, r)),
        )
      }
      taskMilestone(s, a, t, "delegated")
      return log(d.id, t.unit)
    }
    case "task":
      return createTask(s, a, q)
    case "room": {
      must(teammate(s, a, q.unit))
      const r = { id: id(), unit: q.unit, name: q.name, messages: [] }
      s.rooms.push(r)
      return log(r.id, r.unit)
    }
    case "message": {
      const r = get(s.rooms, q.id)
      must(teammate(s, a, r.unit))
      safeBody(q.body)
      for (const ref of q.refs) must(canRead(s, a, get(s.releases, ref)))
      const row = {
        id: id(),
        by: a.member,
        body: q.body,
        time: Date.now(),
        refs: q.refs,
      }
      r.messages.push(row)
      return log(row.id, r.unit)
    }
    case "taskSettings": {
      const t = get(s.tasks, q.id)
      must(t.owner === a.member && checkTask(s, a, t))
      conflict(t.state === "open")
      if (q.development_mode !== undefined)
        t.development_mode = q.development_mode
      if (q.execution !== undefined) t.execution = q.execution
      log(t.id, t.unit)
      return t
    }
    case "template": {
      must(checkTask(s, a, q))
      const t = {
        id: id(),
        name: q.name,
        title: q.title,
        unit: q.unit,
        development_mode: q.development_mode,
        execution: q.execution,
        owner: who.id,
        release: q.release,
        projectId: q.projectId,
        agent: q.agent,
      }
      s.templates.push(t)
      return log(t.id, t.unit)
    }
    case "launch": {
      const t = get(s.templates, q.id)
      must(t.owner === a.member)
      return createTask(s, a, t, t.id)
    }
    case "schedule": {
      const t = get(s.templates, q.template)
      must(t.owner === a.member && checkTask(s, a, t))
      const row = {
        id: id(),
        owner: who.id,
        template: t.id,
        zone: q.zone,
        cron: q.cron,
        next: next(q.cron, q.zone, Date.now()),
        enabled: true,
        epoch: s.epoch,
      }
      s.schedules.push(row)
      return log(row.id, t.unit)
    }
    case "pause": {
      const v = get(s.schedules, q.id)
      must(v.owner === who.id)
      v.enabled = false
      return log(v.id)
    }
  }
}
