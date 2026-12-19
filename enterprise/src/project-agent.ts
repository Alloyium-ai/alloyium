import { get, must } from "./model.ts"
import type { ProjectPortfolio, ProjectView } from "./project-types.ts"

export type ProjectQuestion = {
  project?: string
  portfolio?: boolean
  fresh?: boolean
}

export function isProjectQuestion(question: string, scope: ProjectQuestion) {
  return (
    scope.project !== undefined ||
    scope.portfolio ||
    scope.fresh ||
    (!/^(shared knowledge|knowledge growth) — /i.test(question) &&
      /\b(projects?|portfolio|epics?|handoffs?|gone quiet|since my last visit)\b/i.test(
        question,
      ))
  )
}

const day = 86_400_000
const date = (ms: number) => new Date(ms).toISOString().slice(0, 10)
const compact = (text: string, max = 240) => {
  const line = text.replace(/\s+/g, " ").trim()
  return line.length > max ? line.slice(0, max - 1) + "…" : line
}

const words = (s: string) => " " + s.replace(/[^\p{L}\d]+/gu, " ").trim() + " "

// Use the same visibility-filtered projection as Projects and Agent Brain.
// In particular a visible dependency edge never authorizes a new project read.
function dependencies(p: ProjectView, visible: Map<string, ProjectView>) {
  return p.dependsOn.flatMap((id) => {
    const target = visible.get(id)
    return target && target.state !== "completed" ? [target.name] : []
  })
}

function priority(p: ProjectView) {
  const attention = p.needsDecision ? 0 : p.blocked ? 1 : p.stale ? 2 : 3
  return attention * 3 + { high: 0, normal: 1, low: 2 }[p.priority]
}

// Explicitly qualify short names like “A” or “IT” so a single project cannot
// absorb a question about the whole portfolio. Never build a regexp from a name.
function mentionsName(question: string, tokens: string, name: string) {
  const title = name.toLowerCase()
  const phrase = words(title)
  return (
    question.includes('"' + title + '"') ||
    (phrase.length > 2 && tokens.includes(" project" + phrase)) ||
    (phrase.length >= 5 && tokens.includes(phrase))
  )
}

// Imported projects may predate the registry. “Started” refers only to the
// date the project was first tracked here, never to the age of its last epic.
function trackedPeriod(q: string, now: number) {
  if (!/\b(created|started|added|tracked)\b/.test(q)) return
  const relative =
    /\b(\d{1,3}|one|two|three|four|five|six) (day|week)s? ago\b/.exec(q)
  if (!relative) return
  const [, count, scale] = relative
  const amount =
    Number(count) ||
    ["", "one", "two", "three", "four", "five", "six"].indexOf(count)
  if (amount < 1) return
  const period = scale === "week" ? 7 * day : day
  const end = now - amount * period
  return { start: end - period, end }
}

function shortlist(visible: Map<string, ProjectView>, q: string, now: number) {
  const states = q.match(/\b(paused|archived|completed|active)\b/g) ?? []
  const changed = /\b(changed|changes|since|new|updates?)\b/.test(q)
  const blocked =
    /\b(blocked|blocking|blockers?|stuck|waiting|dependencies)\b/.test(q)
  const quiet = /\b(quiet|stale|overdue|inactive|silent|stalled)\b/.test(q)
  const decision =
    /\b(decisions?|decide|needs? me|approval|waiting (on|for) me)\b/.test(q)
  const dated = changed && /\b(yesterday|today|last week)\b/.exec(q)?.[1]
  const since =
    dated === "last week"
      ? now - 7 * day
      : dated
        ? Math.floor(now / day) * day - (dated === "today" ? 0 : day)
        : 0
  const mention = /\bepic\s*#?\s*(\d+)\b/.exec(q)?.[1]
  const tracked = trackedPeriod(q, now)
  const rows = [...visible.values()]
  const tokens = words(q)
  const named = rows.filter((p) => mentionsName(q, tokens, p.name))
  const downstream =
    named.length &&
    /\b(blocked by|depend(?:s|ent)? on|waiting (on|for))\b/.test(q)
      ? new Set(named.filter((p) => p.state !== "completed").map((p) => p.id))
      : undefined
  const pool = named.length && !downstream ? named : rows
  return pool
    .filter((p) => {
      if (states.length && !states.some((state) => state === p.state))
        return false
      if (mention && !p.epics.some((e) => e.externalId === Number(mention)))
        return false
      if (tracked && (p.created <= tracked.start || p.created > tracked.end))
        return false
      if (since && p.updated < since) return false
      if (changed && !since && !p.changed) return false
      if (downstream) return p.dependsOn.some((id) => downstream.has(id))
      if (named.length || mention || tracked) return true
      if (
        !states.length &&
        !changed &&
        !since &&
        !q.includes("all projects") &&
        p.state !== "active"
      )
        return false
      if (decision) return p.needsDecision
      if (quiet) return p.stale
      if (/\b(another|other) projects?\b/.test(q) && blocked)
        return dependencies(p, visible).length > 0
      if (blocked) return p.blocked || dependencies(p, visible).length > 0
      if (/\battention\b/.test(q))
        return p.needsDecision || p.stale || p.blocked || p.flags.length > 0
      return true
    })
    .sort(
      (a, b) =>
        (changed ? 0 : priority(a) - priority(b)) ||
        b.updated - a.updated ||
        a.id.localeCompare(b.id),
    )
}

// Build a bounded handoff from canonical fields and the latest attributable
// evidence. Only visible notes can enter a handoff or a model prompt.
function describe(
  p: ProjectView,
  visible: Map<string, ProjectView>,
  detail: boolean,
  question: string,
) {
  const deps = dependencies(p, visible)
  const flags = [
    p.state,
    p.needsDecision && "needs a decision",
    p.blocked && "blocked",
    p.stale && "overdue",
  ].filter(Boolean)
  const lines = [
    compact(p.name) + " · " + flags.join(" · "),
    "Owner · " + (p.owner || "Unassigned") + " · Updated " + date(p.updated),
    /\b(created|started|added|tracked)\b/.test(question) &&
      "Added to Projects · " + date(p.created),
    detail && p.goal && "Goal · " + compact(p.goal, 500),
    detail && p.agents.length && "Agents · " + compact(p.agents.join(", ")),
    p.blocker && "Blocker · " + compact(p.blocker),
    deps.length && "Depends on · " + compact(deps.join(", ")),
    p.checkIn && "Check-in · " + date(p.checkIn),
    p.flags.length &&
      "Review · " + compact(detail ? p.flags.join(", ") : p.flags[0]),
  ]
  const mentioned = Number(/\bepic\s*#?\s*(\d+)\b/.exec(question)?.[1])
  const direct = p.epics.filter((e) => e.externalId === mentioned)
  const rest = p.epics.filter((e) => e.externalId !== mentioned)
  const blocked = (e: ProjectView["epics"][number]) =>
    e.blocked || /^blocked$/i.test(e.state)
  const selected = direct.concat(
    rest.filter(blocked),
    detail ? rest.filter((e) => !blocked(e)) : [],
  )
  if (selected.length && (detail || !p.blocker || /epic/.test(question))) {
    const limit = detail ? 5 : 1
    const names = selected
      .slice(0, limit)
      .map(
        (e) =>
          "#" +
          e.externalId +
          " " +
          compact(e.title, 80) +
          " (" +
          e.state +
          ")",
      )
    lines.push(
      "Epics · " +
        names.join(", ") +
        (selected.length > limit
          ? " and " + (selected.length - limit) + " more"
          : ""),
    )
  }
  const notes = [p.notes.at(-1), p.latestUpdate ?? p.latestBlocker]
  if (detail || /\bdecisions?\b/.test(question))
    notes.push(
      p.latestDecision ?? p.notes.findLast((n) => n.kind === "decision"),
    )
  if (detail || /\bhandoffs?\b/.test(question))
    notes.push(p.latestHandoff ?? p.notes.findLast((n) => n.kind === "handoff"))
  const cited = new Set<string>()
  for (const note of notes) {
    if (!note || cited.has(note.id)) continue
    cited.add(note.id)
    const kind =
      note.kind === "event"
        ? "Update"
        : note.kind[0].toUpperCase() + note.kind.slice(1)
    lines.push(
      kind +
        " · " +
        date(note.time) +
        " · " +
        (note.agent || note.actor) +
        " · " +
        compact(note.body, detail ? 400 : 150),
    )
  }
  if (p.next || p.nextOwner || p.state === "active") {
    lines.push(
      (p.state === "paused" ? "On resume · " : "Next · ") +
        (p.nextOwner || "Unassigned") +
        " · " +
        (compact(p.next, detail ? 500 : 180) || "No next action recorded."),
    )
  }
  return lines.filter(Boolean).join("\n")
}

export function projectAgent(
  portfolio: ProjectPortfolio,
  question: string,
  scope: ProjectQuestion,
  now = Date.now(),
) {
  const visible = new Map(portfolio.projects.map((p) => [p.id, p]))
  const q = question.toLowerCase()
  const fresh = scope.fresh === true
  must(!fresh || scope.project, "Choose a project for a fresh session.", 422)
  const matches = scope.project
    ? [get(portfolio.projects, scope.project)]
    : shortlist(visible, q, now)
  const rows = matches.slice(0, 6)
  const sources = rows.map((p) => ({
    id: p.id,
    title: p.name,
    action: "project" as const,
    detail: "Revision " + p.version,
    revision: p.version,
  }))
  const parts: string[] = []
  if (fresh) parts.push("Fresh session · No previous chat")
  if (!rows.length) parts.push("No projects match in your current view.")
  if (matches.length > rows.length)
    parts.push(
      "Showing " +
        rows.length +
        " of " +
        matches.length +
        " matching projects.",
    )
  rows.forEach((p, i) =>
    parts.push(
      "[" + (i + 1) + "] " + describe(p, visible, rows.length === 1, q),
    ),
  )
  if (!scope.project && portfolio.unlinked.length) {
    const n = portfolio.unlinked.length
    parts.push(
      n +
        (n === 1 ? " unlinked epic awaits" : " unlinked epics await") +
        " review in Projects.",
    )
  }
  return { answer: parts.join("\n\n"), sources, fresh }
}
