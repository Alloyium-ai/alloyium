import { btn, esc, icon, note, select, tag } from "./workspace.js"

// Use only the current authorized projection. The selection holds no snapshots
// or chat history. The next poll may revoke any record or citation.
export const emptyPortfolio = { projects: [], unlinked: [], units: [] }
export const projectSession = () => ({
  tab: "active",
  id: "",
  text: "",
  changed: false,
  limit: 25,
})
const states = ["active", "paused", "completed", "archived"]
const title = (x) => x[0].toUpperCase() + x.slice(1)
const plural = (n, label) => n + " " + label + (n === 1 ? "" : "s")
const when = (ms) =>
  new Date(ms).toLocaleString(undefined, {
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  })
function age(ms) {
  if (!ms) return ""
  const minutes = (Date.now() - ms) / 60000
  const elapsed =
    minutes < 1
      ? "Now"
      : minutes < 60
        ? Math.floor(minutes) + "m"
        : minutes < 1440
          ? Math.floor(minutes / 60) + "h"
          : Math.floor(minutes / 1440) + "d"
  return `<time datetime="${new Date(ms).toISOString()}" title="${esc(when(ms))}">${elapsed}</time>`
}
const unitName = (data, id) =>
  data.units.find((u) => u.id === id)?.name || "Workspace"
const noteBy = (n) => (n.agent ? n.actor + " · " + n.agent : n.actor)
const last = (p) =>
  p.latestUpdate ??
  p.notes.findLast((n) => n.kind !== "event") ??
  p.notes.at(-1)
const marker = (p) =>
  p.state !== "active"
    ? title(p.state)
    : p.needsDecision
      ? "Decision needed"
      : p.blocked
        ? "Blocked"
        : p.stale
          ? "Overdue"
          : p.flags.length
            ? "Check in"
            : "In progress"
const attention = (p) =>
  p.state === "active" &&
  (p.needsDecision || p.blocked || p.stale || p.flags.length > 0)
const matchesEpic = (e, text) =>
  e.title.toLowerCase().includes(text) ||
  String(e.externalId) === text.replace(/^#/, "")
const matches = (item, text, brain) =>
  (item.externalId != null &&
    String(item.externalId) === text.replace(/^#/, "")) ||
  (item.epics
    ? item.epics.some((e) => matchesEpic(e, text))
    : matchesEpic(item, text)) ||
  [
    item.name,
    item.title,
    item.goal,
    item.owner,
    item.next,
    item.blocker,
    item.nextOwner,
    item.source,
    ...(item.agents ?? []),
  ].some((value) => value?.toLowerCase().includes(text)) ||
  (brain &&
    [
      ...item.notes,
      item.latestDecision,
      item.latestHandoff,
      item.latestBlocker,
      item.latestUpdate,
    ].some((n) => n?.body.toLowerCase().includes(text)))

export function epicMatches(data, needle) {
  const { projects, unlinked } = data.portfolio ?? emptyPortfolio
  const found = []
  for (const p of projects) {
    for (const e of p.epics) {
      if (matchesEpic(e, needle))
        found.push([
          epicName(e),
          "project",
          p.id,
          p.name + " · " + sourceLabel(e),
        ])
      if (found.length === 15) return found
    }
  }
  for (const e of unlinked) {
    if (matchesEpic(e, needle))
      found.push([
        epicName(e),
        "projectFindEpic",
        e.id,
        "Unlinked · " + sourceLabel(e),
      ])
    if (found.length === 15) break
  }
  return found
}

// A permission expiry can remove a record or release without changing the
// workspace epoch. Never leave revoked names in a picker or open project form.
export function editorAccessChanged(modal, previous, next) {
  if (
    !modal.querySelector(
      ".project-form, [name=projectId], [data-act=project], [name=actions] option[value='project.read']",
    )
  )
    return false
  const before = previous.portfolio ?? emptyPortfolio
  const after = next.portfolio ?? emptyPortfolio
  const available = new Map(after.projects.map((p) => [p.id, p]))
  const missing = (from, to) => {
    const ids = new Set(to.map((x) => x.id))
    return from.some((x) => !ids.has(x.id))
  }
  return (
    before.projects.some(
      (p) =>
        !available.has(p.id) ||
        (p.canEdit && !available.get(p.id).canEdit) ||
        (p.canCheckpoint && !available.get(p.id).canCheckpoint),
    ) ||
    missing(before.units, after.units) ||
    (!!modal.querySelector("[data-epic]") &&
      !after.unlinked.some(
        (e) => e.id === modal.querySelector("[data-epic]").dataset.epic,
      )) ||
    (!!modal.querySelector("[name=release]") &&
      missing(previous.releases, next.releases))
  )
}

export function projectItems(data, view, brain = false) {
  const { projects, unlinked } = data.portfolio ?? emptyPortfolio
  const rows = brain
    ? projects
    : view.tab === "unlinked"
      ? unlinked
      : projects.filter((p) => p.state === view.tab)
  const text = view.text.trim().toLowerCase()
  const list = rows
    .filter(
      (p) => (!view.changed || p.changed) && (!text || matches(p, text, brain)),
    )
    .sort((a, b) => {
      const rank = (p) => (p.needsDecision ? 0 : attention(p) ? 1 : 2)
      const priority = { high: 0, normal: 1, low: 2 }
      return (
        rank(a) - rank(b) ||
        (priority[a.priority] ?? 1) - (priority[b.priority] ?? 1) ||
        (b.updated ?? 0) - (a.updated ?? 0) ||
        a.id.localeCompare(b.id)
      )
    })
  // A result opened from global search can fall beyond the loaded page.
  // Keep that selection rendered without expanding a thousand other rows.
  const selected = view.id ? list.findIndex((p) => p.id === view.id) : -1
  if (selected >= view.limit) list.unshift(...list.splice(selected, 1))
  return list
}
export function currentProject(data, view, brain) {
  const list = projectItems(data, view, brain)
  return list.find((p) => p.id === view.id) ?? list[0]
}
export function projectSpotlight(data) {
  const rows = data.portfolio?.projects.filter((p) => attention(p)) ?? []
  if (!rows.length) return ""
  return `<section class="card project-home"><span class="indicator gold">${icon("Projects")}</span>
     <div class="grow"><h3>${plural(rows.length, "project")} ${rows.length === 1 ? "needs" : "need"} attention</h3>
     <p>${plural(rows.filter((p) => p.needsDecision).length, "decision")} · ${rows.filter((p) => p.blocked).length} blocked · ${rows.filter((p) => p.stale).length} overdue</p></div>
     ${btn("View projects", "nav", "Projects", "link")}</section>`
}
const epicName = (e) =>
  e.title === "Epic " + e.externalId
    ? e.title
    : "Epic " + e.externalId + " · " + e.title
export const sourceLabel = (p) =>
  p.source === "local"
    ? "Workspace"
    : p.source + (p.externalId ? " #" + p.externalId : "")
// Names can repeat across feeds even in the same unit.
function projectChoices(rows) {
  const counts = new Map()
  for (const p of rows) {
    const key = p.name.toLowerCase()
    counts.set(key, (counts.get(key) ?? 0) + 1)
  }
  return rows.map((p) => [
    p.id,
    counts.get(p.name.toLowerCase()) > 1
      ? p.name + " · " + sourceLabel(p)
      : p.name,
  ])
}
function row(data, item, selected, brain) {
  const linked = !!item.epics
  const label = linked ? marker(item) : "Unlinked"
  const warn = !linked || attention(item)
  const glyph = !linked
    ? "epic"
    : brain
      ? "Agent Brain"
      : item.state === "paused"
        ? "paused"
        : item.state === "completed"
          ? "done"
          : item.stale
            ? "Routines"
            : "projectBox"
  const fields = linked
    ? [
        item.owner,
        plural(item.epics.length, "epic"),
        item.priority === "high" ? "High priority" : "",
        unitName(data, item.unit),
        item.source !== "local" ? sourceLabel(item) : "",
      ]
    : [unitName(data, item.unit), sourceLabel(item), item.state]
  const detail = !linked
    ? ""
    : brain
      ? last(item)?.body || item.goal
      : item.blocker ||
        item.latestBlocker?.body ||
        item.next ||
        item.goal ||
        item.flags[0]
  return `<button type="button" class="project-row" data-act="${linked ? "projectOpen" : "projectEpic"}" data-id="${esc(item.id)}" aria-pressed="${selected === item.id}">
    <span class="indicator ${item.stale ? "violet" : warn && !item.needsDecision ? "gold" : linked && !brain && !warn ? "blue" : ""}">${icon(glyph)}</span>
    <span class="grow"><span class="project-title"><b>${esc(linked ? item.name : epicName(item))}</b>${age(item.updated)}</span>
    <span class="project-facts"><span class="${warn ? "project-attention" : "mint"}">${esc(label)}</span>${fields
      .filter(Boolean)
      .map((v) => "<span>" + esc(v) + "</span>")
      .join("")}</span>
    ${detail ? '<span class="project-next">' + esc(detail) + "</span>" : ""}</span>${icon("forward")}</button>`
}

export function projectList(data, view, brain = false) {
  const { projects, unlinked, units } = data.portfolio ?? emptyPortfolio
  const list = projectItems(data, view, brain)
  const selected = list.find((p) => p.id === view.id) ?? list[0]
  const inbox = !brain && view.tab === "unlinked"
  const subset = list.slice(0, view.limit)
  const active = projects.filter((p) => p.state === "active")
  const summary =
    plural(active.length, "active project") +
    " · " +
    plural(
      active.reduce((n, p) => n + p.epics.length, 0),
      "linked epic",
    ) +
    " · " +
    plural(unlinked.length, "unlinked epic")
  const heading = brain
    ? ""
    : `<div class="project-heading"><h1>Projects</h1>${units.length ? btn("New project", "projectCreate", "", "primary") : ""}</div>
    <p class="sub">${summary}</p><div class="project-tabs" role="group" aria-label="Project views">
    ${[...states, "unlinked"].map((tab) => `<button type="button" data-act="projectTab" data-id="${tab}" aria-pressed="${view.tab === tab}">${title(tab)}${tag(tab === "unlinked" ? unlinked.length : projects.filter((p) => p.state === tab).length)}</button>`).join("")}</div>`
  const group = (label, rows) =>
    rows.length
      ? `<h2>${esc(label)}</h2>${rows.map((p) => row(data, p, selected?.id, brain)).join("")}`
      : ""
  const rows = inbox
    ? group("Epics awaiting a project", subset)
    : brain
      ? group("Shared project records", subset)
      : view.tab === "active"
        ? group("Needs attention", subset.filter(attention)) +
          group(
            "In progress",
            subset.filter((p) => !attention(p)),
          )
        : group(title(view.tab) + " projects", subset)
  const empty =
    view.text || view.changed
      ? "No matching records in this view."
      : inbox
        ? "All available epics are linked."
        : "No projects in this view."
  return `<div class="portfolio">${heading}
    <div class="project-select"><input id="project-search" type="search" aria-label="Search projects and epics" placeholder="${brain ? "Search projects, epics and recent updates…" : "Search projects and epics…"}" maxlength="180" value="${esc(view.text)}">
    ${inbox ? "" : `<button type="button" data-act="projectChanged" aria-pressed="${view.changed}">Since last visit</button>`}</div>
    ${view.changed ? '<div class="project-tools"><span>Changes since you last marked these projects as seen' + (subset.length > 500 ? " · First 500 at a time" : "") + "</span>" + (subset.length ? btn("Mark as seen", "projectSeen", "", "link") : "") + "</div>" : ""}
    ${rows || '<section class="card">' + note(empty) + "</section>"}
    ${list.length > subset.length ? '<div class="project-tools"><span>' + subset.length + " of " + list.length + "</span>" + btn("Show more", "projectMore") + "</div>" : ""}
  </div>`
}

const fact = (label, text) =>
  text
    ? `<div class="project-tip"><small>${esc(label)}</small>${note(text)}</div>`
    : ""
const epic = (e) =>
  `<details class="project-epic"><summary>${icon("epic")} ${esc(epicName(e))}</summary><p>${esc([e.state, e.blocked ? e.blocked + " blocked" : "", e.source, e.updated ? when(e.updated) : ""].filter(Boolean).join(" · "))}</p></details>`
export function projectPanel(data, view, brain, fresh = false) {
  const item = currentProject(data, view, brain)
  const primary = `<h3 class="byline">${icon("Ask")} Atlas · Primary agent</h3>`
  if (!item)
    return {
      title: "All projects",
      body:
        primary +
        note("Ask about the projects you can access.") +
        '<div class="stack">' +
        [
          "What’s blocked across my projects?",
          "Which projects have gone quiet?",
        ]
          .map((q) => btn(q, "prompt", q))
          .join("") +
        "</div>",
    }
  const { id } = item
  if (!item.epics) {
    const candidates = targets(data, item)
    const canCreate = data.portfolio.units.some((u) => u.id === item.unit)
    return {
      title: "Unlinked epic",
      body:
        primary +
        `<h3>${esc(epicName(item))}</h3>` +
        fact("Source", sourceLabel(item) + " · " + unitName(data, item.unit)) +
        fact(
          "Status",
          [
            item.state,
            item.blocked ? item.blocked + " blocked" : "",
            item.updated ? when(item.updated) : "",
          ]
            .filter(Boolean)
            .join(" · "),
        ) +
        (candidates.length || canCreate
          ? ""
          : note("No editable projects in this unit.")),
      actions: `<div class="project-panel-tools">
      ${candidates.length ? btn("Link epic to project", "projectLink", id, "primary") : ""}
      ${canCreate ? btn("Track as a new project", "projectCreate", id, "link") : ""}</div>`,
    }
  }
  const p = item,
    latest = last(p)
  const recent = p.notes.slice(-3)
  const highlights = [
    p.latestBlocker,
    p.latestDecision,
    p.latestHandoff,
  ].filter((n) => n && !(brain ? recent : [latest]).some((x) => x?.id === n.id))
  const facts = brain
    ? timeline(data, recent)
    : fact(
        latest ? title(latest.kind) + " · " + noteBy(latest) : "Project goal",
        latest?.body || p.goal,
      )
  const body =
    primary +
    (p.goal && latest ? `<div class="answer">${esc(p.goal)}</div>` : "") +
    facts +
    fact("Blocker", p.blocker) +
    fact("Next" + (p.nextOwner ? " · " + p.nextOwner : ""), p.next) +
    (p.flags.length ? fact("Review", p.flags.join(" · ")) : "") +
    highlights
      .map((n) => fact("Latest " + n.kind + " · " + noteBy(n), n.body))
      .join("") +
    (p.epics.length
      ? "<small>Linked epics</small>" + p.epics.slice(0, 3).map(epic).join("")
      : "")
  const actions = `<div class="project-panel-tools">
    ${fresh ? "" : btn("Start a fresh session", "projectFresh", id, "primary")}
    ${btn("Open project record", "projectRecord", id, fresh ? "primary" : "link")}
    ${
      p.canEdit
        ? (p.canCheckpoint !== false
            ? btn("Add update", "projectNote", id, "link")
            : "") +
          btn("Edit project", "projectEdit", id, "link") +
          (p.state === "active" || p.state === "paused"
            ? btn(
                p.state === "paused" ? "Resume project" : "Pause project",
                "projectPause",
                id,
                "link",
              )
            : "")
        : ""
    }${btn(brain ? "View project" : "View in Brain", "projectSwitch", id, "link")}</div>`
  return { title: p.name, body, actions, selected: true }
}
function timeline(data, notes) {
  return (
    '<ol class="project-events">' +
    notes
      .slice()
      .reverse()
      .map((n) => {
        const reference =
          n.release && data.releases.find((r) => r.id === n.release)
        return `<li><b>${esc(title(n.kind))} · ${esc(noteBy(n))}</b>
      <p>${esc(when(n.time))}</p>${note(n.body)}
      ${reference ? btn(reference.title, "read", reference.id, "link") : ""}</li>`
      })
      .join("") +
    "</ol>"
  )
}
export function projectRecord(data, p) {
  const blockedBy = p.dependsOn
    .map((id) => data.portfolio.projects.find((r) => r.id === id))
    .filter(Boolean)
  return `<div class="project-record" data-record="${esc(p.id)}">
    ${note([unitName(data, p.unit), sourceLabel(p), "Revision " + p.version, when(p.updated)].join(" · "))}
    <div class="project-facts">${tag(marker(p), attention(p) ? "gold" : "")}${tag(title(p.priority) + " priority")}</div>
    ${fact("Goal", p.goal)}${fact("Owner", p.owner)}${fact("Agents", p.agents.join(", "))}
    ${fact("Blocker", p.blocker)}${fact("Next" + (p.nextOwner ? " · " + p.nextOwner : ""), p.next)}
    ${p.latestBlocker ? fact("Latest blocker · " + noteBy(p.latestBlocker), p.latestBlocker.body) : ""}
    ${p.checkIn ? fact("Next check-in", when(p.checkIn)) : ""}${fact("Review", p.flags.join(" · "))}
    ${blockedBy.length ? '<h3>Depends on</h3><div class="actions">' + blockedBy.map((r) => btn(r.name, "project", r.id, "link")).join("") + "</div>" : ""}
    <div class="actions">${btn("Start a fresh session", "projectFresh", p.id, "primary")}
      ${p.canEdit ? (p.canCheckpoint !== false ? btn("Add update", "projectNote", p.id) : "") + btn("Edit project", "projectEdit", p.id) : ""}
    </div>
    <h3>Linked epics</h3><div>${p.epics.map(epic).join("") || note("No linked epics.")}</div>
    <h3>Project history</h3><div id="project-history">
    ${p.notes.length ? timeline(data, p.notes) : note("No updates recorded.")}</div>
    ${p.notes.length >= 40 && p.moreHistory !== false ? btn("Older updates", "projectHistory", p.notes[0].id) : ""}
    </div>`
}
export function historyBatch(data, batch) {
  return (
    timeline(data, batch.notes) +
    (batch.before ? btn("Older updates", "projectHistory", batch.before) : "")
  )
}

export function targets(data, e) {
  return data.portfolio.projects.filter(
    (p) =>
      p.canEdit &&
      p.unit === e.unit &&
      !["workspace", "forgejo"].includes(p.source),
  )
}
const input = (name, label, value = "", size = 120, required = false) =>
  `<label>${esc(label)}<input name="${name}" value="${esc(value)}" maxlength="${size}" ${required ? "required" : ""}></label>`
const body = (name, label, value = "", required = false) =>
  `<label>${esc(label)}<textarea name="${name}" maxlength="2000" rows="2" ${required ? "required" : ""}>${esc(value)}</textarea></label>`
function localTime(checkIn) {
  if (checkIn == null) return ""
  const t = new Date(checkIn)
  return new Date(t.getTime() - t.getTimezoneOffset() * 60000)
    .toISOString()
    .slice(0, 16)
}
export function projectForm(data, p, e) {
  const units = data.portfolio.units.filter((u) => !e || e.unit === u.id)
  const dependencies = p
    ? projectChoices(
        data.portfolio.projects.filter(
          (other) => other.unit === p.unit && other.id !== p.id,
        ),
      )
    : []
  return `<div class="project-form stack" ${e ? 'data-epic="' + esc(e.id) + '"' : ""}>
    ${note(e ? "Starts with " + epicName(e) + "." : "Project details and updates are shared with authorized teammates.")}
    ${input("name", "Project name", p?.name ?? e?.title?.slice(0, 200), 200, true)}
    ${
      p
        ? note(unitName(data, p.unit) + " · " + sourceLabel(p))
        : select(
            "unit",
            "Unit",
            units.map((u) => [u.id, u.name]),
          )
    }
    ${body("goal", "Goal", p?.goal)}
    <div class="grid">
      ${input("owner", "Project owner", p?.owner, 120, !!p)}
      ${select(
        "priority",
        "Priority",
        ["high", "normal", "low"].map((x) => [x, title(x)]),
        p?.priority ?? "normal",
      )}
    </div>
    ${input("agents", "Participating agents · comma separated", p?.agents.join(", "), 4000)}
    ${body("next", "Next action", p?.next)}
    <div class="grid">
      ${input("nextOwner", "Next owner", p?.nextOwner)}
      <label>Next check-in · local time<input name="checkIn" type="datetime-local" min="1970-01-02T00:00" value="${localTime(p?.checkIn)}"></label>
    </div>
    ${
      p
        ? select(
            "state",
            "Status",
            states.map((s) => [s, title(s)]),
            p.state,
          ) +
          body("blocker", "Blocker", p.blocker) +
          `<label class="project-check"><input type="checkbox" name="needsDecision" ${p.needsDecision ? "checked" : ""}>Needs a decision</label>` +
          (dependencies.length
            ? select("dependsOn", "Depends on", dependencies, p.dependsOn, true)
            : "")
        : ""
    }
  </div>`
}
export function projectFields(fields, form, p, e) {
  const { name, goal, owner, priority, next, nextOwner } = fields
  const agents =
    p?.agents.join(", ") === fields.agents
      ? p.agents
      : [
          ...new Set(
            fields.agents
              .split(",")
              .map((x) => x.trim())
              .filter(Boolean),
          ),
        ]
  if (agents.length > 32 || agents.some((x) => x.length > 120))
    throw Error("Use up to 32 agent names of 120 characters or fewer.")
  const result = {
    name: name.trim(),
    goal: goal.trim(),
    priority,
    agents,
    next: next.trim(),
    nextOwner: nextOwner.trim(),
  }
  if (!result.name) throw Error("Enter a project name.")
  if (owner.trim()) result.owner = owner.trim()
  if (fields.checkIn !== localTime(p?.checkIn))
    result.checkIn = fields.checkIn ? new Date(fields.checkIn).getTime() : null
  if (!p)
    return { ...result, unit: fields.unit, ...(e ? { epicId: e.id } : {}) }
  result.state = fields.state
  result.blocker = fields.blocker.trim()
  result.needsDecision = form.has("needsDecision")
  const deps = form.getAll("dependsOn")
  if (deps.length > 64) throw Error("Choose up to 64 dependencies.")
  if (
    deps.length !== p.dependsOn.length ||
    deps.some((k) => !p.dependsOn.includes(k))
  )
    result.dependsOn = deps
  const changes = Object.fromEntries(
    Object.entries(result).filter(
      ([k, v]) => JSON.stringify(v) !== JSON.stringify(p[k]),
    ),
  )
  if (!Object.keys(changes).length)
    throw Error("Make a change to save this project.")
  return { id: p.id, version: p.version, ...changes }
}

export function updateForm(data, p) {
  return `<div class="project-form stack">
    ${note("Shared with authorized readers of " + p.name + ". A blocker update marks this project blocked until the next visible update. Use Edit project for a lasting blocker or next action.")}
    ${select(
      "kind",
      "Update type",
      ["progress", "decision", "blocker", "handoff", "lesson"].map((k) => [
        k,
        title(k),
      ]),
    )}
    ${body("body", "Summary", "", true)}
    ${select("release", "Agent Brain evidence", [["", "No reference"], ...data.releases.map((r) => [r.id, r.title])])}
  </div>`
}
export function linkForm(e, available) {
  return `<div class="project-form stack" data-epic="${esc(e.id)}">
    ${note(epicName(e) + " · " + e.source)}
    ${select(
      "id",
      "Project",
      [["", "Choose a project"], ...projectChoices(available)],
      e.suggest,
    )}
    ${note("This adds an existing epic to the project. The original taskboard record stays in place.")}
  </div>`
}
export function taskProjectChoice(data, unit) {
  const items = (data.portfolio?.projects ?? []).filter(
    (p) => p.unit === unit && p.state === "active" && p.canEdit,
  )
  return select("projectId", "Project", [
    ["", "No linked project"],
    ...projectChoices(items),
  ])
}
