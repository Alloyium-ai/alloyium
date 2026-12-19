import {
  frame,
  assistant,
  dashboard,
  navigation,
  esc,
  btn,
  note,
  tag,
  icon,
  brand,
  select,
} from "./workspace.js"
import { createFleetChat } from "./fleet-chat.js"
import * as projects from "./projects.js"
import { learningSummary, overview } from "./overview.js"
import {
  captureForm,
  checks,
  omissionFields,
  procedure,
  recordedOmissions,
  requiredPhrases,
  sourceLabel,
  stepHelp,
  timingForm,
  timings,
} from "./learning.js"

const sample = new URLSearchParams(location.search).get("sample") === "1"
const demo = sample ? await import("./sample.js") : null
const currentPage = () =>
  location.hash === "#rooms"
    ? "Rooms"
    : location.hash === "#projects"
      ? "Projects"
      : "My work"
let projectView = projects.projectSession()
const projectBrain = () => page === "Agent Brain" && filter === "Projects"
const projectPage = () => page === "Projects" || projectBrain()
const projectById = (id) => data.portfolio?.projects.find((p) => p.id === id)
let context = "Current view"
let questionDraft = ""
let pinned = null
const $ = (q) => document.querySelector(q),
  root = $("#root"),
  modal = $("dialog")
const field = (name, title, value = "", type = "text", opt = "") =>
  `<label>${esc(title)}<input type="${type}" name="${name}" value="${esc(value)}" ${opt} required></label>`
const area = (name, label, v = "", rows = 4) =>
  `<label>${esc(label)}<textarea name="${name}" rows="${rows}" required>${esc(v)}</textarea></label>`
const row = (title, desc, action = "", glyph, c = "") =>
  `<div class="row"><span class="indicator ${c}">${icon(glyph)}</span><div class="grow"><h3>${esc(title)}</h3>${note(desc)}</div>${action}</div>`
const card = (title, content) =>
  `<section class="card"><h2>${esc(title)}</h2>${content}</section>`
const date = (d) =>
  new Date(d).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  })
let session,
  data,
  page = currentPage(),
  filter = "Shared",
  search = "",
  kind = "All",
  department = "",
  metric = "stock",
  chat = "",
  askOpen = false,
  handler,
  alertTimer,
  refreshing = false,
  queryNumber = 0,
  generation = 0,
  sourceVersion = ""
const kinds = ["skill", "concept", "script", "code", "snippet", "document"]
const unit = (id) => data.units.find((u) => u.id === id)?.name ?? "Workspace"
const who = (id) => data.people.find((x) => x.id === id)?.name ?? "Member"
const units = (cap) =>
  data.units
    .filter(
      (u) => !cap || (cap === "seat" && u.member) || u.actions.includes(cap),
    )
    .map((u) => [u.id, u.name])
const agents = () => [
  ["", "Just me"],
  ...data.agents.filter((g) => g.enabled).map((g) => [g.id, g.name]),
]
const resources = () => data.releases.map((r) => [r.id, r.title])
const approvals = () =>
  data.candidates
    .filter(
      (r) =>
        (r.status === "review" && r.reviewer === data.me) ||
        (r.status === "verified" &&
          r.owner !== data.me &&
          (r.reviewer !== data.me || (r.automatic && !r.checksCurrent))),
    )
    .map((r) =>
      r.status === "verified" && r.automatic && !r.checksCurrent
        ? {
            ...r,
            actionLabel: r.reviewer === data.me ? "Refresh checks" : "Inspect",
          }
        : r,
    )
    .sort((a, b) => a.submitted - b.submitted)
function toast(text) {
  const t = $("#toast")
  ;(modal.open ? modal : document.body).append(t)
  t.hidden = false
  t.textContent = text
  clearTimeout(alertTimer)
  alertTimer = setTimeout(() => {
    t.hidden = true
  }, 4600)
}
modal.addEventListener("close", () => {
  if (modal.open) return // A search result may already have opened the next form.
  $("#report-history")?.remove()
  const t = $("#toast")
  if (t) document.body.append(t)
  handler = null
})
function show(title, html, onSubmit, button = "Save") {
  const t = $("#toast")
  if (t) document.body.append(t)
  modal.innerHTML =
    `<div class="line"><h2>${esc(title)}</h2>${btn("Close", "close", "", "link")}</div>` +
    (onSubmit
      ? `<form id="edit">${html}<button class="primary">${esc(button)}</button></form>`
      : html)
  handler = onSubmit
  if (!modal.open) modal.showModal()
}
async function api(op, body) {
  if (sample) throw Error("Sign in to use this operation.")
  const response = await fetch(
    op.startsWith("/") ? op : "/api/" + op,
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "X-CSRF-Token": session?.csrf ?? "",
          },
          body: JSON.stringify(body),
        },
  )
  if (
    response.status === 401 ||
    (op === "query" && [403, 404].includes(response.status))
  )
    login()
  const out = await response.json()
  if (!response.ok) {
    throw Object.assign(Error(out.error ?? "Request failed"), {
      status: response.status,
    })
  }
  return out
}
function closeEditor() {
  if (modal.open) modal.close()
  const t = $("#toast")
  if (t) document.body.append(t)
  modal.replaceChildren()
  handler = null
}
function login() {
  generation++
  projectView = projects.projectSession()
  resetFleet()
  sourceVersion = undefined
  closeEditor()
  data = null
  pinned = null
  questionDraft = ""
  context = "Current view"
  chat = ""
  session = null
  const view = ["#rooms", "#projects"].includes(location.hash)
    ? location.hash.slice(1)
    : ""
  root.innerHTML = `<div class="center"><div class="login card">${brand}<h1>Welcome back</h1><p>Find shared knowledge, review your team’s work and manage your agents.</p><a class="primary" href="/auth/login${view ? "?view=" + view : ""}">Sign in with ${location.hostname === "alloyium.localhost" ? "Authentik" : "Keycloak"} →</a><a href="/?sample=1${view ? "#" + view : ""}">Explore a sample workspace →</a></div></div>`
}
let fleet,
  docked = false,
  teamRooms = false
function resetFleet() {
  fleet?.dispose()
  fleet = undefined
  docked = teamRooms = false
}
function mountFleet() {
  const aside = $("aside")
  const main = $("#fleet-slot")
  const side = aside && docked && !main && data?.fleetChat
  aside?.classList.toggle("docked", Boolean(side))
  aside?.setAttribute("aria-label", side ? "Agent chat" : "Ask Alloyium")
  const slot = main || (side && aside)
  if (slot && !fleet) {
    fleet = createFleetChat(
      sample ? demo.sampleFleet() : (command) => api("fleet-chat", command),
      sample,
      () => {
        resetFleet()
        if (data) {
          delete data.fleetChat
          shell()
          toast("Agent chat access has changed.")
        }
      },
    )
  }
  fleet?.mount(slot)
}
function sidePanel() {
  return assistant(
    chat,
    page,
    askOpen,
    context,
    approvals().length,
    data.charts.length,
    data.fleetChat && (page !== "Rooms" || teamRooms),
    projectPage()
      ? projects.projectPanel(data, projectView, projectBrain(), chat?.fresh)
      : undefined,
  )
}
function pinnedAgents() {
  const enabled = data.agents.filter((g) => g.enabled)
  return pinned ? enabled.filter((g) => pinned.has(g.id)) : enabled.slice(0, 4)
}
function shell() {
  fleet?.remember()
  if (!navigation(data, sample).includes(page)) page = "My work"
  questionDraft = $("#ask textarea")?.value ?? questionDraft
  if (location.hash === "#overview" && data.charts.length) {
    document.title = "Executive overview · Alloyium"
    root.innerHTML = overview(data, sample)
    mountFleet()
    return
  }
  document.title = page + " · Alloyium"
  root.innerHTML = frame({
    data,
    session,
    sample,
    page,
    count: approvals().length,
    side: sidePanel(),
    pins: pinnedAgents(),
  })
  $("#ask textarea").value = questionDraft
  render()
}
function resetAnswer() {
  generation++
  chat = ""
  context = "Current view"
}
function goTo(next) {
  if (
    projectPage() ||
    next === "Projects" ||
    context === "All projects" ||
    chat?.result?.primary
  )
    resetAnswer()
  const hash =
    next === "Rooms" ? "#rooms" : next === "Projects" ? "#projects" : ""
  if (location.hash !== hash)
    history.pushState(null, "", location.pathname + location.search + hash)
  if (next === "Rooms" || next === "Projects") docked = false
  askOpen = false
  page = next
  shell()
  window.scrollTo(0, 0)
}
window.addEventListener("hashchange", () => {
  if (!data) return
  closeEditor()
  resetAnswer()
  page = currentPage()
  askOpen = docked = teamRooms = false
  shell()
  window.scrollTo(0, 0)
})

function findWork(term = "") {
  const needle = term.trim().toLowerCase()
  const results = [
    ...navigation(data, sample).map((k) => [
      k,
      k === "Insights" ? "overview" : "nav",
      k,
      "Workspace",
    ]),
    ...(data.fleetChat ? [["Agent chat", "expandChat", "", "Rooms"]] : []),
    ...data.agents
      .filter((a) => a.enabled)
      .map((g) => [g.name, "pin", g.id, "Agent"]),
    ...(data.portfolio?.projects ?? []).map((p) => [
      p.name,
      "project",
      p.id,
      "Project · " +
        unit(p.unit) +
        (p.source === "local" ? "" : " · " + projects.sourceLabel(p)),
    ]),
    ...(needle ? projects.epicMatches(data, needle) : []),
    ...data.tasks.map((t) => [t.title, "work", t.id, "Task"]),
    ...data.candidates.map((r) => [r.title, "candidate", r.id, "Review"]),
    ...data.releases.map((r) => [r.title, "read", r.id, "Agent Brain"]),
    ...data.drafts.map((d) => [d.title, "draft", d.id, "Private draft"]),
    ...data.rooms.map((r) => [r.name, "teamRooms", "Rooms", "Room"]),
  ]
    .filter(([name, , , type]) =>
      (name + " " + type).toLowerCase().includes(needle),
    )
    .slice(0, 15)
  $("#matches").innerHTML =
    results
      .map(([name, action, id, type]) => btn(name + " · " + type, action, id))
      .join("") +
    (needle.length > 1
      ? btn("Ask Alloyium about “" + term + "”", "prompt", term, "link")
      : "")
}
function openFinder() {
  show(
    "Find work or ask Alloyium",
    '<label>Search your workspace<input id="finder" type="search" maxlength="1200" autocomplete="off"></label><div id="matches" class="stack"></div>',
  )
  findWork()
  $("#finder").focus()
}
document.addEventListener("keydown", (e) => {
  if (!data || e.isComposing || modal.open) return
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k" && $("main")) {
    e.preventDefault()
    openFinder()
  }
  if (e.key === "Escape" && askOpen) {
    askOpen = false
    $("aside")?.classList.remove("open")
    $("header [data-act=ask]")?.focus()
  }
  if (e.key === "Enter" && e.target.matches("#ask textarea") && !e.shiftKey) {
    e.preventDefault()
    $("#ask").requestSubmit()
  }
})
modal.addEventListener("keydown", (e) => {
  if (!$("#finder") || e.isComposing) return
  const items = [$("#finder"), ...modal.querySelectorAll("#matches button")]
  if (e.key === "Enter" && e.target === items[0]) {
    e.preventDefault()
    items[1]?.click()
  }
  if (e.key === "ArrowDown" || e.key === "ArrowUp") {
    e.preventDefault()
    items[
      (items.indexOf(e.target) +
        (e.key === "ArrowDown" ? 1 : -1) +
        items.length) %
        items.length
    ].focus()
  }
})

function permissions() {
  show(
    "Access scope",
    note("Your current workspace permissions") +
      (data.fleetChat && !sample
        ? note(
            "Agent chat lets you read fleet topics and exchange messages as a2a-portal. Other fleet operators can read these conversations.",
          )
        : "") +
      data.units
        .filter((u) => u.member || u.actions.length)
        .map(
          (u) =>
            `<section><h3>${esc(u.name)}</h3>${note(u.actions.map((a) => a.replaceAll("_", " ").replaceAll(".", " · ")).join(", ") || "Member")}</section>`,
        )
        .join(""),
  )
}
function agentCard(id) {
  const g = lookup("agents", id)
  const work = data.tasks.filter(
    (t) => t.agent === id && ["open", "running"].includes(t.state),
  )
  const decisions = approvals().filter((r) => r.agent === id)
  show(
    g.name,
    note(g.status || "Registered") +
      decisions
        .map((r) =>
          row(
            r.title,
            "Waiting for a decision",
            btn(r.actionLabel, "candidate", r.id),
          ),
        )
        .join("") +
      work
        .map((t) =>
          row(t.title, t.context || t.state, btn("Open", "work", t.id)),
        )
        .join("") +
      (work.length + decisions.length ? "" : note("No active work assigned.")),
  )
}
function sampleDecision(r) {
  const choice = r.actionLabel === "Choose"
  show(
    r.verb + " " + r.title,
    note("Sample workspace · Changes last until you reload.") +
      "<pre>" +
      esc(r.body) +
      "</pre><h3>Evidence</h3>" +
      note(r.evidence) +
      (r.trial ? btn("Test report 8", "report", "8", "link") : "") +
      "<h3>Audience</h3>" +
      note(unit(r.scope.unit) + " and its subteams") +
      (r.status !== "review"
        ? note(r.decision)
        : choice
          ? select("decision", "Test dataset", ["100 rows", "1,000 rows"])
          : select("decision", "Decision", [
              "Verify & share",
              "Request changes",
            ])),
    r.status !== "review"
      ? null
      : (f) => {
          r.decision = f.decision
          r.status = f.decision === "Request changes" ? "rejected" : "active"
          if (!choice && r.status === "active")
            data.releases.push({
              ...r,
              unit: r.scope.unit,
              published: Date.now(),
              meta: ["Verified " + r.kind, "Engineering", "Just now"],
            })
          if (r.agent === "atlas") lookup("agents", "atlas").status = "Working"
          chat = null
        },
    choice ? "Choose dataset" : "Confirm decision",
  )
}

function showAssistant() {
  if (!$("aside")) goTo("My work")
  docked = false
  mountFleet()
  askOpen = window.matchMedia("(max-width:1100px)").matches
  $("aside").classList.toggle("open", askOpen)
}
function presentAnswer() {
  if (!$("aside")) return
  fleet?.remember()
  const input = $("#ask textarea")
  const focused = input === document.activeElement
  $("aside").outerHTML = sidePanel()
  mountFleet()
  $("#ask textarea").value = input.value
  if (focused) $("#ask textarea").focus({ preventScroll: true })
}

function projectQuestion(question, freshProject) {
  if (freshProject) return { project: freshProject, fresh: true }
  if (context === "All projects") return { portfolio: true }
  if (context !== "Current view") return
  const across =
    /\b(projects|portfolio|across the fleet|since my last visit)\b/i.test(
      question,
    )
  const aboutProject = /\b(project|epics?|handoffs?|gone quiet)\b/i.test(
    question,
  )
  if (across) return { portfolio: true }
  if (projectPage()) {
    const selected = projects.currentProject(data, projectView, projectBrain())
    return selected?.epics ? { project: selected.id } : { portfolio: true }
  }
  if (aboutProject) return { portfolio: true }
}
async function ask(question, freshProject) {
  showAssistant()
  const seq = ++generation
  const options = projectQuestion(question, freshProject)
  chat = { question, portfolio: options?.portfolio }
  presentAnswer()
  try {
    let result
    const prompt =
      context === "Current view" ? question : context + " — " + question
    if (options) {
      result = sample
        ? demo.sampleProjectAnswer(data.portfolio, question, options)
        : await api("ask", { question, ...options })
    } else if (sample) result = demo.sampleAnswer(prompt, data)
    else if (
      context === "Current view" &&
      /which .*decision|prioriti[sz]e|pending reviews?|my decisions?/i.test(
        question,
      )
    ) {
      // Keep unpublished work in the signed-in view, outside model requests.
      const pending = approvals()
      result = pending.length
        ? {
            answer: "Start with “" + pending[0].title + "”.",
            detail:
              "This is the oldest outstanding decision assigned to you. Inspect the submitted revision and its audience before deciding.",
            sources: pending.slice(0, 4).map((r) => ({
              action: "candidate",
              id: r.id,
              title: r.title,
              detail: r.status === "review" ? "Review" : "Publish",
            })),
          }
        : { answer: "There are no outstanding decisions assigned to you." }
    } else result = await api("ask", { question: prompt })
    if (seq !== generation) return
    chat = {
      question,
      result,
      portfolio: options?.portfolio,
      fresh: options?.fresh,
    }
  } catch (error) {
    if (seq !== generation) return
    chat = {
      question,
      result: {
        answer: "I couldn’t retrieve an answer.",
        detail: error.message,
      },
    }
  }
  presentAnswer()
}

function heading(title, summary, button = "") {
  return `<div class="line"><h1>${esc(title)}</h1>${button}</div><p class="sub">${esc(summary)}</p>`
}
const releaseRow = (r) =>
  row(
    r.title,
    r.kind + " · " + unit(r.unit) + " · " + date(r.published),
    btn("Open", "read", r.id, "link"),
  )
function reviewQueue(project) {
  if (!project) return ""
  const link = (path, label) =>
    `<a class="primary" href="${esc(project.url + path)}" target="_blank" rel="noopener noreferrer">${esc(label)} ↗</a>`
  const title = "Forgejo · hello-alloyium"
  if (project.unavailable)
    return card(
      title,
      row(
        "Couldn’t refresh reviews",
        "Your private drafts are still available.",
        link("", "Repository"),
      ),
    )
  const pulls = project.pulls.map((p) =>
    row(
      "#" + p.number + " · " + p.title,
      "Pull request into " +
        p.base +
        " · " +
        p.sha.slice(0, 8) +
        (p.review === "posted"
          ? " · Agent review posted"
          : p.review === "waiting"
            ? " · Awaiting agent review"
            : p.review
              ? " · Check Forgejo for review status"
              : ""),
      `<div class="review-actions">${btn("Draft lesson", "lesson", p.number)}${link("/pulls/" + p.number, "Open review")}</div>`,
      "Agents",
    ),
  )
  const issues = project.issues.map((i) =>
    row(
      "#" + i.number + " · " + i.title,
      "Open issue",
      link("/issues/" + i.number, "Open issue"),
      "My work",
    ),
  )
  return card(
    title,
    [...pulls, ...issues].join("") ||
      row(
        "No open work",
        "Start another change in Forgejo.",
        link("", "Repository"),
      ),
  )
}
function historyItem(item) {
  const task = lookup("tasks", item.parent_task_id)
  const agent = lookup("agents", item.agent_id)
  const release = lookup("releases", item.revision_ref)
  const stages = {
    queued: "Queued",
    started: "Worker started",
    succeeded: "Succeeded",
    cancelled: "Cancelled",
    failed: "Failed",
    running: "Running",
  }
  const reason = {
    claim: "Worker could not claim the report",
    projection: "Could not read the board",
    execution: "Report execution failed",
    commit: "Could not save the report",
    lease_expired: "Worker lease expired",
    requested: "Cancellation requested",
    access_changed: "Access changed",
  }[item.reason]
  const details = [
    item.agent_id ? (agent?.name ?? "Delegated agent") : "You",
    release?.title ?? "Read recipe",
    item.reads == null ? "Read count unknown" : item.reads + " board reads",
    reason,
    item.coverage === "partial" ? "Partial history" : "",
  ]
    .filter(Boolean)
    .join(" · ")
  const timeline = item.events
    .map(
      (event) =>
        `<li>${esc(stages[event.kind])} · ${esc(event.occurred_at ? new Date(event.occurred_at).toLocaleString() : "Time unknown")}</li>`,
    )
    .join("")
  const refs = [
    "Run " + item.run_id,
    item.parent_task_id && "Report " + item.compute_run_id,
    item.attempt_id && "Attempt " + item.attempt_id,
    item.evidence_ref && "Evidence " + item.evidence_ref,
  ]
    .filter(Boolean)
    .join("\n")
  const title = item.parent_task_id
    ? (task?.title ?? "Delegated report")
    : "Standalone report"
  return `<section class="card"><div class="line"><h3>${esc(title)}</h3>
    ${tag(stages[item.state], item.state === "succeeded" ? "mint" : "gold")}</div>
    ${note(details)}<ol>${timeline}</ol>
    <details><summary>Run references</summary><pre>${esc(refs)}</pre></details></section>`
}
async function reportHistory(taskId, cursor) {
  const content =
    '<div id="report-history" class="stack" aria-live="polite">Loading reports…</div>'
  // Keep the outcome form and its submit handler alive while browsing reports.
  const slot = modal.open && $("#task-history")
  if (slot) slot.innerHTML = content
  else show("Report history", content)
  const panel = $("#report-history")
  panel.dataset.task = taskId
  const current = () => modal.open && panel.isConnected
  let last = ""
  async function load() {
    if (!current()) return
    try {
      const result = await api("swarmHistory", {
        task_id: taskId || undefined,
        cursor,
      })
      if (!current()) return
      const snapshot = JSON.stringify(result)
      if (snapshot !== last) {
        last = snapshot
        panel.innerHTML =
          '<div class="line">' +
          note("Your workspace reports · Newest first") +
          btn(cursor ? "Newest reports" : "Refresh", "reportHistory", taskId) +
          "</div>" +
          (result.items.map(historyItem).join("") ||
            note("No reports are available.")) +
          (result.next_cursor
            ? btn("Older reports", "olderReports", result.next_cursor)
            : "")
      }
      // Reauthorize even a completed page while it is on screen.
      setTimeout(load, 5000)
    } catch {
      if (current())
        panel.innerHTML =
          note("Report history unavailable.") +
          btn("Try again", "reportHistory", taskId)
    }
  }
  await load()
}
function privateSuggestions() {
  // A correction is a new draft under a previously published revision.
  const submitted = new Set(
    data.candidates
      .filter((r) => r.owner === data.me && r.status !== "rejected")
      .map((r) => r.parent ?? r.logical),
  )
  const pending = data.drafts.filter(
    (d) => d.learning && !submitted.has(d.parent ?? d.logical),
  )
  if (!pending.length) return ""
  return card(
    "Private skill drafts",
    pending
      .slice(-3)
      .reverse()
      .map((d) =>
        row(
          d.title,
          sourceLabel(d),
          btn("Edit draft", "draft", d.id),
          "Agent Brain",
        ),
      )
      .join("") + btn("View all private drafts", "brain", "", "link"),
  )
}
function home() {
  const done = data.tasks
    .filter((t) => t.state === "done")
    .reverse()
    .slice(0, 10)
  const completed = done.length
    ? card(
        "Completed work",
        done
          .map((t) =>
            row(
              t.title,
              t.result,
              (t.agent && !sample
                ? btn("History", "reportHistory", t.id)
                : "") + (t.release ? btn("Feedback", "feedback", t.id) : ""),
              "Activity",
            ),
          )
          .join(""),
      )
    : ""
  return dashboard({
    data,
    pending: approvals(),
    who,
    unit,
    date,
    sample,
    project: reviewQueue(data.project),
    completed:
      privateSuggestions() + completed + projects.projectSpotlight(data),
  })
}
function library() {
  const head =
    heading(
      "Agent Brain",
      filter === "Projects"
        ? "Shared project records keep decisions, handoffs and evidence together."
        : "Your drafts stay private through review. Shared releases have a recorded decision.",
      btn("+ New draft", "draft", "", "primary"),
    ) +
    `<div class="tabs">${["Shared", "Private", "Reviews", "Projects"].map((t) => btn(t, "filter", t, t === filter ? "active" : "")).join("")}</div>`
  if (filter === "Projects")
    return head + projects.projectList(data, projectView, true)
  const list = (
    filter === "Shared"
      ? data.releases
      : filter === "Private"
        ? data.drafts
        : data.candidates
  ).filter(
    (x) =>
      (kind === "All" || x.kind === kind) &&
      (x.title + " " + x.body).toLowerCase().includes(search.toLowerCase()),
  )
  return (
    head +
    `<div class="flex"><input id="search" placeholder="Search titles and content…" aria-label="Search knowledge" value="${esc(search)}">${select("kindFilter", "", ["All", ...kinds], kind)}</div>` +
    card(
      filter + " · " + list.length,
      list
        .slice()
        .reverse()
        .map((r) =>
          filter === "Shared"
            ? releaseRow(r)
            : filter === "Private"
              ? row(
                  r.title,
                  [sourceLabel(r), r.kind, date(r.updated)]
                    .filter(Boolean)
                    .join(" · "),
                  btn("Edit", "draft", r.id) +
                    btn("Submit", "submit", r.id, "link"),
                )
              : row(
                  r.title,
                  r.kind +
                    " · " +
                    r.status +
                    (r.sourceUpdate ? " · Source update available" : ""),
                  btn("Inspect", "candidate", r.id),
                ),
        )
        .join("") || note("No matching records."),
    )
  )
}
function insights() {
  const c = data.charts.find((v) => v.id === department) ?? data.charts[0],
    latest = c.series.at(-1),
    prior = c.series.at(-2),
    delta = latest.stock - prior.stock
  const value = (m) =>
    metric === "adoption"
      ? m.reuseRate == null
        ? null
        : Number((100 * m.reuseRate).toFixed(1))
      : (m.byKind[metric] ?? m[metric] ?? 0)
  const max = Math.max(1, ...c.series.map(value))
  return (
    heading(
      "Insights",
      sample
        ? "Illustrative month-end totals for Northstar."
        : "Month-end totals in UTC. The current month is still in progress.",
      btn("Executive overview", "overview", "", "primary"),
    ) +
    `<div class="grid">${select(
      "department",
      "Scope",
      data.charts.map((v) => [v.id, v.name]),
      c.id,
    )}${select(
      "metric",
      "Measure",
      [
        "stock",
        "firstPublished",
        ...kinds,
        ...("reuse" in latest
          ? [
              "reuse",
              "reusedItems",
              "adoption",
              "independentUsers",
              "crossDepartment",
            ]
          : []),
      ].map((v) => [v, v.replace(/[A-Z]/g, (l) => " " + l.toLowerCase())]),
      metric,
    )}</div>
 <section class="grid measures">${[
   ["Active releases", latest.stock],
   ["Monthly change", (delta > 0 ? "+" : "") + delta],
   ...("reuse" in latest
     ? [
         ["Successful reuses", latest.reuse],
         [
           "Active items reused",
           latest.reuseRate == null
             ? "—"
             : (100 * latest.reuseRate).toFixed(1) + "%",
         ],
       ]
     : []),
 ]
   .map(
     ([k, v]) =>
       `<div class="card"><p>${k}</p><div class="num">${v}</div></div>`,
   )
   .join("")}</section>` +
    card(
      c.name,
      `<div class="chart">${c.series.map((m) => `<div class="column"><b>${value(m) == null ? "—" : value(m) + (metric === "adoption" ? "%" : "")}</b><div class="bar" style="height:${(value(m) * 155) / max}px"></div>${m.month}</div>`).join("")}</div>`,
    ) +
    learningSummary(c) +
    card(
      "Across departments",
      `<div class="scroll"><table><thead><tr><th>Unit</th>${kinds.map((k) => `<th>${k}</th>`).join("")}<th>Net</th><th>Growth</th><th>Reuse</th><th>Adoption</th></tr></thead><tbody>${data.charts
        .map((r) => {
          const last = r.series.at(-1)
          const prior = r.series.at(-2).stock
          const growth = prior
            ? (((last.stock - prior) * 100) / prior).toFixed(1) + "%"
            : last.stock
              ? "New"
              : "—"
          return `<tr><td>${esc(r.name)}</td>${kinds.map((k) => `<td>${last.byKind[k]}</td>`).join("")}<td>${last.stock - r.series.at(-2).stock}</td><td>${growth}</td><td>${last.reuse ?? "—"}</td><td>${last.reuseRate == null ? "—" : (last.reuseRate * 100).toFixed(1) + "%"}</td></tr>`
        })
        .join("")}</tbody></table></div>`,
    ) +
    card(
      "Review quality",
      note(
        latest.quality.firstDecisions +
          " first decisions · " +
          (latest.quality.firstPassRate == null
            ? "—"
            : (latest.quality.firstPassRate * 100).toFixed(1) + "%") +
          " first pass · " +
          (latest.quality.medianMinutes == null
            ? "—"
            : latest.quality.medianMinutes.toFixed(1) + " min") +
          " median time to decision",
      ),
    ) +
    note(
      "Reuse counts successful task receipts from someone other than the author. Reading a release does not count.",
    )
  )
}
function render() {
  const pages = {
    "My work": home,
    Projects: () => projects.projectList(data, projectView),
    "Agent Brain": library,
    Insights: insights,
    Agents: () =>
      heading(
        "Agents",
        "Each agent uses an individual signing key and a time-limited task.",
        btn("Register", "register", "", "primary"),
      ) +
      card(
        "My agents",
        data.agents
          .map((g) =>
            row(
              g.name,
              g.enabled ? "Registered" : "Disabled",
              g.enabled
                ? '<div class="actions">' +
                    btn(
                      pinnedAgents().includes(g) ? "Unpin" : "Pin",
                      "togglePin",
                      g.id,
                    ) +
                    (sample
                      ? btn("Details", "pin", g.id)
                      : btn("Disable", "disable", g.id)) +
                    "</div>"
                : "",
              "Agents",
            ),
          )
          .join("") ||
          note("Register an Ed25519 public key, then assign a task."),
      ),
    Rooms: () =>
      (data.fleetChat
        ? '<div class="line"><p class="sub">Messages are scoped to a unit.</p>' +
          btn("+ Room", "room", "", "primary") +
          "</div>"
        : heading(
            "Rooms",
            "Messages are scoped to a unit. Linked knowledge follows its own access rules.",
            btn("+ Room", "room", "", "primary"),
          )) +
      data.rooms
        .map((r) =>
          card(
            r.name + " · " + unit(r.unit),
            r.messages
              .map(
                (x) =>
                  `<div class="row"><div><strong>${esc(who(x.by))}</strong> ${tag(date(x.time))}${note(x.body)}${x.refs.map((ref) => btn("Open source", "read", ref, "link")).join("")}</div></div>`,
              )
              .join("") + btn("+ Message", "message", r.id, "link"),
          ),
        )
        .join(""),
    Routines: () =>
      heading(
        "Routines",
        "Save a task template, run it once or schedule future work.",
        btn("+ Template", "template", "", "primary"),
      ) +
      card(
        "Templates",
        data.templates
          .map((t) =>
            row(
              t.name,
              t.title,
              btn("Run", "launch", t.id) +
                btn("Schedule", "schedule", t.id, "link"),
              "Routines",
            ),
          )
          .join("") || note("No templates yet."),
      ) +
      card(
        "Scheduled tasks",
        data.schedules
          .map((v) =>
            row(
              data.templates.find((t) => t.id === v.template)?.name,
              v.cron +
                " · " +
                v.zone +
                " · " +
                (v.enabled ? date(v.next) : "Paused"),
              v.enabled ? btn("Pause", "pause", v.id) : "",
              "Routines",
            ),
          )
          .join("") || note("No schedules yet."),
      ),
    Access: () =>
      heading(
        "Access",
        "Protected grants require two distinct authorizers. Access changes invalidate active delegations.",
        btn("+ Grant", "grant", "", "primary"),
      ) +
      card(
        "Directory",
        btn("+ Add unit", "unit", "", "link") +
          data.people
            .map((m) =>
              row(
                m.name,
                m.seats?.map((x) => unit(x.unit)).join(", "),
                btn("Edit seat", "seat", m.id) +
                  (m.id !== data.me
                    ? btn(
                        m.active ? "Suspend" : "Restore",
                        "suspend",
                        m.id,
                        "link",
                      )
                    : ""),
                "Access",
              ),
            )
            .join(""),
      ) +
      card(
        "Current and pending grants",
        data.grants
          .filter((g) => g.expires > Date.now())
          .map((g) =>
            row(
              who(g.member),
              g.role + " · " + unit(g.unit),
              (!g.approved ? btn("Approve", "authorize", g.id) : "") +
                btn("Revoke", "revoke", g.id, "link"),
              "Access",
            ),
          )
          .join(""),
      ),
    Activity: () =>
      heading("Activity", "Latest authorized events and decision references.") +
      card(
        "Recent events",
        data.events
          .map((e) =>
            row(
              e.action,
              who(e.actor) + " · " + date(e.time) + " · " + e.ref,
              "",
              "Activity",
            ),
          )
          .join("") || note("No activity yet."),
      ),
  }
  fleet?.remember()
  if (page === "Rooms" && data.fleetChat) {
    const tabs = `<div class="room-title"><h1>Rooms</h1><div role="group" aria-label="Room type">
      <button data-act="expandChat" aria-pressed="${!teamRooms}">Agent chat</button>
      <button data-act="teamRooms" aria-pressed="${teamRooms}">Team rooms</button>
    </div></div>`
    $("main").innerHTML =
      tabs + (teamRooms ? pages.Rooms() : `<div id="fleet-slot"></div>`)
  } else $("main").innerHTML = pages[page]()
  mountFleet()
}

const split = (s) =>
  s
    .split(",")
    .map((x) => x.trim())
    .filter(Boolean)
const optional = (name, title, value = "") =>
  field(name, title, value).replace(" required", "")
const refPicker = () =>
  select("release", "Shared release", [["", "No release"], ...resources()])
const toInputs = (draft) => ({ id: draft.id, digest: draft.digest })
// Approve or activate only the exact trial displayed in this review.
function approvalInputs(r) {
  const input = toInputs(r)
  if (!r.automatic) return input
  const trialId = $("#check-report")?.dataset.trial
  if (!trialId || trialId !== r.trial?.id || !r.checksCurrent)
    throw Error("Checks changed. Open this review again.")
  return { ...input, trialId }
}
const lookup = (key, id) => data[key].find((r) => r.id === id)
const post =
  (op, params = {}) =>
  async (f) =>
    api(op, { ...f, ...params })
function editDraft(d, parent) {
  const learned = d?.learning || parent?.learning
  const source = parent?.sourceUpdate
  const requiredRefs = [learned?.dependency, source ?? learned?.forkOf].filter(
    Boolean,
  )
  show(
    d ? "Edit private draft" : "New private draft",
    (d?.origin?.startsWith("feedback/")
      ? note(
          "Correction requested · Revise the failed procedure before submitting it for another review.",
        )
      : "") +
      (source
        ? note(
            "Compare your copy with the updated source. Save your changes privately, then submit them for fresh checks and review.",
          ) +
          "<details><summary>Updated source</summary><pre>" +
          esc(lookup("releases", source)?.body ?? "Unavailable release") +
          "</pre></details>"
        : "") +
      (learned ? note(stepHelp) : "") +
      field("title", "Title", d?.title ?? parent?.title) +
      select(
        "kind",
        "Type",
        learned ? ["skill"] : kinds,
        d?.kind ?? parent?.kind,
      ) +
      area("body", "Content", d?.body ?? parent?.body, 8) +
      (learned
        ? ""
        : btn("Use approved blocker recipe", "recipe", "", "link") +
          optional(
            "project",
            "Project ID for a script",
            d?.project ?? parent?.project,
          )) +
      requiredRefs
        .map((dependency) =>
          note(
            "Required by the original procedure · " +
              (lookup("releases", dependency)?.title ?? "Unavailable release"),
          ),
        )
        .join("") +
      select(
        "refs",
        requiredRefs.length
          ? "Other required releases"
          : "Required releases · select one or more",
        resources().filter(([id]) => !requiredRefs.includes(id)),
        d?.refs ?? parent?.refs ?? [],
        true,
      ),
    (f, form) =>
      api("save", {
        ...f,
        id: d?.id,
        expected_body_etag: d?.etag,
        parent: parent?.id ?? d?.parent,
        source,
        project: f.project ? Number(f.project) : undefined,
        refs: [...requiredRefs, ...form.getAll("refs")],
      }),
    "Save privately",
  )
}
function candidate(r) {
  const p = r.scope,
    assigned =
      r.reviewer === data.me && ["review", "verified"].includes(r.status),
    canDecide = r.status === "review" && assigned
  const decision = (label, action) =>
    r.automatic && !r.checksCurrent
      ? `<button type="button" class="primary held-decision" aria-describedby="check-report" disabled>${esc(label)}</button>`
      : btn(label, action, r.id, "primary")
  const details = `<div class="stack"><div class="actions">${tag(r.kind)}${tag(r.status, "gold")}${sourceLabel(r) ? tag(sourceLabel(r), "blue") : ""}</div><strong>${esc(r.title)}</strong>
 ${note("Submitted by " + who(r.owner) + " · Reviewer " + who(r.reviewer))}
 <pre>${esc(r.body)}</pre><h3>Evidence</h3>${note(r.evidence)}
 <h3>Who will receive this?</h3>${note(unit(p.unit) + (p.descendants ? " and descendants" : " only") + " · Groups " + (p.groups.join(", ") || "any") + " · Jobs " + (p.jobs.join(", ") || "any"))}
 ${p.visibility === "department_shared" ? tag("Also includes approved portfolio readers for " + unit(p.responsible), "gold") : tag("Restricted to ordinary recipients")}
 ${r.refs.map((ref) => btn(lookup("releases", ref)?.title ?? "Dependency", "read", ref, "link")).join("")}
 <details><summary>Snapshot digest</summary><pre>${esc(r.digest)}</pre></details>
 ${checks(r, assigned)}
 ${r.decision ? note("Decision · " + r.decision) + recordedOmissions(r.omissions) : ""}
 <div class="actions">${canDecide ? (r.automatic ? "" : btn("Evaluate", "evaluate", r.id)) + btn("Reject", "reject", r.id) + decision("Verify & share", "approve") : ""}
 ${r.status === "verified" && ![r.owner, r.reviewer].includes(data.me) ? decision("Activate", "publish") : ""}
 ${["review", "verified", "active"].includes(r.status) && r.owner === data.me ? btn("Withdraw", "withdraw", r.id, "danger") : ""}
 ${r.sourceUpdate ? btn("Update source", "updateSource", r.id, "primary") : ""}
 ${r.status === "superseded" && r.owner === data.me ? btn("Restore for review", "rollback", r.id) : ""}</div></div>`
  show("Review snapshot", details)
}
function developmentEditor(t = {}) {
  const prefs = t.execution ?? {}
  return (
    select(
      "development_mode",
      "Development",
      [
        ["queued", "Queue for an agent"],
        ["self", "I am developing this myself"],
      ],
      t.development_mode ?? "queued",
    ) +
    select(
      "backend",
      "Requested backend",
      [
        ["", "Configured default"],
        ["codex", "Codex"],
        ["pi", "Pi"],
      ],
      prefs.backend,
    ) +
    optional("model", "Requested model", prefs.model) +
    optional("endpoint", "Enrolled endpoint name", prefs.endpoint) +
    select(
      "effort",
      "Reasoning effort",
      [
        ["", "Configured default"],
        "low",
        "medium",
        "high",
        "xhigh",
        "max",
        "ultra",
      ],
      prefs.effort,
    )
  )
}
function requested({ backend, model, endpoint, effort }) {
  const values = Object.fromEntries(
    Object.entries({ backend, model, endpoint, effort }).filter(([, v]) => v),
  )
  return Object.keys(values).length ? values : null
}
function taskEditor(template, release, title) {
  show(
    template ? "Save template" : "New task",
    (template ? field("name", "Template name") : "") +
      field("title", "Task", title ?? "") +
      select("unit", "Working unit", units("seat")) +
      `<div id="task-project">${projects.taskProjectChoice(data, units("seat")[0]?.[0])}</div>` +
      select("agent", "Assigned agent", agents()) +
      developmentEditor() +
      select(
        "release",
        "Use a shared release",
        [["", "No release"], ...resources()],
        release,
      ),
    ({ backend, model, endpoint, effort, ...f }) => {
      const execution = requested({ backend, model, endpoint, effort })
      return api(template ? "template" : "task", {
        ...f,
        projectId: f.projectId || undefined,
        agent: f.agent || undefined,
        release: f.release || undefined,
        execution: execution ?? undefined,
      })
    },
    template ? "Save template" : "Create task",
  )
}
// Keep writes bound to the exact revision displayed when the editor opened.
// Forms use the shared submit handler to refresh after a successful save.
async function saveProject(op, body) {
  const active = session
  let result
  try {
    result = sample
      ? demo.sampleProjectAction(data.portfolio, op, body)
      : await api(op, body)
  } catch (error) {
    if ([403, 404, 409].includes(error.status) && active === session)
      await refresh(true)
    if (error.status === 409 && body.version)
      throw Error(
        "This record changed. Copy your edits, then open the latest version and try again.",
      )
    throw error
  }
  if (!active || active !== session)
    throw Error("Workspace changed. Open the project again.")
  resetAnswer()
  return result
}
function selectProject(id, tab = "active") {
  projectView = { ...projects.projectSession(), id, tab }
}
async function projectAction(action, id) {
  const portfolio = data.portfolio ?? projects.emptyPortfolio
  const p = projectById(id)
  const e = portfolio.unlinked.find((item) => item.id === id)
  switch (action) {
    case "projectTab":
      selectProject("", id)
      break
    case "projectChanged":
      projectView = {
        ...projectView,
        id: "",
        limit: 25,
        changed: !projectView.changed,
      }
      break
    case "projectMore":
      projectView.limit += 25
      render()
      return document
        .querySelectorAll(".project-row")
        [projectView.limit - 25]?.focus({ preventScroll: true })
    case "projectSeen": {
      const items = projects
        .projectItems(data, projectView, projectBrain())
        .slice(0, Math.min(500, projectView.limit))
        .map(({ id, version }) => ({ id, version }))
      if (!items.length) return
      await saveProject("projectSeen", { items })
      if (sample) shell()
      else await refresh()
      return toast("Marked " + items.length + " as seen")
    }
    case "project":
    case "projectFindEpic":
      if (!p && !e) return
      closeEditor()
      selectProject(id, p ? p.state : "unlinked")
      goTo("Projects")
      if (p) return show(p.name, projects.projectRecord(data, p))
      return showAssistant()
    case "projectSwitch": {
      if (!p) return
      const brain = projectBrain()
      resetAnswer()
      selectProject(id, p.state)
      filter = brain ? "Shared" : "Projects"
      goTo(brain ? "Projects" : "Agent Brain")
      return showAssistant()
    }
    case "projectOpen":
    case "projectEpic":
      if (!p && !e) return
      projectView.id = id
      resetAnswer()
      docked = false
      shell()
      showAssistant()
      if (askOpen) $("aside [data-act=ask]")?.focus()
      else $(".project-row[aria-pressed=true]")?.focus({ preventScroll: true })
      return
    case "projectFresh":
      if (!p) return
      closeEditor()
      resetAnswer()
      $("#ask textarea").value = ""
      return ask("Start a fresh session", id)
    case "projectRecord":
      if (p) show(p.name, projects.projectRecord(data, p))
      return
    case "projectHistory": {
      const record = modal.querySelector(".project-record")
      const key = record?.dataset.record
      if (!key || !projectById(key) || sample) return
      const batch = await api("projectHistory", { id: key, before: id })
      if (!record.isConnected || !modal.open || !projectById(key)) return
      record.querySelector("[data-act=projectHistory]")?.remove()
      record
        .querySelector("#project-history")
        .insertAdjacentHTML("beforeend", projects.historyBatch(data, batch))
      return
    }
    case "projectCreate":
      if ((id && !e) || !portfolio.units.some((u) => !e || u.id === e.unit))
        return
      return show(
        "New project",
        projects.projectForm(data, null, e),
        async (f, form) => {
          const saved = await saveProject(
            "projectCreate",
            projects.projectFields(f, form, null, e),
          )
          selectProject(saved.id)
        },
        "Create project",
      )
    case "projectEdit":
      if (!p?.canEdit) return
      return show(
        "Edit project",
        projects.projectForm(data, p),
        async (f, form) => {
          await saveProject("projectEdit", projects.projectFields(f, form, p))
          selectProject(id, f.state)
        },
        "Save project",
      )
    case "projectNote":
      if (!p?.canEdit || p.canCheckpoint === false) return
      return show(
        "Add update",
        projects.updateForm(data, p),
        async ({ kind, body, release }) => {
          if (!body.trim()) throw Error("Enter a summary.")
          await saveProject("projectNote", {
            id,
            version: p.version,
            kind,
            body: body.trim(),
            release: release || undefined,
          })
          projectView.id = id
        },
        "Save update",
      )
    case "projectLink": {
      if (!e) return
      const available = projects.targets(data, e)
      if (!available.length) return
      return show(
        "Link epic to project",
        projects.linkForm(e, available),
        async (f) => {
          const target = available.find((x) => x.id === f.id)
          if (!target) throw Error("Choose a project.")
          await saveProject("projectLink", {
            id: target.id,
            version: target.version,
            epicId: id,
          })
          selectProject(target.id, target.state)
        },
        "Link epic",
      )
    }
    case "projectPause": {
      if (!p?.canEdit || !["active", "paused"].includes(p.state)) return
      const state = p.state === "active" ? "paused" : "active"
      await saveProject("projectEdit", { id, version: p.version, state })
      selectProject(state === "active" ? id : "")
      askOpen = false
      if (sample) shell()
      else await refresh()
      return toast(state === "paused" ? "Project paused" : "Project resumed")
    }
    default:
      return
  }
  resetAnswer()
  askOpen = false
  shell()
  $(
    action === "projectTab"
      ? ".project-tabs [aria-pressed=true]"
      : "[data-act=projectChanged]",
  )?.focus({ preventScroll: true })
}
// Only local interactions are available in the sample.
function blockedInSample(action) {
  return (
    sample &&
    ![
      "sample",
      "permissions",
      "find",
      "overview",
      "details",
      "pin",
      "togglePin",
      "report",
      "attach",
      "insert",
      "close",
      "ask",
      "dockChat",
      "undock",
      "expandChat",
      "besideWork",
      "teamRooms",
      "clear",
      "prompt",
      "nav",
      "brain",
      "filter",
      "candidate",
      "work",
      "read",
    ].includes(action)
  )
}
async function click(action, id) {
  if (action.startsWith("project")) return projectAction(action, id)
  const d = lookup("drafts", id),
    r = lookup("candidates", id),
    x = lookup("releases", id),
    task = lookup("tasks", id),
    linked = task?.projectId && projectById(task.projectId)
  if (blockedInSample(action))
    return show(
      "Sample workspace",
      note(
        "Sign in to your workspace to take this action. Your sample decisions stay in this tab until you reload.",
      ) + '<p><a href="/">Go to workspace</a></p>',
    )
  switch (action) {
    case "sample":
      return show(
        "Sample workspace",
        note(
          "Explore Northstar with fictional records. Decisions reset when you reload. No live messages or changes are sent.",
        ) + '<p><a href="/">Exit sample</a></p>',
      )
    case "permissions":
      return permissions()
    case "find":
      return openFinder()
    case "overview":
      if (data.charts.length) location.hash = "overview"
      return
    case "details":
      return goTo("Insights")
    case "toggleHistory": {
      const slot = $("#task-history")
      const toggle = modal.querySelector("[data-act=toggleHistory]")
      slot.hidden = !slot.hidden
      toggle.setAttribute("aria-expanded", String(!slot.hidden))
      toggle.textContent = slot.hidden ? "Report history" : "Hide history"
      if (slot.hidden) return slot.replaceChildren()
      return reportHistory(id)
    }
    case "reportHistory":
      return reportHistory(id)
    case "olderReports":
      return reportHistory($("#report-history").dataset.task, id)
    case "pin":
      return agentCard(id)
    case "togglePin": {
      const ids = new Set(pinnedAgents().map((g) => g.id))
      if (ids.has(id)) ids.delete(id)
      else ids.add(id)
      pinned = ids
      shell()
      return
    }
    case "report":
      if (sample)
        return show(
          "Test report 8",
          note(lookup("candidates", "42").trial.evidence),
        )
      return
    case "attach":
      return show(
        "Reference a shared release",
        note("Choose a release to add its title to your question.") +
          (resources()
            .map(([k, t]) => row(t, "Agent Brain", btn("Insert", "insert", k)))
            .join("") || note("No shared releases are available.")),
      )
    case "insert": {
      modal.close()
      const input = $("#ask textarea")
      input.value = (input.value + " “" + x.title + "” ")
        .trimStart()
        .slice(0, input.maxLength)
      input.focus()
      return
    }

    case "close":
      modal.close()
      return
    case "logout":
      location.assign((await api("/auth/logout", {})).redirect)
      return
    case "ask":
      askOpen = !askOpen
      $("aside").classList.toggle("open", askOpen)
      return
    case "expandChat":
      teamRooms = false
      return goTo("Rooms")
    case "besideWork":
      docked = true
      goTo("My work")
      if (window.matchMedia("(max-width:1100px)").matches) {
        askOpen = true
        $("aside").classList.add("open")
      }
      return
    case "teamRooms":
      teamRooms = true
      return goTo("Rooms")
    case "dockChat":
      docked = true
      mountFleet()
      return
    case "undock":
      docked = false
      mountFleet()
      $("#ask textarea").focus()
      return
    case "clear":
      generation++
      $("#ask textarea").value = ""
      context = "Current view"
      chat = ""
      shell()
      return
    case "prompt":
      return ask(id)
    case "nav":
    case "brain":
      if (projectBrain()) resetAnswer()
      filter = action === "brain" ? "Private" : "Shared"
      search = ""
      kind = "All"
      if (id === "Projects") projectView = projects.projectSession()
      goTo(action === "brain" ? "Agent Brain" : id)
      return
    case "filter":
      if (filter === "Projects" || id === "Projects") {
        projectView = projects.projectSession()
        resetAnswer()
        askOpen = docked = false
        filter = id
        shell()
        return
      }
      filter = id
      render()
      return
    case "lesson": {
      const project = data.project
      const pr = project?.pulls?.find((p) => String(p.number) === id)
      if (!pr) return
      return editDraft(null, {
        title: ("Review #" + id + " · " + pr.title).slice(0, 120),
        kind: "concept",
        body: [
          "What did we decide, and why?",
          "",
          "When should another team use this approach?",
          "",
          "Review " + project.url + "/pulls/" + id,
          "Revision " + pr.sha,
        ].join("\n"),
      })
    }
    case "draft":
      return editDraft(d)
    case "revise":
      return editDraft(null, x)
    case "updateSource":
      return editDraft(null, r)
    case "recipe":
      $("[name=kind]").value = "script"
      $("[name=body]").value = data.recipe
      $("[name=project]").value = "1"
      return
    case "submit": {
      const options = units("candidate.submit"),
        reviewers = data.people.filter(
          (m) => m.id !== data.me && m.reviewUnits.length,
        )
      if (!options.length || !reviewers.length)
        return toast("An eligible verifier and contributor grant are required.")
      return show(
        "Submit for verification",
        note(d.title + " · The review freezes this revision.") +
          select("unit", "Responsible unit and audience", options) +
          select("descendants", "Units", [
            ["yes", "Include descendants"],
            ["no", "Exact unit only"],
          ]) +
          optional("groups", "Group IDs · comma separated") +
          optional("jobs", "Job role IDs · comma separated") +
          select("visibility", "Leadership access", [
            ["restricted", "Restricted · ordinary audience only"],
            ["department_shared", "Also include approved portfolio readers"],
          ]) +
          select(
            "reviewer",
            "Independent verifier",
            reviewers.map((m) => [m.id, m.name]),
          ) +
          area("evidence", "Evidence and verification instructions"),
        (f) =>
          api("submit", {
            draft: id,
            etag: d.etag,
            reviewer: f.reviewer,
            evidence: f.evidence,
            scope: {
              unit: f.unit,
              responsible: f.unit,
              descendants: f.descendants === "yes",
              groups: split(f.groups),
              jobs: split(f.jobs),
              visibility: f.visibility,
            },
          }),
        "Send for review",
      )
    }
    case "candidate":
      return sample ? sampleDecision(r) : candidate(r)
    case "approve": {
      // Bind both the decision and the phrases in this form to the evidence
      // that was on screen, even if a background refresh changes the trial.
      const input = approvalInputs(r)
      const phrases = r.trial?.automation?.excluded ?? []
      return show(
        "Verify & share",
        note(r.title) +
          omissionFields(phrases) +
          area("reason", "Explain the decision"),
        (f) => {
          const omissions = phrases.map((phrase, i) => {
            const reason = f["omission" + i].trim()
            if (reason.length < 8 || reason.length > 300)
              throw Error("Give each omission a reason of 8–300 characters.")
            return { phrase, reason }
          })
          return api("review", {
            ...input,
            approve: true,
            reason: f.reason,
            ...(omissions.length ? { omissions } : {}),
          })
        },
        "Confirm decision",
      )
    }
    case "reject":
    case "withdraw":
    case "rollback":
      return show(
        {
          reject: "Reject",
          withdraw: "Withdraw",
          rollback: "Request rollback",
        }[action],
        note(r.title) +
          (action === "rollback"
            ? select(
                "reviewer",
                "Verifier",
                data.people
                  .filter((m) => m.id !== data.me && m.reviewUnits.length)
                  .map((m) => [m.id, m.name]),
              )
            : "") +
          area("reason", "Explain the decision"),
        post(action === "reject" ? "review" : action, {
          ...toInputs(r),
          ...(action === "reject" ? { approve: false } : {}),
        }),
        "Confirm decision",
      )
    case "evaluate":
      return show(
        "Regression evaluation",
        note(
          "Use independent results. Enter one check per line in the format name, previous pass, current pass. Use true or false.",
        ) +
          area("checks", "Checks", "", 3) +
          area("evidence", "Evidence"),
        (f) =>
          api("evaluate", {
            ...toInputs(r),
            evidence: f.evidence,
            cases: f.checks.split("\n").map((line) => {
              const [name, base, pass] = split(line)
              if (![base, pass].every((v) => ["true", "false"].includes(v)))
                throw Error("Enter true or false for each result")
              return { name, base: base === "true", pass: pass === "true" }
            }),
          }),
        "Record results",
      )
    case "read":
      if (sample)
        return show(
          x.title,
          tag(x.kind) +
            " " +
            tag(unit(x.unit), "blue") +
            "<pre>" +
            esc(x.body) +
            "</pre>",
        )
      return show(
        x.title,
        tag(x.kind) +
          " " +
          tag(unit(x.unit), "blue") +
          `<pre>${esc(x.body)}</pre><div class="stack">${x.refs.map((ref) => btn(lookup("releases", ref)?.title, "read", ref, "link")).join("")}<div class="actions">${btn("Use in task", "task", x.id, "primary")}${btn("Propose revision", "revise", x.id)}${x.kind === "script" ? btn("Run read recipe", "run", x.id) : ""}</div></div>`,
      )
    case "run":
      return show(
        "Run reviewed recipe",
        note("Read only · project " + x.project) +
          field("epic", "Epic ID", "1", "number"),
        async (f) => {
          let editor = modal.firstElementChild
          const call = (tool, args) =>
            api("code", { tool: "a2a_code_" + tool, arguments: args })
          const { catalog_digest } = await call("search", {
            query: "",
            detail: "name",
          })
          const run = await call("run", {
            catalog_digest,
            inputs: { project_id: x.project, epic_id: Number(f.epic) },
            program: {
              mode: "verified",
              revision_ref: x.id,
              manifest_digest: x.digest,
            },
            idempotency_key: crypto.randomUUID(),
          })
          const status = async () => {
            if (!modal.open || editor !== modal.firstElementChild) return
            const v = await call("status", { run_id: run.run_id })
            // A completed report may also create a private skill. Load that
            // change before the next poll so it doesn't close this report.
            if (v.report) await refresh()
            if (!modal.open || editor !== modal.firstElementChild) return
            const draft =
              v.report &&
              data.drafts.find(
                (d) =>
                  d.learning?.source === "report" &&
                  d.learning.dependency === x.id,
              )
            show(
              "Read recipe · " + v.state,
              v.report
                ? `<pre>${esc(JSON.stringify(v.report, null, 2))}</pre>` +
                    note("Evidence " + v.evidence_ref) +
                    (draft
                      ? btn("Inspect private skill", "draft", draft.id, "link")
                      : "")
                : ["queued", "running"].includes(v.state)
                  ? btn("Cancel", "cancelRun", run.run_id)
                  : note("No report is available."),
            )
            editor = modal.firstElementChild
            if (["queued", "running"].includes(v.state))
              setTimeout(() => status().catch((e) => toast(e.message)), 950)
          }
          await status()
          return false
        },
        "Run",
      )
    case "cancelRun":
      await api("code", {
        tool: "a2a_code_cancel",
        arguments: { run_id: id, idempotency_key: crypto.randomUUID() },
      })
      modal.close()
      return
    case "task":
      return taskEditor(false, id)
    case "propose":
      return taskEditor(false, "", id)
    case "taskSettings":
      return show("Development settings", developmentEditor(task), (f) =>
        api("taskSettings", {
          id,
          development_mode: f.development_mode,
          execution: requested(f),
        }),
      )
    case "work":
      if (sample)
        return show(
          task.title,
          note(task.context + " · " + lookup("agents", task.agent).name) +
            note(task.progress.join(" of ") + " steps complete"),
        )
      return show(
        task.title,
        note(unit(task.unit) + " · " + task.state) +
          (linked
            ? btn("Project · " + linked.name, "project", linked.id, "link")
            : "") +
          (task.agent
            ? `<button type="button" class="link" data-act="toggleHistory" data-id="${esc(id)}" aria-expanded="false" aria-controls="task-history">Report history</button><div id="task-history" hidden></div>`
            : "") +
          (task.release
            ? btn("Open release", "read", task.release, "link")
            : "") +
          (task.state === "open"
            ? btn("Development settings", "taskSettings", id, "link")
            : "") +
          (task.agent &&
          task.development_mode !== "self" &&
          task.state === "open"
            ? btn("Delegate", "delegate", id)
            : "") +
          field("result", "Outcome") +
          select("cancel", "Resolution", [
            ["no", "Complete"],
            ["yes", "Cancel"],
          ]) +
          (data.canLearn ? captureForm : ""),
        (f) =>
          api("finish", {
            id,
            result: f.result,
            cancel: f.cancel === "yes",
            procedure: procedure(f),
          }),
        "Record outcome",
      )
    case "feedback":
      return show(
        "Record reuse",
        note(task.title) +
          select("ok", "Outcome", [
            [
              "yes",
              {
                skill: "Applied the procedure",
                concept: "Accepted the linked decision",
                document: "Accepted the work product",
                script: "Verified the successful run",
                snippet: "Incorporated and checked the snippet",
                code: "Tested the integration",
              }[lookup("releases", task.release)?.kind] ?? "Successful",
            ],
            ["no", "Needs correction"],
          ]) +
          area("basis", "Evidence") +
          (lookup("releases", task.release)?.kind === "skill"
            ? timingForm
            : ""),
        (f) =>
          api("feedback", {
            id: task.release,
            task: id,
            ok: f.ok === "yes",
            basis: f.basis,
            ...timings(f),
          }),
        "Save feedback",
      )
    case "register":
      return show(
        "Register agent",
        field("name", "Name") + area("publicKey", "Ed25519 public key · PEM"),
        post("register"),
      )
    case "delegate":
      return show(
        "Delegate this task",
        area("purpose", "Purpose", "", 2) +
          select(
            "units",
            "Scope",
            data.units.map((u) => [u.id, u.name]),
            [task.unit],
            true,
          ) +
          select(
            "resources",
            "Exact resources",
            [
              ...resources(),
              ...data.drafts.map((v) => [v.id, "Private · " + v.title]),
              ...(linked?.canEdit
                ? [[linked.id, "Project · " + linked.name]]
                : []),
            ],
            [task.release],
            true,
          ) +
          select(
            "actions",
            "Permissions",
            [
              "knowledge.read",
              "knowledge.discover",
              "knowledge.cite",
              "private.manage_own",
              "compute.read",
              "script.run",
              "task.complete",
              "learning.propose",
              ...(linked?.canEdit ? ["project.read"] : []),
              ...(linked?.canEdit &&
              linked.canCheckpoint !== false &&
              linked.state === "active"
                ? ["project.checkpoint"]
                : []),
            ],
            ["knowledge.read", "knowledge.discover"],
            true,
          ) +
          note(
            "Select both task.complete and learning.propose to let this agent suggest a private skill on completion.",
          ) +
          (linked?.canEdit
            ? note(
                "To share this project, select its unit, the project and project.read." +
                  (linked.canCheckpoint !== false && linked.state === "active"
                    ? " Add project.checkpoint to allow shared updates."
                    : ""),
              )
            : "") +
          field("minutes", "Minutes", 15, "number"),
        async (f, form) => {
          const actions = form.getAll("actions")
          const read = actions.includes("project.read")
          const selected = form.getAll("resources")
          if (actions.includes("project.checkpoint") && !read)
            throw Error("Also select project.read to allow project updates.")
          if (
            read &&
            (!linked?.canEdit ||
              !form.getAll("units").includes(task.unit) ||
              !selected.includes(linked.id))
          )
            throw Error(
              "Select the task unit and linked project to allow project access.",
            )
          if (
            actions.includes("learning.propose") &&
            !actions.includes("task.complete")
          )
            throw Error(
              "Also select task.complete to let the agent propose a skill.",
            )
          const d = await api("delegate", {
            task: id,
            minutes: Number(f.minutes),
            purpose: f.purpose,
            units: form.getAll("units"),
            actions,
            resources: selected.filter((r) => read || r !== task.projectId),
          })
          show(
            "Delegation created",
            note("Use these references with the enrolled agent key.") +
              `<pre>${esc(JSON.stringify({ origin: location.origin, tenant: data.id, delegation: d.id }, null, 2))}</pre>`,
          )
          await refresh()
          return false
        },
      )
    case "template":
      return taskEditor(true)
    case "room":
      return show(
        "New room",
        field("name", "Room name") +
          select("unit", "Who can join", units("seat")),
        post("room"),
      )
    case "message":
      return show(
        "New message",
        area("body", "Message") +
          select("refs", "Attach releases", resources(), [], true),
        (f, form) =>
          api("message", { id, body: f.body, refs: form.getAll("refs") }),
        "Post",
      )
    case "schedule":
      return show(
        "Schedule a task",
        field("cron", "Cron expression", "0 9 * * 1-5") +
          field(
            "zone",
            "Time zone",
            Intl.DateTimeFormat().resolvedOptions().timeZone,
          ),
        post("schedule", { template: id }),
      )
    case "unit":
      return show(
        "Create unit",
        field("name", "Unit name") +
          select("parent", "Parent", units("directory.manage")) +
          select("kind", "Level", ["department", "branch", "team"]),
        post("unit"),
      )
    case "seat":
      return show(
        "Edit membership",
        note("Saving replaces the groups and job roles for this seat.") +
          select("unit", "Unit", units("membership.manage")) +
          optional("groups", "Groups · comma separated") +
          optional("jobs", "Job roles · comma separated") +
          select("choice", "Action", ["Replace", "Remove"]),
        (f) =>
          api("seat", {
            member: id,
            unit: f.unit,
            groups: split(f.groups),
            jobs: split(f.jobs),
            remove: f.choice === "Remove",
          }),
      )
    case "grant":
      return show(
        "Propose access",
        select(
          "member",
          "Recipient",
          data.people
            .filter((m) => m.id !== data.me)
            .map((m) => [m.id, m.name]),
        ) +
          select(
            "role",
            "Role",
            data.roles.filter((r) => r !== "member"),
          ) +
          select("unit", "Scope", units("role_grant.manage")) +
          field("days", "Days", 30, "number") +
          field("reason", "Reason"),
        (f) => api("grant", { ...f, days: Number(f.days) }),
        "Propose",
      )
    case "disable":
    case "revoke":
    case "authorize":
    case "suspend":
    case "publish":
    case "pause":
    case "launch":
      return show(
        "Confirm " + action,
        note("This changes the selected record in " + data.name + "."),
        post(
          action,
          action === "suspend"
            ? { member: id, active: !lookup("people", id).active }
            : action === "publish"
              ? approvalInputs(r)
              : { id },
        ),
        "Confirm",
      )
  }
}
document.addEventListener("click", async (e) => {
  const b = e.target.closest("button[data-act]")
  if (!b) return
  if (b.closest("#matches")) modal.close()
  b.disabled = true
  try {
    await click(b.dataset.act, b.dataset.id)
  } catch (err) {
    toast(err.message)
  } finally {
    b.disabled = false
  }
})
async function runChecks(form, f) {
  const { id, digest } = form.dataset
  const submit = form.querySelector("button")
  const required =
    f.required === undefined
      ? undefined
      : requiredPhrases(f.required, form.dataset.restoring === "true")
  const blocked = modal.querySelectorAll(
    "[data-act=approve]:enabled, [data-act=reject], textarea[name=required]",
  )
  blocked.forEach((b) => (b.disabled = true))
  submit.textContent = "Running checks…"
  try {
    const trial = await api("runChecks", { id, digest, required })
    await refresh()
    // Closing the dialog or losing access while the runner was working must
    // never reopen the evidence from a previous account or assignment.
    if (!modal.open || !form.isConnected) return
    const current = lookup("candidates", id)
    if (!current || current.digest !== digest) {
      closeEditor()
      return toast("Checks finished. Refresh your review queue.")
    }
    if (current.trial?.id !== trial.id) {
      closeEditor()
      return toast("Results changed. Open the review again.")
    }
    candidate(current)
    $("#check-report h3")?.focus()
  } finally {
    blocked.forEach((b) => (b.disabled = false))
    submit.textContent = "Run checks"
  }
}
document.addEventListener("submit", async (e) => {
  e.preventDefault()
  const form = new FormData(e.target),
    f = Object.fromEntries(form),
    b = e.target.querySelector("button:not([type=button])")
  b.disabled = true
  try {
    if (e.target.id === "checks") return await runChecks(e.target, f)
    if (e.target.id === "ask") {
      if (f.question.trim().length < 2) return toast("Enter a question.")
      if (
        context !== "Current view" &&
        context !== "All projects" &&
        context.length + 3 + f.question.length > 1200
      )
        return toast("Shorten your question to include this context.")
      e.target.querySelector("textarea").value = ""
      await ask(f.question)
      return
    }
    if (!handler || (await handler(f, form)) === false) return
    modal.close()
    if (sample) shell()
    else await refresh()
    toast(
      sample
        ? "Sample updated for this visit"
        : f.cancel === "no" && f.skillTitle?.trim()
          ? "Task completed · Find your skill in Agent Brain → Private"
          : "Saved",
    )
  } catch (err) {
    toast(err.message)
  } finally {
    b.disabled = false
  }
})
document.addEventListener("input", (e) => {
  if (e.target.id === "finder") findWork(e.target.value)
  if (e.target.id === "project-search") {
    const { value, selectionStart, selectionEnd } = e.target
    projectView = { ...projectView, text: value, id: "", limit: 25 }
    resetAnswer()
    render()
    presentAnswer()
    $("#project-search").focus({ preventScroll: true })
    $("#project-search").setSelectionRange(selectionStart, selectionEnd)
  }
  if (e.target.name === "required") {
    const dirty = e.target.value !== e.target.defaultValue
    const approve = modal.querySelector("[data-act=approve]")
    if (approve) approve.disabled = dirty
    $("#recheck").hidden = !dirty
  }
  if (e.target.id === "search") {
    search = e.target.value
    render()
    $("#search").focus()
    $("#search").setSelectionRange(search.length, search.length)
  }
})
document.addEventListener("change", async (e) => {
  const { name, value } = e.target
  if (name === "context") context = value
  if (name === "unit" && $("#task-project"))
    $("#task-project").innerHTML = projects.taskProjectChoice(data, value)
  const panel =
    name === "cancel" ? $("#capture") : name === "ok" ? $("#timing") : null
  if (panel) {
    panel.hidden = name === "cancel" ? value === "yes" : value === "no"
    for (const input of panel.querySelectorAll("input, textarea"))
      input.disabled = panel.hidden
  }
  if (name === "kindFilter") {
    kind = value
    render()
  }
  if (name === "department") {
    department = value
    metric = "stock"
    render()
  }
  if (name === "metric") {
    metric = value
    render()
  }
  if (name === "org") {
    await api("select", { tenant: value })
    location.reload()
  }
})
async function refresh(background = false) {
  if (background && refreshing) return
  refreshing = true
  const request = ++queryNumber
  try {
    // A poll that started before an action may finish after the resulting
    // refresh. Never replace the newer review and its evidence in that case.
    const active = session
    const cached = background && data?.portfolio && data.portfolioVersion
    const next = await api("query", cached ? { portfolioVersion: cached } : {})
    if (!active || active !== session || request !== queryNumber) return
    const boundary =
      data &&
      (next.id !== data.id || next.me !== data.me || next.epoch !== data.epoch)
    if (
      !boundary &&
      cached &&
      next.portfolioVersion === cached &&
      !Object.hasOwn(next, "portfolio")
    )
      next.portfolio = data.portfolio
    if (boundary || !next.fleetChat) resetFleet()
    if (boundary) {
      closeEditor()
      if ($("#ask textarea")) $("#ask textarea").value = ""
      pinned = null
      questionDraft = ""
      context = "Current view"
      projectView = projects.projectSession()
    }
    const checks = $("#checks")
    if (background && checks && !checks.querySelector("button").disabled) {
      const review = next.candidates.find((r) => r.id === checks.dataset.id)
      if (
        !review ||
        review.digest !== checks.dataset.digest ||
        (review.trial?.id ?? "") !== $("#check-report").dataset.trial ||
        review.status !== checks.dataset.status
      ) {
        closeEditor()
        toast("Review changed or lost access. Open it again to continue.")
      }
    }
    const version = JSON.stringify([
      next.id,
      next.me,
      next.epoch,
      next.releases.map((r) => r.digest),
      next.drafts.map((d) => d.etag),
      next.candidates.map((r) => [
        r.id,
        r.status,
        r.trial?.id,
        r.checksCurrent,
        r.sourceUpdate,
      ]),
      next.rooms.map((r) => r.messages.length),
      next.charts,
      next.tasks.map((t) => [t.id, t.state]),
      next.portfolioVersion ?? next.portfolio,
    ])
    if (
      background &&
      version === sourceVersion &&
      JSON.stringify({ ...data, portfolio: undefined }) ===
        JSON.stringify({ ...next, portfolio: undefined })
    )
      return
    if (sourceVersion !== version) {
      generation++
      chat = ""
      if (
        background &&
        modal.open &&
        data &&
        projects.editorAccessChanged(modal, data, next)
      ) {
        closeEditor()
        toast("Project access changed. Open the record again to continue.")
      }
      // Preserve drafts and self-refreshing reports across unrelated changes.
      if (
        background &&
        modal.open &&
        !modal.querySelector("form, [data-act=cancelRun], #report-history")
      )
        closeEditor()
    }
    sourceVersion = version
    const focused =
      background && document.activeElement?.closest(".fleet-chat")
        ? document.activeElement
        : null
    data = next
    shell()
    if (focused?.isConnected) focused.focus({ preventScroll: true })
  } finally {
    if (request === queryNumber) refreshing = false
  }
}
async function init() {
  try {
    if (sample) {
      const snapshot = demo.sampleWorkspace()
      data = snapshot.data
      session = snapshot.session
      const question =
        "Which of my three decisions should I handle first, and why?"
      if (!projectPage())
        chat = { question, result: demo.sampleAnswer(question, data) }
      shell()
      return
    }
    session = await api("session")
    if (!session.tenant) {
      root.innerHTML = `<div class="center"><div class="card stack">${brand}<h2>${session.orgs.length ? "Choose an organization" : "Request access from your administrator"}</h2>${session.orgs.map((o) => btn(o.name, "select", o.id)).join("")}${btn("Sign out", "logout")}</div></div>`
      root.querySelectorAll("[data-act=select]").forEach(
        (b) =>
          (b.onclick = async (e) => {
            e.stopPropagation()
            await api("select", { tenant: b.dataset.id })
            location.reload()
          }),
      )
      return
    }
    await refresh()
    let delay = 4000
    const poll = async () => {
      if (!data) return
      try {
        await refresh(true)
        if (delay > 4000 && session) {
          toast("Workspace reconnected")
          if ($("#freshness"))
            $("#freshness").innerHTML = '<i class="dot"></i> Updated now'
        }
        delay = 4000
      } catch {
        if (!data) return
        if ($("#freshness")) $("#freshness").textContent = "Offline"
        if (delay === 4000)
          toast("Connection interrupted. Your unsaved changes are still here.")
        delay = Math.min(30000, delay * 2)
      }
      if (data) setTimeout(poll, delay)
    }
    setTimeout(poll, delay)
  } catch {
    login()
  }
}
init()
