export const esc = (x) =>
  String(x ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  )
const glyphs = {
  Projects:
    "M3 18V6a2 2 0 0 1 2-2h5l2.6 3H19a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2ZM3 10h18",
  epic: "M13 2 4 14h7l-1 8 10-13h-8l1-7Z",
  forward: "M9 5l7 7-7 7",
  paused: "M8 5v14M16 5v14",
  done: "M4 12l5 5L20 6",
  projectBox:
    "M12 2l9 5v10l-9 5-9-5V7l9-5Zm0 10L3 7m9 5 9-5m-9 5v10M7.5 4.5l9 5",
  "My work": "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  Agents: "M5 6h14q2 0 2 2v10H3V8q0-2 2-2 M12 2v4 M8 11v2 M16 11v2 M6 21h12",
  Rooms: "M5 4h14q2 0 2 2v10q0 2-2 2H9l-5 4v-4H3V6q0-2 2-2Z",
  "Agent Brain": "M2 7l10-5 10 5-10 5z M2 12l10 5 10-5 M2 17l10 5 10-5",
  Routines: "M12 3a9 9 0 1 1 0 18 9 9 0 1 1 0-18 M12 7v5l3 2",
  Insights: "M3 3v18h18 M8 17v-5 M13 17V6 M18 17V9",
  Access: "M12 2l9 4v5q0 7-9 11-9-4-9-11V6z M8 12l3 3 5-6",
  Activity: "M3 12h4l3-8 4 16 3-8h4",
  Ask: "M12 2q1 9 10 10-9 1-10 10-1-9-10-10 9-1 10-10",
}
export const icon = (name) =>
  `<svg aria-hidden="true" width="19" height="19" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" fill="none"><path d="${glyphs[name] ?? glyphs["Agent Brain"]}"/></svg>`
export const brand =
  '<div class="brand"><img src="/logo.svg" width="32" alt="">Alloyium</div>'
export const btn = (label, action, ref = "", cls = "") =>
  `<button type="button" class="${cls}" data-act="${action}" data-id="${esc(ref)}">${esc(label)}</button>`
export const note = (t) => `<p>${esc(t)}</p>`,
  tag = (v, c = "") => `<span class="tag ${c}">${esc(v)}</span>`
export const select = (name, title, items, chosen = "", multiple = false) =>
  `<label>${esc(title)}<select name="${name}" ${multiple ? 'multiple size="4"' : ""}>${items
    .map((v) => {
      const [id, t] = Array.isArray(v) ? v : [v, v]
      return `<option value="${esc(id)}" ${(Array.isArray(chosen) ? chosen.includes(id) : chosen === id) ? "selected" : ""}>${esc(t)}</option>`
    })
    .join("")}</select></label>`
Object.assign(glyphs, {
  building: "M3 21h18M5 21V3h14v18M9 7h1m4 0h1M9 11h1m4 0h1M10 21v-5h4v5",
  find: "M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0M15 15l6 6",
  down: "M6 9l6 6 6-6",
  add: "M12 4v16M4 12h16",
  expand: "M14 4h6v6m0-6-7 7M10 20H4v-6m0 6 7-7",
  dock: "M3 4h18v16H3zM14 4v16",
  send: "M12 20V4m-8 8 8-8 8 8",
  attach: "M21 12l-8 8a6 6 0 1 1-8-9l8-8a4 4 0 0 1 6 6L10 18a2 2 0 0 1-3-3l8-8",
  script: "M3 3h18v18H3zM7 8l4 4-4 4M13 16h4",
  concept: "M9 17c0-4-4-4-4-9a7 7 0 0 1 14 0c0 5-4 5-4 9zM10 20h4M11 23h2",
  document: glyphs.Rooms,
  file: "M5 2h9l5 5v15H5zM13 2v6h6M9 12h6M9 16h4",
  next: "M4 12h16M14 6l6 6-6 6",
})
const meta = (values) =>
  '<p class="meta">' +
  values.map((v) => "<span>" + esc(v) + "</span>").join("") +
  "</p>"

export function navigation(data, sample) {
  return [
    "My work",
    "Projects",
    "Agents",
    "Rooms",
    "Agent Brain",
    "Routines",
    ...(data.charts.length ? ["Insights"] : []),
    ...(data.units.some((u) => u.actions.includes("role_grant.manage"))
      ? ["Access"]
      : []),
    ...(sample ? [] : ["Activity"]),
  ]
}
function rail(data, page, count, sample, pinned) {
  const scope = data.units.filter((u) => u.member).at(-1)?.name ?? data.name
  const pins = pinned
    .map((g) => {
      const status =
        g.status ||
        (data.tasks.some((t) => t.agent === g.id && t.state === "running")
          ? "Working"
          : "Registered")
      return `<button type="button" data-act="pin" data-id="${esc(g.id)}"><i class="dot ${status === "Waiting" ? "waiting" : ""}"></i><b>${esc(g.name)}</b><span>${esc(status)}</span></button>`
    })
    .join("")
  return `<nav aria-label="Workspace">${brand}
     <small>Workspace</small>
     ${navigation(data, sample)
       .map(
         (k) =>
           `<button type="button" class="${page === k ? "active" : ""}" ${page === k ? 'aria-current="page"' : ""} aria-label="${k}" data-act="${k === "Insights" ? "overview" : "nav"}" data-id="${k}">${icon(k)}${k}${k === "My work" && count ? tag(count) : ""}</button>`,
       )
       .join("")}
     <div class="pinned"><small>Pinned agents</small>${pins || btn("Choose agents", "nav", "Agents", "link")}</div>
     <div class="scope"><h3>${icon("Access")} Access scope</h3>${note(scope)}${btn("View permissions", "permissions", "", "link")}</div>
  </nav>`
}
function topbar(data, session, sample) {
  const name = session.name,
    initials = name
      .trim()
      .split(/\s+/)
      .slice(0, 2)
      .map((s) => s[0])
      .join("")
      .toUpperCase()
  const role =
    session.role ||
    (data.people.find((p) => p.id === data.me)?.reviewUnits?.length
      ? "Verifier"
      : "Member")
  const scope = data.units.filter((u) => u.member).at(-1)?.name
  const org =
    session.orgs.length > 1
      ? select(
          "org",
          "Organization",
          session.orgs.map((o) => [o.id, o.name]),
          data.id,
        )
      : `<strong>${esc(data.name)}</strong>`
  return `<header>
    <div class="org">${icon("building")}${org}
    ${scope ? `<span class="desktop">/</span><button class="plain desktop" data-act="permissions">${esc(scope)} ${icon("down")}</button>` : ""}</div>
    <button class="find" data-act="find" aria-label="Find work or ask Alloyium">${icon("find")}<span>Find work or ask Alloyium</span><kbd>Ctrl K</kbd></button>
    <button class="mobile plain" data-act="ask" aria-label="Ask Alloyium">${icon("Ask")}</button>
    ${sample ? btn("Sample workspace", "sample", "", "tag gold") : ""}
    <div class="profile"><span class="avatar">${esc(initials)}</span><div class="desktop"><b>${esc(name)}</b><p>${esc(role)}</p></div></div>
    ${sample ? "" : btn("Sign out", "logout", "", "link")}
  </header>`
}

export function assistant(
  chat,
  page,
  open,
  scope,
  pending,
  charts,
  canChat,
  project,
) {
  const result = chat?.result
  const sources = result?.sources || []
  const primary = sources[0]
  const prompts = [
    ...(pending ? ["Which decision should I handle first?"] : []),
    "What work is open?",
    "Show recent skills",
    ...(charts ? ["How much knowledge was reused this month?"] : []),
  ]
  const messages = chat
    ? `
    <p class="bubble">${esc(chat.question)}</p>
    <h3 class="byline">${icon("Ask")} ${result?.primary ? esc(result.primary) + " · Primary agent" : "Alloyium"}${result?.mode === "model" ? " · Model" : ""}</h3>
    ${
      result
        ? `<div class="answer">${esc(result.answer)}</div>${result.detail ? note(result.detail) : ""}
      ${sources.length ? "<small>Sources</small>" : ""}
      ${sources.map((s) => `<button class="source plain" data-act="${esc(s.action || "read")}" data-id="${esc(s.id)}">${icon("file")}<span>${esc(s.title)}${s.detail ? `<em>/</em>${esc(s.detail)}` : ""}</span>${icon("next")}</button>`).join("")}`
        : note("Checking your sources…")
    }
  `
    : (project?.body ??
      `<div class="stack"><h3>What would you like to know?</h3>${prompts.map((q) => btn(q, "prompt", q)).join("")}</div>`)
  return `<aside class="${open ? "open" : ""}" aria-label="Ask Alloyium">
    <div class="line"><h2>${icon("Ask")} Ask Alloyium</h2>
    ${canChat ? `<button class="plain" data-act="dockChat" aria-label="Open agent chat" title="Open agent chat">${icon("Rooms")} <span>Chat</span></button>` : ""}
    <button class="plain" data-act="clear" aria-label="New conversation" title="New conversation">${icon("add")}</button>${btn("Close", "ask", "", "mobile")}</div>
    ${meta([page, chat?.portfolio ? "All projects" : project?.title || primary?.title || "Private answer"])}
    <div id="chat" aria-live="polite"${project ? ' class="project-chat"' : ""}>${messages}${chat?.portfolio && project?.selected ? btn("Back to " + project.title, "clear", "", "link") : (project?.actions ?? "")}</div>
    ${
      result?.suggest
        ? btn("Preview task", "propose", result.suggest.title, "primary")
        : primary?.action === "candidate"
          ? btn("Open review", "candidate", primary.id, "primary")
          : ""
    }
    <form id="ask" class="ask">
      <textarea name="question" minlength="2" maxlength="1200" aria-label="Ask Alloyium" placeholder="${project ? "Ask about your projects…" : chat ? "Ask a follow-up…" : "Ask about your workspace…"}" rows="2" required></textarea>
      <div class="line">
        <button type="button" class="plain" aria-label="Reference a shared release" title="Reference a shared release" data-act="attach">${icon("attach")}</button>
        <label class="ask-scope"><select name="context" aria-label="Question context">
          ${["Current view", ...(project ? ["All projects"] : []), "Shared knowledge", ...(charts ? ["Knowledge growth"] : [])].map((s) => `<option value="${s}" ${s === scope ? "selected" : ""}>${s === "Current view" && project?.selected ? "This project" : s}</option>`).join("")}
        </select>${icon("down")}</label>
        <button type="submit" class="primary" aria-label="Send question">${icon("send")}</button>
      </div>
    </form></aside>`
}

export function frame({ data, session, sample, page, count, side, pins }) {
  return `<div class="frame">${rail(data, page, count, sample, pins)}${topbar(data, session, sample)}<main></main>${side}</div>`
}

function decision(r, i, who, unit) {
  const action = r.status === "review" ? "Review" : "Publish"
  const title = r.verb
    ? r.verb + " " + (r.quoted ? "“" + r.title + "”" : r.title)
    : r.title
  const details = r.meta || [who(r.owner), r.kind, unit(r.scope.unit)]
  return `<div class="row decision ${i === 0 ? "priority" : ""}">
    <span class="indicator ${i === 0 ? "" : "gold"}">${icon(r.kind)}</span>
    <div class="grow"><h3>${esc(title)}</h3>${meta(details)}</div>
    ${btn(r.actionLabel || action, "candidate", r.id, i === 0 ? "primary" : "")}
    </div>`
}
function workCard(t, agents) {
  const agent = agents.find((g) => g.id === t.agent)?.name || "Personal"
  const [done, total] = t.progress || []
  const status = t.state === "running" ? "Running" : "Ready"
  return `<div class="row job">
    <h3>${esc(t.title)}</h3>
    ${meta([agent, t.context || (t.development_mode === "self" ? "Self-developed" : status)])}
    <div class="line">
      ${total ? `<div class="progress">${Array.from({ length: total }, (_, i) => `<i class="${i < done ? "filled" : ""}"></i>`).join("")}</div>` : ""}
      ${btn(total ? done + " of " + total : "Open", "work", t.id, "open-task")}
    </div></div>`
}
export function dashboard({
  data,
  pending,
  who,
  unit,
  date,
  sample,
  project,
  completed,
}) {
  const tasks = data.tasks.filter((t) => ["running", "open"].includes(t.state))
  const n = pending.length
  const summary = n
    ? (n === 1
        ? "One decision is"
        : (n === 3 ? "Three" : n) + " decisions are") +
      " waiting." +
      (pending[0].blocked
        ? " The first is blocking " +
          (pending[0].blocked === 2 ? "two" : pending[0].blocked) +
          " tasks."
        : "")
    : data.project
      ? "Review a change in Forgejo and capture what your team learned."
      : "You're caught up on reviews."
  return `<div class="home">
    <div class="line"><h1>My work</h1>${sample ? "" : '<div class="actions">' + btn("Report history", "reportHistory") + btn("+ New task", "task", "", "primary") + "</div>"}</div>
    <p class="sub">${esc(summary)}</p>
    <section class="card decisions">
      <div class="line"><h2>Needs my decision ${tag(n, "gold")}</h2>${n > 1 ? `<span>${sample ? "Priority order" : "Oldest first"}</span>` : ""}</div>
      ${pending.map((r, i) => decision(r, i, who, unit)).join("") || note("Assigned reviews and publication requests will appear here.")}
    </section>
    ${project}
    <section class="working">
      <div class="line"><h2>Working now</h2><span id="freshness"><i class="dot"></i> Updated now</span></div>
      <div class="jobs">${tasks.map((t) => workCard(t, data.agents)).join("") || note("Use a task to track work and record how a release helped.")}</div>
    </section>
    <section class="recent"><h2>Recently shared</h2>
      ${
        data.releases
          .slice(-5)
          .reverse()
          .map(
            (r) => `
        <div class="row card"><span class="indicator blue">${icon(r.kind)}</span>
        <div class="grow"><h3>${esc(r.title)}</h3>${meta(r.meta || [r.kind, unit(r.unit), date(r.published)])}</div>
        ${btn(sample ? "Open in Brain" : "Open", "read", r.id, "link")}</div>`,
          )
          .join("") || btn("Open Brain", "brain", "", "link")
      }
    </section>
    ${completed}
    </div>`
}
