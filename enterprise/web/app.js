const $ = (q) => document.querySelector(q),
  root = $("#root"),
  modal = $("dialog")
const esc = (x) =>
  String(x ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  )
const glyphs = {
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
const icon = (name) =>
  `<svg aria-hidden="true" width="19" height="19" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" fill="none"><path d="${glyphs[name] ?? glyphs["Agent Brain"]}"/></svg>`
const brand =
  '<div class="brand"><img src="/logo.svg" width="32" alt="">Alloyium</div>'
const btn = (label, action, ref = "", cls = "") =>
  `<button type="button" class="${cls}" data-act="${action}" data-id="${esc(ref)}">${esc(label)}</button>`
const note = (t) => `<p>${esc(t)}</p>`,
  tag = (v, c = "") => `<span class="tag ${c}">${esc(v)}</span>`
const field = (name, title, value = "", type = "text", opt = "") =>
  `<label>${esc(title)}<input type="${type}" name="${name}" value="${esc(value)}" ${opt} required></label>`
const area = (name, label, v = "", rows = 4) =>
  `<label>${esc(label)}<textarea name="${name}" rows="${rows}" required>${esc(v)}</textarea></label>`
const select = (name, title, items, chosen = "", multiple = false) =>
  `<label>${esc(title)}<select name="${name}" ${multiple ? 'multiple size="4"' : ""}>${items
    .map((v) => {
      const [id, t] = Array.isArray(v) ? v : [v, v]
      return `<option value="${esc(id)}" ${(Array.isArray(chosen) ? chosen.includes(id) : chosen === id) ? "selected" : ""}>${esc(t)}</option>`
    })
    .join("")}</select></label>`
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
  page = "My work",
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
  data.candidates.filter(
    (r) =>
      (r.status === "review" && r.reviewer === data.me) ||
      (r.status === "verified" &&
        r.reviewer !== data.me &&
        r.owner !== data.me),
  )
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
    throw Error(out.error ?? "Request failed")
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
  sourceVersion = undefined
  closeEditor()
  data = null
  chat = ""
  session = null
  root.innerHTML = `<div class="center"><div class="login card">${brand}<h1>Welcome back</h1><p>Find shared knowledge, review your team’s work and manage your agents.</p><a class="primary" href="/auth/login">Sign in with ${location.hostname === "alloyium.localhost" ? "Authentik" : "Keycloak"} →</a></div></div>`
}
function shell() {
  const nav = Object.keys(glyphs).filter(
    (k) =>
      k !== "Ask" &&
      (k !== "Insights" || data.charts.length) &&
      (k !== "Access" || units("role_grant.manage").length),
  )
  if (!nav.includes(page)) page = "My work"
  document.title = page + " · Alloyium"
  const count = approvals().length
  root.innerHTML = `<div class="frame"><nav>${brand}<small>Workspace</small>${nav.map((k) => `<button class="${page === k ? "active" : ""}" data-act="nav" data-id="${k}">${icon(k)}${k} ${k === "My work" && count ? tag(count, "gold") : ""}</button>`).join("")}
 <div class="bottom"><small>Personal agents</small>${
   data.agents
     .filter((x) => x.enabled)
     .slice(0, 4)
     .map(
       (g) =>
         `<button data-act="nav" data-id="Agents"><span class="mint">●</span>${esc(g.name)}</button>`,
     )
     .join("") || btn("+ Register agent", "register", "", "link")
 }</div>
 </nav><header>${
   session.orgs.length > 1
     ? select(
         "org",
         "",
         session.orgs.map((o) => [o.id, o.name]),
         data.id,
       )
     : `<b>${esc(data.name)}</b>`
 }
 <span class="muted desktop">/ &nbsp; ${esc(units("seat").at(-1)?.[1])}</span><div class="grow"></div>${btn("✧ Ask", "ask", "", "mobile")}
 <span class="avatar">${esc(session.name.slice(0, 2).toUpperCase())}</span><b class="desktop">${esc(session.name)}</b>${btn("Sign out", "logout", "", "link")}</header><main></main>
 <aside class="${askOpen ? "open" : ""}"><div class="line"><h2><span class="mint">${icon("Ask")}</span> Ask Alloyium</h2>${btn("Clear", "clear", "", "link")}${btn("Close", "ask", "", "mobile")}</div><p>${esc(page)} &nbsp; / &nbsp; Private answer</p><hr>
 <div id="chat">${chat || `<div class="stack"><h3>What would you like to know?</h3>${["What work is open?", "Show recent skills", "How much knowledge was reused this month?"].map((q) => btn(q, "prompt", q)).join("")}</div>`}</div>
 <form id="ask" class="ask"><textarea name="question" aria-label="Ask Alloyium" placeholder="Ask about your workspace…" rows="3" required></textarea><div class="line"><p>Authorized sources</p><button class="primary">Ask ↑</button></div></form></aside></div>`
  render()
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
function home() {
  const pending = approvals(),
    tasks = data.tasks.filter((t) => ["running", "open"].includes(t.state))
  return (
    heading(
      "My work",
      data.project
        ? "Review a change in Forgejo and capture what your team learned."
        : pending.length
          ? pending.length + " waiting for your decision."
          : "You're caught up on reviews.",
      btn("+ New task", "task", "", "primary"),
    ) +
    reviewQueue(data.project) +
    card(
      "Needs my decision",
      pending
        .map((r) =>
          row(
            r.title,
            r.kind + " · " + who(r.owner) + " · " + unit(r.scope.unit),
            btn(
              r.status === "review" ? "Review" : "Publish",
              "candidate",
              r.id,
              "primary",
            ),
          ),
        )
        .join("") ||
        note("Assigned reviews and publication requests will appear here."),
    ) +
    card(
      "Working now",
      tasks
        .map((t) =>
          row(
            t.title,
            (data.agents.find((g) => g.id === t.agent)?.name ?? "Personal") +
              " · " +
              t.state +
              (t.development_mode === "self" ? " · Self-developed" : ""),
            btn("Open", "work", t.id),
            "Routines",
            "blue",
          ),
        )
        .join("") ||
        note("Use a task to track work and record how a release helped."),
    ) +
    card(
      "Recently shared",
      data.releases.slice(-5).reverse().map(releaseRow).join("") ||
        row(
          "Publish your first release",
          "Start with a private draft and choose a verifier.",
          btn("Open Brain", "brain", "", "link"),
        ),
    ) +
    card(
      "Completed work",
      data.tasks
        .filter((t) => t.state === "done")
        .reverse()
        .slice(0, 10)
        .map((t) =>
          row(
            t.title,
            t.result,
            t.release ? btn("Feedback", "feedback", t.id) : "",
            "Activity",
          ),
        )
        .join("") || note("Completed tasks appear here."),
    )
  )
}
function library() {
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
    heading(
      "Agent Brain",
      "Your drafts stay private through review. Shared releases have a recorded decision.",
      btn("+ New draft", "draft", "", "primary"),
    ) +
    `<div class="tabs">${["Shared", "Private", "Reviews"].map((t) => btn(t, "filter", t, t === filter ? "active" : "")).join("")}</div>
 <div class="flex"><input id="search" placeholder="Search titles and content…" aria-label="Search knowledge" value="${esc(search)}">${select("kindFilter", "", ["All", ...kinds], kind)}</div>` +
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
                  (r.origin ? "Correction requested · " : "") +
                    r.kind +
                    " · " +
                    date(r.updated),
                  btn("Edit", "draft", r.id) +
                    btn("Submit", "submit", r.id, "link"),
                )
              : row(
                  r.title,
                  r.kind + " · " + r.status,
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
      "Month-end totals in UTC. The current month is still in progress.",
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
              g.enabled ? btn("Disable", "disable", g.id) : "",
              "Agents",
            ),
          )
          .join("") ||
          note("Register an Ed25519 public key, then assign a task."),
      ),
    Rooms: () =>
      heading(
        "Rooms",
        "Messages are scoped to a unit. Linked knowledge follows its own access rules.",
        btn("+ Room", "room", "", "primary"),
      ) +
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
  $("main").innerHTML = pages[page]()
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
const lookup = (key, id) => data[key].find((r) => r.id === id)
const post =
  (op, params = {}) =>
  async (f) =>
    api(op, { ...f, ...params })
function editDraft(d, parent) {
  show(
    d ? "Edit private draft" : "New private draft",
    field("title", "Title", d?.title ?? parent?.title) +
      select("kind", "Type", kinds, d?.kind ?? parent?.kind) +
      area("body", "Content", d?.body ?? parent?.body, 8) +
      btn("Use approved blocker recipe", "recipe", "", "link") +
      optional(
        "project",
        "Project ID for a script",
        d?.project ?? parent?.project,
      ) +
      select(
        "refs",
        "Required releases · select one or more",
        resources(),
        d?.refs ?? parent?.refs ?? [],
        true,
      ),
    (f, form) =>
      api("save", {
        ...f,
        id: d?.id,
        expected_body_etag: d?.etag,
        parent: parent?.id ?? d?.parent,
        project: f.project ? Number(f.project) : undefined,
        refs: form.getAll("refs"),
      }),
    "Save privately",
  )
}
function candidate(r) {
  const p = r.scope,
    canDecide = r.status === "review" && r.reviewer === data.me
  const details = `<div class="stack"><div class="flex">${tag(r.kind)}${tag(r.status, "gold")}</div><strong>${esc(r.title)}</strong>
 ${note("Submitted by " + who(r.owner) + " · Reviewer " + who(r.reviewer))}
 <pre>${esc(r.body)}</pre><h3>Evidence</h3>${note(r.evidence)}
 <h3>Who will receive this?</h3>${note(unit(p.unit) + (p.descendants ? " and descendants" : " only") + " · Groups " + (p.groups.join(", ") || "any") + " · Jobs " + (p.jobs.join(", ") || "any"))}
 ${p.visibility === "department_shared" ? tag("Also includes approved portfolio readers for " + unit(p.responsible), "gold") : tag("Restricted to ordinary recipients")}
 ${r.refs.map((ref) => btn(lookup("releases", ref)?.title ?? "Dependency", "read", ref, "link")).join("")}
 <details><summary>Snapshot digest</summary><pre>${esc(r.digest)}</pre></details>
 ${r.trial ? note("Last evaluation · " + (r.trial.passed ? "passed" : "failed") + " · " + r.trial.evidence) : ""}
 ${r.decision ? note("Decision · " + r.decision) : ""}
 <div class="actions">${canDecide ? btn("Evaluate", "evaluate", r.id) + btn("Reject", "reject", r.id) + btn("Verify & share", "approve", r.id, "primary") : ""}
 ${r.status === "verified" && ![r.owner, r.reviewer].includes(data.me) ? btn("Activate", "publish", r.id, "primary") : ""}
 ${["review", "verified", "active"].includes(r.status) && r.owner === data.me ? btn("Withdraw", "withdraw", r.id, "danger") : ""}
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
        agent: f.agent || undefined,
        release: f.release || undefined,
        execution: execution ?? undefined,
      })
    },
    template ? "Save template" : "Create task",
  )
}
async function ask(question) {
  const seq = generation
  chat = `<p class="bubble">${esc(question)}</p>`
  $("#chat").innerHTML = chat + note("Checking your sources…")
  const result = await api("ask", { question })
  if (seq !== generation) return
  chat += `<div class="stack"><span class="mint">✧ &nbsp; Alloyium · ${esc(result.mode)}</span><p>${esc(result.answer)}</p>
 ${result.sources.length ? "<small>Sources</small>" : ""}${result.sources.map((s) => btn(s.title, "read", s.id, "link")).join("")}
 ${result.suggest ? btn("Preview task", "propose", result.suggest.title, "primary") : ""}</div>`
  $("#chat").innerHTML = chat
}
async function click(action, id) {
  const d = lookup("drafts", id),
    r = lookup("candidates", id),
    x = lookup("releases", id),
    task = lookup("tasks", id)
  switch (action) {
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
    case "clear":
      generation++
      chat = ""
      shell()
      return
    case "prompt":
      return ask(id)
    case "nav":
    case "brain":
      page = action === "brain" ? "Agent Brain" : id
      filter = action === "brain" ? "Private" : "Shared"
      search = ""
      kind = "All"
      askOpen = false
      shell()
      return
    case "filter":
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
      return candidate(r)
    case "approve":
    case "reject":
    case "withdraw":
    case "rollback":
      return show(
        {
          approve: "Verify & share",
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
        post(["approve", "reject"].includes(action) ? "review" : action, {
          ...toInputs(r),
          ...(["approve", "reject"].includes(action)
            ? { approve: action === "approve" }
            : {}),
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
            const v = await call("status", { run_id: run.run_id })
            show(
              "Read recipe · " + v.state,
              v.report
                ? `<pre>${esc(JSON.stringify(v.report, null, 2))}</pre>` +
                    note("Evidence " + v.evidence_ref)
                : ["queued", "running"].includes(v.state)
                  ? btn("Cancel", "cancelRun", run.run_id)
                  : note("No report is available."),
            )
            if (["queued", "running"].includes(v.state))
              setTimeout(() => {
                if (modal.open && $("[data-act=cancelRun]"))
                  status().catch((e) => toast(e.message))
              }, 950)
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
      return show(
        task.title,
        note(unit(task.unit) + " · " + task.state) +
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
          ]),
        (f) =>
          api("finish", { id, result: f.result, cancel: f.cancel === "yes" }),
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
          area("basis", "Evidence"),
        (f) =>
          api("feedback", {
            id: task.release,
            task: id,
            ok: f.ok === "yes",
            basis: f.basis,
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
            ],
            ["knowledge.read", "knowledge.discover"],
            true,
          ) +
          field("minutes", "Minutes", 15, "number"),
        async (f, form) => {
          const d = await api("delegate", {
            task: id,
            minutes: Number(f.minutes),
            purpose: f.purpose,
            units: form.getAll("units"),
            actions: form.getAll("actions"),
            resources: form.getAll("resources"),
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
              ? toInputs(r)
              : { id },
        ),
        "Confirm",
      )
  }
}
document.addEventListener("click", async (e) => {
  const b = e.target.closest("button[data-act]")
  if (!b) return
  b.disabled = true
  try {
    await click(b.dataset.act, b.dataset.id)
  } catch (err) {
    toast(err.message)
  } finally {
    b.disabled = false
  }
})
document.addEventListener("submit", async (e) => {
  e.preventDefault()
  const form = new FormData(e.target),
    f = Object.fromEntries(form),
    b = e.target.querySelector("button:not([type=button])")
  b.disabled = true
  try {
    if (e.target.id === "ask") {
      e.target.reset()
      await ask(f.question)
      return
    }
    if (!handler || (await handler(f, form)) === false) return
    modal.close()
    await refresh()
    toast("Saved")
  } catch (err) {
    toast(err.message)
  } finally {
    b.disabled = false
  }
})
document.addEventListener("input", (e) => {
  if (e.target.id === "search") {
    search = e.target.value
    render()
    $("#search").focus()
    $("#search").setSelectionRange(search.length, search.length)
  }
})
document.addEventListener("change", async (e) => {
  const { name, value } = e.target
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
  try {
    const active = session
    const next = await api("query", {})
    if (!active || active !== session) return
    const boundary = data && (next.me !== data.me || next.epoch !== data.epoch)
    if (boundary) closeEditor()
    const version = JSON.stringify([
      next.epoch,
      next.releases.map((r) => r.digest),
      next.drafts.map((d) => d.etag),
      next.candidates.map((r) => [r.id, r.status]),
      next.rooms.map((r) => r.messages.length),
      next.charts,
    ])
    if (
      background &&
      version === sourceVersion &&
      JSON.stringify(data) === JSON.stringify(next)
    )
      return
    if (sourceVersion !== version) {
      generation++
      chat = ""
      // An unrelated publication, chat message or draft must not erase a dirty form.
      if (background && modal.open && !modal.querySelector("form"))
        modal.close()
    }
    sourceVersion = version
    data = next
    shell()
  } finally {
    refreshing = false
  }
}
async function init() {
  try {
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
        if (delay > 4000 && session) toast("Workspace reconnected")
        delay = 4000
      } catch {
        if (!data) return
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
