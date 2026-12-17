// All counts come from the same authorized, month-by-month projection as Insights.
// An organization already includes its departments, so never add the scopes together.
const categories = [
  ["skill", "Learned skills", "How to perform a task"],
  ["concept", "Concepts", "Why an approach works"],
  ["script", "Shared scripts", "Code that automates the work"],
]
const paths = {
  calendar: "M4 5h16v16H4z M4 10h16 M8 3v4 M16 3v4 M8 14h1 M13 14h1 M8 17h1",
  library: "M12 2l9 4v5q0 7-9 11-9-4-9-11V6z M8 12l3 3 5-6",
  skill: "M2 7l10-5 10 5-10 5z M2 12l10 5 10-5 M2 17l10 5 10-5",
  concept:
    "M9 17c0-4-4-4-4-9a7 7 0 0 1 14 0c0 5-4 5-4 9z M10 20h4 M11 22h2 M9 8q0-3 3-3",
  script:
    "M5 3h14q2 0 2 2v14q0 2-2 2H5q-2 0-2-2V5q0-2 2-2z M7 8l4 4-4 4 M12 16h5",
  Engineering: "M7 7l-5 5 5 5 M17 7l5 5-5 5 M15 3l-6 18",
  Operations:
    "M10 2h4l.8 2.5 2 1.2 2.6-.5 2 3.6-1.9 2v2.4l1.9 2-2 3.6-2.6-.5-2 1.2L14 22h-4l-.8-2.5-2-1.2-2.6.5-2-3.6 1.9-2v-2.4l-1.9-2 2-3.6 2.6.5 2-1.2z M8 12a4 4 0 1 0 8 0 4 4 0 1 0-8 0",
  Finance:
    "M2 9l10-7 10 7z M5 11v7 M10 11v7 M14 11v7 M19 11v7 M3 19h18 M2 22h20",
  Support:
    "M3 15v-3a9 9 0 0 1 18 0v5q0 4-4 4h-4 M3 12h4v6H4q-1 0-1-1z M21 12h-4v6h4z",
  unit: "M4 21V4h12v17 M16 10h5v11H2 M8 8h4 M8 12h4 M8 16h4",
  up: "M5 19L19 5M6 5h13v13",
  down: "M5 5l14 14M6 19h13V6",
  trend: "M3 18l6-6 4 4 8-10 M15 6h6v6",
}
const icon = (key, title = "") =>
  `<svg ${title ? `role="img" aria-label="${title}"` : 'aria-hidden="true"'} width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="${Object.hasOwn(paths, key) ? paths[key] : paths.unit}"/></svg>`
const text = (s) =>
  String(s)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
const count = (s) => s.toLocaleString("en-US")
const signed = (s) => (s > 0 ? "+" : "") + count(s)
const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
})
const number = (s) =>
  s >= 10000
    ? `<span title="${count(s)}">${compact.format(s)}</span>`
    : count(s)
const month = (key, length = "short") =>
  new Date(key + "-01T00:00Z").toLocaleString("en-US", {
    month: length,
    timeZone: "UTC",
  })
const values = (row, kind) =>
  row.series.map((m) => (kind ? (m.byKind[kind] ?? 0) : m.stock))
function change(series, badge = false) {
  const current = series.at(-1),
    prior = series.at(-2)
  if (!prior) return prior === 0 && current > 0 ? "New" : "—"
  const delta = current - prior
  const prefix =
    badge && delta
      ? delta > 0
        ? icon("up", "Increase")
        : icon("down", "Decrease")
      : delta > 0
        ? "+"
        : ""
  return (
    prefix +
    (((badge ? Math.abs(delta) : delta) * 100) / prior).toFixed(1) +
    "%"
  )
}
function total(series) {
  return `<div class="ov-value"><strong>${number(series.at(-1))}</strong><span>${change(series, true)}</span></div>`
}
function categoryCard(scope, [key, title, help]) {
  const series = values(scope, key)
  const max = Math.max(1, ...series)
  return `<article class="ov-card ov-${key}">
    <div class="ov-label"><span>${icon(key)}</span><div><h2>${title}</h2><p>${help}</p></div></div>
    ${total(series)}
    <div class="ov-bars">${series
      .map(
        (n, i) =>
          `<div><span>${number(n)}</span><i style="--height:${n / max}"></i><span>${month(scope.series[i].month)}</span></div>`,
      )
      .join("")}</div>
  </article>`
}

function sparkline(series, id, labels) {
  const low = Math.min(...series),
    range = Math.max(...series) - low
  const points = series.map((n, i) => [
    9 + (i * 168) / Math.max(1, series.length - 1),
    range ? 32 - (24 * (n - low)) / range : 20,
  ])
  const [x, y] = points.at(-1)
  const label = series.map((n, i) => labels[i] + " " + count(n)).join(", ")
  return `<svg class="ov-spark" viewBox="0 0 186 48" role="img" aria-label="${label}">
    <title>${label}</title>
    <defs><linearGradient id="${id}" x2="0" y2="1"><stop stop-color="currentColor" stop-opacity=".2"/><stop offset="1" stop-color="currentColor" stop-opacity="0"/></linearGradient></defs>
    <polygon points="9,48 ${points.join(" ")} ${x},48" fill="url(#${id})"/>
    <polyline points="${points.join(" ")}" stroke="currentColor" stroke-width="2.5" fill="none"/>
    <circle cx="${x}" cy="${y}" r="8.5" fill="currentColor" opacity=".15"/>
    ${points.map(([cx, cy], i) => `<circle cx="${cx}" cy="${cy}" r="${i === points.length - 1 ? 4.3 : 3}" fill="currentColor"/>`).join("")}
  </svg>`
}
function comparison(rows, title, period, latest) {
  return `<table class="ov-table">
    <thead><tr><th scope="col"><div>${title}<span>${period}</span></div></th>
    ${categories.map(([key, label]) => `<th scope="col" class="ov-${key}"><div><b>${label}</b><span>${latest}</span><abbr title="Month-over-month change">MoM</abbr></div></th>`).join("")}</tr></thead>
    <tbody>${rows
      .map((row, index) => {
        const labels = row.series.map((m) => month(m.month))
        const current = row.series.at(-1)
        const changes = current.learning?.improvements
        const improved =
          changes == null
            ? ""
            : `<small>${number(changes)} improved skill${changes === 1 ? "" : "s"}</small>`
        return `<tr><th scope="row"><div><i>${icon(row.name)}</i>${text(row.name)}<span>${number(current.stock)} total${improved}</span></div></th>
        ${categories
          .map(([key, label]) => {
            const series = values(row, key)
            return `<td class="ov-${key}"><div><b>${label}</b>${sparkline(series, "spark-" + key + index, labels)}<strong>${number(series.at(-1))}</strong><em>${change(series)}</em></div></td>`
          })
          .join("")}</tr>`
      })
      .join("")}</tbody>
  </table>`
}

function highlights(scope, rows) {
  if (scope.series.length < 2) return ""
  const growth = [
    ...categories,
    ["code", "Code"],
    ["snippet", "Snippets"],
    ["document", "Documents"],
  ]
    .map(([key, label]) => {
      const series = values(scope, key),
        prior = series.at(-2)
      return { label, series, rate: prior ? series.at(-1) / prior - 1 : 0 }
    })
    .sort((a, b) => b.rate - a.rate)[0]
  const top = rows
    .filter((r) => r.series.length > 1)
    .map((r) => ({
      name: r.name,
      delta: r.series.at(-1).stock - r.series.at(-2).stock,
    }))
    .sort((a, b) => b.delta - a.delta)[0]
  return [
    growth.rate > 0
      ? growth.label + " grew fastest (" + change(growth.series).slice(1) + ")."
      : "",
    rows.length > 1 && top?.delta > 0
      ? text(top.name) + " added the most items (" + count(top.delta) + ")."
      : "",
  ]
    .join(" ")
    .trim()
}

export function overview(data, sample = false) {
  const kind = new Map(data.units.map((u) => [u.id, u.kind]))
  const charts = data.charts.filter((c) => c.series.length)
  const organization = charts.find((c) => kind.get(c.id) === "organization")
  const scope = organization ?? charts[0]
  const units = charts.filter((c) => c !== organization)
  const byDepartment = units.every((c) => kind.get(c.id) === "department")
  const latest = scope?.series.at(-1),
    previous = scope?.series.at(-2)
  const first = scope?.series[0].month,
    last = latest?.month
  const period = !scope
    ? ""
    : (first === last
        ? ""
        : month(first) +
          (first.slice(0, 4) !== last.slice(0, 4)
            ? " " + first.slice(0, 4)
            : "") +
          " – ") + month(last)
  const header = `<div class="ov-head">
    <button class="ov-brand" data-act="nav" data-id="My work" aria-label="Alloyium · My work"><img src="/logo.svg" width="46" height="46" alt="">Alloyium</button>
    <span class="ov-caption">Executive overview</span>
    ${scope ? '<button class="ov-details" data-act="details">Detailed reports →</button>' : ""}
    ${sample ? '<span class="ov-sample">Illustrative data</span>' : ""}
    ${scope ? `<span class="ov-date">${icon("calendar")}${period} ${last.slice(0, 4)}</span>` : ""}
  </div>`
  if (!scope)
    return `<main class="overview">${header}<h1>Knowledge growth</h1><p>No reports available for your access scope.</p></main>`
  const delta = previous && latest.stock - previous.stock
  const summary = highlights(scope, units)
  const extra = charts.some((row) =>
    Object.entries(row.series.at(-1).byKind).some(
      ([key, n]) => n && !categories.some(([k]) => k === key),
    ),
  )
  return `<main class="overview">
    ${header}
    <div class="ov-heading">
      <h1>${organization ? "Enterprise" : text(scope.name)} knowledge growth</h1>
      <p>${sample ? "Month-end totals" : "Month to date (UTC)"}${previous ? " / " + month(last, "long") + " change vs. " + month(previous.month, "long") : ""}</p>
    </div>
    <div class="ov-cards">
      <article class="ov-card ov-library">
        <h2>${icon("library")} Verified library</h2>
        ${total(values(scope))}
        <p>${previous ? signed(delta) + (Math.abs(delta) === 1 ? " item in " : " items in ") + month(last, "long") : "Active items"}</p>
      </article>
      ${categories.map((c) => categoryCard(scope, c)).join("")}
    </div>
    ${units.length ? comparison(units, byDepartment ? "By department" : "By unit", period, month(last)) : ""}
    <div class="ov-foot">
      ${summary ? `<p>${icon("trend")}${summary}</p>` : ""}
      <span>${extra ? "Totals include other kinds of releases. " : ""}${sample ? "Each item counts once, in the department that created it." : "Counts reflect active releases in your authorized scopes."}</span>
    </div>
    ${learningSummary(scope)}
  </main>`
}

// These are flows for the current month, separate from the library's stock.
// A missing rate is different from 0%. Reuse is a separately granted report.
export function learningSummary(chart) {
  const latest = chart.series.at(-1)
  const m = latest?.learning
  if (!m) return ""
  const rate = (n) =>
    n == null
      ? "—"
      : n.toLocaleString("en-US", {
          style: "percent",
          maximumFractionDigits: 1,
        })
  const cell = (label, value, detail) =>
    `<div><dt>${label}</dt><dd>${value}<small>${detail}</small></dd></div>`
  const r = m.skillReuse
  const reuse = r
    ? cell(
        "Skill reuse success",
        rate(r.successRate),
        r.attempts
          ? `${count(r.successes)} of ${count(r.attempts)} independent attempt${r.attempts === 1 ? "" : "s"}`
          : "No independent attempts",
      ) +
      cell(
        "Time saved",
        r.savedMinutes == null ? "—" : count(r.savedMinutes) + " min",
        r.timed
          ? `${count(r.timed)} timed receipt${r.timed === 1 ? "" : "s"} · self‑reported`
          : "No timed receipts",
      )
    : ""
  return `<section class="ov-learning" aria-label="Learning outcomes">
    <div><h2>Learning outcomes</h2><span>${text(chart.name)} · ${month(latest.month, "long")} to date (UTC)</span></div>
    <dl>
      ${cell("Discovered skills", number(m.discoveredSkills), "First submissions from completed work")}
      ${cell("Published improvements", number(m.improvements), "Revised skills shared after review")}
      ${cell("Automated coverage", rate(m.coverage), `${count(m.checked)} of ${count(m.submissions)} skill and script submission${m.submissions === 1 ? "" : "s"}`)}
      ${cell("Regressions blocked", number(m.regressionsBlocked), "Revisions that lost a passing check")}
      ${reuse}
    </dl>
  </section>`
}
