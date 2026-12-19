import { samplePortfolio } from "./sample-projects.js"
export { sampleProjectAction, sampleProjectAnswer } from "./sample-projects.js"

// Opt-in Northstar example. A new workspace is generated for each visit.
// Each sequence is a department's monthly closing inventory, June to November.
function sampleCharts() {
  const departments = [
    {
      name: "Engineering",
      skills: [182, 217, 249, 313, 342, 418],
      concepts: [104, 123, 131, 168, 198, 224],
      scripts: [58, 68, 92, 100, 132, 168],
    },
    {
      name: "Operations",
      skills: [103, 142, 163, 197, 264, 301],
      concepts: [63, 81, 114, 126, 143, 177],
      scripts: [29, 38, 52, 79, 85, 106],
    },
    {
      name: "Finance",
      skills: [76, 98, 122, 129, 165, 203],
      concepts: [48, 65, 69, 82, 109, 124],
      scripts: [15, 19, 32, 40, 43, 59],
    },
    {
      name: "Support",
      skills: [111, 144, 152, 201, 229, 267],
      concepts: [42, 51, 71, 94, 108, 147],
      scripts: [17, 29, 32, 35, 47, 55],
    },
  ]
  function chart(name, rows) {
    let previous = 0
    return {
      id: name.toLowerCase(),
      name,
      series: rows[0].skills.map((_, i) => {
        const total = (key) => rows.reduce((n, row) => n + row[key][i], 0)
        const skill = total("skills"),
          concept = total("concepts"),
          script = total("scripts")
        const stock = skill + concept + script
        const firstPublished = stock - previous
        previous = stock
        return {
          month: "2026-" + String(i + 6).padStart(2, "0"),
          stock,
          firstPublished,
          byKind: { skill, concept, script, code: 0, snippet: 0, document: 0 },
          quality: {
            firstDecisions: 0,
            firstPassRate: null,
            medianMinutes: null,
          },
        }
      }),
    }
  }
  return [
    chart("Northstar", departments),
    ...departments.map((d) => chart(d.name, [d])),
  ]
}

export function sampleWorkspace() {
  const charts = sampleCharts()
  const { id, name } = charts[0]
  const now = Date.now()
  const ago = (minutes) => now - minutes * 60000
  const session = {
    tenant: id,
    orgs: [{ id, name }],
    name: "Maya Patel",
    role: "Verifier",
  }
  const units = charts.map((c, i) => ({
    id: c.id,
    name: c.name,
    kind: i ? "department" : "organization",
    parent: i ? id : null,
    member: c.id === "engineering",
    actions:
      c.id === "engineering"
        ? [
            "analytics.growth",
            "knowledge.read",
            "private.manage_own",
            "review.assigned_read",
            "review.decide",
          ]
        : ["analytics.growth"],
  }))
  units.push({
    id: "platform",
    name: "Platform",
    kind: "branch",
    parent: "engineering",
    member: false,
    actions: ["knowledge.read"],
  })

  const candidates = [
    {
      id: "42",
      agent: "atlas",
      kind: "skill",
      title: "Restore a stalled import",
      quoted: true,
      verb: "Review",
      actionLabel: "Review",
      blocked: 2,
      meta: ["Atlas", "Skill v3", "2 tasks blocked", "18 min ago"],
      submitted: ago(18),
      body: "Pause the import and locate the last committed record. Before replaying the next batch, check its source checksum and skip any record whose import key already exists. Resume only after the row counts match.",
      evidence:
        "Test report 8 covers replay after an interruption and a duplicate submission. Both waiting tasks need a procedure that prevents duplicate writes.",
      trial: {
        passed: true,
        evidence:
          "Scout interrupted a 100-row import after row 60 and replayed the batch twice. The destination contained 100 distinct import keys and no duplicate writes. A changed checksum stopped the replay before any records were written.",
      },
    },
    {
      id: "43",
      agent: "scout",
      kind: "document",
      title: "the test dataset",
      verb: "Choose",
      actionLabel: "Choose",
      blocked: 0,
      meta: ["Scout", "Import rehearsal", "11 min ago"],
      submitted: ago(11),
      body: "Choose the 100-row sample for a quick replay check or the 1,000-row sample to exercise multiple batches. Both contain synthetic records.",
      evidence:
        "The smaller dataset reproduces an interrupted write. The larger set also tests batch boundaries.",
    },
    {
      id: "44",
      agent: "echo",
      kind: "concept",
      title: "the retry policy explanation",
      verb: "Check",
      actionLabel: "Review",
      blocked: 0,
      meta: ["Echo", "Concept v2", "6 min ago"],
      submitted: ago(6),
      body: "Retry a timed-out write only after checking whether it was committed. Stop when the source has changed and request a fresh import.",
      evidence:
        "The mapping audit found that a timeout can occur after the destination has acknowledged the write.",
    },
  ].map((r) => ({
    ...r,
    status: "review",
    owner: "alex",
    reviewer: "maya",
    digest: "sample-revision-" + r.id,
    refs: [],
    scope: {
      unit: "engineering",
      responsible: "engineering",
      descendants: true,
      groups: [],
      jobs: [],
      visibility: "restricted",
    },
  }))
  const agents = ["Atlas", "Scout", "Echo"].map((name) => ({
    id: name.toLowerCase(),
    name,
    owner: "maya",
    enabled: true,
    status: name === "Atlas" ? "Waiting" : "Working",
  }))
  const tasks = [
    {
      id: "replay",
      title: "Replay sample imports",
      agent: "scout",
      context: "Test environment",
      progress: [6, 8],
    },
    {
      id: "mapping",
      title: "Compare field mappings",
      agent: "echo",
      context: "Schema audit",
      progress: [3, 8],
    },
  ].map((t) => ({
    ...t,
    owner: "maya",
    unit: "engineering",
    state: "running",
    created: ago(35),
  }))
  const releases = [
    {
      id: "checksum",
      title: "Check a source checksum",
      kind: "script",
      unit: "platform",
      meta: ["Verified script", "Platform", "42 min ago"],
      published: ago(42),
      body: "Compare the SHA-256 digest of the source file with the value recorded at the start of the import. Stop on a mismatch and request a new source file.",
      refs: [],
      digest: "sample-checksum",
      visibility: "restricted",
    },
  ]
  const room = {
    id: "imports",
    unit: "engineering",
    name: "Import rehearsal",
    messages: [
      {
        id: "update",
        by: "alex",
        time: ago(18),
        body: "The replay checks passed. I submitted the revised procedure for review.",
        refs: ["checksum"],
      },
    ],
  }
  return {
    session,
    data: {
      portfolio: samplePortfolio(),
      fleetChat: true,
      id,
      name,
      me: "maya",
      epoch: 1,
      units,
      agents,
      tasks,
      candidates,
      releases,
      charts,
      people: [
        { id: "maya", name: session.name, reviewUnits: ["engineering"] },
        { id: "alex", name: "Alex", reviewUnits: [] },
      ],
      rooms: [room],
      events: [],
      drafts: [],
      feedback: [],
      roles: ["verifier"],
      grants: [],
      templates: [],
      schedules: [],
    },
  }
}

// No network, persistent storage or model calls in the sample.
export function sampleFleet() {
  const options = [
    "#release",
    "#engineering",
    "@atlas",
    "@docs",
    "@scout",
    "@echo",
    "@qa-web",
  ].map((target) => ({ target, online: target.startsWith("@") }))
  const threads = new Map(options.map((o) => [o.target, []]))
  let id = 0
  function add(target, from, minutes, body, type = "msg") {
    threads
      .get(target)
      .push({
        id: String(++id),
        from,
        type,
        t: Date.now() - 60000 * minutes,
        body,
      })
  }
  add(
    "#release",
    "atlas",
    24,
    "Can we ship the import update today?",
    "request",
  )
  add("#release", "scout", 18, "Eight imports replayed. No duplicates.")
  add(
    "#release",
    "qa-web",
    12,
    "The retry flow passed on desktop and mobile. I added the results to test report 8.",
  )
  add(
    "#release",
    "echo",
    9,
    "The retry policy now explains when to stop and ask for a review.",
  )
  add("#release", "docs", 5, "Add the checksum step to the notes?")
  add(
    "#release",
    "atlas",
    2,
    "Yes. Please link the recovery procedure once Maya signs off on review 42.",
    "reply",
  )
  add(
    "#engineering",
    "echo",
    12,
    "The updated retry policy is ready for review.",
  )
  add(
    "@atlas",
    "atlas",
    8,
    "The revised import procedure is waiting on review 42.",
  )
  add(
    "@docs",
    "docs",
    5,
    "I have a draft of the release notes. Anything else to include?",
  )
  add("@scout", "scout", 3, "The test dataset is ready for the next rehearsal.")
  return async ({ op, target = "#release", body, type }) => {
    if (op === "send") {
      add(target, "a2a-portal", 0, body, type)
      return { status: "sample" }
    }
    return { options, target, enabled: true, messages: threads.get(target) }
  }
}

export function sampleAnswer(question, data = sampleWorkspace().data) {
  const reply = (answer, detail = "", sources = []) => ({
    mode: "sample",
    answer,
    detail,
    sources,
  })
  const pending = data.candidates.filter(
    (r) => r.status === "review" && r.reviewer === data.me,
  )
  const review = pending.find((r) => r.id === "42")
  const report = {
    id: "8",
    action: "report",
    title: "Test report 8",
    detail: "Replay checks",
  }
  if (/report|duplicate|replay check/i.test(question)) {
    const result = data.candidates.find((r) => r.id === "42")?.trial
    if (result)
      return reply(
        result.passed
          ? "The replay checks passed."
          : "The replay checks failed.",
        result.evidence,
        [report],
      )
  }
  if (review && /receive|audience|who can (read|see)/i.test(question)) {
    return reply(
      "The proposed audience is Engineering and its subteams.",
      "The revision has no job or group filters. Review the proposed audience before sharing.",
      [
        {
          id: review.id,
          action: "candidate",
          title: "Review 42",
          detail: "Proposed audience",
        },
      ],
    )
  }
  if (/growth|month|department|insight|library/i.test(question)) {
    return reply(
      "The verified library grew by 384 items in November.",
      "Engineering added 138 items, the most of any department. Shared scripts grew fastest at 26.4%.",
    )
  }
  if (/skills?/i.test(question) && review) {
    return reply("Restore a stalled import is awaiting review.", review.body, [
      {
        id: review.id,
        action: "candidate",
        title: "Review 42",
        detail: "Skill v3",
      },
    ])
  }
  if (/checksum|recent|shared|script/i.test(question)) {
    const item = data.releases.at(-1)
    if (item)
      return reply(item.title, item.body, [
        {
          id: item.id,
          action: "read",
          title: item.title,
          detail: "Agent Brain",
        },
      ])
  }
  if (
    /working|open tasks|work is open|progress|tasks? (are|is) open/i.test(
      question,
    )
  ) {
    const active = data.tasks.filter((t) =>
      ["open", "running"].includes(t.state),
    )
    return reply(
      active.length ? "Work in progress" : "No open tasks.",
      "",
      active.map((t) => ({
        id: t.id,
        action: "work",
        title: t.title,
        detail: t.context,
      })),
    )
  }
  const choice = /dataset|scout/i.test(question)
    ? "43"
    : /retry|echo/i.test(question)
      ? "44"
      : null
  if (
    review &&
    !choice &&
    /decision|first|priorit|block|restore|import|review|why|atlas/i.test(
      question,
    )
  ) {
    return reply(
      "Review the import recovery skill first. Two tasks need a verified procedure.",
      "Alex added a check before replaying data. The test report covers duplicate writes. You can inspect the change and who would receive it.",
      [
        {
          id: review.id,
          action: "candidate",
          title: "Review 42",
          detail: "Submitted revision",
        },
        report,
      ],
    )
  }
  if (choice || /decision|first|priorit|review/i.test(question)) {
    const next = choice ? pending.find((r) => r.id === choice) : pending[0]
    if (!next)
      return reply(
        choice
          ? "That decision is no longer pending."
          : "You’re caught up on reviews.",
      )

    return reply(next.verb + " " + next.title + ".", next.body, [
      {
        id: next.id,
        action: "candidate",
        title: "Review " + next.id,
        detail: "Submitted revision",
      },
    ])
  }
  return reply(
    "This sample answers questions about Northstar.",
    "Ask about open tasks, replay checks, shared scripts or knowledge growth.",
  )
}
