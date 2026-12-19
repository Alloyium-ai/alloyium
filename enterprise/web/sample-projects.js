// Fictional records for ?sample=1. No API calls, browser storage or agent dispatch.
const unit = "engineering"
let serial = 0
const sampleId = () => "sample-" + ++serial
function create(id, fields, now = Date.now()) {
  return {
    id,
    unit,
    source: "local",
    version: 1,
    created: now,
    updated: now,
    name: "",
    owner: "Maya Patel",
    priority: "normal",
    state: "active",
    agents: [],
    goal: "",
    blocker: "",
    needsDecision: false,
    next: "",
    nextOwner: "",
    notes: [],
    epics: [],
    dependsOn: [],
    blocked: false,
    stale: false,
    changed: true,
    canEdit: true,
    canCheckpoint: true,
    flags: [],
    moreHistory: false,
    ...fields,
  }
}
const epic = (id, title, state = "Open") => ({
  id: "epic-" + id,
  externalId: id,
  unit,
  source: "planning",
  title,
  state,
})
function refreshSample(projects) {
  for (const p of projects) {
    const latest = p.notes.findLast((n) => n.kind !== "event")
    p.latestUpdate = latest
    p.latestBlocker = latest?.kind === "blocker" ? latest : undefined
    p.latestDecision = p.notes.findLast((n) => n.kind === "decision")
    p.latestHandoff = p.notes.findLast((n) => n.kind === "handoff")
    p.blocked =
      !!p.blocker ||
      !!p.latestBlocker ||
      p.epics.some((e) => e.state === "Blocked") ||
      p.dependsOn.some((id) =>
        projects.some((q) => q.id === id && q.state !== "completed"),
      )
    p.stale = p.state === "active" && !!p.checkIn && p.checkIn <= Date.now()
    p.flags = p.stale ? ["Missed check-in"] : []
  }
}

export function samplePortfolio() {
  const ago = (minutes) => Date.now() - minutes * 60000
  const update = (actor, kind, body, minutes) => ({
    id: sampleId(),
    actor,
    kind,
    body,
    time: ago(minutes),
  })
  const projects = [
    create(
      "launch",
      {
        name: "Northstar release review",
        agents: ["Atlas", "Scout"],
        owner: "Atlas",
        priority: "high",
        goal: "Confirm that teams can recover a stalled import without duplicating records.",
        next: "Choose a dataset for the final replay.",
        nextOwner: "Maya Patel",
        needsDecision: true,
        blocked: true,
        blocker: "The final replay needs a dataset.",
        epics: [
          epic(216, "Restore a stalled import", "Done"),
          epic(228, "Replay sample imports", "Blocked"),
        ],
        notes: [
          update(
            "Scout",
            "progress",
            "Verified the source checksum before replay.",
            4320,
          ),
          update(
            "Maya Patel",
            "decision",
            "Use dedicated test accounts and synthetic import files.",
            1440,
          ),
          update(
            "Atlas",
            "handoff",
            "The recovery check passed. Replay is still open.",
            12,
          ),
        ],
      },
      ago(12),
    ),
    create(
      "learning",
      {
        name: "Nightly learning",
        agents: ["Echo"],
        owner: "Echo",
        goal: "Identify reusable lessons from daily work.",
        next: "Verify whether the scheduled review ran.",
        nextOwner: "Echo",
        stale: true,
        checkIn: ago(1440),
        flags: ["Missed check-in"],
        epics: [epic(171, "Evaluate daily sessions", "In progress")],
        notes: [
          update(
            "Echo",
            "progress",
            "The dry run produced four candidates. No later result is recorded.",
            8640,
          ),
        ],
      },
      ago(8640),
    ),
    create(
      "budget",
      {
        name: "Swarm budgets",
        agents: ["Scout"],
        owner: "Scout",
        goal: "Keep each swarm within its agreed budget.",
        next: "Compare total usage across three agents.",
        nextOwner: "Scout",
        epics: [
          epic(184, "Per-agent limits", "Done"),
          epic(202, "Swarm accounting", "In progress"),
        ],
        notes: [
          update(
            "Scout",
            "progress",
            "The single-agent test passed. The team test is running.",
            24,
          ),
        ],
      },
      ago(24),
    ),
    create(
      "gate",
      {
        name: "Reviewer onboarding",
        agents: ["Atlas"],
        owner: "Atlas",
        changed: false,
        goal: "Let new reviewers practice in a trial workspace.",
        next: "Verify the reviewer role.",
        nextOwner: "Atlas",
        epics: [
          epic(193, "Lab setup", "Done"),
          epic(217, "Reviewer enrollment", "In progress"),
        ],
        notes: [
          update(
            "Atlas",
            "decision",
            "Keep reviewer and requester identities separate.",
            60,
          ),
        ],
      },
      ago(60),
    ),
    create(
      "portal",
      {
        name: "Portal accessibility",
        agents: ["Echo"],
        owner: "Echo",
        changed: false,
        goal: "Make the portal usable with only a keyboard.",
        next: "Test focus after switching rooms.",
        nextOwner: "Echo",
        epics: [epic(190, "Keyboard navigation", "In progress")],
        notes: [
          update(
            "Echo",
            "progress",
            "The sidebar passed. The room picker needs review.",
            180,
          ),
        ],
      },
      ago(180),
    ),
    create(
      "remote",
      {
        name: "Remote workers",
        agents: ["Scout"],
        owner: "Scout",
        state: "paused",
        changed: false,
        goal: "Run an approved task on a second host.",
        next: "Check the swarm budget results before rollout.",
        nextOwner: "Scout",
        dependsOn: ["budget"],
        epics: [epic(152, "Remote worker pilot")],
        notes: [
          update(
            "Scout",
            "decision",
            "Wait until the local budget checks pass.",
            23040,
          ),
        ],
      },
      ago(23040),
    ),
  ]
  refreshSample(projects)
  return {
    units: [{ id: unit, name: "Engineering" }],
    projects,
    unlinked: [
      {
        ...epic(246, "Report costs by team"),
        suggest: "budget",
        updated: ago(7),
      },
      {
        ...epic(247, "Review recurring failures"),
        suggest: "learning",
        updated: ago(49),
      },
    ],
  }
}

export function sampleProjectAction({ projects, unlinked }, op, input) {
  if (op === "projectSeen") {
    for (const item of input.items)
      projects.find((p) => p.id === item.id).changed = false
    return { ok: true }
  }
  const { id, version, epicId, ...fields } = input
  let p = projects.find((x) => x.id === id)
  if (op === "projectCreate") {
    p = create(sampleId(), fields)
    projects.push(p)
  } else {
    if (!p || p.version !== version) throw Error("Refresh and try again")
    p.version++
  }
  let body = "Created the shared project."
  if (epicId) {
    const index = unlinked.findIndex((e) => e.id === epicId)
    if (index < 0) throw Error("Epic already linked")
    const [e] = unlinked.splice(index, 1)
    p.epics.push(e)
    body = "Linked epic " + e.externalId + "."
  }
  if (op === "projectEdit") {
    Object.assign(p, fields)
    body = fields.state
      ? "Status changed to " + fields.state + "."
      : "Updated project details."
  }
  p.updated = Date.now()
  p.changed = true
  p.notes.push({
    id: sampleId(),
    time: p.updated,
    actor: "Maya Patel",
    ...(op === "projectNote" ? fields : { kind: "event", body }),
  })
  refreshSample(projects)
  return { id: p.id }
}

export function sampleProjectAnswer(
  { projects },
  question,
  { project, fresh },
) {
  let rows = projects.filter((p) =>
    project ? p.id === project : p.state === "active",
  )
  if (!project) {
    if (/overdue|quiet/i.test(question)) rows = rows.filter((p) => p.stale)
    else if (/block/i.test(question)) rows = rows.filter((p) => p.blocked)
    else if (/decision/i.test(question))
      rows = rows.filter((p) => p.needsDecision)
    else if (/changed|since/i.test(question))
      rows = rows.filter((p) => p.changed)
  }
  const text = rows
    .map((p) =>
      [
        p.name + " · " + p.state,
        project && p.goal,
        project && p.latestDecision?.body,
        project && p.latestHandoff?.body,
        project && p.notes.at(-1)?.body,
        p.blocker,
        p.next ? "Next · " + p.next : "",
        project &&
          p.epics
            .map((e) => "Epic " + e.externalId + " · " + e.title)
            .join(", "),
      ]
        .filter(Boolean)
        .filter((s, i, a) => a.indexOf(s) === i)
        .join("\n"),
    )
    .join("\n\n")
  return {
    primary: "Atlas",
    answer:
      (fresh ? "Fresh session · No prior chat\n" : "") +
      (text || "No matching projects in this sample."),
    sources: rows.map((p) => ({
      id: p.id,
      title: p.name,
      action: "project",
      detail: "Revision " + p.version,
      revision: p.version,
    })),
  }
}
