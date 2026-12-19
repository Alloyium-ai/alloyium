# Shared projects and Atlas

[Open the interactive Northstar sample](http://alloyium.localhost:8088/?sample=1#projects) after [starting Alloyium](../README.md#start-locally). Select **Northstar release review**, inspect its two epics and choose **Start a fresh session**. Sample edits reset on reload. For durable work, [sign in to Projects](http://alloyium.localhost:8088/#projects).

## Pick up existing work

| Source | How it enters Projects |
| --- | --- |
| Workspace boards | The workspace groups existing boards by unit and project number. Each board supplies an epic and its task status. Readers also need current board access. A removed or moved board disappears from the former audience. |
| Integrated Forgejo installation | The enrolled repository appears for its authorized identities. Private reviews, pull requests and issue details stay in the original My work view. |
| External Taskboard | An operator approves a unit and previews a complete [inventory or read-only HTTPS sync](project-sync.md). Schedule refreshes to pick up subsequent work. |
| Team work without a board | Choose **New project**. Set an owner, describe the outcome and record the next action and who will take it. |

Existing workspaces pick up the new records on upgrade. The service keeps project identity across renames and matches imported items by tenant, unit, source, kind and external ID. Empty projects, old epics and completed epics are included. It never joins two projects just because their names match. If a fleet maintains a separate runtime catalog, map only approved project names and numeric Taskboard IDs into the inventory. Omit internal configuration and access policy.

Review **Unlinked** for unassigned epics from an approved inventory. Choose an existing same-unit local or imported project, or create one from an epic. A manual assignment persists through later imports. A missing external row leaves the previous record intact. Reconcile any change of audience before publishing new data.

## Run a project across sessions

1. Open **Projects → Active**. Check **Needs attention** for a decision, blocker, overdue check-in or missing next step. Search by title or epic number, including `#216` in the sample.
2. In **Edit project**, set the owner, participating agents, priority, next step, check-in and any other projects it depends on. These labels help readers find work. They grant no permissions. Completing a prerequisite clears its dependency warning.
3. Select **Add update** to record progress, a decision, a blocker, a handoff or a lesson. **Agent Brain → Projects** opens the same [shared history](project-memory.md). A project update may cite an authorized library revision. The usual approval process still applies to reusable knowledge.
4. Link a task or routine to the project and [delegate a brief or checkpoint](project-agents.md). On the next session, the assigned worker can retrieve that brief even if it no longer has the original conversation.
5. Choose **Since last visit** and **Mark as seen** after reading the changes. Each person has an independent marker. When two people edit the same revision, the second writer must reload and reconcile the newer change.
6. Explicitly pause, complete or archive work when its status changes. A quiet project stays on the list. Every UTC day the workspace reviews epic changes, missing steps, older handoffs and inconsistencies such as a completed project with open epics. Reviews never close work or sign off a result.

## Ask the primary agent

Atlas is the built-in primary agent in **Ask Alloyium**. Select **All projects** and ask “Which projects need a decision?” or “What changed since my last visit?” It shows up to six matching projects with links to their revisions. Select **This project** for a focused question, or **Start a fresh session** for a brief reconstructed locally from current facts, visible progress, the last decision, the handoff and linked epics. The brief works without previous chat history or a model account.

Atlas reads with your current permissions. It cannot approve or launch work. If the operator configures an optional model, project answers still run locally unless the trusted workspace model configuration includes `"projects": true`. Enabling it allows the endpoint to receive the question and selected project evidence. Approve that destination for the team's data first. Fresh sessions always stay local. Access and the supporting records are checked again before the answer is returned.

## Access, storage and scale

Project readers need a seat in scope. Contributors with `project.manage` can edit their unit's records. Denies, membership changes, delegation expiry and library access checks apply on every read. For the integrated repository, the owner must also remain enrolled. An explicit project delegation lets a worker see the assigned shared record, including workspace epic summaries if the owner has board access. It provides no Forgejo session or general code execution permission.

The registry and its Agent Brain category use the organization's PostgreSQL workspace document and [encrypted workspace backup](../enterprise/README.md#back-up-recover-and-upgrade). They are separate from the optional host stack's general recall index. There is no transcript scan or automatic publication of other stores. The browser sends its previous portfolio version on refresh. The server rebuilds the authorized view, and omits the unchanged portfolio from the response. Recent history includes 40 visible entries per project, with older entries available on demand.

The source workspace serializes writes per organization. Initial download size and database work grow with inventory and history. Measure these with a representative export before onboarding a large fleet. The [sync guide](project-sync.md#preview-apply-and-refresh) lists batch limits and recovery steps.
