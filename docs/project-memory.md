# Project memory in Agent Brain

Open **Agent Brain → Projects** to find the same records you see in **Projects**, including [imported projects and epics](project-sync.md). If you have permission to publish updates, select a project and choose **Add update**. Record one change for the next person or agent who picks up the work.

| Kind | Example |
| --- | --- |
| Progress | We replayed the first three sample imports. The totals match. |
| Decision | We will compare records by invoice ID because customers can share names. |
| Blocker | Two sample invoices are missing an ID. We need corrected files from Finance. |
| Handoff | When the files arrive, ask Scout to replay them and compare the totals. |
| Lesson | Check for missing IDs before starting an import. |

Use the project record for shared facts. Keep credentials, private task results, raw conversations and login details out of it. A lesson recorded here still needs the normal review process to become an approved shared skill.

A blocker update marks the project blocked until the reader can see a newer update. Automatic activity events do not clear it. If an obstacle must stay visible across other updates, set the project's blocker field and clear it when the problem is resolved. An unfinished dependency or blocked epic can also keep the project blocked.

## Referencing published knowledge

An update can cite a published revision from the workspace library. The service checks discovery, read and citation access, including access to dependencies. It stores the revision ID and digest. A newer version never silently replaces the citation.

The service checks each reference again when someone opens the project or an agent loads context. If that person loses access, the release is withdrawn, or the pinned revision no longer matches, the entire linked update disappears from that view. Record generally shareable facts in separate updates so they remain visible to authorized teammates.

## Picking up work after a break

Select **Since last visit** to find projects with changes since you last marked them as seen. Open **Project history** in the project record for details. When you finish reviewing the displayed list, choose **Mark as seen**. This updates only your own view. Opening a project leaves its marker in place.

Choose **Start a fresh session** from the project. Atlas, the primary agent, uses the current record, the latest accessible decision and handoff, and linked epics. It can rebuild this brief without reading a previous conversation. A [delegated worker](project-agents.md) needs explicit access and can only load its assigned project. If the project version has changed, refresh the brief before adding another update.

## Daily review

The workspace reviews each project once per UTC day, on the first available background pass. It compares the linked epics with the previous review and flags changes for that day. The first review establishes a baseline. Review metadata never changes a project's lifecycle, version, activity time or read receipts.

- An explicit check-in date takes precedence. After that date an active project stays overdue until someone reschedules or clears it.
- Without a check-in, an active project becomes stale after seven days without shared activity. The review uses source timestamps when available, changes to linked epics and updates without references. Cited updates have their own access rules and cannot clear this project-wide warning.
- A handoff needs follow-up after seven days without another shared update, unless the next check-in is still ahead. Automatic sync events do not answer a handoff.
- A missing next action or an action without an owner prompts a follow-up. Closing every linked epic prompts review. A completed project with unfinished epics also prompts review. A person with editing rights decides whether to close or reopen a project.

This review works without a model, transcript access or outbound requests. Freshness and workflow warnings update immediately when the underlying facts change.
