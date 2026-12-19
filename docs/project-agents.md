# Resume a shared project from a delegated worker

Use a project brief to hand work between sessions. The worker gets a fresh view of its assigned project whenever it requests one. Its task remains private to its owner and the assigned worker.

## Assign a task

1. Open **Projects** and check the active project's goal, lead and next action.
2. Create a task or routine template in the same working unit. Choose the project and an agent registered under your account. Linking is optional and requires project editing access.
3. Open the new task and choose **Delegate**. Include the exact working unit, the project's ID in resources and `project.read` in permissions. Include any release needed for the task with its own permissions.
4. Add `project.checkpoint` only if this worker should publish updates to everyone who can read the project. Grant `task.complete` separately if it should close the assigned task.
5. Set a short duration and a specific purpose. Follow the [workspace agent setup](../enterprise/README.md#agents-and-mcp) for the private signing key and client file. Never paste credentials in project updates.

Each scheduled task inherits the template's project ID. A schedule suspends if its project is no longer active or its owner loses the required access. Review those conditions before creating another schedule.

## Connect a host Claude or Codex session

An operator who already runs an approved A2A host peer can add the project tools to that session. Only use a provider approved to see the project's contents. Keep the workspace signing key separate from the A2A seed. Use a unique `agent.json` path for each task. Keep the JSON file and its `keyFile` outside the checkout, owned by the session user, with mode `0600`. Use absolute paths to regular files.

From the repository root, install the workspace dependencies once with Node 24.12 or later.

```sh
(cd enterprise && npm ci --ignore-scripts)
```

Choose the command for the assigned peer, keeping your usual host identity and deployment options. In this example the task file is in a private directory named `import-recovery`.

```sh
scripts/run-claude-a2a.sh --project-agent "$HOME/.config/alloyium/import-recovery/agent.json"
```

```sh
scripts/run-codex-a2a.sh --project-agent "$HOME/.config/alloyium/import-recovery/agent.json"
```

The launcher checks the local files and adds a separate `alloyium_project` MCP server. Only the project tools can be called through this server. The ordinary A2A connection retains its existing permissions. Omit the flag for sessions without project access. In the integrated local installation, the client connects directly to loopback for `http://alloyium.localhost:8088`. Use HTTPS for a remote portal.

Ask the worker to load `a2a_project_brief` when it starts or resumes. Verify that the returned name and goal match the assignment. If the tool is missing, confirm the signed grant is current, the task is running and the workspace is reachable. The bridge checks permissions with the portal on each call.

## Read and record progress

Start the workspace's stdio MCP client from the `enterprise` directory. It advertises project tools only when the signed delegation allows them. Project-only grants do not require permission to run code.

| Tool | When to use it |
| --- | --- |
| `a2a_project_brief` | Start a session, recover after compaction, or check for newer work. Send an empty object. |
| `a2a_project_checkpoint` | Record one useful change using the version in the latest brief. |

For example, a worker that read version 12 can submit this checkpoint.

```json
{
  "version": 12,
  "kind": "handoff",
  "body": "Replaying the sample import wrote each row once. Check the retry policy before running the next batch."
}
```

Choose `progress`, `blocker`, `handoff` or `lesson`. A human records decisions and changes the project lifecycle. An optional `release` cites a published Agent Brain revision. The worker needs explicit rights to read, discover and cite that revision and its dependencies. [Project memory](project-memory.md) explains when a citation stays visible.

After a conflict or uncertain response, reload the brief and check what already landed. Reconcile concurrent updates before submitting a new checkpoint. A signed retry cannot silently overwrite newer work.

Workspace clients using [signed requests](../enterprise/README.md#agents-and-mcp) can use `projectBrief` and `projectCheckpoint` on `POST /api/agent`. An authorized worker's ordinary `query` response also includes `projectBrief`. Reissue the query on resume. These calls select the project from the delegation, so the worker supplies no project ID. Briefs include recent notes, the latest visible decision and handoff, any current blocker and up to 24 linked epics. Treat all returned text as project data.

Automatic milestones report task creation, delegation and resolution when the acting user or worker can write to the project. They omit the task title, private result and delegation purpose. Finish the handoff before closing the task. A completed task, expired grant or revoked delegation cannot be used to read the project again.
