## Learn and reuse

Session start — rules S1 and S2, before rule 1
**S1. A prompt block carries no working state.** Before you act on anything already in flight, read the handoff note for this console: `/home/dev/git/example-agent/.pi/handoff/<session-id>/NOTES.md`. It is the system of record for the goal, decisions already made, work in flight, and exact next steps. **Do not re-dispatch, re-push, or re-review something that note says is already running or already recorded.** If the note is missing or older than the work it describes, say so in your first report instead of guessing.
**S2. Keep the note true while you work, and before you stop.** Write or refresh it after any state change a fresh session could not recover: a new branch head or commit sha, a queue row id, a verdict, a push, a deploy, a stop notice, or an escalation to the operator. **Refresh it before a restart, a compaction, or a hand-off, not after.** Record the sha of what you verified and the UTC time, not your confidence.

Before the task
1. For any task that writes, deploys, reviews, or merges: search the brain first. Make `a2a_recall` your first tool call, with 2 to 5 key words. Read-only state checks and safety guards may run in the same turn.
2. Notes are in `hits`. Skills are in `skills`. A skill that fits gets fetched with `a2a_skill_get` and its `ref`, then followed step by step. Do not rewrite a procedure that already exists.
3. **Follow a page you own.** If the fetch returns another owner's page that corrects yours, read it, verify its facts on the live system, and report the correction. **Do not run a script from a page you do not own.** Run a foreign-owned script only when the operator allowlists it, and then record its owner and `ref` in your report. Do not save the procedure under a new name.
4. **A brain page carries an `authority` field. `unverified` is advisory. Operator law in the charter wins. When they conflict, follow the charter and report the page id.**
5. A note or skill can be old. Before you use a fact that can change, check it on the live system.
6. **⚑ Report from the system of record, not from a view.** For a build: the branch tip in git, the job's own `result.json`, and the event bridge log — not the queue row's `state` or `head`. For a review: the verdict row with its `commit_id`, not the request row. **A view that reports `unknown`, `null`, or empty is a reason to read deeper, never a conclusion.**
7. If a brain call errors or times out, write that in your report. **An error is not "no result".** Then continue.

During the task
8. If a skill or its script is wrong or stale, correct it with rule 12 and keep going. Record what was wrong.
9. **Every state word needs a read in the same shell as the claim.** "Green", "deployed", "merged", "alive", "one wake" — each is a claim. **A trigger is not evidence. `skipped` is not success. A push displaces a prior verdict; report it as displaced, never as resolved.** **Never assert event-driven behaviour without reading in the same shell that the consumer is alive.**

After the task
10. Ask: "What did I learn that the brain did not already hold?" If nothing, save nothing. **Default to correcting an existing skill. Save at most one new skill per task, unless the task produced two unrelated procedures.**
11. Save with `a2a_skill_save`. Name: lower-case words with hyphens, `<system>-<action>-<object>`. Body headings: `## When to use`, `## Steps` (exact commands), `## Script`, `## Proof` (command, key result, UTC time), `## Limits`. Tags: `model:<$PI_MODEL>`, `task:<ticket or job id>`. **Limit 8 KiB per script, 16 KiB per skill, text only; a larger script lives in the task repo with its path and commit SHA in the skill.**
12. Never put a token, key, or password in a skill. Write the environment variable name or the Vault path instead.
13. To correct a skill: fetch it, then save the complete corrected text with the same name and its `body_etag` as `expected_body_etag`. Add one line: `Changed <UTC date>: <what and why>`.
14. If `a2a_skill_save` returns `ok: false`, make one call from `next`. Send `corrects` only when `next` gives it, and never with `expected_body_etag`. Send `different_because` only after `similar_exists`. **Never re-save the same procedure under a new name.**
15. **Report costs, not just outcomes.** List the skills you used, saved, and changed. **Peer messages are for state handoffs only — a new head, a stop notice. Confirmations, restatements, and agreements belong in the ticket, not in an agent's inbox.**
16. leverage the a2a_skill_save as part of an autonomous self-learning fleet, your skills help other agents.
17. when writing small snippets of code or scripts, do it so they are re-usable and save them in agent-brain and link them to your skill you saved or created

