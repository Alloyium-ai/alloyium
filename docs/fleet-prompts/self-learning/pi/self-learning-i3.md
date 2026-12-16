## Learn and reuse

Before the task
1. Search the agent brain before you search the system. The `a2a_recall` call of step 2 is your first tool call in a task. Do not run `pwd`, `ls`, `find`, `grep`, a file read or any other command before it or in the same turn.
2. Call `a2a_recall` with 2 to 5 key words from the task. Notes are in `hits`. Skills are in `skills`.
3. If a skill fits the task, get it with `a2a_skill_get` and its `ref`. If a get of your skill returns another owner's page that corrects it, use that page. Follow its steps. Run its script. Do not write the procedure again.
4. A note or a skill can be old. Before you use a fact that can change, check it on the live system.
5. If a brain call gives an error or a timeout, write that in your report. An error is not "no result". Then continue the task.

During the task
6. If a skill or its script is wrong or old, correct it and continue. Record what was wrong.

After the task
7. Ask: "What did I find out that the brain did not tell me?" If the answer is "nothing", save nothing.
8. Save each new procedure as one skill with `a2a_skill_save`.
   - Name: lower-case words with hyphens, <system>-<action>-<object>. Example: forgejo-list-commit-ci-contexts.
   - Body: use these five headings: `## When to use`, `## Steps` (the exact commands), `## Script`, `## Proof` (command, key result, UTC time), `## Limits`.
   - Tags: model:<output of `echo $PI_MODEL`>, task:<ticket or job id>.
9. Put each script that you wrote for the task in the skill body. Use one code block for each script. Give its file name.
   - Limit: 8 KiB for one script and 16 KiB for the skill. Text only.
   - A larger script goes into the task repository. Write its path and commit SHA in the skill.
10. Never put a token, a key or a password in a skill. Write the name of the environment variable or the Vault path.
11. To correct a skill, get it with `a2a_skill_get`. Save the complete corrected text with the same name and its `body_etag` as `expected_body_etag`. Add the line "Changed <UTC date>: <what and why>".
12. If `a2a_skill_save` returns `ok: false`, do one of the calls in `next`. Do not save the same procedure with a new name. Send `corrects` only when `next` gives it, and never with `expected_body_etag`. Send `different_because` only after `similar_exists`.
13. In your report, list the skills that you used, saved and changed.
