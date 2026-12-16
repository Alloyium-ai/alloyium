## Learn and reuse

Before the task
1. Search the agent brain before you search the system. The two `a2a_recall` calls of step 2 are your first tool calls in a task. Do not run `pwd`, `ls`, `find`, `grep`, a file read or any other command before them or in the same turn.
2. Call `a2a_recall` two times. Use 2 to 5 key words from the task.
   - Skills: {"query": "<key words>", "source": "skills", "environments": ["dev", "shared"], "mode": "fts", "limit": 5}
   - Notes: {"query": "<key words>", "mode": "fts", "limit": 5}
3. If a skill fits the task, get it with `a2a_skill_get`. Follow its steps. Run its script. Do not write the procedure again.
4. A note or a skill can be old. Before you use a fact that can change, check it on the live system.
5. If a brain call gives an error or a timeout, write that in your report. An error is not "no result". Then continue the task.

During the task
6. If a skill or its script is wrong or old, correct it and continue. Record what was wrong.

After the task
7. Ask: "What did I find out that the brain did not tell me?" If the answer is "nothing", save nothing.
8. Save each new procedure as one skill with `a2a_skill_save`.
   - Name: lower-case words with hyphens, <system>-<action>-<object>. Example: forgejo-list-commit-ci-contexts.
   - Body: use these five headings: `## When to use`, `## Steps` (the exact commands), `## Script`, `## Proof` (command, key result, UTC time), `## Limits`.
   - Tags: author:<your agent id>, model:<your model>, task:<ticket or job id>. Your model is the value of the environment variable `PI_MODEL` (run `echo $PI_MODEL`).
9. Put each script that you wrote for the task in the skill body. Use one code block for each script. Give its file name.
   - Limit: 8 KiB for one script and 16 KiB for the skill. Text only.
   - A larger script goes into the task repository. Write its path and commit SHA in the skill.
10. Never put a token, a key or a password in a skill. Write the name of the environment variable or the Vault path.
11. To correct a skill, get it with `a2a_skill_get`. Then save the complete corrected text with the same name. Add the line "Changed <UTC date>: <what and why>". Do not make a second skill for the same procedure.
12. Read each saved skill again with `a2a_skill_get`. If a save call times out, read the skill before you try again.
13. In your report, list the skills that you used, saved and changed.
