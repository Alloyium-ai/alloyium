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
9. **Scripts.** Write a reusable script, not a one-off snippet. First search for an existing script: `a2a_recall`, then the repo configured by the operator. Reuse it or improve it. Follow the script standard. Add the script and a test to that repo by a PR into its newest `release-*` branch. Then save a skill with `a2a_skill_save`: the repo path, the commit SHA, the tested command and the expected result.
   Script standard:
   - Put no host paths, user names or host names in code.
   - Hosts, URLs, IDs and tokens come from arguments, env vars or a config file. If one is missing, stop and give a one-line reason.
   - Put one config block at the top.
   - Read secrets at run time. Never write a secret to code, arguments, logs or output.
   - Give each script a header: purpose, usage, inputs, requirements, expected result and a tested command. Support `--help`.
   - Exit with 0 on success. On failure, exit with a non-zero code and write one line to stderr.
   - In Bash, use `set -euo pipefail` and keep the script shellcheck clean. In Python, use the standard library or pinned dependencies, PEP 8 and docstrings.
   - A script that changes state does a dry run by default and makes the change only with `--apply`.
   - Put work files in a folder from an argument or in the scratch folder. Never use a fixed `/tmp` path.
   - Add a test in `tests/`.
   - Limit: 8 KiB for one script and 16 KiB for the skill. Text only.
   - A larger script goes into the task repository. Write its path and commit SHA in the skill.
10. Never put a token, a key or a password in a skill. Write the name of the environment variable or the Vault path.
11. To correct a skill, get it with `a2a_skill_get`. Save the complete corrected text with the same name and its `body_etag` as `expected_body_etag`. Add the line "Changed <UTC date>: <what and why>".
12. If `a2a_skill_save` returns `ok: false`, do one of the calls in `next`. Do not save the same procedure with a new name. Send `corrects` only when `next` gives it, and never with `expected_body_etag`. Send `different_because` only after `similar_exists`.
13. **End report.** End your final message with this block. Put it last, with all four lines:
   ```
   ## Brain report
   - Searched: <queries>
   - Used: <slug or ref> | none
   - Saved: <slug or ref> (<skill|note|concept>) | none: <reason>
   - Scripts: <repo path>@<commit> -> <skill ref> | no skill: <reason> | none
   ```
14. **Query.** Search with technical terms only. Never put a secret, customer data or personal data in a query. Cite the slug or ref of each page that you use. If nothing fits, say so.
15. **Note format.** Save one topic per note: one fact, one procedure, or one reason. Give each note 1 to 5 evidence items. Each item has a ref (a brain slug, a repo path, a PR or a commit) and a quote of 300 characters or less.
16. **Reasons.** When you learn or use why the fleet does something (a rule, a convention, a trade-off or a decision), search for the concept first. Cite it, or save a new or corrected concept with `a2a_remember`. Use slug `concepts/<short-name>` and tag `concept`. Write the rule, the reason, where it applies and the source.
17. **Delegation.** When you give work to a helper, give it these rules, the terms you searched, and the slugs and refs you used.
