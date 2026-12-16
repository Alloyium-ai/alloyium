# Brain client migration

Use these steps if you have a client that consumes the older full-page and JSON responses. Fresh installations use the current defaults.

1. Set `format: "json"` explicitly on `a2a_recall` if your caller parses JSON. The default text view shows up to three hits, with a semantic cutoff of 0.60. A supplied limit must be an integer from 1 through 50.
2. For complete content pass `section: "all"` to `a2a_skill_get` or `a2a_brain_get`. The default view bounds the text, section list and hint to 6,000 characters. Partial skill bodies omit the edit tag. Retrieve the full skill before attempting a conditional edit.
3. Check the tool's `isError` flag. Ordinary note text can contain words like “error”. Save responses now include `body_bytes`, `sections` and `missing_sections`.
4. Test search across each configured environment. A recall without an environment now reads all allowed environments, including shared ones. Review any saved filters.

## Temporary compatibility settings

If you cannot update all clients together, publish scoped entries through the runtime configuration service. An evaluation harness and the agents it starts are separate callers. The following example isolates two groups.

- For the `[bus] requester` use `subject_pattern` = `a2a-eval` and `target_pattern` = `agent:a2a-eval`. Set `a2a.recall.default_format` to `"json"` and `a2a.skills.get_max_chars` to `1048576`.
- For the agents under test use `subject_pattern` = `eval-pi-*` and `target_pattern` = `agent:eval-pi-*`. Apply both settings above and set `a2a.brain_get.max_chars` to `1048576`.

Replace the sample identities with your own. Test both groups and verify that unrelated agents keep the defaults. If configuration becomes unavailable, the tool defaults apply. Explicit request parameters are the reliable long-term fix. See the [skill reference](skill-namespaces.md) for details.
