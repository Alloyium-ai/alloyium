# Skill namespaces (slice 1)

## Slugs and refs

| Page | Slug in source `skills` | Ref |
|---|---|---|
| Skill of one owner | `skillpacks/<owner>/<name>` | `<owner>/<name>` |
| Curated skill | `skillpacks/fleet/<name>` | `fleet/<name>` |
| Legacy flat skill (read-only through the tools) | `skillpacks/<name>` | `legacy/<name>` |

- The owner is the authenticated session id that the core passes to `BrainTools.callTool(name, args, caller)`. The tools have no owner argument.
- An optional pool rule (`a2a.skills.owner_rules`, empty by default) maps an id prefix to one owner.
- Reserved categories: `fleet`, `legacy`, `unowned`. An agent id with a reserved name gets `owner_reserved`.
- A name is lower-case words joined by hyphens, at most `a2a.skills.name_max_chars`. A save normalizes the name (`Code Review` becomes `code-review`; a leading `skillpacks-` and a trailing `-YYYYMMDD` are removed) and returns `name_normalized_from`.
- A ref is exact. A ref that does not parse is `bad_ref` wherever it is used (a save name, `corrects`, a get): an upper-case letter, a dot, a space, an empty or an extra segment.
- Each new page carries the frontmatter `skill_key`, one full-text token unique to its name. The tools find every page of a name in other categories with one full-text search for that token.
- `tests/skill_namespace_live.test.ts` proves the slug form on the brain image `agent-brain-notepad@sha256:d58d8d71…` (revision `4a46705`): three-segment pages write and read; 8 parallel creates of one name give one `ok` and seven `exists`; an unverified correction hides an unverified page in recall.

## a2a_skill_save

Input: `{name, body, tags?, expected_body_etag?, corrects?, different_because?}`. Unknown fields are `bad_args`.

Each path takes only its own fields; a field of another path is `bad_args`:

| Path | Chosen by | Fields |
|---|---|---|
| create | neither `expected_body_etag` nor `corrects` | `name`, `body`, `tags`, `different_because` |
| correct | `corrects` | `name`, `body`, `tags`, `corrects` |
| update | `expected_body_etag` | `name`, `body`, `tags`, `expected_body_etag` |

So `different_because` is refused together with `expected_body_etag` or `corrects`, and `corrects` is refused together with `expected_body_etag`.

The brain keeps every authority field that a write omits (`api.py` `_page_store_payload`). A new page (create or correction) therefore sends `superseded_by`, `valid_from`, `valid_until` and `fresh_until` as `null` (null clears a field), and `environment`, `status`, `authority` and `supersedes` with values. A replaced archived page keeps none of its 8 authority fields. An update omits the four and keeps the stored values.

The tool alone sets the slug, owner, author, authority, `skill_ref`, `skill_key` and the core tags. It sends `superseded_by` only as `null` on a new page (see above), and an update omits it. It always sends `supersedes`: one checked target or an empty list. Only the correct path sets a new target, on a new page, and the target exists before the correction, so `supersedes` links never form a cycle and each name keeps at least one visible page.

| Call | Who | Result |
|---|---|---|
| no `expected_body_etag` | any authenticated caller | Create-only in the caller's category (`If-None-Match: *`). An archived page of the name in the caller's category is a tombstone: the create replaces it with an active page (`If-Match` on the archived etag) and the result has `replaced_archived: true`. A changed archived page gives `conflict`; the next save reads the page again. |
| `expected_body_etag` | owner | Update with `If-Match`. A stale etag gives `conflict` with the current etag. The page keeps its status (an archived page stays archived), its environment (`environment_not_allowed` if the core may not write it) and its stored correction target. |
| `expected_body_etag` for another owner's page | any | `not_owner`; `next` holds the `corrects` call. |
| `corrects: "<ref>"` | any | A new page in the caller's category, same name, `supersedes` the target, tag `correction`. The target does not change. Correction check: the target is in another category, has the same name, exists and is not archived; else `bad_args` or `not_found`. Like a create, a correction replaces the caller's own archived page of the name (`replaced_archived: true`) and reports an active own page as `exists` or `unchanged`. |
| `name: "fleet/<name>"` | `a2a.skills.curators` only | Create or update in `fleet`, with writes marked `unverified`. |

Checks before a create (not for a fleet save):

1. Own category: atomic in the brain. The same page again (body, tags and options) gives `{ok:true, unchanged:true}`, so a retry after a timeout is safe; other text gives `exists`.
2. `fleet` and `legacy`: exact metadata reads. Other categories: the name-key search.
3. Similar body: semantic search with the name and the first `a2a.skills.similar_query_chars` characters. Mode `a2a.skills.similar_mode`: `off`, `warn` (save and list), `confirm` (stop once; pass with `different_because`), `block`. Threshold `a2a.skills.similar_threshold`.

A failed search in step 2 (other categories) or step 3 never blocks a save. The result says `others_check: "skipped"` or `similar_check: "skipped"` with the error.

Result of a write: `{ok, ref, name, owner, author, slug, source, environment, authority, status, body_etag, updated_at, tags, backend, body_bytes, sections, missing_sections, created|updated, …}`. An `unchanged` result has the same three receipt fields.

Save receipt: `body_bytes` is the UTF-8 size of the body that the caller sent. `sections` lists its `#` and `##` headings (not in code fences), at most `a2a.brain_get.max_sections` names of at most `a2a.brain_get.section_name_chars` characters; `sections_more` counts the rest. `missing_sections` lists each heading of `a2a.skills.required_sections` that no heading names. A heading names a label when it is the label, or the label and then a character that is not a letter or digit (`## Steps (exact commands)` names `Steps`); case is ignored. A save with missing sections is still saved. With `ok: true` and an empty `missing_sections`, a read-back of the save is not necessary. The core sets the tags `author:<id>`, `owner:<owner>`, `host:<core host>`. It removes caller tags that start with `author:`, `owner:`, `host:`, `verified:`, `promoted-from:`, and `universal` outside `fleet`. The result lists them in `tags_removed`.

## a2a_skill_get

| Input | Result |
|---|---|
| `<owner>/<name>` | That page. `archived` gives `not_found` with `status`. `superseded` follows `superseded_by` one step and adds `redirected_from`. |
| bare name | Active pages of the name in `fleet`, own, legacy and others. A truncated search of other categories adds `others_check: "truncated"` to the result. A page that another collected page supersedes with equal or higher authority is dropped. The first of `fleet`, own, legacy is returned; else the one other page. |
| bare name, two or more others | `ambiguous_name` with candidates (verified first, then newer) and one `use` call each. |
| no page | `not_found` with up to `a2a.skills.not_found_similar` similar rows. |

Every `a2a_skill_get <flat name>` that worked before returns the same legacy page until a fleet skill, a skill of the caller, or a correction of that name exists.

Size: a body over `a2a.skills.get_max_chars` characters returns its first characters with `truncated: true`, `total_chars`, `sections` (`[{name, chars}]`), `sections_more` (if any) and `hint`. The limit bounds the body text, the section list and the hint together; see `a2a_brain_get`. Input `section: "<name>"` returns that section whole, with `section` and `total_chars`; `section: "all"` returns the whole body. A truncated or one-section result has no `body_etag`, so a partial body is never sent back as an update. Sections: see `a2a_brain_get`.

## a2a_recall

A call with no `source` and no `sources` runs two searches in parallel: notes (in `hits`) and skills (in `skills`). Rows: `{ref, name, owner, authority, updated_at, score, summary, corrects, also?}`. Rows of one name collapse to one (fleet, then own, then newest). A failed skills search gives `skills_error`, never an empty list.

Environments: a call with no `environment` and no `environments` reads every environment in `BRAIN_ENVIRONMENTS` (notes and skills). Before 13680 a notes search read only `BRAIN_ENVIRONMENT`, so `shared` notes were not found. With `*` in `BRAIN_ENVIRONMENTS`, the search has no environment filter and `scope.environments` is `["*"]`.

Format: `format: "json"` returns the JSON result above, byte for byte as in the previous JSON interface for the same brain rows and scope (`tests/fixtures/recall_json_expected.json`). `format: "text"` returns the lean text result (`src/knowledge/recall_text.ts`). With no `format`, `a2a.recall.default_format` applies. Errors are JSON with `isError` in both formats.

Text result:

```
recall: 1 skill, 2 notes | semantic | cutoff 0.60
SKILLS  get: a2a_skill_get {"name":"<ref>"}
s1 fleet/forgejo-merge | 0.71 | verified 2026-09-23 | 3.2k (+1 same name)
   Merge a pull request with the Forgejo API.
NOTES   get: a2a_brain_get {"source":"alloyium-dev","slug":"<ref>"}
n1 a2a/ops/outage-20261109 | Taskboard outage | 0.66 | unverified 2026-11-10 | 3.9k (+2 similar)
   <first prose line of the snippet>
not shown: 4 below 0.60, 1 more (ask with limit 5).
```

- Two lines for each hit: ref, title (notes), score (semantic only), authority and date, size; then one summary line (`-` when the search snippet has no prose).
- A note ref is the slug; with `sources`, it is `<source>:<slug>`. A skill page found through `source: "skills"` is an `s` line with its ref.
- Semantic mode: a hit under `a2a.recall.min_score` is not shown. With no hit over the cutoff, the result is one line: `recall: no result above 0.60. Best: n <ref> (0.55). Continue the task.` Hybrid and FTS scores have no cutoff and are not printed.
- Notes with the same title after digit removal, or the same slug before a trailing date (`-YYYYMMDD`, optional `THHMMZ`), collapse to the best one with `(+N similar)`.
- With no `limit`, the brain returns `a2a.recall.limit` notes and the text shows `a2a.recall.text_hits` of them. With `limit`, the text shows up to `limit`. A `limit` that is not an integer from 1 to 50 is `bad_args`. An unknown `format` is `bad_args`.

## a2a_brain_get

Input: `{source, slug, section?}`. A page over `a2a.brain_get.max_chars` characters returns a truncated result: `markdown` (the first characters), `truncated: true`, `total_chars`, `sections` (`[{name, chars}]`), `sections_more` (if any) and `hint`. `section` returns one section whole; `section: "all"` returns the whole page. A page under the limit returns `{ok, source, slug, markdown}` as before.

Bound of a truncated result: the text, the section list and the hint together are at most `max_chars` characters. The list has at most `a2a.brain_get.max_sections` entries (default 30), each name at most `a2a.brain_get.section_name_chars` characters (default 80); the list is built first and the text gets the rest. Entries that do not fit are counted in `sections_more`. A wrong `section` gives `bad_args` with at most `max_sections` names and `(+N more)`. JSON keys and escapes add to the visible size (a 2,000-heading test page gives at most 7,000 characters of JSON with the defaults).

Sections: a section starts at a `#` or `##` heading; `###` and deeper stay in their section. Headings in a leading frontmatter block or a code fence do not count. LF, CRLF and CR end a line. Text before the first heading is `(intro)`. A listed name is the heading cut at `section_name_chars` characters on a code-point boundary (never half a surrogate pair); control characters, U+2028 and U+2029 in it are spaces. Required sections and `section` match the whole heading, not the listed name. A repeated name gets ` (2)`, ` (3)`. `section` matches a name (case ignored), else the one heading that names it; none or two give `bad_args` with the capped section list.

Scan cost: the heading scan is one forward pass with no backtracking regular expression. `tests/brain_get_sections.test.ts` runs crafted 64 KiB bodies (space, tab and `#` runs, CR and U+2028 in a line, fences, 16,000 headings) in a child process with a kill timeout: each scan is under 250 ms, each tool call under 1,000 ms, and doubling the input at most triples the time.

## a2a_remember

`a2a_remember` with the skill source returns `use_skill_tool`. A saved note result has the save receipt (`body_bytes`, `sections`, `missing_sections`); notes have no required sections, so `missing_sections` is empty.

Omit `expected_body_etag` to create a note. An existing slug returns `conflict`. To replace a note, pass `expected_body_etag` from a whole-page `a2a_brain_get` or a prior successful save. The core writes each note as `unverified`, records the session identity as `author`, and records its host as `author_host`. A caller can supply `owner_role` as provenance metadata only.

Note and skill saves check the complete body for secret patterns before sending it to Brain. Note saves also scan `title` and `owner_role` and limit them to 256 and 64 characters respectively. A secret rejection returns `secret_detected` with a `secret_class` and omits the matched text. The generic long-token check exempts 40- and 64-character lowercase hexadecimal strings, hyphenated slugs with an optional trailing hyphen, and lowercase snake_case names.

## Bus event

`skill.created.v1` goes to `skills-global` only for a save in `fleet`. Any other save is `tagged` and does not change the global skill registry.

## Error codes

`bad_args`, `bad_name`, `bad_ref`, `unauthenticated`, `owner_reserved`, `owner_invalid`, `exists`, `similar_exists`, `conflict`, `not_owner`, `not_found`, `ambiguous_name`, `too_large`, `config_unavailable`, `use_skill_tool`, `source_not_allowed`, `environment_not_allowed`, `corrects_not_allowed`, `cross_owner_supersede_not_allowed`, `brain_unavailable`, `secret_detected`. `error` is the code and `detail` can contain free text.

## Compatibility for earlier clients

See [Brain client migration](brain-client-migration.md) for the output contract. If an evaluation harness still expects full documents and JSON, configure both identities. For example, a `[bus] requester` can have `subject_pattern` = `a2a-eval` and `target_pattern` = `agent:a2a-eval`. Its workers need a separate `subject_pattern` = `eval-pi-*` and `target_pattern` = `agent:eval-pi-*`. Use patterns matching your own deployment.

## Configuration

Runtime configuration plane keys, read on every tool call (no restart). An absent value uses the default; an invalid value uses the default and is logged once per plane revision.

| Key | Default | Bounds |
|---|---|---|
| `a2a.skills.curators` | `[]` | agent ids, at most 256 |
| `a2a.skills.owner_rules` | `[]` | `{prefix, owner}`, at most 64 |
| `a2a.skills.similar_mode` | `confirm` | `off`, `warn`, `confirm`, `block` |
| `a2a.skills.similar_threshold` | `0.78` | 0.5 to 1 |
| `a2a.skills.similar_query_chars` | `800` | 100 to 4000 |
| `a2a.skills.similar_candidates` | `3` | 1 to 10 |
| `a2a.skills.recall_limit` | `3` | 1 to 20 |
| `a2a.skills.recall_scan` | `10` | 1 to 50 |
| `a2a.skills.candidates_max` | `5` | 1 to 20 |
| `a2a.skills.not_found_similar` | `3` | 0 to 10 |
| `a2a.skills.other_scan_limit` | `50` | 1 to 50 |
| `a2a.skills.name_max_chars` | `64` | 16 to 80 |
| `a2a.skills.max_body_bytes` | `65536` | 1024 to 1048576 |
| `a2a.skills.max_tags` | `24` | 0 to 64 |
| `a2a.skills.max_tag_chars` | `64` | 8 to 128 |
| `a2a.skills.reason_max_chars` | `500` | 20 to 2000 |
| `a2a.skills.summary_chars` | `160` | 40 to 400 |
| `a2a.skills.write_environment` | `shared` | one environment name; must be in `BRAIN_ENVIRONMENTS` |
| `a2a.skills.get_max_chars` | `6000` | 1000 to 1048576 |
| `a2a.skills.required_sections` | `["When to use","Steps","Script","Proof","Limits"]` | heading texts, at most 16, each 1 to 64 characters, no `#` |
| `a2a.notes.title_max_chars` | `256` | 1 to 1024 |
| `a2a.notes.owner_role_max_chars` | `64` | 1 to 256 |
| `a2a.recall.limit` | `5` | 1 to 50 |
| `a2a.recall.text_hits` | `3` | 1 to 50 |
| `a2a.recall.min_score` | `0.6` | 0 to 1 |
| `a2a.recall.default_format` | `text` | `text`, `json` |
| `a2a.brain_get.max_chars` | `6000` | 1000 to 1048576 |
| `a2a.brain_get.max_sections` | `30` | 1 to 200 |
| `a2a.brain_get.section_name_chars` | `80` | 16 to 400 |

With the plane unreadable, the defaults apply and a fleet save returns `config_unavailable`.

## Slice-1 limits

- The check of other categories is a read before the write. Two agents that save one new name at the same moment can both succeed, each in its own category. Neither overwrites the other.
- The brain has one shared token. A process that reads the token can still write the skill source directly. Slice 2 adds the brain guard and page history.
- The brain embeds title plus body (`store.py` `_embedding_text`), so a new page's embedding includes its managed frontmatter. Calibrate `similar_threshold` on new-format pages.

## Tests

- `bun test tests/skill_namespace.test.ts`: every case through `BrainTools.callTool` against the in-memory brain fake `tests/_fake_brain.ts`.
- `BRAIN_LIVE_TEST=1 BRAIN_URL=<throwaway brain> bun test tests/skill_namespace_live.test.ts`: the design cases 1 to 10, both races and the similar check against a real brain, in fresh `test-*` sources.
