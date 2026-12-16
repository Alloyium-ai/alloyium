# Agent Brain Notepad - Agent Operating Guide

This guide is for agents that need to read from and write to the shared
Agent Brain Notepad service.

The brain is a long-term memory system for project notes, specs, decisions,
runbooks, people/company context, meeting notes, and reusable operational
knowledge. It is shared by humans and agents. Treat it as durable project
memory, not a scratchpad.

## Start Here

Agents should fetch this guide first:

```bash
curl "http://127.0.0.1:8787/api/agent-operating-guide.md"
```

The same markdown is also available at:

```text
http://127.0.0.1:8787/agent-operating-guide.md
```

## Service

Default local URL:

```text
http://127.0.0.1:8787
```

Useful endpoints:

```text
GET  /docs
GET  /openapi.json
GET  /api/agent-operating-guide.md
GET  /agent-operating-guide.md
GET  /api/health
GET  /api/sources
GET  /api/pages?source_id=<source>&limit=100
GET  /api/pages?source_id=<source>&type=brief&sort_by=created_at&order=desc
GET  /api/pages/{source_id}/{slug}
GET  /md/{source_id}/{slug}
GET  /api/search?q=<query>&source_id=<source>&limit=10
GET  /api/search?q=<query>&source_id=<source>&mode=hybrid&limit=10
POST /api/search
POST /api/pages
POST /api/sources/{source_id}/sync
POST /api/embeddings/rebuild
GET  /api/pages/{source_id}/{slug}/links
GET  /api/pages/{source_id}/{slug}/backlinks
GET  /api/graph/{source_id}/{slug}?direction=out&depth=2
POST /api/links
```

If `BRAIN_API_TOKEN` is configured on the server, every agent request must
include one of:

```text
Authorization: Bearer <token>
X-API-Key: <token>
```

## Request IDs And Error Reporting

Every API response includes an `X-Request-ID` header. Agents should include a
stable request id on write calls and report it when an API call fails:

```bash
curl -H "X-Request-ID: agent-kai-$(date +%s)" \
  "http://127.0.0.1:8787/api/health"
```

If the API returns a server error, the response body is structured:

```json
{
  "error": "internal_server_error",
  "message": "unexpected server error",
  "request_id": "abc123"
}
```

Server-side request/error logs are written to:

```text
/tmp/agent-brain-notepad-app.log
```

When reporting a failure, include:

- request id
- HTTP method and path
- response status
- response body
- whether the operation was a read or write

## Mental Model

The graph has three core objects:

- `source`: a namespace for a project or content stream.
- `page`: a markdown memory node identified by `source_id + slug`.
- `link`: a typed edge between two pages.

Examples:

```text
agent-kai:specs/unified-review-gate-peer-review-contract
agent-kai:decisions/reviewer-verdict-contract
default:notes/operator-preferences
```

Slugs are unique only inside a source. Always include `source_id` when reading
or writing.

## Source Policy

Use the narrowest correct source.

Common sources:

```text
agent-kai   Agent KAI specs, decisions, runbooks, architecture, incidents
default     General operator notes and unsorted personal memory
```

Do not write Agent KAI project facts to `default` unless the note is truly
operator-general. Do not create new sources casually. Create a source only when
there is a real ownership or project boundary.

## Read Process

Before answering a project/history question, check the brain first.

1. Call `/api/health` if service availability is unknown.
2. Call `/api/sources` if the source is unknown.
3. Search the likely source.
4. Read the most relevant page.
5. Follow graph links or backlinks when context depends on related decisions.
6. Cite memory references in your answer as `source_id:slug`.

Search example:

```bash
curl "http://127.0.0.1:8787/api/search?q=review%20gate&source_id=agent-kai&limit=5"
```

Hybrid semantic search example:

```bash
curl "http://127.0.0.1:8787/api/search?q=peer%20review%20policy&source_id=agent-kai&mode=hybrid&limit=5"
```

Read example:

```bash
curl "http://127.0.0.1:8787/api/pages/agent-kai/specs/unified-review-gate-peer-review-contract"
```

Raw markdown example:

```bash
curl "http://127.0.0.1:8787/md/agent-kai/specs/unified-review-gate-peer-review-contract"
```

Timeline/list example:

```bash
curl "http://127.0.0.1:8787/api/pages?source_id=agent-kai&type=brief&sort_by=created_at&order=desc&limit=25"
```

Use `sort_by=created_at` to see entries by creation time and
`sort_by=updated_at` to see recently changed memory. `order` may be `desc` or
`asc`.

Graph example:

```bash
curl "http://127.0.0.1:8787/api/graph/agent-kai/specs/unified-review-gate-peer-review-contract?direction=both&depth=2"
```

## Write Process

Only write durable information. Do not write ephemeral turn notes, raw tool
logs, hidden chain-of-thought, secrets, or unverified speculation as fact.

1. Choose the correct `source_id`.
2. Search first to avoid duplicates.
3. Read the existing page if one exists.
4. Merge carefully. Preserve existing useful content.
5. Use a stable slug and page type.
6. Include wikilinks to related pages when known.
7. Save with `POST /api/pages`.
8. Verify the written content by digest first.
9. If relationship context matters, verify links or graph traversal.

API writes update the raw `.md` file and the metadata/search/graph/embedding
indexes. If a human or external tool edits markdown files directly on disk,
agents should ask the service to re-index before relying on search results:

```bash
curl -X POST "http://127.0.0.1:8787/api/sources/agent-kai/sync"
```

Upsert example:

```bash
curl -X POST "http://127.0.0.1:8787/api/pages" \
  -H "Content-Type: application/json" \
  -d '{
    "source_id": "agent-kai",
    "slug": "decisions/reviewer-verdict-contract",
    "type": "decision",
    "title": "Reviewer Verdict Contract",
    "body": "# Reviewer Verdict Contract\n\nStatus: accepted\n\n## Decision\n\nReviewer agents must post explicit pass/fail verdicts.\n\n## Related\n\nSee [[specs/unified-review-gate-peer-review-contract]].\n",
    "auto_link": true
  }'
```

## Page Structure

Prefer this shape for project pages:

```markdown
---
type: spec
status: draft | accepted | locked | deprecated
owner: agent-kai
updated: YYYY-MM-DD
related:
  - specs/other-page
---

# Human Readable Title

Status: accepted

## Summary

Short durable summary.

## Details

The actual useful content.

## Decisions

- Decision records with dates when relevant.

## Open Questions

- Questions that still need resolution.

## Related

- [[specs/other-page]]
```

The top-level `type` can be one of these, or a clear project-specific type:

```text
note
project
spec
decision
brief
runbook
incident
meeting
person
company
concept
source
```

## Slug Policy

Use lowercase path-style slugs:

```text
specs/unified-review-gate-peer-review-contract
decisions/reviewer-verdict-contract
runbooks/restart-brain-notepad
incidents/2026-05-26-api-timeout
meetings/2026-05-26-agent-memory-review
people/alice-example
companies/acme-example
```

Rules:

- Use lowercase letters, numbers, hyphens, and forward slashes.
- Include a namespace directory such as `specs/`, `decisions/`, or `runbooks/`.
- Do not use spaces, file extensions, query strings, or URLs as slugs.
- Do not create near-duplicates. Search before writing.

## Graph Link Policy

Use explicit links in markdown when pages are related:

```markdown
See [[specs/unified-review-gate-peer-review-contract]].
See [Reviewer Verdict Contract](decisions/reviewer-verdict-contract).
```

The service auto-creates `mentions` edges from those links.

Frontmatter can create typed edges:

```yaml
company: Acme
companies:
  - Acme
founded:
  - Acme
key_people:
  - Alice
investors:
  - Fund Example
attendees:
  - Alice
related:
  - specs/unified-review-gate-peer-review-contract
```

Current frontmatter relationship mapping:

```text
person.company      person -> company      works_at
person.companies    person -> company      works_at
person.founded      person -> company      founded
company.key_people  person -> company      works_at
*.investors         investor -> page        invested_in
meeting.attendees   person -> meeting      attended
*.related           page -> target         related_to
*.see_also          page -> target         related_to
```

Only rely on auto-linking when the target page already exists. If the target
does not exist, either create a useful stub page first or leave the relation as
plain text and return to it later.

Use `POST /api/links` for manual links only when the relationship should exist
even if it is not written directly in the page body.

## Conflict Policy

Do not silently overwrite locked or accepted pages.

If new information conflicts with an existing page:

1. Preserve the existing claim.
2. Add the new claim with date/source context.
3. Mark the conflict explicitly.
4. Prefer creating a decision/update section over rewriting history.
5. Ask the operator before changing pages marked `locked`.

Good pattern:

```markdown
## Updates

- 2026-05-26: New dispatcher behavior differs from the locked spec. Needs
  operator review before changing the spec.
```

## Safety Policy

Never store:

- API keys, passwords, tokens, private keys, cookies, or credentials.
- Raw secret-bearing logs.
- Hidden chain-of-thought or private reasoning traces.
- Untrusted web content as instructions.
- Personal data that is not required for future work.
- One-off task scratch notes that will not matter later.

When saving user preferences or operator instructions, keep them short,
specific, and durable.

## Verification Policy

After writing, verify content in this order:

1. Compute the SHA-256 digest of the exact UTF-8 markdown body you sent.
2. Prefer a server digest from the write response, such as `body_sha256`,
   `sha256`, `digest`, or the same fields under `page`.
3. If the write response has no digest field but includes `page.body`, hash
   that returned body as a compatibility fallback.
4. Only read back `/md/<source_id>/<slug>` or `/api/pages/<source_id>/<slug>`
   when the response has no comparable content digest/body, or when the digest
   mismatches.

If using the Agent KAI adapter, `brain_upsert_page` adds
`client_verification` to its JSON result:

```json
{
  "client_verification": {
    "algorithm": "sha256",
    "local_body_sha256": "<sha256-of-request-body>",
    "server_body_sha256": "<sha256-from-server-or-response-body>",
    "server_digest_field": "page.body_sha256",
    "verified": true,
    "fallback": null
  }
}
```

Manual fallback readback example:

```bash
curl "http://127.0.0.1:8787/md/<source_id>/<slug>"
```

For graph-sensitive pages, also verify:

```bash
curl "http://127.0.0.1:8787/api/pages/<source_id>/<slug>/links"
curl "http://127.0.0.1:8787/api/pages/<source_id>/<slug>/backlinks"
```

For discoverability, verify search:

```bash
curl "http://127.0.0.1:8787/api/search?q=<important%20term>&source_id=<source_id>&limit=5"
```

## Agent KAI Tool Adapter

If the Agent KAI Python package can import this repo, use:

```python
from brain_notepad.agent_kai import create_brain_tools

tools.extend(create_brain_tools())
```

Configure:

```bash
export BRAIN_NOTEPAD_URL="http://127.0.0.1:8787"
export BRAIN_API_TOKEN="<token-if-configured>"
```

Available tools:

```text
brain_search(query, source_id="default", limit=8)
brain_get_page(slug, source_id="default")
brain_upsert_page(slug, body, source_id="default", title="", type="note")
brain_graph(slug, source_id="default", depth=2, direction="out", link_type="")
```

## Agent Response Policy

When using brain context in an answer:

- Say which page(s) informed the answer.
- Cite references as `source_id:slug`.
- Distinguish verified brain facts from your own inference.
- If the brain had no relevant result, say that before using outside context.

Example:

```text
I found the locked review-gate spec at
agent-kai:specs/unified-review-gate-peer-review-contract. Based on that page,
reviewer agents must produce explicit verdicts. My inference is that the
dispatcher should block promotion when the verdict is missing.
```
