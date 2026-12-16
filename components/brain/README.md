# Agent Brain Notepad

Agent Brain Notepad is the shared memory and retrieval service for the
Alloyium agent OS stack. It gives humans and agents a local-first brain with
source-scoped markdown pages, graph links, search, embeddings, and an API that
the Alloyium MCP bridge can use as its storage substrate.

The first slice includes:

- source-scoped pages, so multiple projects can share a brain without slug collisions
- markdown notes as the human-readable system of record
- filesystem-backed `.md` files as raw storage, with SQLite as metadata/index
- derived graph links from wikilinks, markdown links, and frontmatter
- SQLite + FTS5 + embeddings for local-first retrieval
- FastAPI endpoints for agents
- a compact web UI for the human operator
- an optional Agent KAI `StructuredTool` adapter

## Run

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[test,agent-kai]"

brain-notepad serve --host 127.0.0.1 --port 8787
```

Then open `http://127.0.0.1:8787/`.

Local loopback use works without a token. For any other bind address, including
`0.0.0.0` and `::`, the CLI requires a nonempty `BRAIN_API_TOKEN`. Use a trusted
loopback connection or HTTPS before entering a token. The built-in UI asks for
it when needed and keeps it in page memory until reload. When running your own
ASGI server, configure the token yourself before making it reachable.

```bash
export BRAIN_API_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
brain-notepad serve
```

## Docker

Build and run the service with persistent storage under `/data`:

```bash
docker build -t alloyium-brain .
# Set BRAIN_API_TOKEN in the host environment first.
docker run --rm -e BRAIN_API_TOKEN -p 127.0.0.1:8787:8787 \
  -v alloyium-brain-data:/data \
  alloyium-brain
```

The image stores SQLite, markdown content, and app logs under `/data`:

```text
/data/brain-notepad.sqlite3
/data/brain-notepad-content/
/data/agent-brain-notepad-app.log
```

The Docker image listens on all container interfaces. Pass `-e BRAIN_API_TOKEN`
even when publishing only to host loopback. Keep the token outside source control.

## Agent API

Share [docs/AGENT_OPERATING_GUIDE.md](docs/AGENT_OPERATING_GUIDE.md) with agents that need to use this brain. It includes source policy, write policy, graph conventions, safety rules, and API examples.

The live service also serves the same guide at:

```text
http://127.0.0.1:8787/api/agent-operating-guide.md
http://127.0.0.1:8787/agent-operating-guide.md
```

App-level request/error logs are written to `/tmp/agent-brain-notepad-app.log`.
Agents should send and report `X-Request-ID` on failed calls.

## Raw Markdown Storage

By default, raw markdown files live in:

```text
./brain-notepad-content/<source_id>/<slug>.md
```

SQLite stores the index: page metadata, FTS rows, graph edges, and embedding
vectors. API writes update both the markdown file and the index. Manual edits to
markdown files can be re-indexed:

```bash
curl -X POST "http://127.0.0.1:8787/api/sources/agent-kai/sync"
curl -X POST "http://127.0.0.1:8787/api/sync"
```

Raw markdown is exposed at:

```text
GET /md/{source_id}/{slug}
```

Example:

```bash
curl "http://127.0.0.1:8787/md/agent-kai/specs/unified-review-gate-peer-review-contract"
```

The default `brain-notepad.sqlite3` keeps its sibling `brain-notepad-content/`.
For custom databases the full filename determines the sibling directory.
For example, `--db /data/work.db` uses `/data/work.db.brain-content/`. The
`serve` and `reembed` commands honor `BRAIN_NOTEPAD_DB`. An explicit
`--content-root` takes precedence over `BRAIN_NOTEPAD_CONTENT_ROOT`, which
takes precedence over the derived directory.

**Upgrading a custom database** — Back up its SQLite files and Markdown
together before starting the new version. Review the old directory and select
it explicitly if it belongs only to this database. Otherwise prepare a separate
directory and index for each collection. There is no automatic migration or
separation of existing files. Keep custom data outside the checkout.

Set a different content root with:

```bash
export BRAIN_NOTEPAD_CONTENT_ROOT="/data/agent-brain-md"
brain-notepad serve --content-root "$BRAIN_NOTEPAD_CONTENT_ROOT"
```

## Embeddings

Semantic search uses a pluggable embedding backend selected by
`BRAIN_EMBEDDING_BACKEND`:

- `http` — real neural embeddings from an OpenAI-compatible / TEI service (e.g.
  the vLLM `BAAI/bge-m3` server). This is the production path.
- `hash` — dependency-free deterministic hash vector. **Not** a real semantic
  model; offline/test fallback only.
- `auto` (default) — `http` when a service is configured, else `hash`.

Open-source installs start with no remote embedding service configured, so
`serve` and `reembed` use `auto` and fall back to the deterministic local hash
backend. For production semantic retrieval, point the service at a real
OpenAI-compatible embedding endpoint.

```bash
# Real embeddings (defaults shown; override per deployment).
brain-notepad serve --host 0.0.0.0 --port 8787 \
  --embedding-base-url http://127.0.0.1:8001 \
  --embedding-model BAAI/bge-m3 \
  --require-remote          # fail closed: refuse to start if the service is unreachable
```

Key env vars: `BRAIN_EMBEDDING_BASE_URL`, `BRAIN_EMBEDDING_MODEL`,
`BRAIN_EMBEDDING_ENDPOINT`, `BRAIN_EMBEDDING_MAX_CHARS` (default 16000; the HTTP
path also shrink-retries over-long inputs instead of degrading to hash),
`BRAIN_EMBEDDING_REQUIRE_REMOTE=1` (never silently fall back to hash),
`BRAIN_HYBRID_SEMANTIC_WEIGHT` (RRF weight on the semantic ranker, default 2.0).

### Re-embedding / migration

Re-embed pages whose vector is missing, stale, or from a different model than
the active backend (this is how you migrate an index to a single homogeneous
model so cosine comparisons are always same-space):

```bash
# CLI (snapshot the DB first):
brain-notepad reembed --db brain-notepad.sqlite3            # only stale/mismatched pages
brain-notepad reembed --db brain-notepad.sqlite3 --force    # every page

# or over HTTP:
curl -X POST "http://127.0.0.1:8787/api/embeddings/rebuild"          # stale/mismatched
curl -X POST "http://127.0.0.1:8787/api/embeddings/rebuild?force=true"
```

Re-embedding is batched, idempotent/resumable (per-batch commit, upsert never
deletes a vector before its replacement is written), and refuses to overwrite a
good vector with a degraded (wrong-model) one if the service is down.

Search degrades safely across mixed indexes: semantic search only compares
vectors produced by the **same model** as the query, so a partially-migrated
index never returns cross-model garbage. `GET /api/health` reports the active
backend and a `degraded` flag.

Core endpoints:

- `POST /api/pages` upsert a page and reconcile graph links
- `GET /api/pages/{source_id}/{slug:path}` read a page
- `GET /api/search?q=...&source_id=default` search pages
- `GET /api/search?q=...&source_id=default&mode=hybrid` hybrid FTS + semantic search
- `GET /md/{source_id}/{slug:path}` read raw markdown
- `GET /api/pages/{source_id}/{slug:path}/links` outgoing links
- `GET /api/pages/{source_id}/{slug:path}/backlinks` incoming links
- `GET /api/graph/{source_id}/{slug:path}` traverse the graph
- `POST /api/links` add a manual link

Write verification is digest-first: compare the SHA-256 of the exact UTF-8
markdown body you sent with a digest returned by the write response (`sha256`,
`body_sha256`, `digest`, or the same fields under `page`). If the server does
not return digest fields, hash the returned `page.body` when available. Only
fall back to reading `/md/{source_id}/{slug}` or `/api/pages/{source_id}/{slug}`
when the response has no comparable digest/body or when hashes differ.

## Agent KAI Adapter

`brain_notepad.agent_kai.create_brain_tools()` returns LangChain `StructuredTool` instances:

- `brain_search`
- `brain_get_page`
- `brain_upsert_page`
- `brain_graph`

`brain_upsert_page` includes `client_verification` in its JSON result with the
local body SHA-256, any server/response digest it could compare, the field used,
and `verified: true`, `false`, or `null` when no comparison was possible.

Wire it into Agent KAI by extending `agent/tools.py:create_tools()` in the KAI checkout:

```python
from brain_notepad.agent_kai import create_brain_tools

tools.extend(create_brain_tools())
```

Configure:

```bash
export BRAIN_NOTEPAD_URL="http://127.0.0.1:8787"
export BRAIN_API_TOKEN="${BRAIN_API_TOKEN:?Set the same token as the server}"
```

## Core Concepts

The system keeps the parts that matter for our use case:

- `source_id + slug` identity instead of global slugs
- derived graph edges, not hand-maintained backlink text
- frontmatter relationship projection
- graph traversal separate from search
- local trusted operator path plus token-gated agent API

## License

Agent Brain Notepad is part of Alloyium core and is licensed under
AGPL-3.0-or-later. See [LICENSE](LICENSE).
