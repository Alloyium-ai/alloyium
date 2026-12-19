# Pick up existing projects and epics

Open **Projects** after signing in. The workspace picks up its existing boards automatically, including epics created more than 72 hours ago. An operator can also import projects from a separate Taskboard using a private inventory file or a read-only HTTPS connection. External sync is off by default.

## Upgrade the public Taskboard

If you run [OpenHands Taskboard](https://github.com/atcsecure/openhands-taskboard), [review the upgrade guide](https://github.com/atcsecure/openhands-taskboard/blob/main/docs/projects.md) **before starting the new version**. Stop Taskboard and make a restorable SQLite backup. Build the new image and preview the upgrade from the Taskboard checkout.

```sh
docker compose build taskboard
docker compose run --rm --no-deps taskboard python catalog.py migrate
```

The preview uses a copy. Review counts and board mappings privately. Existing numeric project and epic IDs and explicit task assignments survive the upgrade. If your IDs live in a separate catalog, add `--from-json data/catalog-seed.json` to the preview and apply commands as described in the guide. After review, repeat the migration with `--apply` and start Taskboard. Startup automatically upgrades databases that have no migration marker.

By default, a legacy board with unassigned tasks gets one project and one epic. The `tasks` board uses `PROJECT_NAME`. Other boards use their labels. Tasks with no board and no links stay unassigned. Matching names alone never merge projects. Keep the same source name when switching from an export to HTTPS so repeated imports update the original records.

## Choose the audience

An import publishes project names, epic titles, status and dates to the authorized project readers of **one workspace unit**. Source-system permissions do not transfer. Only enroll a feed approved for that audience. Use separate sources for teams with different access. Removing a row or disconnecting the feed preserves the existing project record, history and links. To revoke access, change the workspace permissions.

On the default integrated installation, read just the configured tenant and Engineering unit IDs locally.

```sh
docker compose exec -T alloyium node --input-type=module -e '
  import { settings } from "./src/store.ts"
  const { tenant, unit } = settings().sdlc
  console.log({ tenant, unit })
'
```

Keep a private directory outside the checkout. Make it accessible to the workspace container user (UID 1000). Set the directory mode to `0700` and the file modes to `0600`. Use regular files owned by that user. Replace files by atomic rename inside this directory so the next poll reads the complete new version.

Save a `config.json` there. Replace the two sample UUIDs in both files with the actual IDs. Choose a stable source name with up to 48 lowercase letters, digits, hyphens or underscores, starting with a letter. The names `workspace`, `forgejo` and `local` are reserved. Keep a source name bound to one Taskboard and unit.

```json
{
  "tenant": "a8709325-f7d2-48c4-a119-d92fbbd89e03",
  "unit": "cdad6423-e5ac-49eb-88aa-b5044ed22ca0",
  "source": "engineering-board",
  "publishToUnit": true,
  "projects": [17, 28],
  "intervalSeconds": 300,
  "input": { "snapshot": "/run/project-sync/inventory.json" }
}
```

Set `projects` to an explicit list of approved positive numeric IDs. Only use `"all"` if **every current and future project** visible to this feed can be published to that unit. This also enables importing unassigned epics from a snapshot or the public Taskboard's versioned feed.

## Supply the inventory

For a private snapshot, set `TENANT` and `UNIT` to the IDs above. From the public Taskboard checkout, export the exact scope in your configuration.

```sh
docker compose run --rm --no-deps taskboard python catalog.py export \
  --tenant "$TENANT" --unit "$UNIT" --source engineering-board \
  --project 17 --project 28 --out data/inventory.json
```

Move the reviewed file to the private sync directory as `inventory.json`. The exporter refuses to overwrite an existing file. For an approved full catalog, replace the project arguments with `--all`.

For an offline import, prepare `inventory.json` from an approved full export. Include both counts, every listed project even if empty, and all epics including closed ones. Each project ID and each epic ID must be unique within the source. Optional `updated` values are Unix milliseconds. An optional project `description` seeds its goal on first import. Keep project names within 200 characters, epic titles within 512 and states within 48. Omit private notes, credentials and upstream URLs.

```json
{
  "tenant": "a8709325-f7d2-48c4-a119-d92fbbd89e03",
  "unit": "cdad6423-e5ac-49eb-88aa-b5044ed22ca0",
  "source": "engineering-board",
  "projectCount": 2,
  "epicCount": 2,
  "projects": [
    { "id": 17, "name": "Import recovery", "updated": 1714521600000 },
    { "id": 28, "name": "New workspace" }
  ],
  "epics": [
    { "id": 33, "projectId": 17, "title": "Restore imports", "state": "Done", "updated": 1714521600000 },
    { "id": 42, "projectId": 17, "title": "Replay checks", "state": "Blocked", "blocked": 2 }
  ]
}
```

For a genuinely unassigned epic, set `projectId` to `null` in an approved `"all"` inventory. It appears in **Unlinked**. An operator can link it to an existing project or start a new one. Later refreshes preserve the manual assignment.

For a live Taskboard, replace just the `input` object with the following fields. Use an exact HTTPS origin without a trailing slash. Supply a dedicated read-only service token scoped to the approved projects and permitted to list those projects. Store only the raw token in the private file. Never put the token in Compose, the URL, a command argument or chat.

```json
{
  "origin": "https://taskboard.example.org",
  "tokenFile": "/run/project-sync/reader",
  "epicPages": "offset"
}
```

On the public Taskboard, configure an interactive `TASKBOARD_API_KEY` and a **different** dedicated `TASKBOARD_SYNC_TOKEN`. Set `TASKBOARD_SYNC_PROJECTS=17,28` to match the approved IDs, or `all` for an approved full catalog. Only give Alloyium the reader token. Keep Taskboard private and restrict the HTTPS proxy to the inventory GET routes for the reader. See [HTTPS reader setup](https://github.com/atcsecure/openhands-taskboard/blob/main/docs/projects.md#enable-the-https-reader).

The public feed advertises `inventory_version: 1` on `GET /api/projects`. Alloyium requests up to 100 rows at a time and pins all pages to the first revision. It reads `GET /api/epics?project_id=…` for selected projects or `GET /api/epics` for a full catalog, including closed work. Each epic carries its numeric parent ID or an explicit `null`, status and blocked count. A changed revision (HTTP 409), inconsistent membership or incomplete page sequence stops the batch before publication. Retry from the beginning. The live reader ignores descriptions, comments and repository metadata.

For legacy endpoints, Alloyium reads epics per project. When both the epic and its list omit `project_id`, or the epic explicitly returns `null`, the reader verifies membership using `GET /api/epics/{id}`. An ambiguous or conflicting identity stops publication. Use a full snapshot for unassigned legacy epics. The `epicPages` setting applies only to legacy endpoints.

The reader fetches every page using `limit` and `offset` and never follows redirects or pagination URLs. It accepts arrays and envelopes with `projects`, `epics`, `items` or `data`. End a list with an empty page, a matching `total` or `has_more: false`. A short page alone does not end the scan. For an older epic endpoint that returns **all** epics for a project in a single unpaged response, explicitly set `epicPages` to `"single"`. A capped endpoint without pagination or a reliable completeness contract needs an offline export.

## Preview, apply and refresh

Use the same Compose project and checkout as the running workspace. From its root, set `SYNC_DIR` to the absolute private directory path. First preview the counts with no database changes.

```sh
export SYNC_DIR="$HOME/.config/alloyium/project-sync"
docker compose run --rm --no-deps -T -v "$SYNC_DIR:/run/project-sync:ro" alloyium \
  node src/project-sync.ts --dry-run /run/project-sync/config.json
```

Review the count of new and updated projects, links and unassigned epics. Apply once using the same command with `--apply`. Reapplying an unchanged feed creates no new records. The command reads the current feed each time.

To continue picking up new or changed work, save this Compose override as `$SYNC_DIR/refresh.yaml` and include it with each subsequent Compose upgrade.

```yaml
services:
  alloyium:
    volumes:
      - ${SYNC_DIR:?Set SYNC_DIR}:/run/project-sync:ro
    environment:
      ALLOYIUM_PROJECT_SYNC_FILE: /run/project-sync/config.json
```

```sh
docker compose -f compose.yaml -f "$SYNC_DIR/refresh.yaml" config -q
docker compose -f compose.yaml -f "$SYNC_DIR/refresh.yaml" up -d --no-deps --wait alloyium
```

The workspace reads the configured source at startup and again after each successful refresh. The interval defaults to 300 seconds and ranges from 60 to 86,400. A failed batch leaves the previous records intact. Look for `project_sync` and `refresh_failed` in workspace logs. Check file permissions, scope, count fields, complete pagination and HTTPS availability. The next attempt starts after 60 seconds.

Each batch admits at most 25,000 projects and 25,000 epics. HTTP pulls allow four concurrent project reads, 5,000 requests, 10 seconds per request and 120 seconds overall. Response limits are 2 MiB per page and 16 MiB in aggregate. Snapshots are limited to 16 MiB. When the live inventory exceeds a limit, use a compact full export or split it into stable, separately named feeds and run the CLI for each. Never split the same project across two source names.

## Verify both repositories

Use trusted sibling checkouts named `alloyium` and `openhands-taskboard`. Run as a non-root user with Node 24.12 or later, Python 3.11, OpenSSL and PostgreSQL server tools installed. From `alloyium/enterprise` run the following commands.

```sh
venv="$(mktemp -d)/venv"
python3 -m venv "$venv"
. "$venv/bin/activate"
python3 -m pip install -r ../../openhands-taskboard/requirements.txt
npm ci --ignore-scripts --no-audit --no-fund
PATH="$(pg_config --bindir):$PATH" node test/taskboard-integration.ts ../../openhands-taskboard
deactivate
```

The test uses a synthetic legacy SQLite database, a loopback HTTPS service and a disposable PostgreSQL cluster on a private Unix socket. It checks scope, migration, replay, concurrent edits, offline exports and Atlas's project context. It needs no deployed workspace, service credentials or provider account.
