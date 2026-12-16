# Source guide

Run commands from the repository root. Use `docker compose up` for the integrated stack and [the Companion guide](../docs/companion.md) to connect a ChatGPT workspace.

| Area | Where to look |
| --- | --- |
| ChatGPT connection, tunnel client, peer policy and messaging | [companion](companion/) · [Companion CLI](../bin/alloyium-companion) · [image](../docker/companion/) |
| Signed messages, NATS, Redis, inboxes and Unix sockets | [transport](transport/) |
| Portal HTTP handlers, events and inbox | [portal](portal/) · [portal entry point](../a2a_portal.ts) |
| Agent profiles, launch rules and worker lifecycle | [agents](agents/) · [launch](launch/) · [workers](workers/) · [heartbeat](heartbeat/) |
| Access policies, secrets and runtime configuration | [access](access/) · [runtime](runtime/) · [configuration files](../config/) |
| Codex routing, model panels, voice and streaming | [codex](codex/) · [fusion](fusion/) · [realtime](realtime/) |
| Pull requests, reviews and job dispatch | [forgejo](forgejo/) · [review](review/) · [taskboard](taskboard/) |
| Memory, skills and research tools | [knowledge](knowledge/) · [research](research/) |

The CLI lives in [bin](../bin/). The integrated workspace services live in [portable](../portable/), with separately built services in [components](../components/). The Rust shim lives in [a2a-shim](../a2a-shim/). Operator scripts live in [scripts](../scripts/), and test helpers live under [tests](../tests/).

## Updating a checkout

The public launchers keep their root paths. Internal imports and direct invocations of moved files need the new directory prefix. File names are unchanged. For example, `a2a-channel.ts` moved to `src/transport/a2a-channel.ts`. Use `git ls-files '*/a2a-channel.ts'` to find a file by name. Rebuild images from the same checkout as the Compose files when upgrading. The existing `bun run taskboard:bridge`, `bun run taskboard:dispatcher`, `bun run runtime-config:projector` and `bun run selftest` commands still work.

## Contributing

Put new implementation files in the relevant directory above. Resolve imports relative to the declaring file. For files distributed in a container, check the Docker build context and the image's copy steps. Changes to Companion inputs also need to be reflected in the revision calculation in [bin/alloyium-companion](../bin/alloyium-companion).

With Bun 1.3.14, run these checks from a clean checkout.

```sh
bun install --frozen-lockfile --ignore-scripts
bun test --timeout 30000 tests/source_layout.test.ts tests/companion*.test.ts
```

Stage your intended files first. To refresh the source inventory, run the following from the repository root with GNU coreutils and a clean working tree apart from the staged changes.

```sh
git ls-files -z -- ':!SHA256SUMS' | xargs -0 sha256sum > SHA256SUMS
git add SHA256SUMS
```
