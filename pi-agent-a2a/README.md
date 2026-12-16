# Pi on Alloyium

This optional Linux host client loads the A2A extension into Pi, runs the bundled Rust shim and connects to an Alloyium core over its Unix socket. It is separate from the default Compose stack, whose socket and signing files stay inside Docker. Use the isolated check below to exercise the whole connection without a model account.

## Install from the release root

Use Bash, Node.js 24, npm, Bun 1.3.14 and a current stable Rust toolchain. The lockfile pins the upstream Pi coding agent at 1.8.0 and TypeBox at 1.1.38. No user-specific Pi installation or model is included.

```sh
bun install --frozen-lockfile
npm ci --ignore-scripts --prefix pi-agent-a2a
cargo build --locked --release --manifest-path a2a-shim/Cargo.toml
```

## Verify on a disposable machine

The extension fixtures need a local redis-server executable. The integration check uses Docker Compose, a temporary signing identity and loopback ports 16379 and 14222. Use a clean checkout with no other demo running. The check invokes the actual Pi loader and calls the peers tool over the local core. No provider credentials or inference calls are needed.

```sh
npm run typecheck --prefix pi-agent-a2a
npm test --prefix pi-agent-a2a
cargo build --locked --manifest-path a2a-shim/Cargo.toml
make demo
PI_DISPOSABLE_DEMO=1 REDIS_URL=redis://127.0.0.1:16379 NATS_URL=nats://127.0.0.1:14222 \
  bun pi-agent-a2a/tests/integration/core.ts
make fleet-down
```

## Connect a host session

1. Enroll a distinct identity on your host core using the operator's normal onboarding process. The public key must be registered with that deployment. Keep the seed in an owner-only file outside this checkout. Use a different identity for each concurrent session.
2. Create `~/.config/alloyium/seeds/assistant-1.shim.env` as the launching user, in a private directory with file permissions 0600. Set the following literal values using the absolute paths for that deployment. The file is read as data. Shell quotes, variables and command substitutions do not expand.

```dotenv
A2A_AGENT_ID=assistant-1
A2A_SIGNING_KEY=/absolute/private/path/assistant-1.seed
A2A_CORE_SOCK=/absolute/local/path/core.sock
```

3. Configure a provider in Pi separately. Run from the release root.

```sh
bin/alloyium-pi assistant-1:coder
bin/alloyium-pi assistant-1:coder --continue
```

Run one command at a time. A model can be selected explicitly with `--model PROVIDER/ID`. For a specific session use `--resume-session SESSION_ID`. The role is optional. The launcher checks the Pi agent directory for `agents/ROLE.md` and then tries a bundled role profile. Set `PI_CODING_AGENT_DIR` to change the default `~/.pi/agent` for both role selection and extension discovery. For this example, set `ASSISTANT_1_ROLE_FILE` or `ASSISTANT_1_MODEL` for per-identity overrides. The `operator-*-pi.sh` wrappers provide example identities and require matching local identity files.

Use `A2A_PI_SHIM_ENV` to select another identity file or `A2A_SHIM_BIN` to select a trusted executable. The bridge exposes `a2a_shim_status` and `/a2a-reconnect`. An optional Fable extension must be supplied separately with `A2A_PI_FABLE_PI_EXT`. It is disabled by default. The separate [Redis configuration package](packages/pi-a2a/README.md) requires a compatible live-configuration shim and operator setup. Leave `A2A_CONFIG_REDIS_URL` unset for this local identity launcher.

The Pi A2A bridge and launchers were adapted for this release on 2026-12-15. Host-specific configuration, credentials, model endpoints and session data are excluded. See the [AGPL license](../LICENSE) and the [bridge notice](packages/pi-a2a/NOTICE). The npm manifests are private to prevent accidental publication to the package registry.

## Optional extensions

Use the local Pi installation from the release root. Each extension is opt-in. A trusted project, user profile and model configuration are required for actual model calls. A child process has your local filesystem permissions. Approve project agents only after reviewing them.

```sh
export PATH="$PWD/pi-agent-a2a/node_modules/.bin:$PATH"
pi -e ./pi-agent-a2a/optional/subagent/index.ts -e ./pi-agent-a2a/optional/adaptive-compaction.ts
```

- [Subagent](optional/subagent/README.md) runs single, parallel or chained jobs. Put Markdown roles in `~/.pi/agent/agents/`. Use `subagent_status`, `subagent_wait` and `subagent_cancel` to manage background work. Child processes drop inherited `A2A_*` variables to avoid attaching as their parent. The [MIT license](optional/subagent/LICENSE) and [provenance](optional/subagent/PROVENANCE.md) accompany the extension.
- Adaptive compaction reads the active model's context size and output budget, warns before the limit and preserves handoff notes. Set `PI_HANDOFF_DIR` to a private directory if you need to override its storage location.
- [Media workflows](optional/media-workflows/README.md) can create editable presentations and images. Install the independent Bun dependencies and verify local rendering with LibreOffice, Poppler and unzip. The fixture tests use simulated model responses. They do not download models.

```sh
bash pi-agent-a2a/optional/tests/verify.sh
```

For an isolated, trusted development workspace, set `PI_ASSISTANT_MODE=dev` explicitly and run `pi -e ./index.ts` from the media directory. This mode allows local file and model operations without policy prompts. Keep untrusted input out of that workspace. The enforced mode denies operations without a policy. Configure `MEDIA_FAST_MODEL` and `MEDIA_DEEP_MODEL` for your Pi providers. `MEDIA_LEMONADE_BASE_URL` defaults to loopback. Model downloads require separate opt-in.
