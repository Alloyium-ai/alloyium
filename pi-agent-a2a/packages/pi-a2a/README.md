# @alloyium/pi-a2a

This optional Alloyium package connects one Pi session to a local Alloyium core.
It loads only the A2A bridge. It contains no subagent extension or fleet personas.
The source is distributed with Alloyium. The manifest retains `private=true` to prevent publication to npm.

## License

The release owner selected the GNU Affero General Public License, version 3 only
(`AGPL-3.0-only`) for this repository and package. The full text is in
[LICENSE](LICENSE), identical to the repository root LICENSE.
See [NOTICE](NOTICE) for the separate subagent MIT provenance and upstream notices.

## Install from source

Use Linux x86_64, Node.js 22.19.0 or later, and Pi 1.8.0.
Install the shim and core through the separate Alloyium release process.
Obtain a unique identity through the supported Alloyium onboarding process.
Each simultaneous session needs its own identity and inbox state.

Build a local package from this repository:

```sh
cd packages/pi-a2a
npm pack --ignore-scripts
```

Install the resulting tarball outside the source checkout:

```sh
npm install --prefix "$PI_A2A_INSTALL_DIR" --ignore-scripts --legacy-peer-deps "$PI_A2A_TARBALL"
pi -e "$PI_A2A_INSTALL_DIR/node_modules/@alloyium/pi-a2a"
```

Set both variables to your selected paths first.
Pi supplies the declared peer packages through its extension loader.
The exact peer versions reflect the tested host contract.
No peer dependency or binary is bundled.

After owner approval and npm publication, the proposed pinned command is:

```sh
pi install npm:@alloyium/pi-a2a@0.1.0
```

## Activate through live configuration

The only environment inputs are `A2A_CONFIG_REDIS_URL` (connection bootstrap)
and optional `A2A_CONFIG_SECRET_FILE` (an absolute Vault-managed credential file).
Without a connection address, loading registers nothing and starts no child.
Legacy activation, identity, timeout and lane environment variables and dotenv
files are ignored. They cannot override the live document.

Use a versioned package built by CI and installed from the Forgejo registry for
the shim and this extension. The shim must implement the `pi-a2a-redis/v1`
bootstrap contract: read its identity and connection settings from the same
Redis projection. Existing environment-only shim versions are incompatible;
this package does not claim integration with them. The shim receives only the
Redis bootstrap address and Vault secret file pointers in its environment.
The local test relay implements this contract; a production shim/core run
remains task 12241.

Set the address supplied by the configuration operator, then load the installed
package. A bootstrap address is `redis://HOST:PORT/DB` or `rediss://HOST:PORT/DB`
with required query parameters `key`, `timeout_ms`, `max_bytes`, and
`reconnect_ms`. Host, port, database, key, and initial connection bounds must all
be explicit; there are no built-in operational defaults. Query limits are
positive safe integers within Node's signed 32-bit timer range. After the first
valid revision, live `storeTimeoutMs` controls heartbeat failure detection,
`storeMaxBytes` bounds replies, and `storeReconnectMs` controls the retry and
resynchronization cadence. Connection setup, authentication, database selection,
subscription setup and atomic document/audit reads keep the independently
configured bootstrap `timeout_ms` deadline. A live timeout reduction can fail
closed without preventing a correction or audited rollback from being read by
the same reader. Provision `timeout_ms` for the store latency the operator
permits during recovery. Atomic document/audit reads retain bootstrap
`max_bytes` as a recovery floor: their budget is the larger of that independently
configured bound and live `storeMaxBytes`. Subscription replies use the live cap.
Before adoption, each revision must fit its own `storeMaxBytes`, including the
audit head, UTF-8 encoding and RESP framing. A self-unreadable cap suspends the
bridge without replacing its last accepted reader limits. Larger corrections
and audited rollbacks within the recovery budget restore the same session;
replies exceeding that budget remain rejected. Provision bootstrap `max_bytes`
for the largest recovery document and audit the operator permits.
Use TLS for a remote authenticated store.
URLs cannot contain credentials. The Vault credential file contains JSON
`username` and `password` fields and is never logged or passed on argv.

The operator's database projector owns configuration writes. It must commit its
DB revision and project the document, immutable Redis stream audit, and publish
notification atomically. The reader uses a read-only Redis ACL; the package has
no configuration writer or database credentials. Configure the projector to:

1. `SET <key> <revision JSON>`.
2. `XADD <key>:audit * revision ... actor ... reason ... source database rollbackOf ... sha256 ...`.
3. `PUBLISH <key>:changed <revision>`.

Run those Redis commands in one transaction. The revision JSON has `revision`
(a positive monotonically increasing integer), `actor`, `reason`,
`source: "database"`, `rollbackOf` (null or an earlier revision number),
`sha256` (SHA-256 of UTF-8 `JSON.stringify(config)`), and `config`.
Audit values are strings matching the corresponding revision fields; null is
encoded as the literal string `null`. A rollback publishes a new revision with
the prior configuration and records the prior revision in `rollbackOf`.
The subscription starts before its initial atomic document/audit read, so an
update during startup cannot be missed. Audits must agree exactly; missing
records, unaudited edits, invalid bounds, digest mismatches, or regressed
revisions stop the bridge. A valid subsequent revision restores it.
The reader also sends subscription heartbeats and rereads the atomic projection
at the live `storeReconnectMs` cadence, so a lost notification cannot leave an
enabled bridge using stale configuration indefinitely. Heartbeat replies use
the live `storeTimeoutMs` deadline. A silent subscription fails closed and
reconnects; periodic reads continue to verify the document against its audit
head. Both limits take effect through audited revisions, and session shutdown
cancels the heartbeat and resynchronization work.

The complete `config` object requires:

| Field | Contract |
| --- | --- |
| `enabled` | Boolean activation, changed live |
| `identity` | Nonempty `agentId` and absolute `coreSocket` |
| `lane` | `followUp`, `steer`, `nextTurn`, `notify`, or `off` |
| `shim` | Absolute `binary` and `packageRoot`; HTTPS `registry`, `version`, binary `sha256`, and `configProtocol: "pi-a2a-redis/v1"` |
| `secretFiles` | Environment field names ending in `_FILE`, each an absolute Vault-managed secret file path |
| `limits` | All numeric fields listed below, with no defaults |
| `bounds` | A `{min,max}` pair for every limit, validated before activation |

Required limits are `toolTimeoutMs`, `handshakeTimeoutMs`, `schemaMaxDepth`,
`seenCap`, `pendingCap`, `holdMaxMs`, `respawnBaseMs`, `respawnMaxMs`,
`respawnMaxAttempts`, `respawnHeartbeatMs`, `killGraceMs`, `respawnDwellMs`,
`maxLineChars`, `stderrTail`, `statusTextChars`, `diagnosticChars`, `notifyChars`,
`storeTimeoutMs`, `storeMaxBytes`, and `storeReconnectMs`. Values and bounds must
be positive safe integers within Node's timer range, with `min <= value <= max`.
The base retry delay cannot exceed the maximum retry delay.

The installed shim package must contain the CI-generated
`alloyium-package.json` receipt with `binary` (relative path), `registry`,
`version`, `sha256`, and `configProtocol` matching the live document. The reader
checks the digest before each spawn and rejects git checkouts, symlinks at any
path component, and altered or missing receipts. The receipt is package
provenance; the operator must select a registry artifact whose provenance was
verified during installation.

Every accepted revision updates the bridge without restarting Pi, reapplies
queue/dedupe bounds, rearms hold timers, and reconnects the child so identity,
binary, secret file pointers, tool schemas, and transport timers use that
revision. Outstanding calls fail as transport interruptions; callers can retry.
Status exposes `config_audit` (revision, actor, reason, rollback target, digest),
identity, socket, binary and connection state. Disabling stops the child and
rejects proxy calls; re-enabling uses the latest audited revision. Use
`/a2a-reconnect` for a manual reconnect with the current live configuration.
Configuration loss or disabling suspends only the transport. Compaction hold
and release subscriptions stay active for the Pi session, including before its
first enabled revision. The bounded queue and dedupe state survive suspension;
recovery reapplies the current limits and the hold's original deadline before
delivering queued messages. Session shutdown performs final teardown.

Each replacement tool list reconciles the model's active tool names. Pi does
not expose tool unregistration, so a removed name retains an inactive definition
with an empty schema and an unavailable result. Cached executors also reject
names absent from the current shim. If a previously active tool returns, its
current schema and activation are restored; unrelated tools retain their state.

## Migrate and remove

Stop Pi before changing extension declarations.
Remove the old global bridge symlink or file from Pi's extension directory.
Keep the identity configuration, keys, and inbox files.
Install the package and select one loading method.
Use `pi list` and `a2a_shim_status.package_version` to check the selected package version.

The repository entry point preserves the existing managed launcher's activation
and shim configuration contract when no Redis bootstrap is supplied. Its
pre-package managed implementation remains separate from this optional package;
the package does not include managed defaults or read managed dotenv files.
An explicit Redis bootstrap selects the portable live configuration contract
through the repository entry point too. It resolves its source location before
importing the package, so the existing managed link still loads in Pi 0.84.2.
This is compatibility for existing managed sessions, not an installation method
for the new package. Install new deployments as versioned registry packages.
If both entry points activate in one session, the second logs a migration warning.
It registers no tools and spawns no second shim. Either load order is supported.
A shutdown releases the guard for a new session.
An older unguarded checkout must be removed before package loading.

For a published installation, use:

```sh
pi remove npm:@alloyium/pi-a2a@0.1.0
```

For the local build, remove its `-e` option and uninstall:

```sh
npm uninstall --prefix "$PI_A2A_INSTALL_DIR" --ignore-scripts --legacy-peer-deps @alloyium/pi-a2a
```

The package has no installation or removal hooks.
It creates no identity, deletes no identity keys or inbox state, and changes no services.

## Compatibility evidence

| Pi | typebox | Node.js | Shim | Core | Evidence |
| --- | --- | --- | --- | --- | --- |
| 0.84.2 (historical) | 1.1.38 | 22.19.0 | Local Redis-configured socket relay fixture, protocol 2024-11-05 | Local stub, protocol 2024-11-05 | Packed install, dormant and enabled loading, tool call, migration, removal |
| 1.8.0 | 1.1.38 | 24.18.0 | Local Redis-configured socket relay fixture, protocol 2024-11-05 | Local stub, protocol 2024-11-05 | Packed install, dormant and enabled loading, tool call, migration, removal |
| 0.84.2 (historical) | 1.1.38 | >=22.19.0 | Owner-selected Alloyium release; version unverified | Matching owner-selected release; version unverified | Real integration remains task 12241 |

The source baseline is `release-01.09.26a` at `295c6732a9083cc7ad5c08d850e587acff7a87c1`.
The package version is `0.1.0`. The MCP initialization protocol is `2024-11-05`.
The matrix makes no real shim or core version claim from stub results.
The 0.84.2 rows are historical: the peer dependency allows only Pi 1.8.0, so npm refuses an install on Pi 0.84.2.
Add exact shim and core versions after task 12241 passes.

## Scoped verification

Install the root development dependencies, or supply a directory with a supported Pi version:

```sh
PI_A2A_TEST_HOST="$PI_HOST_DIR" npm run test:package
```

Run this command with Node.js 22.19.0 or later.
The test requires redis-server and uses an isolated scratch Redis and stub socket.
Its scratch installation is outside the source checkout. CI mounts a dedicated
fixture directory and sets `PI_A2A_TEST_ARTIFACT_ROOT`; manual runs can set that
variable or TMPDIR to an isolated directory outside the checkout.
It checks the exact pack inventory, scans the tarball, loads through Pi's real loader,
checks both migration orders through the actual Pi global extension link,
checks managed activation without Redis with an offline shim, and verifies state
after removal.
It uses no live core or remote host.

The manifest follows the [Pi package contract](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/packages.md).
