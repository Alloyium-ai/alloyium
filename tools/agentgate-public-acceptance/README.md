# AgentGate actual public browser privacy gate

This tooling opens https://gateway.example.invalid through the actual public route with normal browser TLS verification.
It clicks native Authentik sign-in and stops at identification before password entry.
It installs no route forwarding, cookie/session fixture, fake issuer or TLS bypass.
The owned generated state/nonce and complete network metadata stay in private output files.
The probe accepts no password or credential input.

Run privacy-probe.mjs PRIVATE_OUTPUT_DIRECTORY on a compute host with the reviewed Playwright dependency lock/image.
Set TMPDIR to an owned scratch directory. Output directories require mode0700 and files use0600.
Capture the native Caddy runtime window starting at owned-markers.private.json.started through the authorized read-only service path.
Store that window as native-runtime.private.jsonl in the same private output directory.
Run scan-probe.mjs PRIVATE_OUTPUT_DIRECTORY on the compute host.
The scanner recursively checks every structured string field, every array element and percent-decoding depths0–3.
Safe reports contain only marker-safe logger/host/field paths, fixed marker types, decode depth and value hashes.
The scanner also checks object keys. It replaces marker-bearing metadata and path components with a hash label.
It counts only structured runtime records with a timestamp, level, logger and message.
Coverage requires native reverse-proxy requests for the app login, IdP authorize, IdP flow and IdP executor.
An empty object, null, unrelated traffic or incomplete native coverage fails the command.
Capture the complete browser window from the trusted native service. Synthetic coverage cannot prove native execution.
A screenshot uses a buffer and the same atomic private writer as the JSON files.
The writer enforces0700 directories and0600 files, including existing outputs. It rejects symlink destinations.
Capture or parse errors use a fixed failure message; they do not print sensitive error details.
A retained marker stops the affected password/product step. Keep native objects intact and report the exact safe field evidence.

The scan is an observation of that browser/runtime window. It does not establish arbitrary-encoding redaction or product acceptance.

After the actual privacy gate passes, run native-sso.mjs PRIVATE_ACTORS_FILE PRIVATE_OUTPUT_DIRECTORY on the compute host.
The actor file must belong to the caller and use0600. It must contain the exact seven receipt-bound owned identities.
The driver uses actual public TLS/native passwords. It preserves the existing authentication flow and its factors.
It verifies genuine human subjects/roles, Secure/HttpOnly/Lax cookies, navigation, role controls, mobile layout and logout.
The unknown/service cases require the real303 callback denial, absent app cookie and session401.
It never imports a synthetic cookie/session or forwards app traffic privately.
The fixed stage report identifies a failed step without printing passwords, callback parameters or error stacks.
Screenshots and outputs use the atomic private writer. Product edits, machine enrollment and kernel execution remain separate gates.

The owned product driver runs as native-product.mjs PRIVATE_ACTORS_FILE PRIVATE_OUTPUT_DIRECTORY.
It creates and publishes a human policy through the public UI, enrolls two scoped owned machine identities, and records human request decisions.
Its actual native sessions and separate Ed25519 keys remain in0600 output files.
It prepares private controller inputs for the existing disposable VM command. It never loads a host BPF object.
Run it once under the explicit owned acceptance authorization. Preserve its receipts and partial results after a failure.
An existing identity or policy requires receipt reconciliation before any further operation. The driver rotates no existing key.
The private receipts remain acceptance evidence; the control database retains the policy, request and audit history.
All native kernel behavior and subsequent history/restart/cleanup checks require separate actual results.
The tests cover Referer arrays, encoded metadata/keys, real decoding depths1–3 and malformed percent text.
They also cover native coverage failures, the actual scanner exit status, private overwrites and screenshot permissions.
Native browser execution remains a separate real-environment gate.
