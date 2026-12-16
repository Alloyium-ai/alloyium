# AgentGate native installation helpers

These helpers call the supported administration binaries for frozen AgentGate source 884b33b5.
They separate publisher minting, draft review, commit, enrollment, manifest rendering, storage, and native SSO import.
They start no service and change no ingress. The private command package contains the exact owner-host runbook.

- `publisher.py` binds the existing issuer to trust and requests six explicit dev capabilities for one hour.
- `ops.py` limits publication to two exact rows and one artifact. It checks the parent and reviewed diff again before commit.
- `ops.py enroll` preserves the existing registry and requires the actual nested consumer paths.
- `bootstrap.py` prepares only consumer-specific connection and identity references.
- `ops.py render` requires the pinned image and current signed configuration. It accepts no operational environment override.
- `ops.py volume` provisions the signed external volume on a separate `/home` filesystem and verifies its backing directory.
- `native.py` validates the Authentik blueprint in rollback, imports through `ak apply_blueprint`, checks readback, and exports secrets privately.
- `native-browser.mjs` uses owned temporary users through real native browser login. It edits no policy and verifies denials, roles, navigation, and logout.

Run native mutations only after independent review, source merge, current CI, fresh backups, and the applicable authorization.
Keep actual custody, connection references, acceptance credentials, snapshots, binaries, and private runbooks outside Git.
Publication and enrollment run on the existing trusted configuration-owner host.
The application host receives only its consumer material and OIDC secret.
The running service uses the exact CI image and signed settings. It never runs from this checkout.

The tests use temporary synthetic credentials and enrollment records, disconnected from the fleet.
Set `AGENTGATE_TEST_ROOT`, `AGENTGATE_TEST_ADMIN`, and `AGENTGATE_TEST_MINT` to private fixture paths.
Run `python -m unittest discover -s tools/agentgate-native-install -p 'test_*.py' -v` in a virtual environment.
`ci.sh` extracts the pinned enrollment binary and compiles the unchanged supported mint command for those tests.
No native browser state or live secret is used in CI.

`acceptance.py` creates seven owned temporary users through the supported Authentik blueprint serializer context.
It creates five app-only groups with no IdP superuser, parent, role, or shared group membership.
The temporary admin joins only its owned group. Signed settings map that group only to AgentGate admin.
Private passwords feed actual username/password browser login. Cookies and claims come from the native IdP.
No pre-existing operator sessions or forged session JSON are required.

Use `settings-add` and `settings-remove` to prepare bounded signed mapping revisions.
`ops.py draft --settings` publishes those reviewed values through the existing signed plane.
After the test, publish the mapping withdrawal. `acceptance.py cleanup` checks the current publication before deletion.
It deletes only receipt-bound owned users and empty owned groups, removes private credentials, and retains audit/receipts.
Native creation runs only after backups and app/helper review and merge gates.
The helper preserves the current authentication flow and all factors. A required native factor remains a verification requirement.
The helper adds no MFA exemption or shared flow change. Cleanup verifies IDs, names, types, memberships, and privileges.
Root owns deployment and assigns the Caddy step separately. The host-ops job owns the review adapter only.
The private browser routing tests the native app/IdP flow before ingress. It does not verify public ingress.

The native browser denial check follows the app HTTP 303 redirect and checks the visible error, absent cookie, and session HTTP 401.
Copy `denied-login.mjs` beside `native-browser.mjs` in every browser package.
Disconnected HTTP tests run in CI; native IdP login remains a separate deployment gate.
