# Alloyium SDLC starter

For the integrated fleet, run `docker compose up` from the root of the full Alloyium distribution. These instructions cover the smaller standalone evaluation with a separate project and data volumes. Starting both at once will conflict on ports 8088, 9000 and 3000.

Start with one change a developer can review. Compose provisions Authentik, Forgejo, and the Alloyium workspace on a single development machine. No domain, cloud account, model key, manual OAuth client, or existing organization is required.

## First run

Use Docker with a current Compose v2 plugin, an internet connection for the first build and free loopback ports 8088, 9000 and 3000. Use Chrome or Chromium on the Docker host. In a checkout, change to `enterprise/sdlc` first. In a standalone workspace export, change to `sdlc`.

```sh
docker compose up -d --wait
docker compose run --rm --no-deps first-login
```

The first command performs all configuration. Plain `docker compose up` also works in the foreground. Wait for Alloyium to become healthy before running the second command in another terminal. The first start may take several minutes while the images download and Authentik applies migrations.

The second command displays four randomly generated credentials **once** on an interactive terminal and removes the handoff file. Save them in a password manager. Change them after sign-in. Avoid screen sharing during handoff. The command does not configure services or reset passwords.

| Open on this computer | Account | Use |
| --- | --- | --- |
| [Alloyium](http://alloyium.localhost:8088) | `alex` | Review work and author private knowledge |
| [Alloyium in a separate browser profile](http://alloyium.localhost:8088) | `reviewer` | Review changes and verify submitted knowledge |
| [Authentik](http://authentik.localhost:9000) | `akadmin` | Local identity administration and password recovery |
| [Forgejo](http://forgejo.localhost:3000) | `forge-owner` | Local repository administration and recovery |

Use the hostnames exactly as shown. The browser resolves `*.localhost` to loopback. Docker network aliases resolve the same names between containers. Switching to an IP address in the browser changes the registered sign-in origin. There is no need to expose these ports on your LAN.

## Try the first review

1. Sign in to Alloyium as `alex`. Open **My work → Forgejo · hello-alloyium**. Follow issue #1 to see the acceptance criteria for a rollback checklist. On Forgejo’s first login, choose **authentik** to reuse the current sign-in.
2. Open pull request #2 and read the change to `ROLLBACK.md`. The bundled change was created by `forge-owner`. The branch rule requires a fresh approval, blocks direct pushes and dismisses stale approvals.
3. Choose **Draft lesson** in Alloyium. Replace the questions with the reasoning and conditions for reuse. The draft includes the PR link and full head commit. Choose **Save privately**. Inspect it under **Agent Brain → Private**.
4. In a separate browser profile sign in as `reviewer`. Choose **Open review**, then **authentik**. In Forgejo’s files view, submit a review. Confirm that Alex’s private draft is invisible to this user.
5. As `alex`, submit the draft to Engineering and choose `reviewer`. Use the workspace verification and publication steps before sharing. A Forgejo approval never publishes knowledge or merges the branch automatically.

## What runs

- Authentik provisions an Engineering group and two confidential OIDC clients with strict callbacks. Alloyium maps the immutable issuer and subject to the two seeded workspace identities. Forgejo maps the group to the private organization's Developers team at sign-in.
- Forgejo uses rootless SQLite storage. Two separate PostgreSQL volumes hold identity and workspace data. Setup jobs create random keys, migrate the databases and seed the project. Only the project initializer needs the Forgejo administrator password for provisioning. It deletes its copy once the project is ready.
- Alloyium reads up to five open issues and five open pull requests using a scoped read token for a dedicated collaborator. The dashboard rechecks the workspace, subject, seat, and policy before and after fetching. It does not run repository code, feed PR text to a model or delegate the token to agents.
- This is an isolated two-person evaluation. User provisioning, repository selection and group changes are not continuously synchronized. Access to the panel follows the two workspace identities and their Engineering seats. Revoking Forgejo membership alone does not revoke an existing Alloyium session. Suspend the workspace member and revoke the relevant sessions when removing access.
- The existing Keycloak workspace and managed fleet controller are separate. No runners, Docker socket, production webhooks, automatic merges or deployments are enabled. The example does not require a fleet, NATS or Redis. Existing fleet review gates remain unchanged.

## Stop, restart and recover

```sh
docker compose ps -a
docker compose down
docker compose up -d --wait
```

Named volumes persist across `down`. Successful initialization containers exit with status zero. Repeating setup preserves the credentials and project, including closed work. For a failed install inspect `docker compose logs --tail 60 identity forge-init project alloyium` locally. Treat logs and volumes as sensitive. If services are missing a matching volume, restore the entire installation from the same backup.

For a forgotten user password, sign in to Authentik as `akadmin` and reset the user’s password. If this is disposable and you lost all credentials, `docker compose down -v` **permanently deletes this project's accounts, repositories, drafts and keys**. Only use it when that data can be discarded.

Keep this HTTP configuration on a trusted development machine. Before a shared pilot, plan HTTPS, a real directory and deprovisioning, per-user repository authorization, rotated secrets, backups and isolated CI execution. Test those controls separately. A read-only dashboard cannot enforce the review policy of another repository.

## Verification

The private workflow runs a clean source export and Compose installation, checks the one-time handoff, signs two users in with Chromium, saves a PR-linked private concept, submits an approval against the disposable PR, checks draft privacy and restarts the stack. The trial consumes credentials and changes the sample review, so it is restricted to the disposable CI stack.

The identity job uses the pinned Authentik release's management shell and password-device API. Re-run this test when changing the image versions. See [Authentik automated install](https://docs.goauthentik.io/install-config/automated-install/), the [Forgejo integration guide](https://integrations.goauthentik.io/development/forgejo/) and [Forgejo administration commands](https://forgejo.org/docs/latest/admin/command-line/).
