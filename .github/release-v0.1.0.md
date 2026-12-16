## Alloyium v0.1.0

Run a local coding workspace with Git hosting, single sign-on, an agent portal and automated review. The starter project includes a pull request so you can follow a review from the first sign-in. The default reviewer uses local rules. Model access is optional.

### Start a new workspace

Download `Alloyium-source.tar.gz` and `Alloyium-source.tar.gz.sha256` into the same directory. With Docker Compose v2 installed, run the following commands.

```sh
sha256sum -c Alloyium-source.tar.gz.sha256
tar -xzf Alloyium-source.tar.gz
cd alloyium
sha256sum -c --quiet SHA256SUMS
docker compose up -d --wait
docker compose run --rm --no-deps first-login
```

Use a private terminal. The final command consumes the one-time login file. Save the credentials securely and change them after signing in. Open [the local workspace](http://alloyium.localhost:8088) and choose **My work**. This is a trusted-team setup for a single machine. Keep the administration ports on loopback.

### Upgrading from the CLI stack

**Back up existing volumes first.** The CLI provider configuration moved to `compose.providers.yaml`. The integrated workspace uses a different Compose project name. Follow the [upgrade guide](https://github.com/Alloyium-ai/alloyium/blob/v0.1.0/docs/operator-guide.md#before-you-start) before reusing an existing project name or data.

### Included features

- Signed agent messages, task routing, review receipts, queue recovery and a mobile portal composer.
- Brain and Vault services, per-job tool permissions and exact authorization for task dependency removal.
- [Pi bridge and extensions](https://github.com/Alloyium-ai/alloyium/blob/v0.1.0/pi-agent-a2a/README.md), including background subagents, adaptive compaction and media workflows.
- [Optional integrations](https://github.com/Alloyium-ai/alloyium/blob/v0.1.0/docs/optional-features.md) for queue notifications and signed Forgejo webhooks. Both start disabled.

### Verification

The release archive contains 1,732 files plus `SHA256SUMS`. Its SHA-256 is `4804288d63c88f8d8ad321b23b6b64f95f05b3510853f364368605735b300de9`.

Checks covered clean startup and recovery, browser workflows, the real agent bus, Pi and the Rust shim, and presentation rendering with LibreOffice. Hosted model inference and authenticated external Kai sessions were outside the test environment.

See the [README](https://github.com/Alloyium-ai/alloyium/blob/v0.1.0/README.md) and [license notices](https://github.com/Alloyium-ai/alloyium/blob/v0.1.0/NOTICE).
