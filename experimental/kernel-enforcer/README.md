# AgentGate experiment

This directory is an opt-in research prototype. It is not part of the default Compose stack. Run `make test` on Linux with Go, or build the checks stage in this directory with `docker build --target checks .`. This compiles the experimental controller and BPF object without loading a kernel program. It does not establish complete confinement.

The separate control service uses the repository root as its Docker build context. Build with `docker build -f experimental/kernel-enforcer/Dockerfile.control .`. Its examples use reserved domains, local host binding and example group names. Enrollment, an identity provider, approved image identities, signing material and deployment infrastructure belong to the operator. Live credentials, deployment history, host configurations, guest images, proof captures and approvals are excluded.

Use `npm ci --ignore-scripts`, `npx tsc --noEmit` and `npm run build` in web to validate the console. Run `bun test experimental/kernel-enforcer/runtime-config` from the repository root after installing dependencies.
