# Pinned experimental review bindings

These generated files form the dependency closure of two CLI 0.160.0 roots:
`v2/TurnStartParams.ts` and `v2/ModelAccessPrograms.ts`.
The gateway imports the exact experimental per-turn selector type.

Reproduce in a temporary directory:

```sh
npm exec --yes --package=@openai/codex@0.160.0 -- codex app-server generate-ts --experimental --out <temporary-output>
```

Copy the roots and their relative type imports without editing generated source.
The manifest records the generator version, roots, and SHA256 for each file.
This closure preserves the repository's other protocol bindings.
