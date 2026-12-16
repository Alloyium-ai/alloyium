# Pi media workflows

Optional presentation and image tools for a local Pi assistant. From the release root run `npm ci --ignore-scripts --prefix pi-agent-a2a` for the Pi SDK, then run `bun install --frozen-lockfile --ignore-scripts` in this directory. See [setup and isolation](../../README.md#optional-extensions).

## Tools

- `media_capabilities` discovers models, executables, resources, and explicit missing capabilities without loading or pulling models.
- `media_presentation_build` produces an evidence-linked editable PPTX, PDF, slide PNGs, contact sheet, claims, provenance, QA, and independent review.
- `media_asset_generate` implements image generation and single-image upscaling.
- `media_workflow_status`, `media_workflow_resume`, and `media_workflow_cancel` manage durable runs.

`PI_ASSISTANT_MODE` is mandatory. In `dev`, every workflow policy action returns `allow` with reason `dev_bypass`; no guard, approval callback, workspace allowlist, or source-path authorization gate is evaluated. Correctness and privacy controls remain active: closed public/model-output schemas, bounded capture/parser/process execution, writer/revision ownership, cancellation, redaction, hashes, source consistency, artifact/QA validation, and safe configuration (for example, refusing `/` as a workspace so it can never be chmodded). `enforced` is a separate path-aware policy implementation and denies when no injected enforcement policy exists. Provider absence is always a typed capability failure, never a silent fallback.

The extension deliberately does not register video, audio, campaign, publishing, or sidecar tools. Capability discovery reports those deferred capabilities as missing where applicable.

## Dependencies

- `pptxgenjs` is the sole PPTX authoring library and keeps slide copy native and editable.
- `typebox` defines strict Pi tool schemas with unknown-field rejection.
- TypeScript, Node types, and Bun types are development-only dependencies for strict typechecking and the fixture/test harness.

LibreOffice, Poppler `pdftoppm`, `pdfinfo`, `pdftotext`, and `unzip` are runtime executables for live presentation rendering and QA. Live QA checks the real PDF and every slide raster for counts, dimensions/aspect, native copy, unexpected ellipses, and visual entropy. Offline fixture output is deterministic test scaffolding and is explicitly labelled `qaMode=fixture` / `realQaPerformed=false`; it is not represented as real document QA. FFmpeg and ffprobe are discovered for the future video phase but are not invoked by Phase 1.

## Durable workflow and review

Presentation status is derived from the active revision's 13 durable stage records: `brief`, `evidence`, `narrative`, `storyboard`, `slide_contract`, `immutable_assets`, `pptx`, `pdf`, `slide_rasters`, `structural_qa`, `visual_qa`, `claim_review`, and `package`. A cache hit requires the exact stage key, configuration/model/template/renderer/validator versions, and every recorded output hash. Resume preserves prior revisions, reuses only validated upstream records, and recomputes the first invalid downstream stage. Asset runs use the same public resume dispatcher with their one-stage manifest.

A `dryRun=true` presentation is plan-only: it completes the first five stages through `slide_contract`, reports progress `5/5`, and returns private plan, claims, evidence, and contract-QA artifacts. It does not enter `immutable_assets`, call Lemonade, load or unload a media model, invoke a renderer, perform rendered-pixel QA, or publish.

The route is resolved and recorded before launch, thinking is disabled, and the bounded `pi-json-object-v2` decoder accepts one JSON object. Deep, fixture, and non-vLLM routes retain the final-contract `professional-v5` behavior. Only the configured fast vLLM author (for example `vllm` or `vllm-local`) uses `professional-v7`, the `presentation-authoring-draft-v2` wire shape, and the native `vllm-presentation-draft-json-schema-v3` response constraint in one isolated Pi invocation. The model supplies authored prose, evidence ordinals, semantic image concepts, and ordinal graph references; it never reproduces supported fact text or final policy fields. The pure `presentation-authoring-compiler-v2` copies supported facts from authoritative evidence byte-for-byte and derives IDs, order, layouts, inverse claim uses, citations, notes suffixes, asset policy, deterministic seeds, and asset bindings. Optional `visualRequirement` is a closed request-level contract for exactly one abstract image, quality, dimensions, text prohibition, and `image-focus` placement; omitting it never infers that machine policy from brief prose, while optional model concepts use documented draft/1024×576 defaults. Constraint provenance binds the schema, safe evidence catalog, and complete bundle hashes without placing raw facts in the bundle or events. The private raw draft and compiled final plan are persisted separately at mode `0600`, with only safe path/hash/version provenance recorded. Invalid references, duplicate pairs, orphan records, unknown evidence, or policy/count conflicts retain the raw draft and fail the narrative through a private content-free diagnostic without repair, retry, coercion, legacy acceptance, or fallback. If private constraint-bundle initialization fails before child spawn, no provider was invoked and same-revision resume remains permitted; the adapter never retries unconstrained. Once a child is spawned, invalid model/payload/hash/conflict/attestation or draft output requires a new revision and never falls back to another author route. Lemonade remains the independent deep review route. Empty, truncated, malformed, ambiguous, length-stopped, and schema-invalid responses retain the compatible `STRUCTURED_OUTPUT_INVALID` code with content-free diagnostics and `requiresNewRevision=true`.

The semantic writer claim uses exclusive creation, a 15-second heartbeat, and a 90-second expiry. Expiry alone never authorizes takeover: recovery also requires a dead writer PID, a matching dead coordinator lock, a preliminary manifest bound to the old nonce/input hash, a committed `slide_contract`, an archived abandoned claim, and a durable abandonment event. If an invoked writer did not commit reusable semantic output, the operator must request `newRevision=true`.

`media_workflow_status` has two error levels. Envelope `errors=[]` means the read-only status lookup succeeded; prior workflow failures remain in `value.errors`. `value.lastFailure` summarizes the latest structured-output failure (or `legacy_unknown` for an older record) without model text, source content, prompts, or secrets. The matching private `0600` diagnostic stores only bounded counts, stable issue paths/codes, and hashes. Recover with an explicit new revision, for example:

```json
{
  "runId": "<failed-run-uuid>",
  "newRevision": true,
  "repairInstructions": "Return one complete strict JSON object matching the presentation contract; no prose or Markdown."
}
```

The independent reviewer receives the complete evidence records, deterministic structural/visual QA, rendered page text, and PDF/raster/contact-sheet paths and hashes. Deterministic checks bind supported claim IDs in both directions across evidence, `usedIn`, slide `claimIds`, footnotes, and speaker notes. The local reviewer is text-only and does not claim to inspect pixels; real visual inspection is represented by the deterministic renderer QA metadata.

Capability discovery is read-only. It resolves the Lemonade dialect from health, reports catalog/storage/executable state, and never loads, unloads, or pulls a model. Runtime leases load only a requested model, confirm lifecycle state through bounded health polling, never evict preloaded/pinned/external models, and unload only models owned by the current workflow when explicitly configured.

### Capability discovery usage

Omit `kinds` for the complete local snapshot. `workflow`, `workflows`, `media`, and `all` are helpful synonyms for that same full result:

```json
{}
{"kinds":["workflow"]}
```

Use aggregate filters for a local category, or an exact capability kind for one record family:

```json
{"kinds":["presentation"]}
{"kinds":["presentation.pptx"]}
{"kinds":["image","audio"]}
```

Aggregate filters are `all`, `workflow`, `workflows`, `media`, `presentation`, `image`, `audio`, `video`, `publishing`, and `llm`. The tool schema also lists every exact value. A parameter error is local and should be retried without `kinds`; it is not a reason to search the web. Successful responses retain `records`, `resources`, `dialect`, and `warnings`, and add lifecycle counts plus records grouped by media category.

## Verification

```bash
bun install --frozen-lockfile
bun run typecheck
bun test tests/unit
bun test tests/integration
PI_ASSISTANT_MODE=dev bun run check:executables
PI_ASSISTANT_MODE=dev MEDIA_FAKE_PROVIDERS=true MEDIA_WORKSPACE_ROOT=/tmp/pi-media-acceptance bun run fixture:all
```

The executable check intentionally requires the explicit `PI_ASSISTANT_MODE=dev` prefix; running it with no mode fails configuration validation.

Live discovery is read-only with respect to model lifecycle:

```bash
PI_ASSISTANT_MODE=dev MEDIA_LIVE_TEST=1 MEDIA_ALLOW_MODEL_PULL=false \
  bun test tests/live/capabilities.test.ts
```

After offline tests pass, the opt-in narrative smoke uses only the configured local
fast language-model provider and removes its unique temporary workspace. It is
plan-only and forbids model pulls and media/render/publish work:

```bash
PI_ASSISTANT_MODE=dev MEDIA_LIVE_TEST=1 MEDIA_ALLOW_MODEL_PULL=false \
  MEDIA_WORKSPACE_ROOT=/tmp/pi-media-narrative-live-$(date +%s)-$$ \
  bun test tests/live/presentation-narrative.test.ts
```
