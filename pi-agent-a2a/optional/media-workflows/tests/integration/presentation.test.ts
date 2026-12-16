import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { CommandRunner } from "../../commands.ts";
import { canonicalJson, sha256File } from "../../idempotency.ts";
import { PRESENTATION_AUTHORING_COMPILER_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_DRAFT_TEMPLATE_VERSION } from "../../presentation/authoring-draft.ts";
import { PRESENTATION_RESPONSE_CONSTRAINT_VERSION } from "../../presentation/authoring-json-schema.ts";
import { fixtureAuthoringDraft } from "../../presentation/fixture-author.ts";
import { createFixtureHarness } from "../../testing/harness.ts";
import type { PrivateFailureDiagnostic, ProviderFailureDiagnostic, StructuredOutputMetadata } from "../../types.ts";
import { MediaFailure } from "../../types.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("professional presentation fixture", () => {
	test("creates six editable slides, PDF, rasters, contact sheet, claims, QA, and review", async () => {
		const workspace = await temp();
		const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
		const result = await createFixtureHarness(workspace).coordinator.presentationBuild({ brief: "Explain Lantern and secure approval for a pilot", cwd: sourceRoot, sourcePaths: ["README.md", "architecture.md"], slideCount: 6, idempotencyKey: "integration-presentation" });
		expect(result.ok).toBeTrue();
		expect(result.value?.state).toBe("completed");
		expect(result.value?.qa?.accepted).toBeTrue();
		expect(result.value?.review?.verdict).toBe("accept");
		expect(result.value?.artifacts.filter((item) => item.role === "slide-raster")).toHaveLength(6);
		const pptx = result.value!.artifacts.find((item) => item.role === "editable-presentation")!.path;
		const xml = await new CommandRunner().run("unzip", ["-p", pptx, "ppt/slides/slide1.xml"], { timeoutMs: 10_000 });
		expect(xml.stdout).toContain("A practical path from intent to artifact");
		expect(xml.stdout).toContain("<a:t>");
		const status = await createFixtureHarness(workspace).coordinator.status(result.runId!);
		expect(status.value?.progress).toEqual({ completedStages: 13, totalStages: 13 });
		for (const stage of ["brief", "evidence", "narrative", "storyboard", "slide_contract", "immutable_assets", "pptx", "pdf", "slide_rasters", "structural_qa", "visual_qa", "claim_review", "package"]) {
			const record = JSON.parse(await readFile(path.join(workspace, "runs", result.runId!, "stages", "r001", stage, "record.json"), "utf8"));
			expect(record).toMatchObject({ schemaVersion: 1, workflow: "presentation", revision: 1, stage, state: "completed", validatorAccepted: true, validatorVersion: "media-validator-v2" });
			expect(record.attempts).toHaveLength(1);
			expect(record.outputs.length).toBe(record.outputHashes.length);
		}
	});

	test("resumes after authoring without invoking a second semantic writer", async () => {
		const workspace = await temp();
		const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
		const first = await createFixtureHarness(workspace, "authored").coordinator.presentationBuild({ brief: "Explain Lantern", cwd: sourceRoot, sourcePaths: ["README.md"], slideCount: 6, idempotencyKey: "integration-resume" });
		expect(first.ok).toBeFalse();
		const result = await createFixtureHarness(workspace).coordinator.resumePresentation(first.runId!);
		expect(result.ok).toBeTrue();
		expect(result.value?.cacheHits).toContain("slide_contract");
		const claim = JSON.parse(await readFile(path.join(workspace, "runs", first.runId!, "claims", "writer-r001.json"), "utf8"));
		expect(claim.status).toBe("released");
	});

	test("persists private raw draft plus compiled plan and rejects the old narrative cache boundary", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace, "storyboard");
		const dependencies = (harness.coordinator as unknown as { dependencies: { interruptAfter: string | undefined; author: { resolveRoute: (...args: unknown[]) => unknown; author: (...args: unknown[]) => Promise<unknown>; review: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		const originalReview = dependencies.author.review.bind(dependencies.author);
		let authorCalls = 0;
		dependencies.author = {
			resolveRoute: () => ({ modelId: harness.config.fastModel, provider: "vllm-local", reasons: ["FAST_FORCED"] }),
			author: async (...args: unknown[]) => {
				authorCalls += 1;
				await (args[5] as (() => Promise<void>))();
				return {
					draft: fixtureAuthoringDraft(args[1] as Parameters<typeof fixtureAuthoringDraft>[0], args[2] as Parameters<typeof fixtureAuthoringDraft>[1]),
					modelId: harness.config.fastModel,
					provider: "vllm-local",
					routeReasons: ["FAST_FORCED"],
				};
			},
			review: originalReview,
		};
		const request = { brief: "PRIVATE_DRAFT_SENTINEL", cwd: "/tmp", slideCount: 3, dryRun: true, forceModel: "fast" as const, idempotencyKey: "integration-draft-cache-boundary" };
		const first = await harness.coordinator.presentationBuild(request);
		expect(first.ok).toBeFalse();
		expect(authorCalls).toBe(1);
		const runDirectory = path.join(workspace, "runs", first.runId!);
		const rawPath = path.join(runDirectory, "plan", "authoring-draft-r001.json");
		const planPath = path.join(runDirectory, "plan", "presentation-r001.json");
		const narrativePath = path.join(runDirectory, "plan", "narrative-r001.json");
		const rawText = await readFile(rawPath, "utf8");
		expect(rawText).toBe(`${canonicalJson(JSON.parse(rawText))}\n`);
		expect((await stat(rawPath)).mode & 0o777).toBe(0o600);
		expect((await stat(planPath)).mode & 0o777).toBe(0o600);
		const narrative = JSON.parse(await readFile(narrativePath, "utf8"));
		expect(narrative.draft.path).toBe(rawPath);
		expect(narrative.draft.sha256).toBe(await sha256File(rawPath));
		expect(narrative.draft.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(narrative.draft.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(Object.keys(narrative.draft).sort()).toEqual(["compilerVersion", "path", "sha256", "wireVersion"]);
		const plan = JSON.parse(await readFile(planPath, "utf8"));
		expect(plan.brief.objective).toBe(request.brief);
		for (const claim of plan.claims) {
			const inverse = plan.presentation.slides.filter((slide: { claimIds: string[] }) => slide.claimIds.includes(claim.id)).map((slide: { id: string }) => ({ artifact: "presentation", location: slide.id }));
			expect(claim.usedIn).toEqual(inverse);
		}
		const status = await harness.coordinator.status(first.runId!, true, 100);
		expect(JSON.stringify(status.value?.events)).not.toContain("PRIVATE_DRAFT_SENTINEL");

		const narrativeStagePath = path.join(runDirectory, "stages", "r001", "narrative", "record.json");
		const oldStage = JSON.parse(await readFile(narrativeStagePath, "utf8"));
		oldStage.key = "old-professional-v6-narrative-key";
		oldStage.templateVersions = ["professional-v6", "pi-json-object-v2", "presentation-authoring-draft-v1", "vllm-presentation-draft-json-schema-v2", "presentation-authoring-compiler-v1"];
		await writeFile(narrativeStagePath, `${JSON.stringify(oldStage, null, 2)}\n`, { mode: 0o600 });
		dependencies.interruptAfter = undefined;
		const resumed = await harness.coordinator.resumePresentation(first.runId!);
		expect(resumed.ok).toBeTrue();
		expect(authorCalls).toBe(2);
		expect(resumed.value?.cacheHits).not.toContain("narrative");
		const currentStage = JSON.parse(await readFile(narrativeStagePath, "utf8"));
		expect(currentStage.templateVersions).toEqual([PRESENTATION_DRAFT_TEMPLATE_VERSION, "pi-json-object-v2", PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]);
	});

	test("retains a compile-invalid raw draft and emits one content-free rejected diagnostic", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { resolveRoute: (...args: unknown[]) => unknown; author: (...args: unknown[]) => Promise<unknown>; review: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		const originalReview = dependencies.author.review.bind(dependencies.author);
		let authorCalls = 0;
		dependencies.author = {
			resolveRoute: () => ({ modelId: harness.config.fastModel, provider: "vllm-local", reasons: ["FAST_FORCED"] }),
			author: async (...args: unknown[]) => {
				authorCalls += 1;
				await (args[5] as (() => Promise<void>))();
				const draft = fixtureAuthoringDraft(args[1] as Parameters<typeof fixtureAuthoringDraft>[0], args[2] as Parameters<typeof fixtureAuthoringDraft>[1]);
				const duplicate = { ...draft.deck.slides[0]!.claimRefs[0]! };
				draft.deck.slides[0]!.claimRefs = [duplicate, { ...duplicate }];
				return {
					draft,
					modelId: harness.config.fastModel,
					provider: "vllm-local",
					routeReasons: ["FAST_FORCED"],
					structuredOutput: draftStructuredMetadata(harness.config.fastModel),
				};
			},
			review: originalReview,
		};
		const sentinel = "PRIVATE_COMPILE_INVALID_SENTINEL";
		const result = await harness.coordinator.presentationBuild({ brief: sentinel, cwd: "/tmp", slideCount: 3, dryRun: true, forceModel: "fast", idempotencyKey: "integration-compile-invalid-draft" });
		expect(result.ok).toBeFalse();
		expect(result.errors[0]?.code).toBe("STRUCTURED_OUTPUT_INVALID");
		expect(result.errors[0]?.stage).toBe("narrative");
		expect(result.errors[0]?.kind).toBe("schema_invalid");
		expect(result.errors[0]?.requiresNewRevision).toBeTrue();
		expect(result.errors[0]?.retryable).toBeFalse();
		expect(authorCalls).toBe(1);

		const runDirectory = path.join(workspace, "runs", result.runId!);
		const rawPath = path.join(runDirectory, "plan", "authoring-draft-r001.json");
		const rawText = await readFile(rawPath, "utf8");
		const rawSha256 = await sha256File(rawPath);
		expect(rawText).toContain(sentinel);
		expect(rawText).toBe(`${canonicalJson(JSON.parse(rawText))}\n`);
		expect((await stat(rawPath)).mode & 0o777).toBe(0o600);
		expect(await readFile(path.join(runDirectory, "plan", "presentation-r001.json"), "utf8").catch(() => "missing")).toBe("missing");
		expect(await readFile(path.join(runDirectory, "plan", "narrative-r001.json"), "utf8").catch(() => "missing")).toBe("missing");

		const stage = JSON.parse(await readFile(path.join(runDirectory, "stages", "r001", "narrative", "record.json"), "utf8"));
		expect(stage.state).toBe("failed");
		expect(stage.attempts).toHaveLength(1);
		const diagnosticPath = stage.attempts[0].diagnosticPath as string;
		const diagnosticText = await readFile(diagnosticPath, "utf8");
		const diagnostic = JSON.parse(diagnosticText);
		expect((await stat(diagnosticPath)).mode & 0o777).toBe(0o600);
		expect(diagnosticText).toBe(`${canonicalJson(diagnostic)}\n`);
		expect(diagnostic.draftPath).toBe(rawPath);
		expect(diagnostic.draftSha256).toBe(rawSha256);
		expect(diagnostic.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(diagnostic.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(diagnostic.phase).toBe("schema");
		expect(diagnostic.kind).toBe("schema_invalid");
		expect(diagnostic.requiresNewRevision).toBeTrue();
		expect(diagnostic.retryable).toBeFalse();
		expect(diagnostic.schemaIssues).toEqual([{ code: "duplicate", path: "/deck/slides/0/claimRefs/1" }]);
		expect(diagnostic.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(diagnostic.constraintApplied).toBeTrue();
		expect(String(diagnostic.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(diagnostic.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(diagnostic.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(diagnosticText).not.toContain(sentinel);

		const status = await harness.coordinator.status(result.runId!, true, 100);
		const lastFailure = status.value?.lastFailure as { phase?: string; kind?: string } | undefined;
		expect(lastFailure?.phase).toBe("schema");
		expect(lastFailure?.kind).toBe("schema_invalid");
		const publicText = JSON.stringify(status);
		expect(publicText).not.toContain(rawPath);
		expect(publicText).not.toContain(rawSha256);
		expect(publicText).not.toContain(sentinel);
		const events = status.value?.events as Array<{ type: string; stage?: string; details: Record<string, unknown> }>;
		expect(events.filter((event) => event.type === "media.provider.response" && event.stage === "narrative")).toHaveLength(1);
		expect(events.filter((event) => event.type === "media.structured_output.rejected" && event.stage === "narrative")).toHaveLength(1);
		expect(events.filter((event) => event.type === "media.structured_output.accepted" && event.stage === "narrative")).toHaveLength(0);
		for (const downstream of ["storyboard", "slide_contract", "immutable_assets", "pptx", "pdf", "package"]) expect(await readFile(path.join(runDirectory, "stages", "r001", downstream, "record.json"), "utf8").catch(() => "missing")).toBe("missing");
	});

	for (const interruption of ["pdf", "claim_review"] as const) {
		test(`resumes downstream from a committed ${interruption} interruption`, async () => {
			const workspace = await temp();
			const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
			const first = await createFixtureHarness(workspace, interruption).coordinator.presentationBuild({ brief: "Explain Lantern", cwd: sourceRoot, sourcePaths: ["README.md"], slideCount: 6, idempotencyKey: `integration-${interruption}` });
			expect(first.ok).toBeFalse();
			const result = await createFixtureHarness(workspace).coordinator.resumePresentation(first.runId!);
			expect(result.ok).toBeTrue();
			expect(result.value?.cacheHits).toContain(interruption);
			const status = await createFixtureHarness(workspace).coordinator.status(first.runId!);
			expect(status.value?.progress).toEqual({ completedStages: 13, totalStages: 13 });
		});
	}

	test("invalidates only the requested downstream subgraph and counts only the active revision", async () => {
		const workspace = await temp();
		const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
		const harness = createFixtureHarness(workspace);
		const first = await harness.coordinator.presentationBuild({ brief: "Explain Lantern", cwd: sourceRoot, sourcePaths: ["README.md"], slideCount: 6, idempotencyKey: "integration-invalidation" });
		expect(first.ok).toBeTrue();
		const repaired = await harness.coordinator.resumePresentation(first.runId!, false, undefined, "visual_qa");
		expect(repaired.ok).toBeTrue();
		expect(repaired.value?.cacheHits).toContain("structural_qa");
		expect(repaired.value?.cacheHits).not.toContain("visual_qa");
		const newRevision = await harness.coordinator.resumePresentation(first.runId!, true, "Rebuild as a fresh semantic revision");
		expect(newRevision.ok).toBeTrue();
		const status = await harness.coordinator.status(first.runId!);
		expect(status.value?.revision).toBe(2);
		expect(status.value?.progress).toEqual({ completedStages: 13, totalStages: 13 });
	});

	test("requires a new revision after an uncommitted semantic writer failure", async () => {
		const workspace = await temp();
		const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { author: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		const original = dependencies.author.author.bind(dependencies.author);
		dependencies.author.author = async (...args: unknown[]) => { await (args[5] as (() => Promise<void>))(); throw new Error("semantic fixture failure"); };
		const first = await harness.coordinator.presentationBuild({ brief: "Explain Lantern", cwd: sourceRoot, sourcePaths: ["README.md"], slideCount: 6, idempotencyKey: "integration-semantic-failure" });
		expect(first.ok).toBeFalse();
		const failedStatus = await harness.coordinator.status(first.runId!, true, 100);
		const workflowFailure = (failedStatus.value?.events as Array<{ type: string; details: Record<string, unknown> }>).find((event) => event.type === "media.workflow.failed");
		expect(workflowFailure?.details).toMatchObject({ modelId: "fixture-author-v1", provider: "fixture" });
		dependencies.author.author = original;
		const sameRevision = await harness.coordinator.resumePresentation(first.runId!);
		expect(sameRevision.ok).toBeFalse();
		expect(sameRevision.errors[0]?.code).toBe("CLAIM_CONFLICT");
		const newRevision = await harness.coordinator.resumePresentation(first.runId!, true);
		expect(newRevision.ok).toBeTrue();
		expect(newRevision.value?.revision).toBe(2);
	});

	test("persists content-free narrative diagnostics and repairs only through one explicit new revision", async () => {
		const workspace = await temp();
		const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { author: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		const original = dependencies.author.author.bind(dependencies.author);
		dependencies.author.author = async (...args: unknown[]) => { await (args[5] as (() => Promise<void>))(); throw structuredFailure(); };
		const first = await harness.coordinator.presentationBuild({ brief: "Explain Lantern SENTINEL_BRIEF", cwd: sourceRoot, sourcePaths: ["README.md"], slideCount: 3, dryRun: true, idempotencyKey: "integration-structured-diagnostic" });
		expect(first.ok).toBeFalse();
		expect(first.errors[0]).toMatchObject({ code: "STRUCTURED_OUTPUT_INVALID", stage: "narrative", kind: "json_syntax_invalid", requiresNewRevision: true, retryable: false });

		const status = await harness.coordinator.status(first.runId!, true, 100);
		expect(status.ok).toBeTrue();
		expect(status.errors).toEqual([]);
		expect((status.value?.errors as unknown[]).length).toBe(1);
		expect(status.value?.lastFailure).toMatchObject({ kind: "json_syntax_invalid", phase: "parse", requiresNewRevision: true, provider: "fixture", modelId: "fixture-author-v1" });
		const stage = JSON.parse(await readFile(path.join(workspace, "runs", first.runId!, "stages", "r001", "narrative", "record.json"), "utf8"));
		expect(stage.attempts[0]).toMatchObject({ provider: "fixture", modelId: "fixture-author-v1", failureKind: "json_syntax_invalid" });
		expect(stage.attempts[0].durationMs).toBeGreaterThanOrEqual(0);
		const diagnosticText = await readFile(stage.attempts[0].diagnosticPath, "utf8");
		expect(diagnosticText).not.toContain("SENTINEL_BRIEF");
		expect(diagnosticText).not.toContain("SENTINEL_MODEL_OUTPUT");
		expect(diagnosticText).toBe(`${canonicalJson(JSON.parse(diagnosticText))}\n`);
		expect(stage.attempts[0].diagnosticSha256).toMatch(/^[0-9a-f]{64}$/);
		const events = status.value?.events as Array<{ type: string }>;
		expect(events.findIndex((item) => item.type === "media.route.decided")).toBeLessThan(events.findIndex((item) => item.type === "media.structured_output.rejected"));

		const sameRevision = await harness.coordinator.resumePresentation(first.runId!);
		expect(sameRevision.errors[0]?.code).toBe("CLAIM_CONFLICT");
		dependencies.author.author = original;
		const repaired = await harness.coordinator.resumePresentation(first.runId!, true, "Return one strict JSON root object");
		expect(repaired.ok).toBeTrue();
		expect(repaired.value?.revision).toBe(2);
		expect(repaired.value?.artifacts.map((item) => item.role).sort()).toEqual(["claims-manifest", "contract-qa", "evidence-manifest", "presentation-contract"]);
		const repairedStatus = await harness.coordinator.status(first.runId!);
		expect(repairedStatus.value?.progress).toEqual({ completedStages: 5, totalStages: 5 });
		expect(repairedStatus.value?.lastFailure).toBeNull();
		expect(harness.client.imageCalls).toHaveLength(0);
		expect(harness.client.loadCalls).toHaveLength(0);
		expect(harness.client.unloadCalls).toHaveLength(0);
		expect(await readFile(path.join(workspace, "runs", first.runId!, "stages", "r002", "slide_contract", "record.json"), "utf8")).toContain('"state": "completed"');
		expect(await readFile(path.join(workspace, "runs", first.runId!, "stages", "r002", "immutable_assets", "record.json"), "utf8").catch(() => "missing")).toBe("missing");
	});

	test("persists provider transport metrics without exposing provider stderr", async () => {
		const workspace = await temp();
		const sentinel = `PRIVATE_PROVIDER_STDERR_${crypto.randomUUID()}`;
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { author: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		dependencies.author.author = async (...args: unknown[]) => {
			await (args[5] as (() => Promise<void>))();
			throw providerFailure(sentinel);
		};
		const result = await harness.coordinator.presentationBuild({ brief: "Transport diagnostics", cwd: "/tmp", slideCount: 3, dryRun: true, idempotencyKey: "integration-provider-diagnostic" });
		expect(result.errors[0]).toMatchObject({ code: "PROVIDER_BAD_RESPONSE", stage: "narrative", requiresNewRevision: true });
		const status = await harness.coordinator.status(result.runId!, true, 100);
		expect(status.value?.lastFailure).toMatchObject({ phase: "transport", provider: "fixture", modelId: "fixture-author-v1", responseCapturedBytes: 41 });
		const workflowFailure = (status.value?.events as Array<{ type: string; details: Record<string, unknown> }>).find((event) => event.type === "media.workflow.failed");
		expect(workflowFailure?.details).toMatchObject({ modelId: "fixture-author-v1", provider: "fixture", requiresNewRevision: true });
		const stage = JSON.parse(await readFile(path.join(workspace, "runs", result.runId!, "stages", "r001", "narrative", "record.json"), "utf8"));
		const diagnosticText = await readFile(stage.attempts[0].diagnosticPath, "utf8");
		expect(diagnosticText).toBe(`${canonicalJson(JSON.parse(diagnosticText))}\n`);
		expect(`${JSON.stringify(result)}\n${JSON.stringify(status)}\n${diagnosticText}`).not.toContain(sentinel);
	});

	test("does not recursively create another repair revision after a second structured failure", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { author: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		dependencies.author.author = async (...args: unknown[]) => { await (args[5] as (() => Promise<void>))(); throw structuredFailure(); };
		const first = await harness.coordinator.presentationBuild({ brief: "A", cwd: "/tmp", slideCount: 3, dryRun: true, idempotencyKey: "integration-second-failure" });
		expect(first.ok).toBeFalse();
		const runPath = path.join(workspace, "runs", first.runId!, "run.json");
		const legacy = JSON.parse(await readFile(runPath, "utf8"));
		delete legacy.lastFailure;
		await writeFile(runPath, `${JSON.stringify(legacy, null, 2)}\n`);
		expect((await harness.coordinator.status(first.runId!)).value?.lastFailure).toMatchObject({ kind: "legacy_unknown", requiresNewRevision: true });
		const second = await harness.coordinator.resumePresentation(first.runId!, true, "Repair format");
		expect(second.ok).toBeFalse();
		const status = await harness.coordinator.status(first.runId!);
		expect(status.value?.revision).toBe(2);
		expect(status.value?.state).toBe("failed");
		expect(await readFile(path.join(workspace, "runs", first.runId!, "stages", "r003", "narrative", "record.json"), "utf8").catch(() => "missing")).toBe("missing");
	});

	test("queued narrative cancellation starts no child, releases claim, and permits same-revision resume", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { author: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		const original = dependencies.author.author.bind(dependencies.author);
		let enterQueue!: () => void;
		const queued = new Promise<void>((resolve) => { enterQueue = resolve; });
		let childCalls = 0;
		dependencies.author.author = async (...args: unknown[]) => {
			enterQueue();
			const signal = args[4] as AbortSignal;
			return new Promise((_resolve, reject) => signal.addEventListener("abort", () => reject(new MediaFailure("CANCELLED", "narrative", "Cancelled while queued", true)), { once: true }));
		};
		const controller = new AbortController();
		const pending = harness.coordinator.presentationBuild({ brief: "Queued cancellation", cwd: "/tmp", slideCount: 3, dryRun: true, idempotencyKey: "integration-queued-cancel" }, controller.signal);
		await queued;
		controller.abort();
		const cancelled = await pending;
		expect(cancelled.errors[0]?.code).toBe("CANCELLED");
		expect(childCalls).toBe(0);
		const run = JSON.parse(await readFile(path.join(workspace, "runs", cancelled.runId!, "run.json"), "utf8"));
		expect(run.semanticWriterInvoked).toBeUndefined();
		const claim = JSON.parse(await readFile(path.join(workspace, "runs", cancelled.runId!, "claims", "writer-r001.json"), "utf8"));
		expect(claim.status).toBe("released");
		const status = await harness.coordinator.status(cancelled.runId!, true, 100);
		expect((status.value?.events as Array<{ type: string }>).filter((event) => ["media.workflow.cancelled", "media.workflow.failed", "media.workflow.completed"].includes(event.type))).toHaveLength(1);
		dependencies.author.author = async (...args: unknown[]) => { childCalls += 1; return original(...args); };
		const resumed = await harness.coordinator.resumePresentation(cancelled.runId!);
		expect(resumed.ok).toBeTrue();
		expect(childCalls).toBe(1);
	});

	test("running narrative cancellation durably marks spawn, releases claim, and blocks same-revision writer", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const dependencies = (harness.coordinator as unknown as { dependencies: { author: { author: (...args: unknown[]) => Promise<unknown> } } }).dependencies;
		let spawned!: () => void;
		const running = new Promise<void>((resolve) => { spawned = resolve; });
		let childCalls = 0;
		dependencies.author.author = async (...args: unknown[]) => {
			const signal = args[4] as AbortSignal;
			await (args[5] as (() => Promise<void>))();
			childCalls += 1;
			spawned();
			return new Promise((_resolve, reject) => signal.addEventListener("abort", () => reject(new MediaFailure("CANCELLED", "narrative", "Cancelled while running", true)), { once: true }));
		};
		const controller = new AbortController();
		const pending = harness.coordinator.presentationBuild({ brief: "Running cancellation", cwd: "/tmp", slideCount: 3, dryRun: true, idempotencyKey: "integration-running-cancel" }, controller.signal);
		await running;
		controller.abort();
		const cancelled = await pending;
		expect(cancelled.errors[0]?.code).toBe("CANCELLED");
		expect(childCalls).toBe(1);
		const run = JSON.parse(await readFile(path.join(workspace, "runs", cancelled.runId!, "run.json"), "utf8"));
		expect(run.semanticWriterInvoked).toBeTrue();
		const claim = JSON.parse(await readFile(path.join(workspace, "runs", cancelled.runId!, "claims", "writer-r001.json"), "utf8"));
		expect(claim.status).toBe("released");
		const status = await harness.coordinator.status(cancelled.runId!, true, 100);
		expect((status.value?.events as Array<{ type: string }>).filter((event) => ["media.workflow.cancelled", "media.workflow.failed", "media.workflow.completed"].includes(event.type))).toHaveLength(1);
		const sameRevision = await harness.coordinator.resumePresentation(cancelled.runId!);
		expect(sameRevision.errors[0]?.code).toBe("CLAIM_CONFLICT");
		expect(childCalls).toBe(1);
	});

	test("detects artifact corruption through final and stage bindings before idempotent reuse", async () => {
		const workspace = await temp();
		const sourceRoot = path.resolve(import.meta.dirname, "..", "fixtures", "open-source-project");
		const harness = createFixtureHarness(workspace);
		const request = { brief: "Explain Lantern", cwd: sourceRoot, sourcePaths: ["README.md"], slideCount: 6, idempotencyKey: "integration-corruption" };
		const first = await harness.coordinator.presentationBuild(request);
		expect(first.ok).toBeTrue();
		const pdf = first.value!.artifacts.find((item) => item.role === "presentation-pdf")!.path;
		await writeFile(pdf, "corrupt");
		const repaired = await harness.coordinator.presentationBuild(request);
		expect(repaired.ok).toBeTrue();
		expect(repaired.value?.cacheHits).toContain("pptx");
		expect(repaired.value?.cacheHits).not.toContain("pdf");
	});
});

async function temp(): Promise<string> { const directory = await mkdtemp(path.join(os.tmpdir(), "media-integration-")); temporary.push(directory); return directory; }

function structuredFailure(): MediaFailure {
	const diagnostic: PrivateFailureDiagnostic = {
		diagnosticId: crypto.randomUUID(), code: "STRUCTURED_OUTPUT_INVALID", stage: "narrative", phase: "parse", kind: "json_syntax_invalid",
		retryable: false, requiresNewRevision: true, suggestedAction: "Resume explicitly with newRevision=true.",
		parserVersion: "pi-json-object-v2", provider: "fixture", modelId: "fixture-author-v1", durationMs: 12, exitCode: 0,
		stdoutBytes: 21, stdoutCapturedBytes: 21, stdoutTruncated: false, stderrBytes: 0, stderrCapturedBytes: 0, stderrTruncated: false,
		totalLines: 1, validJsonlLines: 1, invalidJsonlLines: 0, assistantEventCount: 1, selectedEventType: "message_end",
		responseChars: 9, responseCapturedBytes: 21, responseTruncated: false, assistantTextSha256: "a".repeat(64), candidateSha256: "b".repeat(64),
	};
	return new MediaFailure("STRUCTURED_OUTPUT_INVALID", "narrative", "Semantic writer did not return one valid presentation JSON object", false, undefined, diagnostic);
}

function providerFailure(sentinel: string): MediaFailure {
	const diagnostic: ProviderFailureDiagnostic = {
		diagnosticId: crypto.randomUUID(), code: "PROVIDER_BAD_RESPONSE", stage: "narrative", phase: "transport",
		retryable: false, requiresNewRevision: true, suggestedAction: "Resume explicitly with newRevision=true.", stderrSha256: "c".repeat(64),
		parserVersion: "pi-json-object-v2", provider: "fixture", modelId: "fixture-author-v1", durationMs: 7, exitCode: 1,
		stdoutBytes: 50, stdoutCapturedBytes: 41, stdoutTruncated: true, stderrBytes: 80, stderrCapturedBytes: 64, stderrTruncated: true,
		totalLines: 0, validJsonlLines: 0, invalidJsonlLines: 0, assistantEventCount: 0,
	};
	return new MediaFailure("PROVIDER_BAD_RESPONSE", "narrative", "Semantic writer process failed", false, sentinel, undefined, diagnostic);
}

function draftStructuredMetadata(modelId: string): StructuredOutputMetadata {
	return {
		parserVersion: "pi-json-object-v2",
		provider: "vllm-local",
		modelId,
		templateVersion: PRESENTATION_DRAFT_TEMPLATE_VERSION,
		wireVersion: PRESENTATION_AUTHORING_DRAFT_VERSION,
		compilerVersion: PRESENTATION_AUTHORING_COMPILER_VERSION,
		constraintVersion: PRESENTATION_RESPONSE_CONSTRAINT_VERSION,
		constraintSchemaSha256: "d".repeat(64),
		evidenceCatalogSha256: "e".repeat(64),
		constraintBundleSha256: "f".repeat(64),
		constraintApplied: true,
		durationMs: 7,
		exitCode: 0,
		stdoutBytes: 100,
		stdoutCapturedBytes: 100,
		stdoutTruncated: false,
		stderrBytes: 100,
		stderrCapturedBytes: 100,
		stderrTruncated: false,
		totalLines: 1,
		validJsonlLines: 1,
		invalidJsonlLines: 0,
		assistantEventCount: 1,
		selectedEventType: "message_end",
		stopReason: "stop",
		responseChars: 100,
		extractionStrategy: "exact",
		schemaIssueCount: 0,
	};
}
