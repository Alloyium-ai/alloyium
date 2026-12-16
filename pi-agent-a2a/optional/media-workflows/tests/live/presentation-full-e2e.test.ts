import { describe, expect, test } from "bun:test";
import { chmod, copyFile, lstat, mkdir, mkdtemp, readFile, readdir, rm, stat } from "node:fs/promises";
import * as path from "node:path";
import { ImageAssetProvider } from "../../asset-provider.ts";
import { CapabilityRegistry } from "../../capability-registry.ts";
import { CommandRunner } from "../../commands.ts";
import { loadMediaConfig } from "../../config.ts";
import { MediaCoordinator, PRESENTATION_STAGES } from "../../coordinator.ts";
import { PiPresentationAuthor } from "../../pi-author.ts";
import { MediaLedger } from "../../ledger.ts";
import { LemonadeClient, type ImageGenerationRequest } from "../../lemonade-client.ts";
import { ModelLeaseManager } from "../../model-leases.ts";
import { DevMediaPolicy } from "../../policy.ts";
import { DocumentRenderer } from "../../presentation/document-renderer.ts";
import { NativePptxRenderer } from "../../presentation/pptx-renderer.ts";
import { buildPresentationConstraintDocument } from "../../presentation/authoring-constraint.ts";
import { PRESENTATION_RESPONSE_CONSTRAINT_VERSION } from "../../presentation/authoring-json-schema.ts";
import { buildPresentationEvidenceCatalog, compilePresentationDraft, PRESENTATION_AUTHORING_COMPILER_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_DRAFT_TEMPLATE_VERSION } from "../../presentation/authoring-draft.ts";
import { fixtureAuthoringDraft } from "../../presentation/fixture-author.ts";
import { MediaScheduler } from "../../scheduler.ts";
import { MediaFailure } from "../../types.ts";
import type { ArtifactRecord, AuthoringResult, EvidenceRecord, MediaLedgerEvent, NormalizedBrief, PresentationBuildRequest, PresentationBuildResult, StageRecord, ToolEnvelope } from "../../types.ts";
import {
	assertPrivateStateTree,
	cleanupOrRetainRealE2ERoot,
	classifyRealE2EFailure,
	createRealE2ECounters,
	GuardedInstrumentedLemonadeClient,
	hashFile,
	InstrumentedCommandRunner,
	InstrumentedDocumentRenderer,
	InstrumentedMediaPolicy,
	InstrumentedNativePptxRenderer,
	InstrumentedPresentationAuthor,
	isAvailableImageCapabilityRecord,
	operationCounts,
	operationDelta,
	REAL_DEEP_MODEL,
	REAL_E2E_PREFIX,
	REAL_FAST_MODEL,
	REAL_IMAGE_MODEL,
	safeEndpoint,
	snapshotFileState,
	type SafeCheckId,
	type SafeFailureClassification,
	validateRealE2EEnvironment,
	writeScrubbedSummary,
} from "./real-e2e-support.ts";

const real = process.env.MEDIA_REAL_E2E === "1" ? test : test.skip;
const BASE_COMPARISON_BRIEF = "Create a concise three-slide professional comparison of traditional task-driven and event-driven AI agent loops using only the supplied source evidence.";
const FULL_VISUAL_REQUIREMENT = {
	kind: "image",
	exactCount: 1,
	style: "abstract",
	qualityTier: "draft",
	textPolicy: "prohibit-letters-logos-watermarks-ui",
	placementLayout: "image-focus",
	dimensions: { width: 1024, height: 576 },
} as const;

describe("real presentation E2E harness support", () => {
	test("requires explicit safe real-provider environment", () => {
		const safe: NodeJS.ProcessEnv = {
			MEDIA_REAL_E2E: "1",
			PI_ASSISTANT_MODE: "dev",
			MEDIA_FAKE_PROVIDERS: "false",
			MEDIA_ALLOW_MODEL_PULL: "false",
			MEDIA_IMAGE_DRAFT_MODEL: REAL_IMAGE_MODEL,
			MEDIA_IMAGE_MODEL: REAL_IMAGE_MODEL,
			MEDIA_LEMONADE_BASE_URL: "http://127.0.0.1:13305",
		};
		expect(() => validateRealE2EEnvironment(safe)).not.toThrow();
		for (const unsafe of [
			{ ...safe, MEDIA_REAL_E2E: "0" },
			{ ...safe, PI_ASSISTANT_MODE: "enforced" },
			{ ...safe, MEDIA_FAKE_PROVIDERS: "true" },
			{ ...safe, MEDIA_ALLOW_MODEL_PULL: "true" },
			{ ...safe, MEDIA_IMAGE_MODEL: "Flux-2-Klein-4B" },
			{ ...safe, MEDIA_LEMONADE_BASE_URL: "http://token@example.test:13305" },
		]) expect(() => validateRealE2EEnvironment(unsafe)).toThrow();
	});

	test("classifies failures with fixed content-free categories and concrete context", () => {
		expect(classifyRealE2EFailure({ code: "STRUCTURED_OUTPUT_INVALID", stage: "narrative", modelId: REAL_FAST_MODEL, provider: "vllm-local" })).toEqual({
			category: "AUTHOR_STRUCTURED_OUTPUT", code: "STRUCTURED_OUTPUT_INVALID", stage: "narrative", modelId: REAL_FAST_MODEL, provider: "vllm-local",
		});
		expect(classifyRealE2EFailure({ code: "REVIEW_REFUTED", stage: "claim_review", modelId: REAL_DEEP_MODEL, provider: "lemonade" }).category).toBe("REVIEW");
		expect(JSON.stringify(classifyRealE2EFailure({ code: "RENDER_FAILED", stage: "pdf" }))).not.toContain("private prompt");
		const noisy = { code: "CHECK_FAILED", stage: "preflight", checkId: "health_status", message: "PRIVATE_PROMPT_AND_EXPECTED_VALUE", stack: "PRIVATE_STACK" };
		const known = classifyRealE2EFailure(noisy);
		expect(known).toMatchObject({ code: "CHECK_FAILED", checkId: "health_status" });
		expect(classifyRealE2EFailure({ code: "CHECK_FAILED", stage: "preflight", checkId: "source_copy" })).toMatchObject({ checkId: "source_copy" });
		expect(JSON.stringify(known)).not.toMatch(/PRIVATE|message|stack|expected|received/i);
		expect(classifyRealE2EFailure({ code: "CHECK_FAILED", stage: "preflight", checkId: "unknown_check" })).not.toHaveProperty("checkId");
		expect(operationCounts(createRealE2ECounters())).toMatchObject({ load: 0, unload: 0, pull: 0, image: 0, upscale: 0 });
	});

	test("retains only by explicit outcome flag and reports only the private root path", async () => {
		const retained = await mkdtemp(REAL_E2E_PREFIX);
		await chmod(retained, 0o700);
		const reports: string[] = [];
		expect(await cleanupOrRetainRealE2ERoot(retained, false, { MEDIA_REAL_E2E_KEEP_FAILURES: "1" }, (line) => reports.push(line))).toBeTrue();
		expect(reports).toEqual([retained]);
		expect((await stat(retained)).isDirectory()).toBeTrue();
		await rm(retained, { recursive: true, force: true });

		const cleaned = await mkdtemp(REAL_E2E_PREFIX);
		expect(await cleanupOrRetainRealE2ERoot(cleaned, true, {}, (line) => reports.push(line))).toBeFalse();
		expect(await stat(cleaned).catch(() => undefined)).toBeUndefined();
		expect(reports).toEqual([retained]);
	});

	test("instrumentation delegates to the real dev policy without changing its decision", async () => {
		const counters = createRealE2ECounters();
		const policy = new InstrumentedMediaPolicy(new DevMediaPolicy(), counters);
		const decision = await policy.decide("run_renderer", { runId: crypto.randomUUID(), mode: "dev" });
		expect(decision).toEqual({ allow: true, reason: "dev_bypass", action: "run_renderer" });
		expect(counters.policyActions).toEqual(["run_renderer"]);
	});

	test("validates a frozen image capability without mutating it", () => {
		const capability = Object.freeze({
			kind: "image.generate",
			modelId: REAL_IMAGE_MODEL,
			lifecycle: "downloaded",
			supports: Object.freeze(["image", "seed"]),
		});
		const canonicalBefore = JSON.stringify(capability);
		expect(isAvailableImageCapabilityRecord(capability, REAL_IMAGE_MODEL)).toBeTrue();
		expect(JSON.stringify(capability)).toBe(canonicalBefore);
	});

	test("uses one visual-policy-free brief and varies only the typed full-run requirement", () => {
		const dryRequest: PresentationBuildRequest = { brief: BASE_COMPARISON_BRIEF, cwd: "/tmp", slideCount: 3 };
		const fullRequest: PresentationBuildRequest = { ...dryRequest, visualRequirement: FULL_VISUAL_REQUIREMENT };
		expect(fullRequest.brief).toBe(dryRequest.brief);
		expect(fullRequest.brief).not.toMatch(/exactly one|abstract|letters|logos|watermarks|image-focus|qualityTier/i);
		expect(dryRequest).not.toHaveProperty("visualRequirement");
		expect(fullRequest.visualRequirement).toEqual(FULL_VISUAL_REQUIREMENT);

		const evidence: EvidenceRecord[] = [{
			id: "evidence-001", sourcePathOrUrl: "/tmp/source.md", sourceHash: "a".repeat(64), locator: "lines 1-3", summary: "Three facts",
			extractedFacts: ["Exact source fact one.", "Exact source fact two.", "Exact source fact three."], collectedAt: new Date(0).toISOString(),
		}];
		const catalog = buildPresentationEvidenceCatalog(evidence);
		const model = REAL_FAST_MODEL;
		const dryConstraint = buildPresentationConstraintDocument(dryRequest, catalog, model);
		const fullConstraint = buildPresentationConstraintDocument(fullRequest, catalog, model);
		expect(fullConstraint.evidenceCatalogSha256).toBe(dryConstraint.evidenceCatalogSha256);
		expect(fullConstraint.constraintSchemaSha256).not.toBe(dryConstraint.constraintSchemaSha256);
		expect(fullConstraint.constraintBundleSha256).not.toBe(dryConstraint.constraintBundleSha256);

		const normalizedBrief: NormalizedBrief = {
			schemaVersion: 1, objective: BASE_COMPARISON_BRIEF, audience: "Reviewers", desiredAction: "Compare", constraints: [], tone: ["clear"], deliverables: ["Deck"], factsRequired: [], assumptions: [],
		};
		const dryDraft = fixtureAuthoringDraft(dryRequest, evidence);
		dryDraft.assets = [];
		const fullDraft = fixtureAuthoringDraft(fullRequest, evidence);
		const dryPlan = compilePresentationDraft(dryDraft, normalizedBrief, evidence, dryRequest, "1".repeat(64));
		const fullPlan = compilePresentationDraft(fullDraft, normalizedBrief, evidence, fullRequest, "2".repeat(64));
		expect(dryPlan.assetRequests).toEqual([]);
		expect(fullPlan.assetRequests).toHaveLength(1);
		expect(fullPlan.assetRequests[0]).toMatchObject({ kind: "image", qualityTier: "draft", dimensions: { width: 1024, height: 576 }, negativePrompt: "letters, logos, watermarks, UI text" });
		expect(fullPlan.presentation.slides.filter((slide) => slide.visualAssetIds.length > 0)).toHaveLength(1);
		expect(fullPlan.presentation.slides.find((slide) => slide.visualAssetIds.length > 0)?.layout).toBe("image-focus");
	});

	test("scalar constraint provenance checks do not mutate event or hash records", () => {
		const hash = "a".repeat(64);
		const details = { modelId: REAL_FAST_MODEL, provider: "vllm-local", parserVersion: "pi-json-object-v2", constraintVersion: PRESENTATION_RESPONSE_CONSTRAINT_VERSION, constraintSchemaSha256: hash, evidenceCatalogSha256: hash, constraintBundleSha256: hash, constraintApplied: true };
		const before = JSON.stringify(details);
		expect(details.modelId).toBe(REAL_FAST_MODEL);
		expect(details.provider).toBe("vllm-local");
		expect(details.parserVersion).toBe("pi-json-object-v2");
		expect(details.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(details.constraintApplied).toBeTrue();
		expect(String(details.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(details.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(details.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(details.constraintSchemaSha256).toBe(hash);
		expect(JSON.stringify(details)).toBe(before);
	});
});

real("runs the real fast plan, SD-Turbo image, native render, deep review, package, and idempotent reuse", async () => {
	const sourceName = "ai-agent-loops.md";
	let parent: string | undefined;
	let sourceRoot: string | undefined;
	let stateRoot: string | undefined;
	let sourcePath: string | undefined;
	let runEnv: NodeJS.ProcessEnv | undefined;
	let success = false;
	let failure: SafeFailureClassification | undefined;
	let currentStage = "preflight";
	let currentCheck: SafeCheckId | undefined;
	const counters = createRealE2ECounters();
	let client: GuardedInstrumentedLemonadeClient | undefined;
	let baselineLoaded: string[] | undefined;
	let safeConfiguration: { endpoint: string; models: { fast: string; deep: string; image: string } } | undefined;
	let preImageContractChecked = false;
	const suiteStarted = Date.now();
	const summary: Record<string, unknown> = { schemaVersion: 1, startedAt: new Date(suiteStarted).toISOString(), success: false };

	try {
		currentCheck = "private_root_setup";
		parent = await mkdtemp(REAL_E2E_PREFIX);
		await chmod(parent, 0o700);
		sourceRoot = path.join(parent, "source");
		stateRoot = path.join(parent, "state");
		await mkdir(sourceRoot, { mode: 0o700 });
		await mkdir(stateRoot, { mode: 0o700 });

		currentCheck = "source_locate";
		const repositorySource = path.resolve(import.meta.dirname, "../../../..", sourceName);
		currentCheck = "source_original_proof";
		const repositorySourceBefore = await fileProof(repositorySource);
		currentCheck = "source_copy";
		sourcePath = path.join(sourceRoot, sourceName);
		await copyFile(repositorySource, sourcePath);
		await chmod(sourcePath, 0o400);
		currentCheck = "source_copy_proof";
		const sourceBefore = await fileProof(sourcePath);
		expect(sourceBefore).toMatchObject({ sha256: repositorySourceBefore.sha256, bytes: repositorySourceBefore.bytes, mode: 0o400 });

		currentCheck = "private_root_setup";
		runEnv = {
			...process.env,
			MEDIA_REAL_E2E: "1",
			PI_ASSISTANT_MODE: "dev",
			MEDIA_FAKE_PROVIDERS: "false",
			MEDIA_ALLOW_MODEL_PULL: "false",
			MEDIA_UNLOAD_OWNED_MEDIA: "true",
			MEDIA_FAST_MODEL: REAL_FAST_MODEL,
			MEDIA_DEEP_MODEL: REAL_DEEP_MODEL,
			MEDIA_IMAGE_DRAFT_MODEL: REAL_IMAGE_MODEL,
			MEDIA_IMAGE_MODEL: REAL_IMAGE_MODEL,
			MEDIA_WORKSPACE_ROOT: stateRoot,
			MEDIA_LEDGER_PATH: path.join(stateRoot, "ledger", "events.jsonl"),
		};
		currentCheck = "env_contract";
		validateRealE2EEnvironment(runEnv);
		currentCheck = "config_mode";
		const config = loadMediaConfig(runEnv);
		expect(config.mode).toBe("dev");
		currentCheck = "config_provider_mode";
		expect(config.fakeProviders).toBeFalse();
		currentCheck = "config_pull_disabled";
		expect(config.allowModelPull).toBeFalse();
		currentCheck = "config_image_models";
		expect(config.imageDraftModel).toBe(REAL_IMAGE_MODEL);
		expect(config.imageModel).toBe(REAL_IMAGE_MODEL);
		currentCheck = "config_workspace";
		expect(config.workspaceRoot).toBe(stateRoot);
		expect(config.ledgerPath.startsWith(stateRoot)).toBeTrue();
		safeConfiguration = { endpoint: safeEndpoint(config.lemonadeBaseUrl), models: { fast: config.fastModel, deep: config.deepModel, image: config.imageModel } };
		currentCheck = "pi_executable";
		if (!Bun.which("pi")) throw new Error("pi executable is unavailable");

		currentCheck = "stack_constructed";
		const realRunner = new CommandRunner();
		const runner = new InstrumentedCommandRunner(realRunner, counters);
		const rawClient = new LemonadeClient(config);
		client = new GuardedInstrumentedLemonadeClient(rawClient, counters, REAL_IMAGE_MODEL, async (imageRequest) => {
			await assertCompiledPlanBeforeProviderImage(stateRoot!, imageRequest);
			preImageContractChecked = true;
		});
		currentCheck = "health_read";
		const baselineHealth = await client.health();
		baselineLoaded = baselineHealth.all_models_loaded.map((item) => item.model_name).sort();
		currentCheck = "catalog_read";
		const catalog = await client.models(true);
		currentCheck = "stack_constructed";
		client.armLifecycleProtection(baselineHealth, catalog, [config.fastModel, config.deepModel, config.imageDraftModel, config.imageModel]);
		const preflightMutations = operationCounts(counters);
		const registry = new CapabilityRegistry(config, client, runner);
		currentCheck = "capability_discovery";
		const capabilities = await registry.discover(true);
		currentCheck = "no_mutations";
		expect(operationDelta(preflightMutations, operationCounts(counters))).toMatchObject({ load: 0, unload: 0, pull: 0, image: 0, upscale: 0, author: 0, review: 0, pptxRender: 0, documentRender: 0, piSpawn: 0 });
		currentCheck = "health_status";
		expect(baselineHealth.status.toLowerCase()).toMatch(/ok|ready|healthy/);
		currentCheck = "image_downloaded";
		expect(catalog.find((item) => item.id === REAL_IMAGE_MODEL)).toMatchObject({ id: REAL_IMAGE_MODEL, downloaded: true });
		currentCheck = "deep_downloaded";
		expect(catalog.find((item) => item.id === REAL_DEEP_MODEL.split("/").slice(1).join("/"))).toMatchObject({ downloaded: true });
		currentCheck = "fast_available";
		expect(capabilities.records.find((item) => item.kind === "llm.fast")).toMatchObject({ modelId: REAL_FAST_MODEL, lifecycle: "available" });
		currentCheck = "deep_loaded";
		expect(capabilities.records.find((item) => item.kind === "llm.deep")).toMatchObject({ modelId: REAL_DEEP_MODEL, lifecycle: "loaded" });
		currentCheck = "image_available";
		const imageCapability = capabilities.records.find((item) => item.kind === "image.generate" && item.modelId === REAL_IMAGE_MODEL);
		const imageCapabilityBefore = structuredClone(imageCapability);
		expect(imageCapability).toBeDefined();
		expect(isAvailableImageCapabilityRecord(imageCapability, REAL_IMAGE_MODEL)).toBeTrue();
		expect(JSON.stringify(imageCapability)).toBe(JSON.stringify(imageCapabilityBefore));
		currentCheck = "pptx_available";
		expect(capabilities.records.find((item) => item.kind === "presentation.pptx")?.lifecycle).toBe("available");
		currentCheck = "pdf_available";
		expect(capabilities.records.find((item) => item.kind === "presentation.pdf")?.lifecycle).toBe("available");

		currentCheck = "stack_constructed";
		const policy = new InstrumentedMediaPolicy(new DevMediaPolicy(), counters);
		const ledger = new MediaLedger(config.ledgerPath);
		const leases = new ModelLeaseManager(config, client, policy);
		const scheduler = new MediaScheduler(config);
		const author = new InstrumentedPresentationAuthor(new PiPresentationAuthor(config, runner, scheduler), counters, config.deepModel);
		const nativePptx = new NativePptxRenderer(runner);
		const documents = new DocumentRenderer(config, runner);
		const coordinator = new MediaCoordinator({
			config,
			registry,
			policy,
			ledger,
			leases,
			author,
			pptx: new InstrumentedNativePptxRenderer(nativePptx, counters),
			documents: new InstrumentedDocumentRenderer(config, documents, counters),
			assets: new ImageAssetProvider(config, client, registry, leases),
			scheduler,
		});
		currentCheck = undefined;

		const semanticRequest = {
			cwd: sourceRoot,
			sourcePaths: [sourceName],
			audience: "Developers evaluating local agent architectures",
			slideCount: 3,
			aspectRatio: "16:9" as const,
			theme: { name: "Modern tech", primaryColor: "#174EA6", accentColor: "#0F766E", fontFamily: "Liberation Sans" },
			forceModel: "fast" as const,
		};

		currentStage = "narrative";
		const dryRequest: PresentationBuildRequest = { ...semanticRequest, brief: BASE_COMPARISON_BRIEF, projectSlug: "ai-agent-loops-real-plan-e2e", dryRun: true, idempotencyKey: `presentation-real-plan-${crypto.randomUUID()}` };
		const beforeDry = operationCounts(counters);
		const dry = await coordinator.presentationBuild(dryRequest);
		if (!dry.ok) {
			failure = await workflowFailure(coordinator, dry, config.fastModel, "vllm-local");
			throw new Error("Dry-run workflow failed");
		}
		expect(dry.value).toMatchObject({ state: "completed", revision: 1, resumable: false });
		expect(dry.value?.review).toBeUndefined();
		expect(dry.value?.artifacts.map((item) => item.role).sort()).toEqual(["claims-manifest", "contract-qa", "evidence-manifest", "presentation-contract"]);
		const dryDelta = operationDelta(beforeDry, operationCounts(counters));
		expect(dryDelta).toMatchObject({ author: 1, review: 0, image: 0, upscale: 0, load: 0, unload: 0, pull: 0, pptxRender: 0, structuralQa: 0, documentRender: 0, piSpawn: 1 });
		expect(dryDelta.command).toBe(1);
		currentStage = "lifecycle";
		await assertExactLoadedBaseline(client, baselineLoaded);
		currentStage = "slide_contract";
		const dryRunDirectory = path.join(stateRoot, "runs", dry.runId!);
		const dryPlan = await json<AuthoringResult>(path.join(dryRunDirectory, "plan", "presentation-r001.json"));
		expect(dryPlan.presentation.slides).toHaveLength(3);
		assertCompiledInvariants(dryPlan);
		const dryBeforeStatus = await snapshotFileState(stateRoot);
		const dryOperationsBeforeStatus = operationCounts(counters);
		const dryStatus = await coordinator.status(dry.runId!, true, 500);
		expect(dryStatus.value?.progress).toEqual({ completedStages: 5, totalStages: 5 });
		expect(await snapshotFileState(stateRoot)).toEqual(dryBeforeStatus);
		expect(operationDelta(dryOperationsBeforeStatus, operationCounts(counters))).toEqual(zeroOperationDelta());
		currentStage = "lifecycle";
		await assertExactLoadedBaseline(client, baselineLoaded);
		currentStage = "slide_contract";
		for (const stage of PRESENTATION_STAGES.slice(0, 5)) await assertCompletedStage(dryRunDirectory, stage);
		for (const stage of PRESENTATION_STAGES.slice(5)) expect(await stat(stagePath(dryRunDirectory, stage)).catch(() => undefined)).toBeUndefined();
		assertEventPairs(dryStatus.value?.events as MediaLedgerEvent[], PRESENTATION_STAGES.slice(0, 5));
		expect(counters.piSpawns[0]?.args.at(-1)).toBe("[PROMPT_REDACTED]");
		expect(modelArgument(counters.piSpawns[0]?.args ?? [])).toBe(REAL_FAST_MODEL);
		for (const flag of ["--no-tools", "--no-session", "--approve", "--no-extensions", "--extension", "--no-skills", "--no-prompt-templates", "--no-context-files"]) expect(counters.piSpawns[0]?.args).toContain(flag);
		expect(JSON.stringify(counters.piSpawns[0]?.args)).not.toMatch(/"properties"|traditional task-driven|event-driven AI agent loops/);
		const dryNarrative = await json<StageRecord>(stagePath(dryRunDirectory, "narrative"));
		expect(dryNarrative.attempts[0]).toMatchObject({ status: "completed", provider: "vllm-local", modelId: REAL_FAST_MODEL });
		expect(dryNarrative.templateVersions).toEqual([PRESENTATION_DRAFT_TEMPLATE_VERSION, "pi-json-object-v2", PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]);
		const dryProviderDetails = (dryStatus.value?.events as MediaLedgerEvent[]).find((event) => event.type === "media.provider.response" && event.stage === "narrative")?.details;
		const dryProviderBefore = JSON.stringify(dryProviderDetails);
		expect(dryProviderDetails?.modelId).toBe(REAL_FAST_MODEL);
		expect(dryProviderDetails?.provider).toBe("vllm-local");
		expect(dryProviderDetails?.parserVersion).toBe("pi-json-object-v2");
		expect(dryProviderDetails?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(dryProviderDetails?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(dryProviderDetails?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(dryProviderDetails?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(dryProviderDetails?.constraintApplied).toBeTrue();
		expect(String(dryProviderDetails?.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(dryProviderDetails?.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(dryProviderDetails?.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(dryProviderDetails)).toBe(dryProviderBefore);
		const dryAcceptedDetails = (dryStatus.value?.events as MediaLedgerEvent[]).find((event) => event.type === "media.structured_output.accepted" && event.stage === "narrative")?.details;
		const dryAcceptedBefore = JSON.stringify(dryAcceptedDetails);
		expect(dryAcceptedDetails?.modelId).toBe(REAL_FAST_MODEL);
		expect(dryAcceptedDetails?.provider).toBe("vllm-local");
		expect(dryAcceptedDetails?.parserVersion).toBe("pi-json-object-v2");
		expect(dryAcceptedDetails?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(dryAcceptedDetails?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(dryAcceptedDetails?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(dryAcceptedDetails?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(dryAcceptedDetails?.constraintApplied).toBeTrue();
		expect(String(dryAcceptedDetails?.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(dryAcceptedDetails?.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(dryAcceptedDetails?.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(dryAcceptedDetails)).toBe(dryAcceptedBefore);
		const dryAuthored = await json<{ draft: { path: string; sha256: string; wireVersion: string; compilerVersion: string }; structuredOutput: { modelId?: string; provider?: string; parserVersion?: string; extractionStrategy?: string; constraintVersion?: string; constraintSchemaSha256?: string; evidenceCatalogSha256?: string; constraintBundleSha256?: string; constraintApplied?: boolean } }>(path.join(dryRunDirectory, "plan", "narrative-r001.json"));
		const dryMetadataBefore = JSON.stringify(dryAuthored.structuredOutput);
		expect(dryAuthored.structuredOutput.modelId).toBe(REAL_FAST_MODEL);
		expect(dryAuthored.structuredOutput.provider).toBe("vllm-local");
		expect(dryAuthored.structuredOutput.parserVersion).toBe("pi-json-object-v2");
		expect(dryAuthored.structuredOutput.extractionStrategy).toBe("exact");
		expect(dryAuthored.structuredOutput.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(dryAuthored.structuredOutput.constraintApplied).toBeTrue();
		expect(String(dryAuthored.structuredOutput.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(dryAuthored.structuredOutput.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(dryAuthored.structuredOutput.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(dryAuthored.structuredOutput)).toBe(dryMetadataBefore);
		expect(dryAuthored.draft.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(dryAuthored.draft.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(dryAuthored.draft.path).toBe(path.join(dryRunDirectory, "plan", "authoring-draft-r001.json"));
		expect(await hashFile(dryAuthored.draft.path)).toBe(dryAuthored.draft.sha256);
		expect((await stat(dryAuthored.draft.path)).mode & 0o777).toBe(0o600);

		currentStage = "narrative";
		const fullRequest: PresentationBuildRequest = {
			...semanticRequest,
			brief: BASE_COMPARISON_BRIEF,
			projectSlug: "ai-agent-loops-real-full-e2e",
			dryRun: false,
			idempotencyKey: `presentation-real-full-${crypto.randomUUID()}`,
			visualRequirement: FULL_VISUAL_REQUIREMENT,
		};
		const beforeFull = operationCounts(counters);
		const fullStarted = Date.now();
		const full = await coordinator.presentationBuild(fullRequest);
		const fullDurationMs = Date.now() - fullStarted;
		if (!full.ok) {
			failure = await workflowFailure(coordinator, full, config.fastModel, "vllm-local");
			throw new Error("Full workflow failed");
		}
		expect(preImageContractChecked).toBeTrue();
		const productionFullCommands = counters.commands.slice(beforeFull.command ?? 0);
		expect(full.value).toMatchObject({ state: "completed", revision: 1, resumable: false });
		currentStage = "lifecycle";
		await assertExactLoadedBaseline(client, baselineLoaded);
		currentStage = "visual_qa";
		expect(full.value?.qa?.accepted).toBeTrue();
		currentStage = "claim_review";
		expect(full.value?.review?.verdict).toBe("accept");
		const fullDelta = operationDelta(beforeFull, operationCounts(counters));
		expect(fullDelta).toMatchObject({ author: 1, review: 1, image: 1, upscale: 0, pull: 0, pptxRender: 1, structuralQa: 1, documentRender: 1, piSpawn: 2 });
		expect(counters.piSpawns.slice(-2).map((item) => modelArgument(item.args))).toEqual([REAL_FAST_MODEL, REAL_DEEP_MODEL]);
		expect(counters.piSpawns.every((item) => ["--no-tools", "--no-session", "--approve"].every((flag) => item.args.includes(flag)) && item.args.at(-1) === "[PROMPT_REDACTED]")).toBeTrue();
		const fastSpawns = counters.piSpawns.filter((item) => modelArgument(item.args) === REAL_FAST_MODEL);
		expect(fastSpawns.every((item) => ["--no-extensions", "--extension", "--no-skills", "--no-prompt-templates", "--no-context-files"].every((flag) => item.args.includes(flag)))).toBeTrue();
		expect(JSON.stringify(fastSpawns)).not.toMatch(/"properties"|traditional task-driven|event-driven AI agent loops/);
		expect(counters.images.at(-1)).toMatchObject({ model: REAL_IMAGE_MODEL, qualityTier: "draft" });
		currentStage = "immutable_assets";
		if (!hasProviderBoundVisualTerms(counters.images.at(-1)?.prompt)) {
			failure = classifyRealE2EFailure({ code: "STRUCTURED_OUTPUT_INVALID", stage: "immutable_assets", modelId: config.fastModel, provider: "vllm-local" });
			throw new Error("Provider-bound image prompt failed the closed acceptance contract");
		}
		currentStage = "lifecycle";
		expect(counters.loads).toEqual(counters.unloads);
		client.assertLifecycleScope();

		currentStage = "immutable_assets";
		const runDirectory = path.join(stateRoot, "runs", full.runId!);
		const plan = await json<AuthoringResult>(path.join(runDirectory, "plan", "presentation-r001.json"));
		expect(plan.presentation.slides).toHaveLength(3);
		assertCompiledInvariants(plan);
		expect(plan.assetRequests).toHaveLength(1);
		const requestedAsset = plan.assetRequests[0]!;
		if (
			!/\babstract\b/i.test(requestedAsset.purpose)
			|| !hasProviderBoundVisualTerms(requestedAsset.prompt)
			|| !requestedAsset.negativePrompt
			|| ![/\bletters?\b/i, /\blogos?\b/i, /\bwatermarks?\b/i, /\bui\s+text\b/i].every((pattern) => pattern.test(requestedAsset.negativePrompt!))
		) {
			failure = classifyRealE2EFailure({ code: "STRUCTURED_OUTPUT_INVALID", stage: "immutable_assets", modelId: config.fastModel, provider: "vllm-local" });
			throw new Error("Asset semantics failed the closed acceptance contract");
		}
		expect(requestedAsset).toMatchObject({ kind: "image", qualityTier: "draft", dimensions: { width: 1024, height: 576 } });
		const boundSlides = plan.presentation.slides.filter((slide) => slide.visualAssetIds.includes(requestedAsset.id));
		expect(boundSlides).toHaveLength(1);
		expect(boundSlides[0]?.layout).toBe("image-focus");
		expect(plan.presentation.slides.flatMap((slide) => slide.visualAssetIds)).toEqual([requestedAsset.id]);
		const supportedClaims = plan.claims.filter((claim) => claim.disposition === "supported");
		expect(supportedClaims.length).toBeGreaterThan(0);
		expect(supportedClaims.every((claim) => claim.evidenceIds.length > 0)).toBeTrue();
		expect(plan.claims.filter((claim) => claim.disposition !== "supported").every((claim) => claim.evidenceIds.length === 0)).toBeTrue();

		const assetsManifest = await json<{ requests: AuthoringResult["assetRequests"]; outputs: Array<{ requestId: string; asset: { sha256: string; modelId: string; provider: string; seed?: number; requestHash: string; promptHash?: string; sourceAssetHashes: string[]; generationSeconds: number }; path: string }> }>(path.join(runDirectory, "plan", "assets-r001.json"));
		expect(assetsManifest.requests).toEqual(plan.assetRequests);
		expect(assetsManifest.outputs).toHaveLength(1);
		expect(assetsManifest.outputs[0]).toMatchObject({ requestId: requestedAsset.id, asset: { modelId: REAL_IMAGE_MODEL, provider: "lemonade", seed: requestedAsset.seed, sourceAssetHashes: [] } });
		expect(assetsManifest.outputs[0]?.asset.requestHash).toMatch(/^[0-9a-f]{64}$/);
		expect(assetsManifest.outputs[0]?.asset.promptHash).toMatch(/^[0-9a-f]{64}$/);
		expect(assetsManifest.outputs[0]?.asset.generationSeconds).toBeGreaterThanOrEqual(0);
		expect(await hashFile(assetsManifest.outputs[0]!.path)).toBe(assetsManifest.outputs[0]!.asset.sha256);

		currentStage = "pptx";
		const artifacts = full.value!.artifacts;
		assertArtifactRoles(artifacts);
		for (const artifact of artifacts) expect(await fileProof(artifact.path)).toMatchObject({ sha256: artifact.sha256, bytes: artifact.bytes, mode: 0o600 });
		const pptx = oneArtifact(artifacts, "editable-presentation");
		const pdf = oneArtifact(artifacts, "presentation-pdf");
		const slides = artifacts.filter((item) => item.role === "slide-raster");
		const contactSheet = oneArtifact(artifacts, "contact-sheet");
		expect(slides).toHaveLength(3);
		expect((await readFile(pdf.path)).subarray(0, 5).toString("ascii")).toBe("%PDF-");
		for (const slide of slides) expect((await readFile(slide.path)).subarray(0, 8).toString("hex")).toBe("89504e470d0a1a0a");
		expect(await readFile(contactSheet.path, "utf8")).toContain("<svg");
		const documentResult = await json<{ qaMode: string; slidePaths: string[]; pageTexts: string[]; visualQa: { accepted: boolean; checks: Record<string, boolean | number | string> }; artifacts: { pdf: { sha256: string }; slides: Array<{ sha256: string }>; contactSheet: { sha256: string } } }>(path.join(runDirectory, "render", "r001", "document-result.json"));
		expect(documentResult).toMatchObject({ qaMode: "real", visualQa: { accepted: true, checks: { qaMode: "real", realQaPerformed: true } } });
		expect(documentResult.slidePaths).toHaveLength(3);
		expect(documentResult.pageTexts).toHaveLength(3);
		expect(documentResult.artifacts.slides).toHaveLength(3);
		for (const [executable, expected] of [[config.libreOfficeBin, 1], [config.pdfinfoBin, 1], [config.pdftoppmBin, 1], [config.pdftotextBin, 3]] as const) {
			expect(successfulCommandCount(productionFullCommands, executable), `unexpected successful ${executable} production command count`).toBe(expected);
		}

		const zipEntries = (await runCommand(runner, "unzip", ["-Z1", pptx.path])).trim().split("\n").filter(Boolean);
		expect(zipEntries.filter((entry) => /^ppt\/slides\/slide\d+\.xml$/.test(entry))).toHaveLength(3);
		expect(zipEntries.filter((entry) => /^ppt\/notesSlides\/notesSlide\d+\.xml$/.test(entry))).toHaveLength(3);
		const mediaEntries = zipEntries.filter((entry) => entry.startsWith("ppt/media/"));
		expect(mediaEntries.length).toBeGreaterThanOrEqual(1);
		const embeddedHashes = await Promise.all(mediaEntries.map(async (entry) => hashBytes(await unzipBytes(pptx.path, entry))));
		expect(embeddedHashes).toContain(assetsManifest.outputs[0]!.asset.sha256);
		const slideXml = await Promise.all(zipEntries.filter((entry) => /^ppt\/slides\/slide\d+\.xml$/.test(entry)).map((entry) => runCommand(runner, "unzip", ["-p", pptx.path, entry])));
		expect(slideXml.join("\n")).toContain("<a:t>");
		const relationshipXml = await Promise.all(zipEntries.filter((entry) => /^ppt\/slides\/_rels\/slide\d+\.xml\.rels$/.test(entry)).map((entry) => runCommand(runner, "unzip", ["-p", pptx.path, entry])));
		expect(relationshipXml.some((xml) => /Target="\.\.\/media\//.test(xml))).toBeTrue();
		const pptxResult = await json<{ layoutPlan: { slides: Array<{ objects: Array<{ kind: string }> }> } }>(path.join(runDirectory, "render", "r001", "pptx-result.json"));
		expect(pptxResult.layoutPlan.slides.flatMap((slide) => slide.objects).some((object) => object.kind === "image")).toBeTrue();

		currentStage = "package";
		const finalManifestPath = path.join(runDirectory, "final", "manifest-r001.json");
		const finalManifest = await json<{ artifacts: ArtifactRecord[]; qa: { accepted: boolean }; review: { verdict: string; claimVerdicts: Record<string, string> }; claims: { records: AuthoringResult["claims"] }; evidence: { records: unknown[] }; stageRecords: Array<{ stage: string; path: string; sha256: string }> }>(finalManifestPath);
		expect(finalManifest.qa.accepted).toBeTrue();
		expect(finalManifest.review.verdict).toBe("accept");
		for (const claim of plan.claims) expect(finalManifest.review.claimVerdicts[claim.id]).toBe("accept");
		expect(finalManifest.evidence.records.length).toBeGreaterThan(0);
		expect(finalManifest.claims.records).toEqual(plan.claims);
		expect(finalManifest.stageRecords).toHaveLength(12);
		expect(finalManifest.stageRecords.map((item) => item.stage)).toEqual(PRESENTATION_STAGES.slice(0, -1));
		for (const binding of finalManifest.stageRecords) expect(await hashFile(binding.path)).toBe(binding.sha256);
		for (const artifact of finalManifest.artifacts) expect(await hashFile(artifact.path)).toBe(artifact.sha256);
		for (const stage of PRESENTATION_STAGES) await assertCompletedStage(runDirectory, stage);
		const packageStage = await json<StageRecord>(stagePath(runDirectory, "package"));
		expect(packageStage.outputs).toHaveLength(1);
		expect(packageStage.outputs[0]).toMatchObject({ path: finalManifestPath, sha256: await hashFile(finalManifestPath) });
		const fullNarrative = await json<StageRecord>(stagePath(runDirectory, "narrative"));
		expect(fullNarrative.attempts[0]).toMatchObject({ status: "completed", provider: "vllm-local", modelId: REAL_FAST_MODEL });
		expect(fullNarrative.templateVersions).toEqual([PRESENTATION_DRAFT_TEMPLATE_VERSION, "pi-json-object-v2", PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]);
		const fullReviewStage = await json<StageRecord>(stagePath(runDirectory, "claim_review"));
		expect(fullReviewStage.attempts[0]).toMatchObject({ status: "completed", modelId: REAL_DEEP_MODEL });

		currentStage = "package";
		const beforeStatus = await snapshotFileState(stateRoot);
		const ledgerBeforeStatus = await readFile(config.ledgerPath);
		const runBeforeStatus = beforeStatus[path.join("runs", full.runId!, "run.json")]!;
		const operationsBeforeStatus = operationCounts(counters);
		const status = await coordinator.status(full.runId!, true, 500);
		expect(status.value?.progress).toEqual({ completedStages: 13, totalStages: 13 });
		expect(await snapshotFileState(stateRoot)).toEqual(beforeStatus);
		expect(await readFile(config.ledgerPath)).toEqual(ledgerBeforeStatus);
		expect((await snapshotFileState(stateRoot))[path.join("runs", full.runId!, "run.json")]).toEqual(runBeforeStatus);
		expect(operationDelta(operationsBeforeStatus, operationCounts(counters))).toEqual(zeroOperationDelta());
		currentStage = "lifecycle";
		await assertExactLoadedBaseline(client, baselineLoaded);
		currentStage = "package";
		const events = status.value?.events as MediaLedgerEvent[];
		assertEventPairs(events, PRESENTATION_STAGES);
		expect(events.find((event) => event.type === "media.route.decided")?.details).toMatchObject({ modelId: REAL_FAST_MODEL, provider: "vllm-local" });
		const fullProviderDetails = events.find((event) => event.type === "media.provider.response" && event.stage === "narrative")?.details;
		const fullProviderBefore = JSON.stringify(fullProviderDetails);
		expect(fullProviderDetails?.modelId).toBe(REAL_FAST_MODEL);
		expect(fullProviderDetails?.provider).toBe("vllm-local");
		expect(fullProviderDetails?.parserVersion).toBe("pi-json-object-v2");
		expect(fullProviderDetails?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(fullProviderDetails?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(fullProviderDetails?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(fullProviderDetails?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(fullProviderDetails?.constraintApplied).toBeTrue();
		expect(String(fullProviderDetails?.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(fullProviderDetails?.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(fullProviderDetails?.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(fullProviderDetails)).toBe(fullProviderBefore);
		const fullAcceptedDetails = events.find((event) => event.type === "media.structured_output.accepted" && event.stage === "narrative")?.details;
		const fullAcceptedBefore = JSON.stringify(fullAcceptedDetails);
		expect(fullAcceptedDetails?.modelId).toBe(REAL_FAST_MODEL);
		expect(fullAcceptedDetails?.provider).toBe("vllm-local");
		expect(fullAcceptedDetails?.parserVersion).toBe("pi-json-object-v2");
		expect(fullAcceptedDetails?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(fullAcceptedDetails?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(fullAcceptedDetails?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(fullAcceptedDetails?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(fullAcceptedDetails?.constraintApplied).toBeTrue();
		expect(String(fullAcceptedDetails?.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(fullAcceptedDetails?.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(fullAcceptedDetails?.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(fullAcceptedDetails)).toBe(fullAcceptedBefore);
		expect(events.find((event) => event.type === "media.asset.generated")?.details).toMatchObject({ modelId: REAL_IMAGE_MODEL, validated: true });
		const stageTimings = await readStageTimings(runDirectory);
		expect(Object.keys(stageTimings)).toEqual([...PRESENTATION_STAGES]);
		expect(Object.values(stageTimings).every((duration) => duration >= 0)).toBeTrue();

		currentStage = "idempotency";
		const beforeReuseOperations = operationCounts(counters);
		const beforeReuseFiles = await snapshotFileState(stateRoot);
		const reused = await coordinator.presentationBuild(fullRequest);
		if (!reused.ok) {
			failure = classifyRealE2EFailure({ ...reused.errors[0], modelId: config.fastModel, provider: "vllm-local" }, "IDEMPOTENCY");
			throw new Error("Idempotent reuse failed");
		}
		expect(reused.runId).toBe(full.runId);
		expect(reused.value?.artifacts).toEqual(full.value?.artifacts);
		expect(operationDelta(beforeReuseOperations, operationCounts(counters))).toEqual(zeroOperationDelta());
		expect(await snapshotFileState(stateRoot)).toEqual(beforeReuseFiles);
		currentStage = "lifecycle";
		await assertExactLoadedBaseline(client, baselineLoaded);
		currentStage = "idempotency";

		expect(counters.policyActions).not.toContain("publish_artifact");
		const allLedgerEvents = (await readFile(config.ledgerPath, "utf8")).trim().split("\n").filter(Boolean).map((line) => JSON.parse(line) as MediaLedgerEvent);
		expect(allLedgerEvents.every((event) => event.workflow === "presentation")).toBeTrue();
		expect(new Set(allLedgerEvents.map((event) => event.runId))).toEqual(new Set([dry.runId!, full.runId!]));
		expect(await fileProof(sourcePath)).toEqual(sourceBefore);
		expect(await fileProof(repositorySource)).toEqual(repositorySourceBefore);
		await assertPrivateInputTree(parent, sourceRoot, sourcePath);
		await assertPrivateStateTree(stateRoot);
		currentStage = "lifecycle";
		await assertExactLoadedBaseline(client, baselineLoaded);
		client.assertLifecycleScope();

		success = true;
		Object.assign(summary, {
			success: true,
			baselineLoaded: client.baselineModels(),
			pinnedLoaded: client.pinnedModels(),
			capabilities: { fast: "available", deep: capabilities.records.find((item) => item.kind === "llm.deep")?.lifecycle, image: capabilities.records.find((item) => item.kind === "image.generate" && item.modelId === REAL_IMAGE_MODEL)?.lifecycle },
			runs: { dryRunId: dry.runId, fullRunId: full.runId, revision: full.value?.revision, fullDurationMs },
			stageTimingsMs: stageTimings,
			operationCounts: operationCounts(counters),
			commands: counters.commands,
			result: { slides: slides.length, review: full.value?.review?.verdict, qaAccepted: full.value?.qa?.accepted, artifacts: full.value?.artifacts.map((item) => ({ role: item.role, sha256: item.sha256, bytes: item.bytes })) },
			lifecycleProofScope: "Explicit Lemonade client lifecycle calls plus before/after server health snapshots; Pi deep-child internal server behavior is observed through health, not intercepted.",
		});
	} catch (error) {
		failure ??= classifyRealE2EFailure({
			code: error instanceof MediaFailure ? error.code : "CHECK_FAILED",
			stage: currentStage,
			...(currentCheck ? { checkId: currentCheck } : {}),
		}, currentStage === "preflight" ? "PREFLIGHT_ENVIRONMENT" : currentStage === "idempotency" ? "IDEMPOTENCY" : "DURABILITY_OR_SECURITY");
		Object.assign(summary, {
			success: false,
			failure,
			operationCounts: operationCounts(counters),
			...(safeConfiguration ? { configuration: safeConfiguration } : {}),
		});
	} finally {
		let lifecycleOk = true;
		let lifecycleFailure: SafeFailureClassification | undefined;
		if (client) {
			try {
				client.assertLifecycleScope();
				if (baselineLoaded) await assertExactLoadedBaseline(client, baselineLoaded);
			} catch (error) {
				lifecycleOk = false;
				lifecycleFailure = classifyRealE2EFailure({ code: error instanceof MediaFailure ? error.code : "CHECK_FAILED", stage: "lifecycle" }, "DURABILITY_OR_SECURITY");
			}
		}
		const outcomeOk = success && failure === undefined && lifecycleOk;
		Object.assign(summary, {
			success: outcomeOk,
			finishedAt: new Date().toISOString(),
			durationMs: Date.now() - suiteStarted,
			operationCounts: operationCounts(counters),
			...(safeConfiguration ? { configuration: safeConfiguration } : {}),
			...(lifecycleFailure ? { lifecycleFailure } : {}),
		});
		let summaryOk = parent !== undefined;
		if (parent) {
			try {
				await writeScrubbedSummary(parent, summary);
			} catch {
				summaryOk = false;
			}
		}
		const finalEnv = runEnv ?? process.env;
		const retentionRequested = outcomeOk ? finalEnv.MEDIA_REAL_E2E_KEEP_SUCCESS === "1" : finalEnv.MEDIA_REAL_E2E_KEEP_FAILURES === "1";
		const cleanupEnv = !summaryOk && retentionRequested
			? { ...finalEnv, MEDIA_REAL_E2E_KEEP_FAILURES: "0", MEDIA_REAL_E2E_KEEP_SUCCESS: "0" }
			: finalEnv;
		let cleanupOk = true;
		let survivingPrivateRoot: string | undefined;
		if (parent) {
			try {
				await cleanupOrRetainRealE2ERoot(parent, outcomeOk, cleanupEnv);
			} catch {
				cleanupOk = false;
				await rm(parent, { recursive: true, force: true }).catch(() => undefined);
				if (await stat(parent).then(() => true, () => false)) survivingPrivateRoot = parent;
			}
		}
		if (!outcomeOk || !summaryOk || !cleanupOk) {
			throw new Error(`MEDIA_REAL_E2E_FAILED ${JSON.stringify({
				primaryFailure: failure ?? null,
				lifecycleFailure: lifecycleFailure ?? null,
				lifecycleOk,
				summaryOk,
				cleanupOk,
				...(survivingPrivateRoot ? { survivingPrivateRoot } : {}),
			})}`);
		}
	}
}, 1_800_000);

async function workflowFailure(coordinator: MediaCoordinator, result: ToolEnvelope<PresentationBuildResult>, fallbackModel: string, fallbackProvider: string): Promise<SafeFailureClassification> {
	const status = result.runId ? await coordinator.status(result.runId, false) : undefined;
	const diagnostic = status?.value?.lastFailure as { modelId?: string; provider?: string } | null | undefined;
	return classifyRealE2EFailure({
		...result.errors[0],
		modelId: diagnostic?.modelId ?? fallbackModel,
		provider: diagnostic?.provider ?? fallbackProvider,
	});
}

function stagePath(runDirectory: string, stage: string): string {
	return path.join(runDirectory, "stages", "r001", stage, "record.json");
}

async function assertCompletedStage(runDirectory: string, stage: string): Promise<void> {
	const record = await json<StageRecord>(stagePath(runDirectory, stage));
	expect(record).toMatchObject({ schemaVersion: 1, workflow: "presentation", revision: 1, stage, state: "completed", validatorAccepted: true, validatorVersion: "media-validator-v2" });
	expect(record.attempts).toHaveLength(1);
	expect(record.attempts.every((attempt) => attempt.status === "completed")).toBeTrue();
	expect(record.outputs).toHaveLength(record.outputHashes.length);
	for (const output of record.outputs) expect(await fileProof(output.path)).toMatchObject({ sha256: output.sha256, bytes: output.bytes });
}

function assertEventPairs(events: MediaLedgerEvent[], stages: readonly string[]): void {
	for (const stage of stages) {
		expect(events.filter((event) => event.type === "media.stage.started" && event.stage === stage)).toHaveLength(1);
		expect(events.filter((event) => event.type === "media.stage.completed" && event.stage === stage)).toHaveLength(1);
	}
}

async function readStageTimings(runDirectory: string): Promise<Record<string, number>> {
	const timings: Record<string, number> = {};
	for (const stage of PRESENTATION_STAGES) {
		const record = await json<StageRecord>(stagePath(runDirectory, stage));
		timings[stage] = new Date(record.finishedAt).getTime() - new Date(record.startedAt).getTime();
	}
	return timings;
}

function assertArtifactRoles(artifacts: ArtifactRecord[]): void {
	const expected = {
		"editable-presentation": 1,
		"presentation-pdf": 1,
		"slide-raster": 3,
		"contact-sheet": 1,
		"generated-visual": 1,
		"asset-provenance": 1,
		"claims-manifest": 1,
		"evidence-manifest": 1,
		"qa-report": 3,
		"presentation-contract": 1,
		manifest: 1,
	};
	expect(artifacts).toHaveLength(15);
	expect(Object.fromEntries(Object.keys(expected).map((role) => [role, artifacts.filter((item) => item.role === role).length]))).toEqual(expected);
	const paths = artifacts.map((item) => item.path);
	expect(new Set(paths).size).toBe(paths.length);
}

function oneArtifact(artifacts: ArtifactRecord[], role: string): ArtifactRecord {
	const matches = artifacts.filter((item) => item.role === role);
	expect(matches, `expected exactly one ${role}`).toHaveLength(1);
	return matches[0]!;
}

async function fileProof(filePath: string): Promise<{ sha256: string; bytes: number; mode: number; mtimeNs: string }> {
	const details = await stat(filePath, { bigint: true });
	return { sha256: await hashFile(filePath), bytes: Number(details.size), mode: Number(details.mode & 0o777n), mtimeNs: String(details.mtimeNs) };
}

async function json<T>(filePath: string): Promise<T> {
	return JSON.parse(await readFile(filePath, "utf8")) as T;
}

function modelArgument(args: string[]): string | undefined {
	const index = args.indexOf("--model");
	return index >= 0 ? args[index + 1] : undefined;
}

async function runCommand(runner: CommandRunner, executable: string, args: string[]): Promise<string> {
	const result = await runner.run(executable, args, { timeoutMs: 30_000, maxBytes: 8 * 1024 * 1024 });
	if (result.exitCode !== 0) throw new Error(`${executable} failed`);
	return result.stdout;
}

async function assertExactLoadedBaseline(client: GuardedInstrumentedLemonadeClient, baseline: string[]): Promise<void> {
	const loaded = (await client.health()).all_models_loaded.map((item) => item.model_name).sort();
	expect(loaded).toEqual(baseline);
}

function zeroOperationDelta(): Record<string, number> {
	return {
		health: 0,
		models: 0,
		systemInfo: 0,
		systemStats: 0,
		load: 0,
		unload: 0,
		pull: 0,
		image: 0,
		upscale: 0,
		author: 0,
		review: 0,
		pptxRender: 0,
		structuralQa: 0,
		documentRender: 0,
		piSpawn: 0,
		command: 0,
	};
}

function successfulCommandCount(commands: Array<{ executable: string; exitCode: number | null }>, executable: string): number {
	return commands.filter((command) => path.basename(command.executable) === path.basename(executable) && command.exitCode === 0).length;
}

function hasProviderBoundVisualTerms(value: string | undefined): value is string {
	if (!value || !/\b(?:no|not|without|avoid|exclude|prohibit)\b/i.test(value)) return false;
	return [/\babstract\b/i, /\bletters?\b/i, /\blogos?\b/i, /\bwatermarks?\b/i, /\bui\s+text\b/i].every((pattern) => pattern.test(value));
}

function assertCompiledInvariants(authoring: AuthoringResult): void {
	const claims = new Map(authoring.claims.map((claim) => [claim.id, claim]));
	const assets = new Map(authoring.assetRequests.map((asset) => [asset.id, asset]));
	for (const claim of authoring.claims) {
		const inverse = authoring.presentation.slides
			.filter((slide) => slide.claimIds.includes(claim.id))
			.map((slide) => ({ artifact: "presentation", location: slide.id }));
		expect(claim.usedIn).toEqual(inverse);
	}
	for (const slide of authoring.presentation.slides) {
		expect(slide.claimIds.length).toBeGreaterThan(0);
		const evidenceIds: string[] = [];
		for (const claimId of slide.claimIds) {
			const claim = claims.get(claimId);
			expect(claim).toBeDefined();
			for (const evidenceId of claim?.evidenceIds ?? []) if (!evidenceIds.includes(evidenceId)) evidenceIds.push(evidenceId);
		}
		expect(slide.sourceFootnotes).toEqual(evidenceIds);
		for (const evidenceId of evidenceIds) expect(slide.speakerNotes.includes(evidenceId)).toBeTrue();
		for (const assetId of slide.visualAssetIds) expect(assets.has(assetId)).toBeTrue();
	}
	for (const asset of authoring.assetRequests) expect(authoring.presentation.slides.some((slide) => slide.visualAssetIds.includes(asset.id))).toBeTrue();
}

async function assertCompiledPlanBeforeProviderImage(stateRoot: string, imageRequest: Readonly<ImageGenerationRequest>): Promise<void> {
	const runsRoot = path.join(stateRoot, "runs");
	const candidates: Array<{ plan: AuthoringResult; evidence: EvidenceRecord[] }> = [];
	for (const entry of await readdir(runsRoot, { withFileTypes: true })) {
		if (!entry.isDirectory()) continue;
		const runDirectory = path.join(runsRoot, entry.name);
		const plan = await json<AuthoringResult>(path.join(runDirectory, "plan", "presentation-r001.json")).catch(() => undefined);
		if (!plan || !plan.assetRequests.some((asset) => asset.prompt === imageRequest.prompt && asset.seed === imageRequest.seed)) continue;
		const records = await json<EvidenceRecord[]>(path.join(runDirectory, "evidence", "index-r001.json"));
		candidates.push({ plan, evidence: records });
	}
	expect(candidates, "compiled provider-bound plan must exist before image generation").toHaveLength(1);
	const { plan, evidence } = candidates[0]!;
	assertCompiledInvariants(plan);
	expect(plan.assetRequests).toHaveLength(1);
	const asset = plan.assetRequests[0]!;
	expect(asset).toMatchObject({
		kind: "image",
		prompt: imageRequest.prompt,
		negativePrompt: "letters, logos, watermarks, UI text",
		dimensions: { width: imageRequest.width, height: imageRequest.height },
		qualityTier: imageRequest.qualityTier,
		seed: imageRequest.seed,
	});
	expect(asset.dimensions).toEqual({ width: 1024, height: 576 });
	expect(asset.qualityTier).toBe("draft");
	const boundSlides = plan.presentation.slides.filter((slide) => slide.visualAssetIds.includes(asset.id));
	expect(boundSlides).toHaveLength(1);
	expect(boundSlides[0]!.layout).toBe("image-focus");
	const evidenceById = new Map(evidence.map((record) => [record.id, record]));
	const supportedClaims = plan.claims.filter((claim) => claim.disposition === "supported");
	expect(supportedClaims.length).toBeGreaterThan(0);
	for (const claim of supportedClaims) {
		expect(claim.evidenceIds).toHaveLength(1);
		expect(evidenceById.get(claim.evidenceIds[0]!)?.extractedFacts.includes(claim.text)).toBeTrue();
	}
	for (const claim of plan.claims.filter((candidate) => candidate.disposition !== "supported")) expect(claim.evidenceIds).toEqual([]);
}

async function assertPrivateInputTree(parent: string, sourceRoot: string, sourcePath: string): Promise<void> {
	for (const directory of [parent, sourceRoot]) {
		const details = await lstat(directory);
		expect(details.isSymbolicLink()).toBeFalse();
		expect(details.isDirectory()).toBeTrue();
		expect(details.mode & 0o777).toBe(0o700);
	}
	const source = await lstat(sourcePath);
	expect(source.isSymbolicLink()).toBeFalse();
	expect(source.isFile()).toBeTrue();
	expect(source.mode & 0o777).toBe(0o400);
}

async function unzipBytes(zipPath: string, entry: string): Promise<Uint8Array> {
	const child = Bun.spawn(["unzip", "-p", zipPath, entry], { stdout: "pipe", stderr: "pipe" });
	const [bytes, exitCode] = await Promise.all([new Response(child.stdout).arrayBuffer(), child.exited]);
	if (exitCode !== 0) throw new Error("unzip binary extraction failed");
	return new Uint8Array(bytes);
}

function hashBytes(value: Uint8Array): string {
	const hasher = new Bun.CryptoHasher("sha256");
	hasher.update(value);
	return hasher.digest("hex");
}
