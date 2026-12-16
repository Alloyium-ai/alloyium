import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, stat } from "node:fs/promises";
import * as path from "node:path";
import type { ImageAssetProvider } from "./asset-provider.ts";
import type { CapabilityRegistry } from "./capability-registry.ts";
import { CoordinatorLockManager, WriterClaimManager, type CoordinatorLockHandle, type WriterClaimHandle } from "./claims.ts";
import type { MediaConfig } from "./config.ts";
import { ensurePrivateDir, fileExists, readJson, resolveInputPath, writePrivateCanonicalJson, writePrivateJson } from "./files.ts";
import { usesNativePresentationConstraint, type AuthorRoute, type PresentationAuthor } from "./pi-author.ts";
import { canonicalJson, IdempotencyStore, sha256, sha256File, stageKey } from "./idempotency.ts";
import type { MediaLedger } from "./ledger.ts";
import type { ModelLeaseManager } from "./model-leases.ts";
import type { MediaPolicy } from "./policy.ts";
import { assertPresentationContract, PRESENTATION_SCHEMA_VERSION, PRESENTATION_TEMPLATE_VERSION, validateEvidenceBindings } from "./presentation/contracts.ts";
import { PRESENTATION_RESPONSE_CONSTRAINT_VERSION } from "./presentation/authoring-json-schema.ts";
import { buildPresentationConstraintDocument } from "./presentation/authoring-constraint.ts";
import {
	buildPresentationEvidenceCatalog,
	compilePresentationDraft,
	PresentationDraftCompilationFailure,
	PRESENTATION_AUTHORING_COMPILER_VERSION,
	PRESENTATION_AUTHORING_DRAFT_VERSION,
	PRESENTATION_DRAFT_TEMPLATE_VERSION,
} from "./presentation/authoring-draft.ts";
import type { DocumentRenderer, DocumentRenderResult } from "./presentation/document-renderer.ts";
import type { NativePptxRenderer, PptxRenderResult } from "./presentation/pptx-renderer.ts";
import { MediaScheduler } from "./scheduler.ts";
import { snapshotSource, verifySourceSnapshot, type SourceSnapshotRecord } from "./source-snapshot.ts";
import { STRUCTURED_OUTPUT_PARSER_VERSION } from "./structured-output.ts";
import type {
	ArtifactRecord,
	AssetGenerateRequest,
	AssetRequest,
	AuthoringResult,
	ContentClaim,
	EvidenceRecord,
	FailureDiagnosticSummary,
	GeneratedAsset,
	NormalizedBrief,
	PresentationBuildRequest,
	PresentationBuildResult,
	PresentationStage,
	PrivateFailureDiagnostic,
	ProviderFailureDiagnostic,
	QaReport,
	ReviewReport,
	RunRecord,
	RunState,
	StageRecord,
	StructuredOutputMetadata,
	ToolEnvelope,
	WorkflowType,
} from "./types.ts";
import { MediaFailure, toMediaError } from "./types.ts";

export const PRESENTATION_STAGES: readonly PresentationStage[] = [
	"brief", "evidence", "narrative", "storyboard", "slide_contract", "immutable_assets", "pptx", "pdf", "slide_rasters", "structural_qa", "visual_qa", "claim_review", "package",
];
const ACTIVE = new Set<RunState>(["created", "claimed", "contracted", "evidence_ready", "planned", "generating", "authored", "rendering", "validating", "reviewing"]);
const VALIDATOR_VERSION = "media-validator-v2";
const RENDERER_VERSION = "native-pptx-document-v2";

export interface CoordinatorDependencies {
	config: MediaConfig;
	registry: CapabilityRegistry;
	policy: MediaPolicy;
	ledger: MediaLedger;
	leases: ModelLeaseManager;
	author: PresentationAuthor;
	pptx: NativePptxRenderer;
	documents: DocumentRenderer;
	assets: ImageAssetProvider;
	claims?: WriterClaimManager;
	coordinatorLocks?: CoordinatorLockManager;
	scheduler?: MediaScheduler;
	interruptAfter?: string;
}

interface StageBuild<T> {
	value: T;
	outputs: string[];
	accepted?: boolean;
	provider?: string;
	modelId?: string;
	structuredOutput?: StructuredOutputMetadata;
}

interface StageDefinition {
	stage: PresentationStage | "asset";
	keyInputs: unknown;
	inputHashes: string[];
	dependencies: string[];
	modelIds?: string[];
	templateVersions?: string[];
	rendererVersions?: string[];
	provider?: string;
}

interface AuthoredCache {
	result: AuthoringResult;
	modelId: string;
	provider: string;
	routeReasons: string[];
	structuredOutput?: StructuredOutputMetadata;
	draft?: { path: string; sha256: string; wireVersion: string; compilerVersion: string };
}

interface PresentationAssetManifest {
	requests: AssetRequest[];
	outputs: Array<{ requestId: string; asset: GeneratedAsset; path: string }>;
}

interface InputIndex {
	schemaVersion: 1;
	runId: string;
	revision: number;
	sources: SourceSnapshotRecord[];
}

interface FinalPresentationManifest {
	schemaVersion: 1;
	runId: string;
	revision: number;
	inputHash: string;
	writerNonce: string;
	evidence: { path: string; sha256: string; records: EvidenceRecord[] };
	claims: { path: string; sha256: string; records: ContentClaim[] };
	artifacts: ArtifactRecord[];
	qa: QaReport;
	review: ReviewReport;
	stageRecords: Array<{ stage: string; path: string; sha256: string }>;
}

interface FinalAssetManifest {
	schemaVersion: 1;
	runId: string;
	revision: number;
	inputHash: string;
	asset: GeneratedAsset;
	path: string;
	artifact: ArtifactRecord;
}

export class MediaCoordinator {
	private readonly active = new Map<string, AbortController>();
	private readonly idempotency: IdempotencyStore;
	private readonly claims: WriterClaimManager;
	private readonly coordinatorLocks: CoordinatorLockManager;
	private readonly scheduler: MediaScheduler;

	constructor(private readonly dependencies: CoordinatorDependencies) {
		this.idempotency = new IdempotencyStore(path.join(dependencies.config.workspaceRoot, "idempotency"));
		this.claims = dependencies.claims ?? new WriterClaimManager();
		this.coordinatorLocks = dependencies.coordinatorLocks ?? new CoordinatorLockManager();
		this.scheduler = dependencies.scheduler ?? new MediaScheduler(dependencies.config);
	}

	async presentationBuild(request: PresentationBuildRequest, externalSignal?: AbortSignal): Promise<ToolEnvelope<PresentationBuildResult>> {
		let runId: string | undefined;
		try {
			await this.initializeRoot();
			const normalized = normalizePresentationRequest(request);
			const requestHash = presentationInputHash(normalized);
			const resolution = await this.idempotency.resolve("presentation", normalized.idempotencyKey, requestHash, randomUUID);
			runId = resolution.runId;
			if (resolution.existing) {
				const existing = await this.readRun(runId);
				if (existing.state === "completed" && await this.verifyCompletedPresentation(existing)) return this.ok(runId, buildResult(existing, await this.readClaims(runId)));
				if (existing.state === "completed") await this.invalidateFrom(runId, existing.revision, "package");
				return this.resumePresentation(runId, false, undefined, undefined, externalSignal);
			}
			return this.executePresentation(await this.createRun(runId, "presentation", requestHash, normalized), false, externalSignal);
		} catch (error) {
			return this.failure(runId, error, "presentation");
		}
	}

	async resume(runId: string, newRevision = false, repairInstructions?: string, fromStage?: string, externalSignal?: AbortSignal): Promise<ToolEnvelope<unknown>> {
		try {
			const record = await this.readRun(runId);
			if (record.workflow === "asset") {
				if (newRevision || repairInstructions || fromStage) throw new MediaFailure("INVALID_INPUT", "resume", "Asset workflows resume the same immutable request and do not accept revision or stage options");
				return this.executeAsset(record, externalSignal);
			}
			return this.resumePresentation(runId, newRevision, repairInstructions, fromStage, externalSignal);
		} catch (error) {
			return this.failure(runId, error, "resume");
		}
	}

	async resumePresentation(runId: string, newRevision = false, repairInstructions?: string, fromStage?: string, externalSignal?: AbortSignal): Promise<ToolEnvelope<PresentationBuildResult>> {
		try {
			const record = await this.readRun(runId);
			if (record.workflow !== "presentation") throw new MediaFailure("INVALID_INPUT", "resume", "Run is not a presentation workflow");
			if (repairInstructions && !newRevision) throw new MediaFailure("INVALID_INPUT", "resume", "repairInstructions requires newRevision=true");
			if (newRevision) {
				record.revision += 1;
				record.state = "created";
				record.artifacts = [];
				delete record.qa;
				delete record.review;
				delete record.writerNonce;
				delete record.semanticCommitted;
				delete record.semanticWriterInvoked;
				delete record.lastFailure;
				delete record.resolvedRoute;
				record.errors = [];
				record.cacheHits = [];
				record.resumable = true;
				if (repairInstructions) {
					const request = record.request as PresentationBuildRequest;
					record.request = { ...request, brief: `${request.brief}\n\nExplicit repair instructions: ${repairInstructions}` };
				}
				record.inputHash = presentationInputHash(record.request as PresentationBuildRequest);
			} else {
				if (!fromStage && record.state === "completed" && await this.verifyCompletedPresentation(record)) return this.ok(runId, buildResult(record, await this.readClaims(runId)));
				const invoked = Boolean(record.semanticWriterInvoked);
				const narrativeCommitted = await this.isAnyStageValid(record, "narrative");
				const contractCommitted = await this.isAnyStageValid(record, "slide_contract");
				if (invoked && !narrativeCommitted && !contractCommitted) throw new MediaFailure("CLAIM_CONFLICT", "resume", "A prior semantic writer did not commit a reusable result; resume with newRevision=true");
			}
			if (fromStage) {
				const index = PRESENTATION_STAGES.indexOf(fromStage as PresentationStage);
				if (index < 0) throw new MediaFailure("INVALID_INPUT", "resume", `Unknown presentation stage: ${fromStage}`);
				if (!newRevision && index <= PRESENTATION_STAGES.indexOf("narrative")) throw new MediaFailure("INVALID_INPUT", "resume", "Invalidating semantic authoring requires newRevision=true");
				await this.invalidateFrom(runId, record.revision, fromStage);
			}
			record.state = "created";
			record.resumable = true;
			record.cacheHits = [];
			await this.saveRun(record);
			return this.executePresentation(record, true, externalSignal);
		} catch (error) {
			return this.failure(runId, error, "resume");
		}
	}

	async status(runId: string, includeEvents = false, eventLimit = 50): Promise<ToolEnvelope<Record<string, unknown>>> {
		try {
			const record = await this.readRun(runId);
			return this.ok(runId, {
				runId, revision: record.revision, state: record.state, activeStage: record.activeStage ?? null,
				progress: { completedStages: await this.completedStages(record), totalStages: stagesFor(record).length },
				artifacts: record.artifacts, qa: record.qa ?? null, leases: this.dependencies.leases.snapshot(), scheduler: this.scheduler.snapshot(), resumable: record.resumable, errors: record.errors,
				lastFailure: record.lastFailure ?? legacyFailure(record),
				...(includeEvents ? { events: await this.dependencies.ledger.readRun(runId, eventLimit) } : {}),
			});
		} catch (error) { return this.failure(runId, error, "status"); }
	}

	async cancel(runId: string, reason = "Operator requested cancellation"): Promise<ToolEnvelope<Record<string, unknown>>> {
		try {
			const record = await this.readRun(runId);
			this.active.get(runId)?.abort(reason);
			if (ACTIVE.has(record.state)) {
				record.state = "cancelled";
				record.resumable = true;
				record.errors.push(new MediaFailure("CANCELLED", record.activeStage ?? "workflow", reason).toToolError());
				await this.saveRun(record);
				await this.event(record, "media.workflow.cancelled", record.activeStage, { reason });
			}
			return this.ok(runId, { runId, state: record.state, resumable: record.resumable });
		} catch (error) { return this.failure(runId, error, "cancel"); }
	}

	async assetGenerate(request: AssetGenerateRequest, externalSignal?: AbortSignal): Promise<ToolEnvelope<{ runId: string; state: RunState; asset: GeneratedAsset; path: string }>> {
		let runId: string | undefined;
		try {
			await this.initializeRoot();
			const normalized = normalizeAssetRequest(request);
			const requestHash = sha256(canonicalJson(normalized));
			const resolution = await this.idempotency.resolve("asset", normalized.idempotencyKey, requestHash, randomUUID);
			runId = resolution.runId;
			const record = resolution.existing ? await this.readRun(runId) : await this.createRun(runId, "asset", requestHash, normalized);
			return this.executeAsset(record, externalSignal);
		} catch (error) { return this.failure(runId, error, "asset"); }
	}

	private async executeAsset(record: RunRecord, externalSignal?: AbortSignal): Promise<ToolEnvelope<{ runId: string; state: RunState; asset: GeneratedAsset; path: string }>> {
		const manifestPath = path.join(this.runDirectory(record.runId), "final", "asset.json");
		try {
			if (record.workflow !== "asset") throw new MediaFailure("INVALID_INPUT", "asset", "Run is not an asset workflow");
			if (await this.verifyAssetManifest(record, manifestPath)) {
				const manifest = await readJson<FinalAssetManifest>(manifestPath);
				record.state = "completed"; record.resumable = false; record.artifacts = [manifest.artifact]; await this.saveRun(record);
				return this.ok(record.runId, { runId: record.runId, state: record.state, asset: manifest.asset, path: manifest.path });
			}
			const controller = linkedController(externalSignal);
			this.active.set(record.runId, controller);
			record.state = "generating"; record.activeStage = "asset"; await this.saveRun(record);
			await this.policy(record, "generate_media");
			const request = record.request as AssetGenerateRequest;
			const value = await this.runStage(record, {
				stage: "asset", keyInputs: request, inputHashes: [record.inputHash], dependencies: [], modelIds: [request.model ?? "configured-default"],
			}, controller.signal, async () => {
				const generated = await this.dependencies.assets.generate(record.runId, request, path.join(this.dependencies.config.workspaceRoot, "assets", "sha256"), controller.signal);
				const artifactRecord = await artifact("asset", "content-image", generated.filePath, generated.asset.mediaType);
				const manifest: FinalAssetManifest = { schemaVersion: 1, runId: record.runId, revision: record.revision, inputHash: record.inputHash, asset: generated.asset, path: generated.filePath, artifact: artifactRecord };
				await writePrivateJson(manifestPath, manifest);
				return { value: manifest, outputs: [generated.filePath, manifestPath], provider: generated.asset.provider, modelId: generated.asset.modelId };
			}, () => readJson<FinalAssetManifest>(manifestPath));
			if (!await this.verifyAssetManifest(record, manifestPath)) throw new MediaFailure("VALIDATION_FAILED", "asset", "Final asset manifest does not bind the generated artifact");
			record.artifacts = [value.artifact]; record.state = "completed"; record.resumable = false; delete record.activeStage; await this.saveRun(record);
			await this.event(record, "media.workflow.completed", "asset", { artifacts: 1 });
			return this.ok(record.runId, { runId: record.runId, state: record.state, asset: value.asset, path: value.path });
		} catch (error) {
			await this.markFailed(record, error).catch(() => undefined);
			return this.failure(record.runId, error, "asset");
		} finally { this.active.delete(record.runId); }
	}

	private async executePresentation(record: RunRecord, resumed: boolean, externalSignal?: AbortSignal): Promise<ToolEnvelope<PresentationBuildResult>> {
		const request = record.request as PresentationBuildRequest;
		const runDirectory = this.runDirectory(record.runId);
		const controller = linkedController(externalSignal);
		this.active.set(record.runId, controller);
		let coordinatorLock: CoordinatorLockHandle | undefined;
		let claim: WriterClaimHandle | undefined;
		try {
			await this.policy(record, "claim_semantic_writer");
			const lock = await this.coordinatorLocks.acquire(runDirectory, record.runId);
			coordinatorLock = lock.handle;
			const contractCommitted = await this.isAnyStageValid(record, "slide_contract");
			claim = await this.claims.acquire(runDirectory, record.runId, record.revision, record.inputHash, {
				preliminaryManifestPath: this.preliminaryManifestPath(record), semanticCommitted: contractCommitted,
				...(lock.staleEvidence ? { staleCoordinatorEvidence: lock.staleEvidence } : {}),
				onAbandon: (evidence) => this.event(record, "media.claim.abandoned", "brief", {
					previousNonce: evidence.previousNonce, previousPid: evidence.previousPid, deadPidConfirmed: evidence.deadPidConfirmed,
					coordinatorLockCleared: evidence.coordinatorLockCleared, manifestNonceMatched: evidence.manifestNonceMatched,
					manifestInputHashMatched: evidence.manifestInputHashMatched, semanticContractCommitted: evidence.semanticContractCommitted,
				}),
			});
			const writerNonce = claim.value.nonce;
			record.writerNonce = writerNonce;
			record.state = "claimed"; record.activeStage = "brief"; await this.saveRun(record);
			await writePrivateJson(this.preliminaryManifestPath(record), { schemaVersion: 1, status: "preliminary", runId: record.runId, revision: record.revision, writerNonce, inputHash: record.inputHash, createdAt: new Date().toISOString() });
			await this.event(record, resumed ? "media.workflow.resumed" : "media.workflow.created", "brief", { revision: record.revision });
			await this.event(record, "media.claim.acquired", "brief", { writerAgentId: claim.value.writerAgentId, nonce: writerNonce });

			const briefPath = path.join(runDirectory, "plan", `brief-r${revisionName(record.revision)}.json`);
			const normalizedBrief = await this.runStage(record, { stage: "brief", keyInputs: { brief: request.brief, audience: request.audience, slideCount: request.slideCount, aspectRatio: request.aspectRatio }, inputHashes: [record.inputHash], dependencies: [], templateVersions: [PRESENTATION_TEMPLATE_VERSION] }, controller.signal, async () => {
				const value = deterministicBrief(request);
				await writePrivateJson(briefPath, value);
				return { value, outputs: [briefPath] };
			}, () => readJson<NormalizedBrief>(briefPath));

			const evidencePath = this.evidencePath(record);
			const inputIndexPath = this.inputIndexPath(record);
			const evidence = await this.runStage(record, { stage: "evidence", keyInputs: { sourcePaths: request.sourcePaths ?? [], snapshotMaxBytes: this.dependencies.config.snapshotMaxBytes }, inputHashes: [record.inputHash], dependencies: ["brief"] }, controller.signal, async () => {
				const value = await this.collectEvidence(record, request);
				return { value, outputs: [evidencePath, inputIndexPath] };
			}, async () => {
				const index = await readJson<InputIndex>(inputIndexPath);
				for (const source of index.sources) await verifySourceSnapshot(source);
				return readJson<EvidenceRecord[]>(evidencePath);
			});

			const narrativePath = this.narrativePath(record);
			const route = this.dependencies.author.resolveRoute(request, evidence);
			const narrativeProvenance = presentationNarrativeProvenance(request, evidence, route, this.dependencies.config);
			const authoring = await this.runStage(record, { stage: "narrative", keyInputs: {
				request,
				evidenceHashes: evidence.map((item) => item.sourceHash),
				...(narrativeProvenance.constraintSchemaSha256 ? {
					constraintSchemaSha256: narrativeProvenance.constraintSchemaSha256,
					evidenceCatalogSha256: narrativeProvenance.evidenceCatalogSha256,
					constraintBundleSha256: narrativeProvenance.constraintBundleSha256,
				} : {}),
			}, inputHashes: [record.inputHash, ...evidence.map((item) => item.sourceHash ?? "")], dependencies: ["brief", "evidence"], modelIds: [route.modelId], templateVersions: narrativeProvenance.templateVersions, provider: route.provider }, controller.signal, async () => {
				record.resolvedRoute = { modelId: route.modelId, provider: route.provider, reasons: [...route.reasons] };
				await this.saveRun(record);
				await this.event(record, "media.route.decided", "narrative", { modelId: route.modelId, provider: route.provider, rules: route.reasons.join(",") });
				const output = await this.dependencies.author.author(record.runId, request, evidence, route, controller.signal, async () => {
					record.semanticWriterInvoked = true;
					await this.saveRun(record);
				});
				let result: AuthoringResult;
				let draftBinding: AuthoredCache["draft"];
				const outputs = [narrativePath, this.planPath(record), this.claimsPath(record)];
				if (output.draft !== undefined) {
					const draftPath = this.rawDraftPath(record);
					await writePrivateCanonicalJson(draftPath, output.draft);
					draftBinding = {
						path: draftPath,
						sha256: await sha256File(draftPath),
						wireVersion: PRESENTATION_AUTHORING_DRAFT_VERSION,
						compilerVersion: PRESENTATION_AUTHORING_COMPILER_VERSION,
					};
					outputs.push(draftPath);
					try {
						result = compilePresentationDraft(output.draft, normalizedBrief, evidence, request, record.inputHash);
					} catch (error) {
						if (error instanceof PresentationDraftCompilationFailure) throw bindDraftCompilationFailure(error, draftBinding, output.structuredOutput);
						throw error;
					}
				} else {
					result = output.result;
				}
				const authored: AuthoredCache = {
					result,
					modelId: output.modelId,
					provider: output.provider,
					routeReasons: [...output.routeReasons],
					...(output.structuredOutput ? { structuredOutput: output.structuredOutput } : {}),
					...(draftBinding ? { draft: draftBinding } : {}),
				};
				await writePrivateJson(this.planPath(record), authored.result);
				await writePrivateJson(this.claimsPath(record), authored.result.claims);
				await writePrivateJson(narrativePath, authored);
				return { value: authored, outputs, modelId: authored.modelId, provider: authored.provider, ...(authored.structuredOutput ? { structuredOutput: authored.structuredOutput } : {}) };
			}, () => readJson<AuthoredCache>(narrativePath));

			const storyboardPath = this.storyboardPath(record);
			await this.runStage(record, { stage: "storyboard", keyInputs: { plan: await sha256File(this.planPath(record)) }, inputHashes: [await sha256File(this.planPath(record))], dependencies: ["narrative"], templateVersions: [PRESENTATION_TEMPLATE_VERSION] }, controller.signal, async () => {
				const storyboard = authoring.result.presentation.slides.map((slide) => ({ id: slide.id, order: slide.order, layout: slide.layout, title: slide.title, visualAssetIds: slide.visualAssetIds, claimIds: slide.claimIds }));
				await writePrivateJson(storyboardPath, { schemaVersion: 1, slides: storyboard });
				return { value: storyboard, outputs: [storyboardPath] };
			}, async () => (await readJson<{ slides: unknown[] }>(storyboardPath)).slides);

			const contractQaPath = this.contractQaPath(record);
			const contractQa = await this.runStage(record, { stage: "slide_contract", keyInputs: { plan: await sha256File(this.planPath(record)), evidence: await sha256File(evidencePath) }, inputHashes: [await sha256File(this.planPath(record)), await sha256File(evidencePath)], dependencies: ["storyboard"], templateVersions: [PRESENTATION_TEMPLATE_VERSION] }, controller.signal, async () => {
				const structured = assertPresentationContract(authoring.result.presentation, authoring.result.claims, authoring.result.assetRequests);
				const bindings = validateEvidenceBindings(authoring.result.presentation, authoring.result.claims, evidence);
				if (!bindings.accepted) throw new MediaFailure("STRUCTURED_OUTPUT_INVALID", "slide_contract", bindings.findings.map((item) => item.message).join("; "));
				const value = combineQa(structured, bindings);
				await writePrivateJson(contractQaPath, value);
				return { value, outputs: [contractQaPath, this.planPath(record), this.claimsPath(record)], modelId: authoring.modelId };
			}, () => readJson<QaReport>(contractQaPath));
			record.semanticCommitted = true;
			await writePrivateJson(this.preliminaryManifestPath(record), { schemaVersion: 1, status: "contracted", runId: record.runId, revision: record.revision, writerNonce, inputHash: record.inputHash, modelId: authoring.modelId, planHash: await sha256File(this.planPath(record)) });
			await this.saveRun(record);

			if (request.dryRun) {
				record.artifacts = await Promise.all([
					artifact("presentation-plan", "presentation-contract", this.planPath(record), "application/json"),
					artifact("presentation-claims", "claims-manifest", this.claimsPath(record), "application/json"),
					artifact("presentation-evidence", "evidence-manifest", evidencePath, "application/json"),
					artifact("presentation-contract-qa", "contract-qa", contractQaPath, "application/json"),
				]);
				record.qa = contractQa; record.state = "completed"; record.resumable = false; delete record.activeStage; await this.saveRun(record);
				await this.event(record, "media.workflow.completed", "slide_contract", { artifacts: record.artifacts.length, completedStages: 5, dryRun: true });
				return this.ok(record.runId, buildResult(record, authoring.result.claims));
			}

			const assetsManifestPath = this.assetsManifestPath(record);
			const presentationAssets = await this.runStage(record, { stage: "immutable_assets", keyInputs: authoring.result.assetRequests, inputHashes: [await sha256File(this.planPath(record))], dependencies: ["slide_contract"], modelIds: authoring.result.assetRequests.map((item) => item.qualityTier) }, controller.signal, async () => {
				await this.policy(record, "generate_media");
				const value = await this.generatePresentationAssets(record, authoring.result.assetRequests, controller.signal);
				await writePrivateJson(assetsManifestPath, value);
				return { value, outputs: [assetsManifestPath, ...value.outputs.map((item) => item.path)] };
			}, () => readJson<PresentationAssetManifest>(assetsManifestPath));

			await this.dependencies.registry.require("presentation.pptx", undefined, controller.signal);
			await this.dependencies.registry.require("presentation.pdf", undefined, controller.signal);
			await this.policy(record, "run_renderer");
			const renderDirectory = this.renderDirectory(record);
			const pptxPath = path.join(renderDirectory, "presentation.pptx");
			const pptxMetadataPath = path.join(renderDirectory, "pptx-result.json");
			const pptxResult = await this.runStage(record, { stage: "pptx", keyInputs: { planHash: await sha256File(this.planPath(record)), theme: request.theme, assets: presentationAssets.outputs.map((item) => item.asset.sha256) }, inputHashes: [await sha256File(this.planPath(record)), ...presentationAssets.outputs.map((item) => item.asset.sha256)], dependencies: ["immutable_assets"], templateVersions: [PRESENTATION_TEMPLATE_VERSION], rendererVersions: [RENDERER_VERSION] }, controller.signal, async () => {
				const value = await this.scheduler.withRender(controller.signal, () => this.dependencies.pptx.render(authoring.result.presentation, request.theme, pptxPath, Object.fromEntries(presentationAssets.outputs.map((item) => [item.requestId, item.path]))));
				await writePrivateJson(pptxMetadataPath, value);
				return { value, outputs: [pptxPath, pptxMetadataPath], provider: "pptxgenjs" };
			}, () => readJson<PptxRenderResult>(pptxMetadataPath));

			const documentsPath = path.join(renderDirectory, "document-result.json");
			const documents = await this.runStage(record, { stage: "pdf", keyInputs: { pptx: await sha256File(pptxPath), slideCount: authoring.result.presentation.slides.length }, inputHashes: [await sha256File(pptxPath)], dependencies: ["pptx"], rendererVersions: [RENDERER_VERSION] }, controller.signal, async () => {
				const value = await this.scheduler.withRender(controller.signal, () => this.dependencies.documents.render(pptxPath, renderDirectory, authoring.result.presentation.slides.length, controller.signal));
				await writePrivateJson(documentsPath, value);
				return { value, outputs: [value.pdfPath, documentsPath], provider: value.qaMode === "real" ? "libreoffice-poppler" : "fixture" };
			}, () => readJson<DocumentRenderResult>(documentsPath));

			await this.runStage(record, { stage: "slide_rasters", keyInputs: { pdf: await sha256File(documents.pdfPath), expected: authoring.result.presentation.slides.length }, inputHashes: [await sha256File(documents.pdfPath)], dependencies: ["pdf"], rendererVersions: [RENDERER_VERSION] }, controller.signal, async () => {
				if (documents.slidePaths.length !== authoring.result.presentation.slides.length) throw new MediaFailure("VALIDATION_FAILED", "slide_rasters", "Rendered slide raster count does not match the contract");
				return { value: documents.slidePaths, outputs: [...documents.slidePaths, documents.contactSheetPath] };
			}, async () => (await readJson<DocumentRenderResult>(documentsPath)).slidePaths);

			const structuralPath = this.qaPath(record, "structural");
			const structuralQa = await this.runStage(record, { stage: "structural_qa", keyInputs: { pptx: await sha256File(pptxPath), plan: pptxResult.layoutKey }, inputHashes: [await sha256File(pptxPath)], dependencies: ["slide_rasters"], rendererVersions: [RENDERER_VERSION] }, controller.signal, async () => {
				const value = await this.dependencies.pptx.structuralQa(pptxResult);
				if (!value.accepted) throw new MediaFailure("VALIDATION_FAILED", "structural_qa", value.findings.map((item) => item.message).join("; "));
				await writePrivateJson(structuralPath, value);
				return { value, outputs: [structuralPath] };
			}, () => readJson<QaReport>(structuralPath));

			const visualPath = this.qaPath(record, "visual");
			const visualQa = await this.runStage(record, { stage: "visual_qa", keyInputs: { documentResult: await sha256File(documentsPath), qaMode: documents.qaMode }, inputHashes: [await sha256File(documents.pdfPath), ...documents.slidePaths.map((item) => documents.artifacts.slides.find((artifactItem) => artifactItem.path === item)?.sha256 ?? "")], dependencies: ["structural_qa"], rendererVersions: [RENDERER_VERSION] }, controller.signal, async () => {
				if (!documents.visualQa.accepted) throw new MediaFailure("VALIDATION_FAILED", "visual_qa", documents.visualQa.findings.map((item) => item.message).join("; "));
				await writePrivateJson(visualPath, documents.visualQa);
				return { value: documents.visualQa, outputs: [visualPath] };
			}, () => readJson<QaReport>(visualPath));

			const combinedQa = combineQa(contractQa, structuralQa, visualQa);
			record.qa = combinedQa;
			const reviewPath = this.qaPath(record, "review");
			const review = await this.runStage(record, { stage: "claim_review", keyInputs: { claims: await sha256File(this.claimsPath(record)), evidence: await sha256File(evidencePath), qa: sha256(canonicalJson(combinedQa)), pages: documents.pageTexts.map((text) => sha256(text)) }, inputHashes: [await sha256File(this.claimsPath(record)), await sha256File(evidencePath), await sha256File(documents.pdfPath), ...documents.artifacts.slides.map((item) => item.sha256)], dependencies: ["visual_qa"], modelIds: [this.dependencies.config.deepModel] }, controller.signal, async () => {
				const value = await this.dependencies.author.review(record.runId, {
					authoring: authoring.result, evidence, qa: combinedQa,
					renderedPages: documents.pageTexts.map((text, index) => ({ page: index + 1, text, sha256: sha256(text) })),
					artifacts: { pdf: { path: documents.pdfPath, sha256: documents.artifacts.pdf.sha256 }, rasters: documents.artifacts.slides.map((item) => ({ path: item.path, sha256: item.sha256 })), contactSheet: { path: documents.contactSheetPath, sha256: documents.artifacts.contactSheet.sha256 } },
				}, controller.signal);
				validateClaimReview(authoring.result.claims, value);
				await writePrivateJson(reviewPath, value);
				return { value, outputs: [reviewPath], modelId: this.dependencies.config.deepModel };
			}, () => readJson<ReviewReport>(reviewPath));
			record.review = review;

			await this.policy(record, "commit_artifact");
			const outputFiles = [pptxPath, documents.pdfPath, ...documents.slidePaths, documents.contactSheetPath, ...presentationAssets.outputs.map((item) => item.path), assetsManifestPath, this.planPath(record), this.claimsPath(record), evidencePath, structuralPath, visualPath, reviewPath];
			const packagedArtifacts = await Promise.all(outputFiles.map((filePath, index) => artifact(`artifact-${String(index + 1).padStart(3, "0")}`, roleFor(filePath), filePath, mediaTypeFor(filePath))));
			const finalManifestPath = this.finalManifestPath(record);
			const finalManifest = await this.runStage(record, { stage: "package", keyInputs: { artifacts: packagedArtifacts.map((item) => item.sha256), writerNonce, inputHash: record.inputHash }, inputHashes: packagedArtifacts.map((item) => item.sha256), dependencies: ["claim_review"] }, controller.signal, async () => {
				const stageRecords = await Promise.all(PRESENTATION_STAGES.slice(0, -1).map(async (stage) => ({ stage, path: this.stagePath(record.runId, record.revision, stage), sha256: await sha256File(this.stagePath(record.runId, record.revision, stage)) })));
				const value: FinalPresentationManifest = {
					schemaVersion: 1, runId: record.runId, revision: record.revision, inputHash: record.inputHash, writerNonce,
					evidence: { path: evidencePath, sha256: await sha256File(evidencePath), records: evidence },
					claims: { path: this.claimsPath(record), sha256: await sha256File(this.claimsPath(record)), records: authoring.result.claims },
					artifacts: packagedArtifacts, qa: combinedQa, review, stageRecords,
				};
				await writePrivateJson(finalManifestPath, value);
				return { value, outputs: [finalManifestPath] };
			}, () => readJson<FinalPresentationManifest>(finalManifestPath));
			record.artifacts = [...finalManifest.artifacts, await artifact("final-manifest", "manifest", finalManifestPath, "application/json")];
			if (!await this.verifyCompletedPresentation(record)) throw new MediaFailure("VALIDATION_FAILED", "package", "Final manifest failed writer, evidence, stage, or artifact binding verification");
			record.qa = finalManifest.qa; record.review = finalManifest.review; record.state = "completed"; record.resumable = false; delete record.activeStage; await this.saveRun(record);
			await this.event(record, "media.workflow.completed", "package", { artifacts: record.artifacts.length, completedStages: PRESENTATION_STAGES.length });
			return this.ok(record.runId, buildResult(record, authoring.result.claims));
		} catch (error) {
			await this.markFailed(record, error).catch(() => undefined);
			return this.failure(record.runId, error, record.activeStage ?? "presentation");
		} finally {
			if (claim) { await claim.release().catch(() => undefined); await this.event(record, "media.claim.released", record.activeStage, { revision: record.revision, nonce: claim.value.nonce }).catch(() => undefined); }
			await coordinatorLock?.release().catch(() => undefined);
			this.active.delete(record.runId);
		}
	}

	private async runStage<T>(record: RunRecord, definition: StageDefinition, signal: AbortSignal, build: () => Promise<StageBuild<T>>, loadCached: () => Promise<T>): Promise<T> {
		const configurationFingerprint = this.configurationFingerprint();
		const key = stageKey({
			schemaVersion: PRESENTATION_SCHEMA_VERSION, workflow: record.workflow, revision: record.revision,
			stageInputs: { stage: definition.stage, inputs: definition.keyInputs }, sourceHashes: definition.inputHashes,
			configurationFingerprint, modelIds: definition.modelIds ?? [], templateVersions: definition.templateVersions ?? [], rendererVersions: definition.rendererVersions ?? [], seeds: [],
		});
		const stagePath = this.stagePath(record.runId, record.revision, definition.stage);
		const previous = await readJson<StageRecord>(stagePath).catch(() => undefined);
		if (previous && await this.stageRecordValid(previous, key)) {
			const value = await loadCached();
			if (!record.cacheHits.includes(definition.stage)) record.cacheHits.push(definition.stage);
			await this.event(record, "media.stage.cache_hit", definition.stage, { key });
			return value;
		}
		if (signal.aborted) throw new MediaFailure("CANCELLED", definition.stage, `Cancelled before ${definition.stage}`, true);
		const startedAt = new Date().toISOString();
		const attempt = (previous?.attempts.at(-1)?.attempt ?? 0) + 1;
		record.activeStage = definition.stage;
		record.state = stateForStage(definition.stage);
		await this.saveRun(record);
		await this.event(record, "media.stage.started", definition.stage, { key, attempt });
		try {
			const built = await build();
			if (built.structuredOutput) {
				await this.event(record, "media.provider.response", definition.stage, providerResponseDetails(built.structuredOutput));
				await this.event(record, "media.structured_output.accepted", definition.stage, structuredAcceptedDetails(built.structuredOutput));
			}
			const outputs = await Promise.all(built.outputs.map(async (filePath) => {
				const details = await stat(filePath);
				if (!details.isFile()) throw new MediaFailure("VALIDATION_FAILED", definition.stage, `Stage output is not a file: ${filePath}`);
				return { path: filePath, sha256: await sha256File(filePath), bytes: details.size };
			}));
			const finishedAt = new Date().toISOString();
			const accepted = built.accepted ?? true;
			const stage: StageRecord = {
				schemaVersion: 1, workflow: record.workflow, revision: record.revision, stage: definition.stage, key, state: accepted ? "completed" : "failed",
				startedAt, finishedAt, attempts: [...(previous?.attempts ?? []), { attempt, startedAt, finishedAt, status: accepted ? "completed" : "failed", durationMs: Date.parse(finishedAt) - Date.parse(startedAt), ...(built.provider ? { provider: built.provider } : definition.provider ? { provider: definition.provider } : {}), ...(built.modelId ? { modelId: built.modelId } : definition.modelIds?.[0] ? { modelId: definition.modelIds[0] } : {}) }],
				inputHashes: definition.inputHashes, outputHashes: outputs.map((item) => item.sha256), outputs, dependencies: definition.dependencies,
				configurationFingerprint, modelIds: definition.modelIds ?? [], templateVersions: definition.templateVersions ?? [], rendererVersions: definition.rendererVersions ?? [], validatorVersion: VALIDATOR_VERSION, validatorAccepted: accepted,
			};
			await writePrivateJson(stagePath, stage);
			if (!accepted) throw new MediaFailure("VALIDATION_FAILED", definition.stage, `${definition.stage} validator rejected its outputs`);
			await this.event(record, "media.stage.completed", definition.stage, { key, attempt, outputs: outputs.length });
			if (this.dependencies.interruptAfter === definition.stage || (this.dependencies.interruptAfter === "authored" && definition.stage === "slide_contract")) throw new MediaFailure("INTERNAL_ERROR", "fixture_interrupt", `Intentional fixture interruption after ${definition.stage}`, true);
			return built.value;
		} catch (error) {
			if (error instanceof MediaFailure && error.stage === "fixture_interrupt") throw error;
			const finishedAt = new Date().toISOString();
			let diagnosticBinding: { diagnosticPath: string; diagnosticSha256: string } | undefined;
			const attemptDiagnostic = error instanceof MediaFailure ? error.diagnostic ?? error.providerDiagnostic : undefined;
			if (attemptDiagnostic) {
				const diagnosticPath = this.diagnosticPath(record, definition.stage, attempt);
				await writePrivateCanonicalJson(diagnosticPath, attemptDiagnostic);
				diagnosticBinding = { diagnosticPath, diagnosticSha256: await sha256File(diagnosticPath) };
				record.lastFailure = error instanceof MediaFailure && error.diagnostic ? publicDiagnostic(error.diagnostic) : publicProviderDiagnostic(attemptDiagnostic as ProviderFailureDiagnostic);
				await this.saveRun(record);
				await this.event(record, "media.provider.response", definition.stage, providerResponseDetails(attemptDiagnostic));
				if (error instanceof MediaFailure && error.diagnostic) await this.event(record, "media.structured_output.rejected", definition.stage, compactScalars({
					diagnosticId: error.diagnostic.diagnosticId, parserVersion: error.diagnostic.parserVersion, kind: error.diagnostic.kind,
					phase: error.diagnostic.phase, modelId: error.diagnostic.modelId, provider: error.diagnostic.provider,
					schemaIssueCount: error.diagnostic.schemaIssueCount, retryable: false, requiresNewRevision: true,
				}));
			}
			const failed: StageRecord = {
				schemaVersion: 1, workflow: record.workflow, revision: record.revision, stage: definition.stage, key, state: "failed", startedAt, finishedAt,
				attempts: [...(previous?.attempts ?? []), {
					attempt, startedAt, finishedAt, status: "failed", durationMs: Date.parse(finishedAt) - Date.parse(startedAt),
					errorCode: error instanceof MediaFailure ? error.code : "INTERNAL_ERROR",
					...(definition.provider ? { provider: definition.provider } : {}),
					...(definition.modelIds?.[0] ? { modelId: definition.modelIds[0] } : {}),
					...(attemptDiagnostic ? { diagnosticId: attemptDiagnostic.diagnosticId } : {}),
					...(error instanceof MediaFailure && error.diagnostic ? { failureKind: error.diagnostic.kind } : {}),
					...(diagnosticBinding ?? {}),
				}],
				inputHashes: definition.inputHashes, outputHashes: [], outputs: [], dependencies: definition.dependencies, configurationFingerprint,
				modelIds: definition.modelIds ?? [], templateVersions: definition.templateVersions ?? [], rendererVersions: definition.rendererVersions ?? [], validatorVersion: VALIDATOR_VERSION, validatorAccepted: false,
			};
			await writePrivateJson(stagePath, failed).catch(() => undefined);
			throw error;
		}
	}

	private async collectEvidence(record: RunRecord, request: PresentationBuildRequest): Promise<EvidenceRecord[]> {
		if ((request.sourcePaths ?? []).length) await this.policy(record, "snapshot_source");
		const inputs: SourceSnapshotRecord[] = [];
		const evidence: EvidenceRecord[] = [];
		for (const [index, sourcePath] of (request.sourcePaths ?? []).entries()) {
			const source = await snapshotSource(sourcePath, path.join(this.runDirectory(record.runId), "inputs"), { maxSnapshotBytes: this.dependencies.config.snapshotMaxBytes });
			inputs.push(source);
			const text = await readFile(source.snapshotPath ?? source.sourcePath, "utf8").catch(() => "");
			const facts = text.split(/\r?\n/).map((line) => line.replace(/^#+\s*/, "").trim()).filter((line) => line.length >= 20 && line.length <= 240).slice(0, 5);
			evidence.push({ id: `evidence-${String(index + 1).padStart(3, "0")}`, sourcePathOrUrl: source.sourcePath, sourceHash: source.sourceHash, locator: facts.length ? "selected lines" : "binary source", summary: facts[0] ?? `Source file ${index + 1}`, extractedFacts: facts, collectedAt: new Date().toISOString() });
		}
		const index: InputIndex = { schemaVersion: 1, runId: record.runId, revision: record.revision, sources: inputs };
		await writePrivateJson(this.inputIndexPath(record), index);
		await writePrivateJson(this.evidencePath(record), evidence);
		return evidence;
	}

	private async generatePresentationAssets(record: RunRecord, requests: AssetRequest[], signal: AbortSignal): Promise<PresentationAssetManifest> {
		const outputs: PresentationAssetManifest["outputs"] = [];
		for (const request of requests) {
			if (request.kind !== "image" || !request.prompt.trim()) throw new MediaFailure("STRUCTURED_OUTPUT_INVALID", "immutable_assets", `Presentation asset ${request.id} must be an image request`);
			const generated = await this.dependencies.assets.generate(record.runId, { kind: "image", prompt: request.prompt, qualityTier: request.qualityTier, width: request.dimensions?.width ?? 1024, height: request.dimensions?.height ?? 576, seed: request.seed, cwd: (record.request as PresentationBuildRequest).cwd }, path.join(this.dependencies.config.workspaceRoot, "assets", "sha256"), signal);
			outputs.push({ requestId: request.id, asset: generated.asset, path: generated.filePath });
			await this.event(record, "media.asset.generated", "immutable_assets", { assetId: generated.asset.assetId, modelId: generated.asset.modelId, validated: true });
		}
		return { requests, outputs };
	}

	private async verifyCompletedPresentation(record: RunRecord): Promise<boolean> {
		try {
			if ((record.request as PresentationBuildRequest).dryRun) {
				if (record.state !== "completed" || !record.qa?.accepted || record.review) return false;
				if (record.artifacts.length !== 4) return false;
				for (const artifactRecord of record.artifacts) if (!await artifactValid(artifactRecord)) return false;
				for (const stage of stagesFor(record)) {
					const stageRecord = await readJson<StageRecord>(this.stagePath(record.runId, record.revision, stage));
					if (!await this.stageRecordValid(stageRecord)) return false;
				}
				return true;
			}
			const manifestPath = this.finalManifestPath(record);
			const manifest = await readJson<FinalPresentationManifest>(manifestPath);
			if (manifest.runId !== record.runId || manifest.revision !== record.revision || manifest.inputHash !== record.inputHash || !record.writerNonce || manifest.writerNonce !== record.writerNonce) return false;
			if (await sha256File(manifest.evidence.path) !== manifest.evidence.sha256 || await sha256File(manifest.claims.path) !== manifest.claims.sha256) return false;
			if (canonicalJson(await readJson<EvidenceRecord[]>(manifest.evidence.path)) !== canonicalJson(manifest.evidence.records)) return false;
			if (canonicalJson(await readJson<ContentClaim[]>(manifest.claims.path)) !== canonicalJson(manifest.claims.records)) return false;
			for (const artifactRecord of manifest.artifacts) if (!await artifactValid(artifactRecord)) return false;
			for (const stage of manifest.stageRecords) if (!await fileExists(stage.path) || await sha256File(stage.path) !== stage.sha256) return false;
			const packageStage = await readJson<StageRecord>(this.stagePath(record.runId, record.revision, "package"));
			const manifestHash = await sha256File(manifestPath);
			if (packageStage.state !== "completed" || !packageStage.outputs.some((item) => item.path === manifestPath && item.sha256 === manifestHash)) return false;
			return manifest.qa.accepted && manifest.review.verdict === "accept";
		} catch { return false; }
	}

	private async verifyAssetManifest(record: RunRecord, manifestPath: string): Promise<boolean> {
		try {
			const manifest = await readJson<FinalAssetManifest>(manifestPath);
			return manifest.runId === record.runId && manifest.revision === record.revision && manifest.inputHash === record.inputHash && manifest.path === manifest.artifact.path && manifest.asset.sha256 === manifest.artifact.sha256 && await artifactValid(manifest.artifact);
		} catch { return false; }
	}

	private async stageRecordValid(stage: StageRecord, expectedKey?: string): Promise<boolean> {
		if (stage.schemaVersion !== 1 || stage.state !== "completed" || !stage.validatorAccepted || stage.validatorVersion !== VALIDATOR_VERSION || stage.configurationFingerprint !== this.configurationFingerprint()) return false;
		if (expectedKey && stage.key !== expectedKey) return false;
		if (stage.outputs.length !== stage.outputHashes.length) return false;
		for (const output of stage.outputs) {
			const details = await stat(output.path).catch(() => undefined);
			if (!details?.isFile() || details.size !== output.bytes || await sha256File(output.path) !== output.sha256) return false;
		}
		return true;
	}

	private async isAnyStageValid(record: RunRecord, stage: PresentationStage): Promise<boolean> {
		const existing = await readJson<StageRecord>(this.stagePath(record.runId, record.revision, stage)).catch(() => undefined);
		return existing ? this.stageRecordValid(existing) : false;
	}

	private async completedStages(record: RunRecord): Promise<number> {
		const stages = stagesFor(record);
		let count = 0;
		for (const stage of stages) {
			const existing = await readJson<StageRecord>(this.stagePath(record.runId, record.revision, stage)).catch(() => undefined);
			if (existing && await this.stageRecordValid(existing)) count += 1;
		}
		return count;
	}

	private async invalidateFrom(runId: string, revision: number, fromStage: string): Promise<void> {
		const index = PRESENTATION_STAGES.indexOf(fromStage as PresentationStage);
		if (index < 0) throw new MediaFailure("INVALID_INPUT", "resume", `Unknown presentation stage: ${fromStage}`);
		for (const stage of PRESENTATION_STAGES.slice(index)) await rm(path.dirname(this.stagePath(runId, revision, stage)), { recursive: true, force: true });
	}

	private async policy(record: RunRecord, action: Parameters<MediaPolicy["decide"]>[0]): Promise<void> {
		const request = record.request;
		const decision = await this.dependencies.policy.decide(action, {
			runId: record.runId,
			mode: this.dependencies.config.mode,
			workspaceRoot: this.dependencies.config.workspaceRoot,
			cwd: request.cwd,
			sourcePaths: record.workflow === "presentation" ? (request as PresentationBuildRequest).sourcePaths ?? [] : (request as AssetGenerateRequest).inputPaths ?? [],
			artifactPaths: record.artifacts.map((item) => item.path),
		});
		await this.event(record, "media.policy.decision", record.activeStage, { action, decision: decision.allow ? "allow" : "deny", reason: decision.reason });
		if (!decision.allow) throw new MediaFailure("CAPABILITY_UNAVAILABLE", record.activeStage ?? "policy", `Media action denied: ${decision.reason}`);
	}

	private async createRun(runId: string, workflow: WorkflowType, inputHash: string, request: PresentationBuildRequest | AssetGenerateRequest): Promise<RunRecord> {
		const now = new Date().toISOString();
		const record: RunRecord = { schemaVersion: 1, runId, workflow, mode: this.dependencies.config.mode, revision: 1, state: "created", createdAt: now, updatedAt: now, inputHash, request, artifacts: [], errors: [], resumable: true, cacheHits: [] };
		await ensurePrivateDir(this.runDirectory(runId));
		for (const directory of ["claims", "inputs/sha256", "evidence", "plan", "stages", "render", "qa", "final", "diagnostics"]) await ensurePrivateDir(path.join(this.runDirectory(runId), directory));
		await this.saveRun(record);
		return record;
	}

	private async saveRun(record: RunRecord): Promise<void> { record.updatedAt = new Date().toISOString(); await writePrivateJson(path.join(this.runDirectory(record.runId), "run.json"), record); }
	private async readRun(runId: string): Promise<RunRecord> {
		if (!/^[0-9a-f]{8}-[0-9a-f-]{27}$/i.test(runId)) throw new MediaFailure("INVALID_INPUT", "run", "runId must be a UUID");
		try { return await readJson<RunRecord>(path.join(this.runDirectory(runId), "run.json")); }
		catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") throw new MediaFailure("RUN_NOT_FOUND", "run", `Run not found: ${runId}`); throw error; }
	}
	private async readClaims(runId: string): Promise<ContentClaim[]> { const record = await this.readRun(runId); return readJson<ContentClaim[]>(this.claimsPath(record)).catch(() => []); }
	private async markFailed(record: RunRecord, error: unknown): Promise<void> {
		if (record.state === "cancelled") return;
		record.state = error instanceof MediaFailure && error.code === "CANCELLED" ? "cancelled" : "failed";
		record.errors.push(toMediaError(error, record.activeStage));
		if (error instanceof MediaFailure && error.diagnostic) record.lastFailure = publicDiagnostic(error.diagnostic);
		else if (error instanceof MediaFailure && error.providerDiagnostic) record.lastFailure = publicProviderDiagnostic(error.providerDiagnostic);
		record.resumable = true; await this.saveRun(record);
		await this.event(record, record.state === "cancelled" ? "media.workflow.cancelled" : "media.workflow.failed", record.activeStage, workflowFailureDetails(record, error));
	}

	private configurationFingerprint(): string {
		return sha256(canonicalJson({ mode: this.dependencies.config.mode, fakeProviders: this.dependencies.config.fakeProviders, snapshotMaxBytes: this.dependencies.config.snapshotMaxBytes, fastModel: this.dependencies.config.fastModel, deepModel: this.dependencies.config.deepModel, imageDraftModel: this.dependencies.config.imageDraftModel, imageModel: this.dependencies.config.imageModel, validator: VALIDATOR_VERSION, renderer: RENDERER_VERSION }));
	}
	private runDirectory(runId: string): string { return path.join(this.dependencies.config.workspaceRoot, "runs", runId); }
	private planPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "plan", `presentation-r${revisionName(record.revision)}.json`); }
	private narrativePath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "plan", `narrative-r${revisionName(record.revision)}.json`); }
	private rawDraftPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "plan", `authoring-draft-r${revisionName(record.revision)}.json`); }
	private storyboardPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "plan", `storyboard-r${revisionName(record.revision)}.json`); }
	private claimsPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "evidence", `claims-r${revisionName(record.revision)}.json`); }
	private evidencePath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "evidence", `index-r${revisionName(record.revision)}.json`); }
	private inputIndexPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "inputs", `index-r${revisionName(record.revision)}.json`); }
	private assetsManifestPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "plan", `assets-r${revisionName(record.revision)}.json`); }
	private contractQaPath(record: RunRecord): string { return this.qaPath(record, "contract"); }
	private qaPath(record: RunRecord, kind: string): string { return path.join(this.runDirectory(record.runId), "qa", `${kind}-r${revisionName(record.revision)}.json`); }
	private diagnosticPath(record: RunRecord, stage: string, attempt: number): string { return path.join(this.runDirectory(record.runId), "diagnostics", `${stage}-r${revisionName(record.revision)}-attempt-${revisionName(attempt)}.json`); }
	private renderDirectory(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "render", `r${revisionName(record.revision)}`); }
	private preliminaryManifestPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "manifest.json"); }
	private finalManifestPath(record: RunRecord): string { return path.join(this.runDirectory(record.runId), "final", `manifest-r${revisionName(record.revision)}.json`); }
	private stagePath(runId: string, revision: number, stage: string): string { return path.join(this.runDirectory(runId), "stages", `r${revisionName(revision)}`, stage, "record.json"); }
	private async initializeRoot(): Promise<void> { await ensurePrivateDir(this.dependencies.config.workspaceRoot); for (const sub of ["runs", "assets/sha256", "registry", "ledger", "idempotency"]) await ensurePrivateDir(path.join(this.dependencies.config.workspaceRoot, sub)); }
	private async event(record: RunRecord, type: string, stage: string | undefined, details: Record<string, string | number | boolean | null>): Promise<void> { await this.dependencies.ledger.append({ runId: record.runId, revision: record.revision, mode: record.mode, workflow: record.workflow, type, ...(stage ? { stage } : {}), details }); }
	private ok<T>(runId: string, value: T): ToolEnvelope<T> { return { ok: true, mode: this.dependencies.config.mode, runId, value, errors: [] }; }
	private failure<T>(runId: string | undefined, error: unknown, stage: string): ToolEnvelope<T> { return { ok: false, mode: this.dependencies.config.mode, ...(runId ? { runId } : {}), errors: [toMediaError(error, stage)] }; }
}

function providerResponseDetails(metadata: StructuredOutputMetadata): Record<string, string | number | boolean | null> {
	return compactScalars({
		parserVersion: metadata.parserVersion, modelId: metadata.modelId, provider: metadata.provider, durationMs: metadata.durationMs,
		templateVersion: metadata.templateVersion, wireVersion: metadata.wireVersion, compilerVersion: metadata.compilerVersion,
		constraintVersion: metadata.constraintVersion, constraintSchemaSha256: metadata.constraintSchemaSha256,
		evidenceCatalogSha256: metadata.evidenceCatalogSha256, constraintBundleSha256: metadata.constraintBundleSha256,
		constraintApplied: metadata.constraintApplied,
		exitCode: metadata.exitCode, stdoutBytes: metadata.stdoutBytes, stdoutCapturedBytes: metadata.stdoutCapturedBytes,
		stdoutTruncated: metadata.stdoutTruncated, stderrBytes: metadata.stderrBytes, stderrCapturedBytes: metadata.stderrCapturedBytes,
		stdoutFilteredBytes: metadata.stdoutFilteredBytes,
		stderrTruncated: metadata.stderrTruncated, validJsonlLines: metadata.validJsonlLines, invalidJsonlLines: metadata.invalidJsonlLines,
		assistantEventCount: metadata.assistantEventCount, stopReason: metadata.stopReason, responseChars: metadata.responseChars,
		inputTokens: metadata.inputTokens, outputTokens: metadata.outputTokens,
	});
}

function bindDraftCompilationFailure(
	failure: PresentationDraftCompilationFailure,
	draft: NonNullable<AuthoredCache["draft"]>,
	metadata: StructuredOutputMetadata,
): MediaFailure {
	const diagnostic: PrivateFailureDiagnostic = {
		...metadata,
		diagnosticId: randomUUID(),
		code: "STRUCTURED_OUTPUT_INVALID",
		stage: "narrative",
		phase: "schema",
		kind: "schema_invalid",
		retryable: false,
		requiresNewRevision: true,
		suggestedAction: "Resume explicitly with newRevision=true after reviewing the content-free draft compiler diagnostic.",
		schemaIssueCount: 1,
		schemaIssues: [{ ...failure.issue }],
		draftPath: draft.path,
		draftSha256: draft.sha256,
		wireVersion: draft.wireVersion,
		compilerVersion: draft.compilerVersion,
	};
	return new MediaFailure("STRUCTURED_OUTPUT_INVALID", "narrative", failure.message, false, undefined, diagnostic);
}

function structuredAcceptedDetails(metadata: StructuredOutputMetadata): Record<string, string | number | boolean | null> {
	return compactScalars({
		parserVersion: metadata.parserVersion, modelId: metadata.modelId, provider: metadata.provider,
		templateVersion: metadata.templateVersion, wireVersion: metadata.wireVersion, compilerVersion: metadata.compilerVersion,
		constraintVersion: metadata.constraintVersion, constraintSchemaSha256: metadata.constraintSchemaSha256,
		evidenceCatalogSha256: metadata.evidenceCatalogSha256, constraintBundleSha256: metadata.constraintBundleSha256,
		constraintApplied: metadata.constraintApplied,
		extractionStrategy: metadata.extractionStrategy, responseChars: metadata.responseChars,
		validJsonlLines: metadata.validJsonlLines, invalidJsonlLines: metadata.invalidJsonlLines,
	});
}

function publicDiagnostic(diagnostic: PrivateFailureDiagnostic): FailureDiagnosticSummary {
	return {
		diagnosticId: diagnostic.diagnosticId, code: diagnostic.code, stage: "narrative", phase: diagnostic.phase,
		kind: diagnostic.kind, retryable: diagnostic.retryable, requiresNewRevision: diagnostic.requiresNewRevision,
		suggestedAction: diagnostic.suggestedAction,
		...(diagnostic.modelId ? { modelId: diagnostic.modelId } : {}),
		...(diagnostic.provider ? { provider: diagnostic.provider } : {}),
		...(diagnostic.stopReason ? { stopReason: diagnostic.stopReason } : {}),
		...(diagnostic.parserVersion ? { parserVersion: diagnostic.parserVersion } : {}),
		...(diagnostic.responseChars !== undefined ? { responseChars: diagnostic.responseChars } : {}),
		...(diagnostic.responseCapturedBytes !== undefined ? { responseCapturedBytes: diagnostic.responseCapturedBytes } : {}),
		...(diagnostic.responseTruncated !== undefined ? { responseTruncated: diagnostic.responseTruncated } : {}),
	};
}

function publicProviderDiagnostic(diagnostic: ProviderFailureDiagnostic): FailureDiagnosticSummary {
	return {
		diagnosticId: diagnostic.diagnosticId, code: diagnostic.code, stage: diagnostic.stage, phase: "transport", kind: "legacy_unknown",
		retryable: diagnostic.retryable, requiresNewRevision: diagnostic.requiresNewRevision, modelId: diagnostic.modelId, provider: diagnostic.provider,
		parserVersion: diagnostic.parserVersion, responseCapturedBytes: diagnostic.stdoutCapturedBytes, responseTruncated: diagnostic.stdoutTruncated,
		suggestedAction: diagnostic.suggestedAction,
	};
}

function workflowFailureDetails(record: RunRecord, error: unknown): Record<string, string | number | boolean | null> {
	const last = record.errors.at(-1);
	const diagnostic = error instanceof MediaFailure ? error.diagnostic ?? error.providerDiagnostic : undefined;
	return compactScalars({
		code: last?.code ?? "INTERNAL_ERROR",
		kind: error instanceof MediaFailure ? error.diagnostic?.kind : undefined,
		diagnosticId: diagnostic?.diagnosticId,
		modelId: diagnostic?.modelId ?? record.resolvedRoute?.modelId,
		provider: diagnostic?.provider ?? record.resolvedRoute?.provider,
		retryable: last?.retryable ?? false,
		requiresNewRevision: diagnostic?.requiresNewRevision,
	});
}

function legacyFailure(record: RunRecord): FailureDiagnosticSummary | null {
	if (record.lastFailure) return record.lastFailure;
	const error = record.errors.at(-1);
	if (!error) return null;
	return {
		diagnosticId: `legacy-${record.runId}-r${revisionName(record.revision)}`, code: error.code, stage: error.stage,
		phase: "workflow", kind: "legacy_unknown", retryable: error.retryable, requiresNewRevision: Boolean(record.semanticWriterInvoked && !record.semanticCommitted),
		suggestedAction: record.semanticWriterInvoked && !record.semanticCommitted ? "Resume explicitly with newRevision=true." : "Review the workflow error and retry policy.",
	};
}

function stagesFor(record: RunRecord): readonly string[] {
	if (record.workflow === "asset") return ["asset"];
	return (record.request as PresentationBuildRequest).dryRun ? PRESENTATION_STAGES.slice(0, 5) : PRESENTATION_STAGES;
}

function compactScalars(value: Record<string, string | number | boolean | null | undefined>): Record<string, string | number | boolean | null> {
	return Object.fromEntries(Object.entries(value).filter((entry): entry is [string, string | number | boolean | null] => entry[1] !== undefined));
}

function linkedController(signal?: AbortSignal): AbortController {
	const controller = new AbortController();
	if (signal?.aborted) controller.abort(signal.reason);
	else signal?.addEventListener("abort", () => controller.abort(signal.reason), { once: true });
	return controller;
}

function normalizeAssetRequest(request: AssetGenerateRequest): AssetGenerateRequest {
	const cwd = path.resolve(request.cwd);
	return { ...request, cwd, ...(request.inputPaths ? { inputPaths: request.inputPaths.map((input) => resolveInputPath(cwd, input)) } : {}) };
}

function normalizePresentationRequest(request: PresentationBuildRequest): PresentationBuildRequest {
	const cwd = path.resolve(request.cwd);
	return { ...request, cwd, ...(request.sourcePaths ? { sourcePaths: request.sourcePaths.map((input) => resolveInputPath(cwd, input)) } : {}), ...(request.theme ? { theme: { ...request.theme, ...(request.theme.brandAssetPaths ? { brandAssetPaths: request.theme.brandAssetPaths.map((input) => resolveInputPath(cwd, input)) } : {}) } } : {}) };
}

export function presentationInputHash(request: PresentationBuildRequest): string {
	return sha256(canonicalJson(request));
}

export function presentationNarrativeProvenance(
	request: PresentationBuildRequest,
	evidence: EvidenceRecord[],
	route: AuthorRoute,
	config: Pick<MediaConfig, "fastModel">,
): { templateVersions: string[]; constraintSchemaSha256?: string; evidenceCatalogSha256?: string; constraintBundleSha256?: string } {
	if (!usesNativePresentationConstraint(route, config)) return { templateVersions: [PRESENTATION_TEMPLATE_VERSION, STRUCTURED_OUTPUT_PARSER_VERSION] };
	const document = buildPresentationConstraintDocument(request, buildPresentationEvidenceCatalog(evidence), route.modelId);
	return {
		templateVersions: [PRESENTATION_DRAFT_TEMPLATE_VERSION, STRUCTURED_OUTPUT_PARSER_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION],
		constraintSchemaSha256: document.constraintSchemaSha256,
		evidenceCatalogSha256: document.evidenceCatalogSha256,
		constraintBundleSha256: document.constraintBundleSha256,
	};
}

function deterministicBrief(request: PresentationBuildRequest): NormalizedBrief {
	return { schemaVersion: 1, objective: request.brief.trim(), audience: request.audience?.trim() || "Technical and business stakeholders", desiredAction: "Agree on the next bounded implementation milestone", constraints: ["Use only attributable source facts", "Keep the presentation editable"], tone: ["clear", "confident", "evidence-led"], deliverables: request.dryRun ? ["Validated presentation contract"] : ["Editable PPTX", "PDF", "slide images", "QA package"], factsRequired: [], assumptions: (request.sourcePaths ?? []).length ? [] : ["No external source material was supplied"] };
}

function stateForStage(stage: string): RunState {
	if (stage === "brief") return "contracted";
	if (stage === "evidence") return "evidence_ready";
	if (["narrative", "storyboard", "slide_contract"].includes(stage)) return "planned";
	if (stage === "immutable_assets" || stage === "asset") return "generating";
	if (["pptx", "pdf", "slide_rasters"].includes(stage)) return "rendering";
	if (["structural_qa", "visual_qa"].includes(stage)) return "validating";
	if (stage === "claim_review") return "reviewing";
	return "reviewing";
}

async function artifact(id: string, role: string, filePath: string, mediaType: string): Promise<ArtifactRecord> { const details = await stat(filePath); return { id, role, path: filePath, sha256: await sha256File(filePath), bytes: details.size, mediaType }; }
async function artifactValid(value: ArtifactRecord): Promise<boolean> { const details = await stat(value.path).catch(() => undefined); return Boolean(details?.isFile() && details.size === value.bytes && await sha256File(value.path) === value.sha256); }
function revisionName(revision: number): string { return String(revision).padStart(3, "0"); }
function roleFor(filePath: string): string { if (filePath.endsWith(".pptx")) return "editable-presentation"; if (filePath.endsWith(".pdf")) return "presentation-pdf"; if (filePath.includes(`${path.sep}assets${path.sep}sha256${path.sep}`)) return "generated-visual"; if (filePath.endsWith("contact-sheet.svg")) return "contact-sheet"; if (filePath.endsWith(".png")) return "slide-raster"; if (filePath.includes("claims")) return "claims-manifest"; if (filePath.includes("evidence")) return "evidence-manifest"; if (filePath.includes("qa")) return "qa-report"; if (filePath.includes("assets-r")) return "asset-provenance"; return "presentation-contract"; }
function mediaTypeFor(filePath: string): string { const extension = path.extname(filePath).toLowerCase(); return ({ ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation", ".pdf": "application/pdf", ".png": "image/png", ".svg": "image/svg+xml", ".json": "application/json" } as Record<string, string>)[extension] ?? "application/octet-stream"; }
function combineQa(...reports: QaReport[]): QaReport { return { accepted: reports.every((report) => report.accepted), checks: Object.assign({}, ...reports.map((report, index) => Object.fromEntries(Object.entries(report.checks).map(([key, value]) => [`r${index + 1}.${key}`, value])))), findings: reports.flatMap((report) => report.findings) }; }
function buildResult(record: RunRecord, claims: ContentClaim[]): PresentationBuildResult { return { runId: record.runId, revision: record.revision, state: record.state, resumable: record.resumable, workspace: workspaceFor(record), artifacts: record.artifacts, claims: { total: claims.length, supported: claims.filter((claim) => claim.disposition === "supported").length, unverified: claims.filter((claim) => claim.disposition === "unverified").length }, ...(record.qa ? { qa: record.qa } : {}), ...(record.review ? { review: record.review } : {}), cacheHits: record.cacheHits }; }
function workspaceFor(record: RunRecord): string { let current = record.artifacts[0]?.path ? path.dirname(record.artifacts[0].path) : ""; while (current && path.basename(current) !== record.runId && path.dirname(current) !== current) current = path.dirname(current); return path.basename(current) === record.runId ? current : ""; }
function validateClaimReview(claims: ContentClaim[], review: ReviewReport): void { if (review.verdict !== "accept") throw new MediaFailure("REVIEW_REFUTED", "claim_review", review.findings.join("; ") || "Independent review did not accept the presentation"); for (const claim of claims) { const verdict = review.claimVerdicts[claim.id]; if (!verdict || verdict === "refute" || claim.disposition === "unverified" || (claim.disposition === "supported" && verdict !== "accept")) throw new MediaFailure("REVIEW_REFUTED", "claim_review", `Claim ${claim.id} did not receive an acceptable evidence review verdict`); } }
