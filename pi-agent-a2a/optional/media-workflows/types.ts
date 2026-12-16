export type AssistantMode = "dev" | "enforced";
export type WorkflowType = "presentation" | "asset";
export type QualityTier = "draft" | "standard" | "premium";

export type MediaErrorCode =
	| "INVALID_INPUT"
	| "INVALID_MODE"
	| "INVALID_STATE_TRANSITION"
	| "CLAIM_CONFLICT"
	| "SOURCE_CHANGED"
	| "CAPABILITY_UNAVAILABLE"
	| "MODEL_NOT_INSTALLED"
	| "MODEL_LOAD_FAILED"
	| "RESOURCE_EXHAUSTED"
	| "PROVIDER_TIMEOUT"
	| "PROVIDER_RATE_LIMITED"
	| "PROVIDER_BAD_RESPONSE"
	| "STRUCTURED_OUTPUT_INVALID"
	| "RENDER_FAILED"
	| "VALIDATION_FAILED"
	| "REVIEW_REFUTED"
	| "CANCELLED"
	| "IDEMPOTENCY_KEY_CONFLICT"
	| "RUN_NOT_FOUND"
	| "INTERNAL_ERROR";

export interface MediaToolError {
	code: MediaErrorCode;
	stage: string;
	message: string;
	retryable: boolean;
	diagnosticId?: string;
	kind?: StructuredOutputFailureKind;
	requiresNewRevision?: boolean;
}

export type StructuredOutputFailureKind =
	| "pi_jsonl_invalid"
	| "assistant_message_missing"
	| "assistant_text_empty"
	| "assistant_stop_length"
	| "assistant_stop_error"
	| "response_capture_truncated"
	| "json_syntax_invalid"
	| "json_root_invalid"
	| "json_candidate_ambiguous"
	| "schema_invalid"
	| "legacy_unknown";

export interface StructuredSchemaIssue {
	code: string;
	path: string;
}

export type AssistantStopReason = "stop" | "length" | "error" | "aborted" | "cancelled" | "unknown";

export interface FailureDiagnosticSummary {
	diagnosticId: string;
	code: MediaErrorCode;
	stage: string;
	phase: "transport" | "event_decode" | "extract" | "parse" | "schema" | "workflow";
	kind: StructuredOutputFailureKind;
	retryable: boolean;
	requiresNewRevision: boolean;
	modelId?: string;
	provider?: string;
	stopReason?: AssistantStopReason;
	parserVersion?: string;
	responseChars?: number;
	responseCapturedBytes?: number;
	responseTruncated?: boolean;
	suggestedAction: string;
}

export interface StructuredOutputMetadata {
	parserVersion: string;
	provider: string;
	modelId: string;
	templateVersion?: string;
	wireVersion?: string;
	compilerVersion?: string;
	constraintVersion?: string;
	constraintSchemaSha256?: string;
	evidenceCatalogSha256?: string;
	constraintBundleSha256?: string;
	constraintApplied?: boolean;
	durationMs: number;
	exitCode: number | null;
	stdoutBytes: number;
	stdoutCapturedBytes: number;
	stdoutTruncated: boolean;
	stdoutFilteredBytes?: number;
	stderrBytes: number;
	stderrCapturedBytes: number;
	stderrTruncated: boolean;
	totalLines: number;
	validJsonlLines: number;
	invalidJsonlLines: number;
	assistantEventCount: number;
	selectedEventType?: "message_end" | "turn_end";
	stopReason?: AssistantStopReason;
	inputTokens?: number;
	outputTokens?: number;
	responseChars?: number;
	extractionStrategy?: "exact" | "outer_fence" | "balanced_object";
	schemaIssueCount?: number;
}

export interface PrivateFailureDiagnostic extends StructuredOutputMetadata {
	diagnosticId: string;
	code: MediaErrorCode;
	stage: string;
	phase: FailureDiagnosticSummary["phase"];
	kind: StructuredOutputFailureKind;
	retryable: boolean;
	requiresNewRevision: boolean;
	responseCapturedBytes?: number;
	responseTruncated?: boolean;
	suggestedAction: string;
	assistantTextSha256?: string;
	candidateSha256?: string;
	schemaIssues?: StructuredSchemaIssue[];
	draftPath?: string;
	draftSha256?: string;
}

export interface ProviderFailureDiagnostic extends StructuredOutputMetadata {
	diagnosticId: string;
	code: "PROVIDER_BAD_RESPONSE";
	stage: "narrative" | "claim_review";
	phase: "transport";
	retryable: boolean;
	requiresNewRevision: boolean;
	stderrSha256: string;
	suggestedAction: string;
}

export interface ToolEnvelope<T> {
	ok: boolean;
	mode: AssistantMode;
	runId?: string;
	value?: T;
	errors: MediaToolError[];
}

export class MediaFailure extends Error {
	constructor(
		readonly code: MediaErrorCode,
		readonly stage: string,
		message: string,
		readonly retryable = false,
		readonly safeCause?: string,
		readonly diagnostic?: PrivateFailureDiagnostic,
		readonly providerDiagnostic?: ProviderFailureDiagnostic,
	) {
		super(message);
		this.name = "MediaFailure";
	}

	toToolError(): MediaToolError {
		const { code, retryable, stage, diagnostic, providerDiagnostic } = this;
		const info = diagnostic ?? providerDiagnostic;
		const result: MediaToolError = { code, retryable, stage, message: redactSensitiveText(this.message) };
		if (info) {
			result.requiresNewRevision = info.requiresNewRevision;
			result.diagnosticId = info.diagnosticId;
		}
		if (diagnostic) result.kind = diagnostic.kind;
		return result;
	}
}

export function toMediaError(error: unknown, stage = "internal"): MediaToolError {
	if (error instanceof MediaFailure) return error.toToolError();
	return {
		code: "INTERNAL_ERROR",
		stage,
		message: redactSensitiveText(error instanceof Error ? error.message : String(error)).slice(0, 512),
		retryable: false,
	};
}

// Apply the block filters first, including truncated error output. Matching
// a quoted field consumes escaped quotes and embedded whitespace as well.
const hidden = "[REDACTED]";
const privateMaterial = /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)/gi;
const inlineCredential = /\b(?:bearer|basic)\s+[^\s,;"']+|\b(?:sk-|ghp_|github_pat_)[\w-]{8,}/gi;
const sensitiveAssignment = /\b(?:pass(?:word|wd)|(?:access[-_ ]?|refresh[-_ ]?)?token|(?:client[-_ ]?)?secret|api[-_ ]?key)["']?\s*[:=]\s*(?:"(?:\\[\s\S]|[^"\\])*(?:"|$)|'(?:\\[\s\S]|[^'\\])*(?:'|$)|[^\s,;]+)/gi;

export function redactSensitiveText(text: string): string {
	let safe = text.replace(privateMaterial, hidden);
	safe = safe.replace(inlineCredential, hidden);
	return safe.replace(sensitiveAssignment, hidden);
}

export type CapabilityKind =
	| "llm.fast"
	| "llm.deep"
	| "image.generate"
	| "image.edit"
	| "image.upscale"
	| "audio.tts"
	| "audio.voice_clone"
	| "audio.voice_design"
	| "audio.transcribe"
	| "audio.music"
	| "audio.sfx"
	| "presentation.pptx"
	| "presentation.pdf"
	| "video.compose"
	| "avatar.render"
	| "video.generate"
	| "publish.local"
	| "publish.youtube";

export interface CapabilityRecord {
	id: string;
	kind: CapabilityKind;
	provider: "pi" | "lemonade" | "local" | "sidecar";
	modelId?: string;
	endpoint?: string;
	qualityTier: QualityTier;
	lifecycle: "available" | "downloaded" | "loaded" | "missing" | "unhealthy";
	backend?: string;
	concurrencyKey: string;
	supportsSeed: boolean;
	supports?: string[];
	downloadBytes?: number;
	lastCheckedAt: string;
	reason?: string;
}

export interface ResourceSnapshot {
	fitPrediction: "unknown";
	totalPhysicalMemory?: string | number;
	usedMemoryGb?: number;
	vramUsedGb?: number;
	diskFreeBytes?: number;
	loadedModels: string[];
	backends: string[];
}

export interface CapabilitySnapshot {
	records: CapabilityRecord[];
	resources: ResourceSnapshot;
	dialect: "/v1" | "/api/v1";
	warnings: string[];
}

export type RunState =
	| "created"
	| "claimed"
	| "contracted"
	| "evidence_ready"
	| "planned"
	| "generating"
	| "authored"
	| "rendering"
	| "validating"
	| "reviewing"
	| "completed"
	| "failed"
	| "cancelled";

export type PresentationStage =
	| "brief"
	| "evidence"
	| "narrative"
	| "storyboard"
	| "slide_contract"
	| "immutable_assets"
	| "pptx"
	| "pdf"
	| "slide_rasters"
	| "structural_qa"
	| "visual_qa"
	| "claim_review"
	| "package";

export interface MediaLedgerEvent {
	schemaVersion: 1;
	eventId: string;
	timestamp: string;
	runId: string;
	revision: number;
	mode: AssistantMode;
	workflow: WorkflowType;
	type: string;
	stage?: string;
	attempt?: number;
	durationMs?: number;
	modelId?: string;
	provider?: string;
	seed?: number;
	requestHash?: string;
	artifactIds?: string[];
	details: Record<string, string | number | boolean | null>;
}

export type MediaLedgerInput = Omit<MediaLedgerEvent, "schemaVersion" | "eventId" | "timestamp">;

export interface WriterClaim {
	schemaVersion: 1;
	runId: string;
	revision: number;
	writerAgentId: string;
	writerPid: number;
	nonce: string;
	inputHash: string;
	acquiredAt: string;
	heartbeatAt: string;
	expiresAt: string;
	status: "active" | "released" | "abandoned";
}

export interface NormalizedBrief {
	schemaVersion: 1;
	objective: string;
	audience: string;
	desiredAction: string;
	constraints: string[];
	tone: string[];
	deliverables: string[];
	factsRequired: string[];
	assumptions: string[];
}

export interface EvidenceRecord {
	id: string;
	sourcePathOrUrl: string;
	sourceHash?: string;
	locator: string;
	summary: string;
	extractedFacts: string[];
	collectedAt: string;
}

export type ClaimDisposition = "supported" | "inference" | "opinion" | "unverified";

export interface ContentClaim {
	id: string;
	text: string;
	disposition: ClaimDisposition;
	evidenceIds: string[];
	usedIn: Array<{ artifact: string; location: string }>;
	reviewerVerdict?: "accept" | "refute" | "uncertain";
}

export type SlideLayout =
	| "title"
	| "section"
	| "bullets"
	| "two-column"
	| "image-focus"
	| "quote"
	| "metrics"
	| "timeline"
	| "closing";

export interface SlideSpec {
	id: string;
	order: number;
	layout: SlideLayout;
	title: string;
	subtitle?: string;
	bullets: string[];
	bodyBlocks: Array<{ heading?: string; text: string }>;
	metrics: Array<{ value: string; label: string }>;
	visualAssetIds: string[];
	speakerNotes: string;
	claimIds: string[];
	sourceFootnotes: string[];
}

export interface PresentationSpec {
	schemaVersion: 1;
	title: string;
	subtitle?: string;
	audience: string;
	aspectRatio: "16:9" | "4:3";
	themeId: string;
	slides: SlideSpec[];
}

export interface PresentationTheme {
	name?: string;
	brandAssetPaths?: string[];
	primaryColor?: string;
	accentColor?: string;
	fontFamily?: string;
}

export interface PresentationVisualRequirement {
	kind: "image";
	exactCount: 1;
	style: "abstract";
	qualityTier: QualityTier;
	textPolicy: "prohibit-letters-logos-watermarks-ui";
	placementLayout: "image-focus";
	dimensions: { width: number; height: number };
}

export interface PresentationBuildRequest {
	brief: string;
	cwd: string;
	projectSlug?: string;
	sourcePaths?: string[];
	audience?: string;
	slideCount?: number;
	aspectRatio?: "16:9" | "4:3";
	theme?: PresentationTheme;
	visualRequirement?: PresentationVisualRequirement;
	forceModel?: "auto" | "fast" | "deep";
	idempotencyKey?: string;
	dryRun?: boolean;
}

export interface ArtifactRecord {
	id: string;
	role: string;
	path: string;
	sha256: string;
	bytes: number;
	mediaType: string;
}

export interface QaFinding {
	id: string;
	severity: "info" | "warning" | "error";
	message: string;
	location?: string;
}

export interface QaReport {
	accepted: boolean;
	checks: Record<string, boolean | number | string>;
	findings: QaFinding[];
}

export interface ReviewReport {
	verdict: "accept" | "refute" | "uncertain";
	findings: string[];
	claimVerdicts: Record<string, "accept" | "refute" | "uncertain">;
}

export interface PresentationBuildResult {
	runId: string;
	revision: number;
	state: RunState;
	resumable: boolean;
	workspace: string;
	artifacts: ArtifactRecord[];
	claims: { total: number; supported: number; unverified: number };
	qa?: QaReport;
	review?: ReviewReport;
	cacheHits: string[];
}

export interface AssetRequest {
	id: string;
	kind: "image";
	purpose: string;
	prompt: string;
	negativePrompt?: string;
	dimensions?: { width: number; height: number };
	qualityTier: QualityTier;
	seed: number;
	claimIds: string[];
}

export interface RunRecord {
	schemaVersion: 1;
	runId: string;
	workflow: WorkflowType;
	mode: AssistantMode;
	revision: number;
	state: RunState;
	activeStage?: string;
	createdAt: string;
	updatedAt: string;
	inputHash: string;
	request: PresentationBuildRequest | AssetGenerateRequest;
	artifacts: ArtifactRecord[];
	qa?: QaReport;
	review?: ReviewReport;
	errors: MediaToolError[];
	resumable: boolean;
	cacheHits: string[];
	writerNonce?: string;
	semanticCommitted?: boolean;
	semanticWriterInvoked?: boolean;
	lastFailure?: FailureDiagnosticSummary;
	resolvedRoute?: { modelId: string; provider: string; reasons: string[] };
}

export interface GeneratedAsset {
	assetId: string;
	sha256: string;
	relativePath: string;
	mediaType: string;
	bytes: number;
	modelId: string;
	provider: string;
	seed?: number;
	requestHash: string;
	promptHash?: string;
	sourceAssetHashes: string[];
	role: "content";
	sensitive: false;
	createdAt: string;
	generationSeconds: number;
}

export interface AssetGenerateRequest {
	kind: "image" | "upscale";
	prompt?: string;
	inputPaths?: string[];
	model?: string;
	qualityTier?: QualityTier;
	width?: number;
	height?: number;
	seed?: number;
	idempotencyKey?: string;
	cwd: string;
}

export interface StageRecord {
	schemaVersion: 1;
	workflow: WorkflowType;
	revision: number;
	stage: string;
	key: string;
	state: "completed" | "failed";
	startedAt: string;
	finishedAt: string;
	attempts: Array<{
		attempt: number;
		startedAt: string;
		finishedAt: string;
		status: "completed" | "failed";
		provider?: string;
		modelId?: string;
		errorCode?: MediaErrorCode;
		durationMs?: number;
		diagnosticId?: string;
		failureKind?: StructuredOutputFailureKind;
		diagnosticPath?: string;
		diagnosticSha256?: string;
	}>;
	inputHashes: string[];
	outputHashes: string[];
	outputs: Array<{ path: string; sha256: string; bytes: number }>;
	dependencies: string[];
	configurationFingerprint: string;
	modelIds: string[];
	templateVersions: string[];
	rendererVersions: string[];
	validatorVersion: string;
	validatorAccepted: boolean;
}

export interface AuthoringResult {
	brief: NormalizedBrief;
	presentation: PresentationSpec;
	claims: ContentClaim[];
	assetRequests: AssetRequest[];
}

export interface PresentationReviewContext {
	authoring: AuthoringResult;
	evidence: EvidenceRecord[];
	qa: QaReport;
	renderedPages: Array<{ page: number; text: string; sha256: string }>;
	artifacts: {
		pdf: { path: string; sha256: string };
		rasters: Array<{ path: string; sha256: string }>;
		contactSheet: { path: string; sha256: string };
	};
}
