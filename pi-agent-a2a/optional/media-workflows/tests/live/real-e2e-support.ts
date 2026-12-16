import { createHash } from "node:crypto";
import { chmod, lstat, mkdir, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import * as path from "node:path";
import { CommandRunner, type CommandResult } from "../../commands.ts";
import type { ImageGenerationRequest, LemonadeApi, LemonadeHealth, LemonadeModel, LoadedModel, UpscaleRequest } from "../../lemonade-client.ts";
import type { MediaPolicy, MediaPolicyContext, MediaPolicyDecision, MediaAction } from "../../policy.ts";
import { DocumentRenderer, type DocumentRenderResult } from "../../presentation/document-renderer.ts";
import { NativePptxRenderer, type PptxRenderResult } from "../../presentation/pptx-renderer.ts";
import type { PresentationAuthor, AuthorRoute, AuthoringOutput } from "../../pi-author.ts";
import type { EvidenceRecord, PresentationBuildRequest, PresentationReviewContext, PresentationSpec, PresentationTheme, QaReport, ReviewReport } from "../../types.ts";

export const REAL_E2E_PREFIX = "/tmp/pi-agent-media-real-e2e-";
export const REAL_FAST_MODEL = "vllm-local/Qwen/Qwen3-8B-AWQ";
export const REAL_DEEP_MODEL = "lemonade/Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL";
export const REAL_IMAGE_MODEL = "SD-Turbo-GGUF";

export type SafeFailureCategory =
	| "PREFLIGHT_ENVIRONMENT"
	| "CAPABILITY_UNAVAILABLE"
	| "AUTHOR_STRUCTURED_OUTPUT"
	| "IMAGE_PROVIDER"
	| "RENDERER"
	| "STRUCTURAL_QA"
	| "VISUAL_QA"
	| "REVIEW"
	| "DURABILITY_OR_SECURITY"
	| "IDEMPOTENCY"
	| "CLEANUP";

export type SafeCheckId =
	| "private_root_setup"
	| "source_locate"
	| "source_original_proof"
	| "source_copy"
	| "source_copy_proof"
	| "env_contract"
	| "config_mode"
	| "config_provider_mode"
	| "config_pull_disabled"
	| "config_image_models"
	| "config_workspace"
	| "pi_executable"
	| "health_read"
	| "health_status"
	| "catalog_read"
	| "image_downloaded"
	| "deep_downloaded"
	| "capability_discovery"
	| "no_mutations"
	| "fast_available"
	| "deep_loaded"
	| "image_available"
	| "pptx_available"
	| "pdf_available"
	| "stack_constructed";

const SAFE_CHECK_IDS = new Set<SafeCheckId>([
	"private_root_setup", "source_locate", "source_original_proof", "source_copy", "source_copy_proof",
	"env_contract", "config_mode", "config_provider_mode", "config_pull_disabled", "config_image_models", "config_workspace",
	"pi_executable", "health_read", "health_status", "catalog_read", "image_downloaded", "deep_downloaded",
	"capability_discovery", "no_mutations", "fast_available", "deep_loaded", "image_available", "pptx_available",
	"pdf_available", "stack_constructed",
]);

export interface SafeFailureClassification {
	category: SafeFailureCategory;
	code: string;
	stage: string;
	checkId?: SafeCheckId;
	modelId?: string;
	provider?: string;
}

export interface RealE2ECounters {
	health: number;
	models: number;
	systemInfo: number;
	systemStats: number;
	loads: string[];
	unloads: string[];
	pulls: string[];
	images: ImageGenerationRequest[];
	upscales: number;
	routes: AuthorRoute[];
	authors: Array<{ runId: string; modelId: string; provider: string }>;
	reviews: Array<{ runId: string; modelId: string }>;
	pptxRenders: number;
	structuralQa: number;
	documentRenders: number;
	policyActions: MediaAction[];
	piSpawns: Array<{ executable: string; args: string[] }>;
	commands: Array<{ executable: string; args: string[]; durationMs: number; exitCode: number | null }>;
}

export function createRealE2ECounters(): RealE2ECounters {
	return {
		health: 0, models: 0, systemInfo: 0, systemStats: 0,
		loads: [], unloads: [], pulls: [], images: [], upscales: 0,
		routes: [], authors: [], reviews: [], pptxRenders: 0, structuralQa: 0, documentRenders: 0, policyActions: [], piSpawns: [], commands: [],
	};
}

export function operationCounts(counters: RealE2ECounters): Record<string, number> {
	return {
		health: counters.health,
		models: counters.models,
		systemInfo: counters.systemInfo,
		systemStats: counters.systemStats,
		load: counters.loads.length,
		unload: counters.unloads.length,
		pull: counters.pulls.length,
		image: counters.images.length,
		upscale: counters.upscales,
		author: counters.authors.length,
		review: counters.reviews.length,
		pptxRender: counters.pptxRenders,
		structuralQa: counters.structuralQa,
		documentRender: counters.documentRenders,
		piSpawn: counters.piSpawns.length,
		command: counters.commands.length,
	};
}

export function operationDelta(before: Record<string, number>, after: Record<string, number>): Record<string, number> {
	return Object.fromEntries(Object.keys(after).map((key) => [key, after[key]! - (before[key] ?? 0)]));
}

export function validateRealE2EEnvironment(env: NodeJS.ProcessEnv, requireOptIn = true): void {
	if (requireOptIn && env.MEDIA_REAL_E2E !== "1") throw new Error("MEDIA_REAL_E2E=1 is required");
	if (env.PI_ASSISTANT_MODE !== "dev") throw new Error("PI_ASSISTANT_MODE=dev is required");
	if (env.MEDIA_FAKE_PROVIDERS !== "false") throw new Error("MEDIA_FAKE_PROVIDERS=false is required");
	if (env.MEDIA_ALLOW_MODEL_PULL !== "false") throw new Error("MEDIA_ALLOW_MODEL_PULL=false is required");
	if (env.MEDIA_FAST_MODEL !== undefined && env.MEDIA_FAST_MODEL !== REAL_FAST_MODEL) throw new Error(`MEDIA_FAST_MODEL must be ${REAL_FAST_MODEL}`);
	if (env.MEDIA_DEEP_MODEL !== undefined && env.MEDIA_DEEP_MODEL !== REAL_DEEP_MODEL) throw new Error(`MEDIA_DEEP_MODEL must be ${REAL_DEEP_MODEL}`);
	for (const name of ["MEDIA_IMAGE_DRAFT_MODEL", "MEDIA_IMAGE_MODEL"] as const) {
		if (env[name] !== REAL_IMAGE_MODEL) throw new Error(`${name} must be ${REAL_IMAGE_MODEL}`);
	}
	for (const name of ["MEDIA_REAL_E2E_KEEP_FAILURES", "MEDIA_REAL_E2E_KEEP_SUCCESS"] as const) {
		if (env[name] !== undefined && env[name] !== "0" && env[name] !== "1") throw new Error(`${name} must be 0 or 1`);
	}
	const raw = env.MEDIA_LEMONADE_BASE_URL;
	if (!raw) throw new Error("MEDIA_LEMONADE_BASE_URL is required");
	const endpoint = new URL(raw);
	if (!(["http:", "https:"] as string[]).includes(endpoint.protocol) || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
		throw new Error("MEDIA_LEMONADE_BASE_URL must be a credential-free HTTP(S) endpoint without query or fragment");
	}
}

export function safeEndpoint(raw: string): string {
	const value = new URL(raw);
	return `${value.protocol}//${value.host}${value.pathname}`.replace(/\/$/, "");
}

export function isAvailableImageCapabilityRecord(value: unknown, modelId: string): boolean {
	if (!value || typeof value !== "object" || Array.isArray(value)) return false;
	const record = value as Record<string, unknown>;
	return record.kind === "image.generate"
		&& record.modelId === modelId
		&& (record.lifecycle === "downloaded" || record.lifecycle === "loaded")
		&& Array.isArray(record.supports)
		&& record.supports.includes("image");
}

export class GuardedInstrumentedLemonadeClient implements LemonadeApi {
	private baseline = new Set<string>();
	private pinned = new Set<string>();
	private protectedModels = new Set<string>();
	private downloaded = new Set<string>();
	private owned = new Set<string>();
	private lifecycleArmed = false;

	constructor(
		private readonly delegate: LemonadeApi,
		readonly counters: RealE2ECounters,
		private readonly allowedOwnedModel: string,
		private readonly beforeImage?: (request: Readonly<ImageGenerationRequest>) => void | Promise<void>,
	) {}

	get dialect(): "/v1" | "/api/v1" { return this.delegate.dialect; }

	armLifecycleProtection(health: LemonadeHealth, models: LemonadeModel[], configuredModels: readonly string[]): void {
		this.baseline = new Set(health.all_models_loaded.map((item) => item.model_name));
		this.pinned = new Set(health.all_models_loaded.filter((item) => item.pinned === true).map((item) => item.model_name));
		this.downloaded = new Set(models.filter((item) => item.downloaded).map((item) => item.id));
		this.protectedModels = new Set(configuredModels.flatMap((item) => [item, unqualified(item)]));
		this.lifecycleArmed = true;
	}

	async health(signal?: AbortSignal): Promise<LemonadeHealth> { this.counters.health += 1; return this.delegate.health(signal); }
	async models(showAll: boolean, signal?: AbortSignal): Promise<LemonadeModel[]> { this.counters.models += 1; return this.delegate.models(showAll, signal); }
	async systemInfo(signal?: AbortSignal): Promise<Record<string, unknown>> { this.counters.systemInfo += 1; return this.delegate.systemInfo(signal); }
	async systemStats(signal?: AbortSignal): Promise<Record<string, unknown>> { this.counters.systemStats += 1; return this.delegate.systemStats(signal); }

	async loadModel(modelId: string, signal?: AbortSignal): Promise<void> {
		this.counters.loads.push(modelId);
		if (!this.lifecycleArmed) throw new Error("Lifecycle mutation attempted before preflight protection was armed");
		if (modelId !== this.allowedOwnedModel || !this.downloaded.has(modelId) || this.baseline.has(modelId) || this.pinned.has(modelId)) {
			throw new Error(`Forbidden model load: ${modelId}`);
		}
		await this.delegate.loadModel(modelId, signal);
		this.owned.add(modelId);
	}

	async unloadModel(modelId: string, signal?: AbortSignal): Promise<void> {
		this.counters.unloads.push(modelId);
		if (!this.lifecycleArmed || modelId !== this.allowedOwnedModel || !this.owned.has(modelId) || this.baseline.has(modelId) || this.pinned.has(modelId)) {
			throw new Error(`Forbidden model unload: ${modelId}`);
		}
		await this.delegate.unloadModel(modelId, signal);
		this.owned.delete(modelId);
	}

	async pullModel(modelId: string, _signal?: AbortSignal): Promise<void> {
		this.counters.pulls.push(modelId);
		throw new Error(`Model pull is forbidden in real E2E: ${modelId}`);
	}

	async generateImage(request: ImageGenerationRequest, signal?: AbortSignal): Promise<Buffer> {
		if (request.model !== this.allowedOwnedModel) throw new Error(`Forbidden image model: ${request.model}`);
		await this.beforeImage?.(Object.freeze({ ...request }));
		this.counters.images.push({ ...request });
		return this.delegate.generateImage(request, signal);
	}

	async upscaleImage(request: UpscaleRequest, signal?: AbortSignal): Promise<Buffer> {
		this.counters.upscales += 1;
		return this.delegate.upscaleImage(request, signal);
	}

	assertLifecycleScope(): void {
		if (this.counters.pulls.length) throw new Error("A model pull was attempted");
		for (const id of [...this.counters.loads, ...this.counters.unloads]) {
			if (id !== this.allowedOwnedModel) throw new Error(`Lifecycle touched a non-owned model: ${id}`);
			if (this.baseline.has(id) || this.pinned.has(id)) throw new Error(`Lifecycle touched a baseline or pinned model: ${id}`);
		}
		for (const protectedId of this.protectedModels) {
			if (protectedId !== this.allowedOwnedModel && this.counters.unloads.includes(protectedId)) throw new Error(`Lifecycle unloaded protected model: ${protectedId}`);
		}
	}

	baselineModels(): string[] { return [...this.baseline].sort(); }
	pinnedModels(): string[] { return [...this.pinned].sort(); }
}

export class InstrumentedPresentationAuthor implements PresentationAuthor {
	constructor(private readonly delegate: PresentationAuthor, private readonly counters: RealE2ECounters, private readonly deepModel: string) {}
	resolveRoute(request: PresentationBuildRequest, evidence: EvidenceRecord[]): AuthorRoute {
		const route = this.delegate.resolveRoute(request, evidence);
		this.counters.routes.push({ ...route, reasons: [...route.reasons] });
		return route;
	}
	async author(runId: string, request: PresentationBuildRequest, evidence: EvidenceRecord[], route: AuthorRoute, signal?: AbortSignal, onSpawn?: () => void | Promise<void>): Promise<AuthoringOutput> {
		this.counters.authors.push({ runId, modelId: route.modelId, provider: route.provider });
		return this.delegate.author(runId, request, evidence, route, signal, onSpawn);
	}
	async review(runId: string, context: PresentationReviewContext, signal?: AbortSignal): Promise<ReviewReport> {
		this.counters.reviews.push({ runId, modelId: this.deepModel });
		return this.delegate.review(runId, context, signal);
	}
}

export class InstrumentedNativePptxRenderer extends NativePptxRenderer {
	constructor(private readonly delegate: NativePptxRenderer, private readonly counters: RealE2ECounters) { super(); }
	override async render(spec: PresentationSpec, theme: PresentationTheme | undefined, outputPath: string, visualAssets: Readonly<Record<string, string>> = {}): Promise<PptxRenderResult> {
		this.counters.pptxRenders += 1;
		return this.delegate.render(spec, theme, outputPath, visualAssets);
	}
	override async structuralQa(result: PptxRenderResult): Promise<QaReport> {
		this.counters.structuralQa += 1;
		return this.delegate.structuralQa(result);
	}
}

export class InstrumentedDocumentRenderer extends DocumentRenderer {
	constructor(config: ConstructorParameters<typeof DocumentRenderer>[0], private readonly delegate: DocumentRenderer, private readonly counters: RealE2ECounters) { super(config); }
	override async render(pptxPath: string, artifactDirectory: string, slideCount: number, signal?: AbortSignal): Promise<DocumentRenderResult> {
		this.counters.documentRenders += 1;
		return this.delegate.render(pptxPath, artifactDirectory, slideCount, signal);
	}
}

export class InstrumentedMediaPolicy implements MediaPolicy {
	get mode() { return this.delegate.mode; }
	constructor(private readonly delegate: MediaPolicy, private readonly counters: RealE2ECounters) {}
	async decide(action: MediaAction, context: MediaPolicyContext): Promise<MediaPolicyDecision> {
		this.counters.policyActions.push(action);
		return this.delegate.decide(action, context);
	}
}

export class InstrumentedCommandRunner extends CommandRunner {
	constructor(private readonly delegate: CommandRunner, private readonly counters: RealE2ECounters) { super(); }
	override async run(executable: string, args: readonly string[], options: { cwd?: string; timeoutMs: number; signal?: AbortSignal; maxBytes?: number; stdoutJsonlEventTypes?: readonly string[]; onSpawn?: () => void | Promise<void> }): Promise<CommandResult> {
		const safeArgs = safeCommandArgs(executable, args);
		if (path.basename(executable) === "pi") this.counters.piSpawns.push({ executable, args: safeArgs });
		const started = Date.now();
		try {
			const result = await this.delegate.run(executable, args, options);
			this.counters.commands.push({ executable, args: safeArgs, durationMs: result.durationMs, exitCode: result.exitCode });
			return result;
		} catch (error) {
			this.counters.commands.push({ executable, args: safeArgs, durationMs: Date.now() - started, exitCode: null });
			throw error;
		}
	}
}

export function classifyRealE2EFailure(input: { code?: string; stage?: string; checkId?: string; modelId?: string; provider?: string }, fallback: SafeFailureCategory = "DURABILITY_OR_SECURITY"): SafeFailureClassification {
	const stage = typeof input.stage === "string" && input.stage ? input.stage.slice(0, 80) : "unknown";
	const code = typeof input.code === "string" && input.code ? input.code.slice(0, 80) : "UNKNOWN";
	const category: SafeFailureCategory =
		stage === "preflight" || stage === "config" ? "PREFLIGHT_ENVIRONMENT"
			: code === "CAPABILITY_UNAVAILABLE" || code === "MODEL_NOT_INSTALLED" ? "CAPABILITY_UNAVAILABLE"
				: code === "STRUCTURED_OUTPUT_INVALID" && ["narrative", "slide_contract", "immutable_assets"].includes(stage) ? "AUTHOR_STRUCTURED_OUTPUT"
					: stage === "narrative" ? "AUTHOR_STRUCTURED_OUTPUT"
						: stage === "immutable_assets" || stage === "asset" || stage === "lease" || stage === "provider" ? "IMAGE_PROVIDER"
							: stage === "structural_qa" ? "STRUCTURAL_QA"
								: stage === "visual_qa" ? "VISUAL_QA"
									: stage === "claim_review" ? "REVIEW"
										: stage === "idempotency" ? "IDEMPOTENCY"
											: ["pptx", "layout_plan", "pdf", "pdfinfo", "pdf_text", "slide_rasters", "authoritative_copy"].includes(stage) ? "RENDERER"
												: fallback;
	return {
		category,
		code,
		stage,
		...(isSafeCheckId(input.checkId) ? { checkId: input.checkId } : {}),
		...(input.modelId ? { modelId: input.modelId.slice(0, 160) } : {}),
		...(input.provider ? { provider: input.provider.slice(0, 80) } : {}),
	};
}

function isSafeCheckId(value: string | undefined): value is SafeCheckId {
	return typeof value === "string" && SAFE_CHECK_IDS.has(value as SafeCheckId);
}

export async function snapshotFileState(root: string): Promise<Record<string, { sha256: string; bytes: number; mode: number; mtimeNs: string }>> {
	const result: Record<string, { sha256: string; bytes: number; mode: number; mtimeNs: string }> = {};
	for (const filePath of await walkFiles(root)) {
		const details = await stat(filePath, { bigint: true });
		result[path.relative(root, filePath)] = {
			sha256: await hashFile(filePath),
			bytes: Number(details.size),
			mode: Number(details.mode & 0o777n),
			mtimeNs: String(details.mtimeNs),
		};
	}
	return result;
}

export async function assertPrivateStateTree(root: string): Promise<void> {
	const queue = [root];
	while (queue.length) {
		const current = queue.shift()!;
		const details = await lstat(current);
		if (details.isSymbolicLink()) throw new Error(`Private state contains symlink: ${path.relative(root, current)}`);
		if (details.isDirectory()) {
			if ((details.mode & 0o777) !== 0o700) throw new Error(`Private directory mode is not 0700: ${path.relative(root, current)}`);
			for (const name of await readdir(current)) queue.push(path.join(current, name));
		} else if (details.isFile() && (details.mode & 0o777) !== 0o600) {
			throw new Error(`Private file mode is not 0600: ${path.relative(root, current)}`);
		}
	}
}

export async function writeScrubbedSummary(root: string, summary: Record<string, unknown>): Promise<string> {
	await mkdir(root, { recursive: true, mode: 0o700 });
	await chmod(root, 0o700);
	const summaryPath = path.join(root, "real-e2e-summary.json");
	const safe = JSON.stringify(summary, (_key, value) => typeof value === "string" ? value.replace(/\bBearer\s+\S+/gi, "Bearer [REDACTED]").replace(/\bsk-[A-Za-z0-9_-]+\b/g, "[REDACTED]") : value, 2);
	await writeFile(summaryPath, `${safe}\n`, { mode: 0o600 });
	await chmod(summaryPath, 0o600);
	return summaryPath;
}

export async function cleanupOrRetainRealE2ERoot(root: string, success: boolean, env: NodeJS.ProcessEnv, report: (line: string) => void = console.log): Promise<boolean> {
	if (!root.startsWith(REAL_E2E_PREFIX)) throw new Error("Refusing to clean or retain a non-E2E root");
	const keep = success ? env.MEDIA_REAL_E2E_KEEP_SUCCESS === "1" : env.MEDIA_REAL_E2E_KEEP_FAILURES === "1";
	if (keep) {
		report(root);
		return true;
	}
	await rm(root, { recursive: true, force: true });
	return false;
}

export async function hashFile(filePath: string): Promise<string> {
	return createHash("sha256").update(await readFile(filePath)).digest("hex");
}

async function walkFiles(root: string): Promise<string[]> {
	const files: string[] = [];
	const queue = [root];
	while (queue.length) {
		const current = queue.shift()!;
		for (const entry of await readdir(current, { withFileTypes: true })) {
			const child = path.join(current, entry.name);
			if (entry.isDirectory()) queue.push(child);
			else if (entry.isFile()) files.push(child);
			else throw new Error(`Unsupported filesystem entry in E2E state: ${path.relative(root, child)}`);
		}
	}
	return files.sort();
}

function unqualified(model: string): string {
	return model.includes("/") ? model.split("/").slice(1).join("/") : model;
}

function safeCommandArgs(executable: string, args: readonly string[]): string[] {
	const result = [...args];
	if (path.basename(executable) === "pi" && result.length) result[result.length - 1] = "[PROMPT_REDACTED]";
	return result.map((value) => value.replace(/\bBearer\s+\S+/gi, "Bearer [REDACTED]").slice(0, 1_024));
}
