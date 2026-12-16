import * as os from "node:os";
import * as path from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import type { MediaConfig } from "./config.ts";
import { CommandRunner } from "./commands.ts";
import { fixtureAuthoring } from "./presentation/fixture-author.ts";
import { PRESENTATION_TEMPLATE_VERSION, validateAuthoringResult } from "./presentation/contracts.ts";
import {
	PRESENTATION_AUTHORING_COMPILER_VERSION,
	PRESENTATION_AUTHORING_DRAFT_VERSION,
	PRESENTATION_DRAFT_TEMPLATE_VERSION,
	buildPresentationEvidenceCatalog,
	validatePresentationDraft,
	type PresentationAuthoringDraftV2,
	type PresentationEvidenceCatalogV1,
} from "./presentation/authoring-draft.ts";
import { PRESENTATION_RESPONSE_CONSTRAINT_VERSION } from "./presentation/authoring-json-schema.ts";
import { hasExactPresentationConstraintAttestation, preparePresentationConstraintBundle } from "./presentation/authoring-constraint.ts";
import { MediaScheduler } from "./scheduler.ts";
import { parsePiStructuredOutput, STRUCTURED_OUTPUT_PARSER_VERSION } from "./structured-output.ts";
import type { AuthoringResult, EvidenceRecord, PresentationBuildRequest, PresentationReviewContext, ProviderFailureDiagnostic, ReviewReport, StructuredOutputMetadata } from "./types.ts";
import { MediaFailure } from "./types.ts";

export interface AuthorRoute { modelId: string; provider: string; reasons: string[] }
interface AuthoringOutputBase { modelId: string; provider: string; routeReasons: string[] }
export type AuthoringOutput =
	| (AuthoringOutputBase & { result: AuthoringResult; draft?: never; structuredOutput?: StructuredOutputMetadata })
	| (AuthoringOutputBase & { draft: PresentationAuthoringDraftV2; result?: never; structuredOutput: StructuredOutputMetadata });

export interface PresentationAuthor {
	resolveRoute(request: PresentationBuildRequest, evidence: EvidenceRecord[]): AuthorRoute;
	author(runId: string, request: PresentationBuildRequest, evidence: EvidenceRecord[], route: AuthorRoute, signal?: AbortSignal, onSpawn?: () => void | Promise<void>): Promise<AuthoringOutput>;
	review(runId: string, context: PresentationReviewContext, signal?: AbortSignal): Promise<ReviewReport>;
}

type PresentationConstraintPreparer = typeof preparePresentationConstraintBundle;

export class PiPresentationAuthor implements PresentationAuthor {
	constructor(
		private readonly config: MediaConfig,
		private readonly runner = new CommandRunner(),
		private readonly scheduler = new MediaScheduler(config),
		private readonly prepareConstraint: PresentationConstraintPreparer = preparePresentationConstraintBundle,
	) {}

	resolveRoute(request: PresentationBuildRequest, evidence: EvidenceRecord[]): AuthorRoute {
		if (this.config.fakeProviders) return { modelId: "fixture-author-v1", provider: "fixture", reasons: ["FIXTURE_DETERMINISTIC"] };
		return routeModel(request, evidence, this.config);
	}

	async author(runId: string, request: PresentationBuildRequest, evidence: EvidenceRecord[], route: AuthorRoute, signal?: AbortSignal, onSpawn?: () => void | Promise<void>): Promise<AuthoringOutput> {
		if (this.config.fakeProviders) {
			await onSpawn?.();
			return { result: fixtureAuthoring(request, evidence), modelId: route.modelId, provider: route.provider, routeReasons: route.reasons };
		}
		const constrained = usesNativePresentationConstraint(route, this.config);
		const catalog = constrained ? buildPresentationEvidenceCatalog(evidence) : undefined;
		const prompt = constrained ? authorDraftPrompt(request, evidence) : authorPrompt(request, evidence);
		const tier = route.modelId === this.config.deepModel ? "deep" : "fast";
		const parsed = await this.scheduler.withAuthor(runId, tier, signal, () => this.runAuthorJson(prompt, request, route, catalog, signal, onSpawn));
		return parsed.kind === "draft"
			? { draft: parsed.value, modelId: route.modelId, provider: route.provider, routeReasons: route.reasons, structuredOutput: parsed.metadata }
			: { result: parsed.value, modelId: route.modelId, provider: route.provider, routeReasons: route.reasons, structuredOutput: parsed.metadata };
	}

	async review(runId: string, context: PresentationReviewContext, signal?: AbortSignal): Promise<ReviewReport> {
		if (this.config.fakeProviders) {
			const evidence = new Map(context.evidence.map((item) => [item.id, item]));
			const claimVerdicts: Record<string, "accept" | "refute" | "uncertain"> = Object.fromEntries(context.authoring.claims.map((claim): [string, "accept" | "refute" | "uncertain"] => {
				if (claim.disposition === "unverified") return [claim.id, "uncertain"];
				if (claim.disposition !== "supported") return [claim.id, "accept"];
				const accepted = claim.evidenceIds.length > 0 && claim.evidenceIds.every((id) => evidence.get(id)?.extractedFacts.some((fact) => fixtureClaimMatches(claim.text, fact)));
				return [claim.id, accepted ? "accept" : "refute"];
			}));
			const refuted = Object.entries(claimVerdicts).filter(([, verdict]) => verdict === "refute").map(([id]) => id);
			return { verdict: refuted.length || !context.qa.accepted ? "refute" : "accept", findings: refuted.map((id) => `${id} is not supported by its cited extracted fact`), claimVerdicts };
		}
		const prompt = `Act as an independent evidence and presentation reviewer. Review the authoring contract, full evidence records, deterministic QA, extracted text for every rendered page, and artifact paths/hashes below. You are a text-only reviewer: the raster and contact-sheet paths and hashes prove which rendered artifacts were checked by deterministic visual QA; do not claim you inspected pixels. Refute a supported claim unless its cited evidence record contains an extracted fact that supports it. Verify usedIn, slide claimIds, footnotes, notes, artifact hashes, page copy, and QA are consistent. Do not rewrite the presentation. Return only JSON matching {"verdict":"accept|refute|uncertain","findings":["..."],"claimVerdicts":{"claim-id":"accept|refute|uncertain"}}.\nREVIEW_CONTEXT=${JSON.stringify(context)}`;
		const value = await this.scheduler.withReviewer(runId, signal, () => this.runReviewJson(prompt, this.config.deepModel, signal));
		if (!isReview(value)) throw new MediaFailure("STRUCTURED_OUTPUT_INVALID", "claim_review", "Reviewer returned an invalid review object");
		return value;
	}

	private async runAuthorJson(prompt: string, request: PresentationBuildRequest, route: AuthorRoute, catalog: PresentationEvidenceCatalogV1 | undefined, signal?: AbortSignal, onSpawn?: () => void | Promise<void>) {
		const temporary = await mkdtemp(path.join(os.tmpdir(), "media-author-"));
		try {
			await chmod(temporary, 0o700);
			const systemPath = path.join(temporary, "system.md");
			await writeFile(systemPath, "You are the sole semantic writer in an evidence-first presentation workflow. Return exactly one strict JSON root object with no prose or Markdown. Never claim that you changed files.", { mode: 0o600 });
			await chmod(systemPath, 0o600);
			const constrained = usesNativePresentationConstraint(route, this.config);
			if (constrained && !catalog) throw new Error("presentation evidence catalog missing");
			const bundle = constrained ? await this.prepareConstraint(temporary, request, catalog!, route.modelId) : undefined;
			const args = [
				"--mode", "json", "-p", "--no-session", "--approve", "--model", route.modelId, "--thinking", "off", "--no-tools",
				...(bundle ? ["--no-extensions", "--extension", bundle.extensionPath, "--no-skills", "--no-prompt-templates", "--no-context-files"] : []),
				"--append-system-prompt", systemPath, prompt,
			];
			const result = await this.runner.run("pi", args, {
				cwd: process.cwd(), timeoutMs: this.config.providerTimeoutMs, maxBytes: 2_000_000, stdoutJsonlEventTypes: ["message_end", "turn_end"], ...(signal ? { signal } : {}), ...(onSpawn ? { onSpawn } : {}),
			});
			const constraintMetadata = bundle ? {
				constraintVersion: PRESENTATION_RESPONSE_CONSTRAINT_VERSION,
				constraintSchemaSha256: bundle.schemaSha256,
				evidenceCatalogSha256: bundle.evidenceCatalogSha256,
				constraintBundleSha256: bundle.bundleSha256,
				constraintApplied: true as const,
			} : undefined;
			if (bundle && !hasExactPresentationConstraintAttestation(result.stderr, result.stderrTruncated, bundle.schemaSha256, bundle.bundleSha256)) throw constraintAttestationFailure(result, route, bundle);
			if (result.exitCode !== 0) throw providerExitFailure(result, "narrative", route.modelId, route.provider, constraintMetadata);
			if (bundle) {
				const parsed = parsePiStructuredOutput(result, route, (value) => validatePresentationDraft(value, {
					slideCount: request.slideCount ?? 6,
					evidenceCatalog: catalog!,
					...(request.visualRequirement ? { visualRequirement: request.visualRequirement } : {}),
				}));
				return {
					kind: "draft" as const,
					...parsed,
					metadata: {
						...parsed.metadata,
						templateVersion: PRESENTATION_DRAFT_TEMPLATE_VERSION,
						wireVersion: PRESENTATION_AUTHORING_DRAFT_VERSION,
						compilerVersion: PRESENTATION_AUTHORING_COMPILER_VERSION,
						...constraintMetadata,
					},
				};
			}
			const parsed = parsePiStructuredOutput(result, route, validateAuthoringResult);
			return { kind: "final" as const, ...parsed };
		} finally {
			await rm(temporary, { recursive: true, force: true });
		}
	}

	private async runReviewJson(prompt: string, modelId: string, signal?: AbortSignal): Promise<unknown> {
		const temporary = await mkdtemp(path.join(os.tmpdir(), "media-author-review-"));
		try {
			const systemPath = path.join(temporary, "system.md");
			await writeFile(systemPath, "You are an independent reviewer. Output strict JSON only. Never claim that you changed files.", { mode: 0o600 });
			const result = await this.runner.run("pi", ["--mode", "json", "-p", "--no-session", "--approve", "--model", modelId, "--thinking", "off", "--no-tools", "--append-system-prompt", systemPath, prompt], {
				cwd: process.cwd(), timeoutMs: this.config.providerTimeoutMs, maxBytes: 2_000_000, ...(signal ? { signal } : {}),
			});
			if (result.exitCode !== 0) throw providerExitFailure(result, "claim_review", modelId, providerFor(modelId));
			const assistant = extractAssistant(result.stdout);
			try { return JSON.parse(stripFence(assistant)); }
			catch (error) { throw new MediaFailure("STRUCTURED_OUTPUT_INVALID", "claim_review", "Pi reviewer did not return JSON", false, String(error)); }
		} finally { await rm(temporary, { recursive: true, force: true }); }
	}
}

export function routeModel(request: PresentationBuildRequest, evidence: EvidenceRecord[], config: MediaConfig): AuthorRoute {
	if (request.forceModel === "fast") return { modelId: config.fastModel, provider: providerFor(config.fastModel), reasons: ["FAST_FORCED"] };
	if (request.forceModel === "deep") return { modelId: config.deepModel, provider: providerFor(config.deepModel), reasons: ["DEEP_FORCED"] };
	const reasons: string[] = [];
	if (evidence.length > 5) reasons.push("MULTI_SOURCE_SYNTHESIS");
	if ((request.slideCount ?? 6) > 25) reasons.push("LONG_FORM");
	if (/\b(financial|legal|medical|security|public commitment)\b/i.test(request.brief)) reasons.push("CONSEQUENTIAL_CLAIMS");
	if (evidence.some((item) => /\b(architecture|source code|research|technical)\b/i.test(`${item.sourcePathOrUrl} ${item.summary}`)) && Boolean(request.audience)) reasons.push("TECHNICAL_NARRATIVE");
	return reasons.length ? { modelId: config.deepModel, provider: providerFor(config.deepModel), reasons } : { modelId: config.fastModel, provider: providerFor(config.fastModel), reasons: ["FAST_DEFAULT"] };
}

export function usesNativePresentationConstraint(route: AuthorRoute, config: Pick<MediaConfig, "fastModel">): boolean {
	return route.modelId === config.fastModel && route.provider.startsWith("vllm");
}

function authorPrompt(request: PresentationBuildRequest, evidence: EvidenceRecord[]): string {
	const exactThreeFactPlan = request.dryRun && (request.slideCount ?? 6) === 3 && evidence.length === 1 && evidence[0]!.extractedFacts.length === 3;
	const planOnlyLimit = exactThreeFactPlan
		? "This is a compact three-fact plan-only contract. Return exactly three slides and exactly three supported claims. claim-001, claim-002, and claim-003 text MUST exactly copy extractedFacts 1, 2, and 3 respectively from evidence-001. Each claim evidenceIds is [\"evidence-001\"] and usedIn has exactly one matching {\"artifact\":\"presentation\",\"location\":\"slide-00N\"}. Each matching slide claimIds contains only claim-00N and sourceFootnotes MUST equal [\"evidence-001\"]. Every slide speakerNotes MUST equal exactly \"Source: evidence-001.\"; do not paraphrase or omit that field. Use one short bullet per slide, empty bodyBlocks/metrics/visualAssetIds, and assetRequests:[]. Keep the complete minified response concise, but never truncate or omit required fields."
		: request.dryRun
			? "This is a compact plan-only contract. Keep every factual claim evidence-bound, every required field present, and the complete minified response concise; never truncate JSON or omit semantic bindings."
			: "Keep each brief array to at most two short items, each slide to at most three short bullets and one short body block, and speaker notes to two concise sentences. Use empty metrics/visualAssetIds where they add no value and omit asset requests unless a visual is essential.";
	const mandatorySlideKeys = "Each slide has exactly these 11 mandatory keys: id, order, claimIds, sourceFootnotes, layout, title, bullets, bodyBlocks, metrics, visualAssetIds, speakerNotes. All 11 must be present on every slide; arrays may be empty, but claimIds and sourceFootnotes must never be omitted.";
	return `Create one concise professional presentation contract using template ${PRESENTATION_TEMPLATE_VERSION}. Return exactly one minified strict JSON root object with exactly these root properties and no prose or Markdown: {"brief":{"schemaVersion":1,"objective":"string","audience":"string","desiredAction":"string","constraints":["string"],"tone":["string"],"deliverables":["string"],"factsRequired":["string"],"assumptions":["string"]},"presentation":{"schemaVersion":1,"title":"string","audience":"string","aspectRatio":"16:9|4:3","themeId":"string","slides":[{"id":"slide-id","order":1,"claimIds":["claim-id"],"sourceFootnotes":["evidence-id"],"layout":"title","title":"string","bullets":["string"],"bodyBlocks":[{"heading":"string","text":"string"}],"metrics":[{"value":"string","label":"string"}],"visualAssetIds":["asset-id"],"speakerNotes":"string"}]},"claims":[{"id":"claim-id","text":"string","disposition":"supported|inference|opinion|unverified","evidenceIds":["evidence-id"],"usedIn":[{"artifact":"presentation","location":"slide-id"}]}],"assetRequests":[{"id":"asset-id","kind":"image","purpose":"string","prompt":"Abstract visual with no letters, logos, watermarks, or UI text","negativePrompt":"letters, logos, watermarks, UI text","dimensions":{"width":1024,"height":576},"qualityTier":"draft|standard|premium","seed":0,"claimIds":["claim-id"]}]}. ${mandatorySlideKeys} Produce exactly ${request.slideCount ?? 6} slides; optional subtitle/heading may be omitted. ${planOnlyLimit} Every claim whose disposition is supported MUST set claim.text to a byte-for-byte copy of one complete extractedFacts item from each cited Evidence record. Preserve all Markdown, capitalization, spacing, and punctuation exactly. Never paraphrase, shorten, use a label-only prefix, or copy only a substring. If no complete extractedFacts item can be copied, use a non-supported disposition instead of inventing support. Presentation AssetRequest is image-only. The primary provider-bound prompt itself must explicitly prohibit letters, logos, watermarks, and UI text. negativePrompt is persisted in the contract but is not forwarded to the image provider. If the Request explicitly requires negativePrompt or dimensions, include those optional properties. If the Request explicitly requires exactly one asset request, return exactly one assetRequests entry, reference its id in exactly one slide visualAssetIds array, and leave every other slide visualAssetIds empty. Constraints: schemaVersion=1; 3-60 slides; layout is one of title,section,bullets,two-column,image-focus,quote,metrics,timeline,closing; titles <=90 chars; <=5 bullets per slide; <=18 words per bullet; nonempty speakerNotes; contiguous one-based order; every visualAssetId must match an asset request; factual claims must cite provided evidence IDs; every supported claim used on a slide must name that evidence ID in sourceFootnotes and speakerNotes; do not invent facts. Final output boundary: claimIds and sourceFootnotes must never be omitted from any slide. Request=${JSON.stringify(request)} Evidence=${JSON.stringify(evidence)}`;
}

function authorDraftPrompt(request: PresentationBuildRequest, evidence: EvidenceRecord[]): string {
	const slideCount = request.slideCount ?? 6;
	const hasFacts = evidence.some((record) => record.extractedFacts.length > 0);
	const exactThreeFactPlan = request.dryRun && !request.visualRequirement && slideCount === 3 && evidence.length === 1 && evidence[0]!.extractedFacts.length === 3;
	const specialization = exactThreeFactPlan
		? "Exact three-fact plan-only specialization: evidenceMode MUST be evidence_bound; supportedClaims MUST equal [{\"evidenceRecordRef\":1,\"extractedFactRef\":1},{\"evidenceRecordRef\":1,\"extractedFactRef\":2},{\"evidenceRecordRef\":1,\"extractedFactRef\":3}]; authoredClaims MUST equal []; slide positions 1, 2, and 3 MUST use claimRefs [{\"table\":\"supported\",\"index\":1}], [{\"table\":\"supported\",\"index\":2}], and [{\"table\":\"supported\",\"index\":3}], respectively; assets MUST equal []; use one concise bullet and speakerNarrative per slide."
		: hasFacts
			? "Use evidenceMode evidence_bound and at least one supportedClaims ordinal pair. authoredClaims may contain only inference, opinion, or unverified prose."
			: "Use evidenceMode authored_only, supportedClaims:[], and at least one authoredClaims entry. Every claimRef table MUST be authored.";
	const visual = request.visualRequirement
		? "The typed visualRequirement requires exactly one assets entry containing only a concise concept, one placementSlideRef, and claimRefs. The compiler owns image kind, purpose, prompt, negative prompt, dimensions, quality, seed, final placement layout, and IDs."
		: "No typed visualRequirement was supplied. assets may be empty or contain concise concepts with placementSlideRef and claimRefs; do not infer a machine visual requirement from brief prose. The compiler applies deterministic default image policy to any supplied concept.";
	const ordinalEvidence = evidence.map((record, recordIndex) => ({
		evidenceRecordRef: recordIndex + 1,
		extractedFacts: record.extractedFacts.map((text, factIndex) => ({ extractedFactRef: factIndex + 1, text })),
	}));
	return `Create one concise normalized presentation authoring draft using template ${PRESENTATION_DRAFT_TEMPLATE_VERSION} and wire ${PRESENTATION_AUTHORING_DRAFT_VERSION}. Return exactly one minified strict JSON root object and no prose or Markdown. Output only this closed shape: {"schemaVersion":2,"evidenceMode":"evidence_bound|authored_only","supportedClaims":[{"evidenceRecordRef":1,"extractedFactRef":1}],"authoredClaims":[{"text":"string","disposition":"inference|opinion|unverified"}],"assets":[{"concept":"string","placementSlideRef":1,"claimRefs":[{"table":"supported|authored","index":1}]}],"deck":{"title":"string","slides":[{"title":"string","bullets":["string"],"bodyBlocks":[{"heading":"string","text":"string"}],"metrics":[{"value":"string","label":"string"}],"claimRefs":[{"table":"supported|authored","index":1}],"speakerNarrative":"string"}]}}. Optional properties are only deck.subtitle, slide.subtitle, and bodyBlocks[].heading. Produce exactly ${slideCount} slides. Claim and placement references are one-based positions, integral, unique within each array, and in range. Every slide references at least one claim and every supported/authored claim is used by a slide. supportedClaims MUST contain ordinals only: never output supported text, disposition, or evidence IDs. assets MUST contain concepts and ordinal placement only. The compiler owns brief, audience, aspect ratio, theme, all layouts, IDs, order, citations, speakerNotes, sourceFootnotes, usedIn, visualAssetIds, and every final image policy field. Do not output any compiler-owned field. Preserve authoredClaims text and speakerNarrative bytes. ${specialization} ${visual} Keep complete JSON concise; never repair, coerce, or emit a legacy final AuthoringResult. HumanIntent=${JSON.stringify({ brief: request.brief })} OrdinalEvidence=${JSON.stringify(ordinalEvidence)}`;
}

function extractAssistant(output: string): string {
	let latest = "";
	for (const line of output.split("\n")) {
		try {
			const event = JSON.parse(line) as Record<string, unknown>;
			if (event.type !== "message_end" || !event.message || typeof event.message !== "object") continue;
			const message = event.message as Record<string, unknown>;
			if (message.role !== "assistant" || !Array.isArray(message.content)) continue;
			latest = message.content.filter((item): item is Record<string, unknown> => Boolean(item && typeof item === "object")).filter((item) => item.type === "text").map((item) => String(item.text ?? "")).join("");
		} catch {
			// The bounded raw output remains available for the next valid JSON event.
		}
	}
	return latest;
}

function stripFence(value: string): string {
	return value.trim().replace(/^```(?:json)?\s*/i, "").replace(/\s*```$/, "");
}

function isReview(value: unknown): value is ReviewReport {
	if (!value || typeof value !== "object") return false;
	const candidate = value as ReviewReport;
	return ["accept", "refute", "uncertain"].includes(candidate.verdict) && Array.isArray(candidate.findings) && candidate.findings.every((item) => typeof item === "string") && Boolean(candidate.claimVerdicts && typeof candidate.claimVerdicts === "object") && Object.values(candidate.claimVerdicts).every((verdict) => ["accept", "refute", "uncertain"].includes(verdict));
}

function providerFor(modelId: string): string { return modelId.includes("/") ? modelId.split("/", 1)[0]! : "pi"; }

function providerExitFailure(result: Awaited<ReturnType<CommandRunner["run"]>>, stage: ProviderFailureDiagnostic["stage"], modelId: string, provider: string, constraint?: Pick<StructuredOutputMetadata, "constraintVersion" | "constraintSchemaSha256" | "evidenceCatalogSha256" | "constraintBundleSha256" | "constraintApplied">): MediaFailure {
	const diagnostic: ProviderFailureDiagnostic = {
		diagnosticId: randomUUID(), code: "PROVIDER_BAD_RESPONSE", stage, phase: "transport", retryable: true,
		requiresNewRevision: stage === "narrative", suggestedAction: stage === "narrative" ? "Inspect provider health, then resume explicitly with newRevision=true." : "Inspect provider health, then resume the failed review stage.",
		parserVersion: STRUCTURED_OUTPUT_PARSER_VERSION, provider, modelId, durationMs: result.durationMs, exitCode: result.exitCode,
		stdoutBytes: result.stdoutBytes, stdoutCapturedBytes: result.stdoutCapturedBytes, stdoutTruncated: result.stdoutTruncated,
		...(result.stdoutFilteredBytes !== undefined ? { stdoutFilteredBytes: result.stdoutFilteredBytes } : {}),
		stderrBytes: result.stderrBytes, stderrCapturedBytes: result.stderrCapturedBytes, stderrTruncated: result.stderrTruncated,
		totalLines: result.stdoutTotalLines ?? 0, validJsonlLines: result.stdoutValidJsonlLines ?? 0, invalidJsonlLines: result.stdoutInvalidJsonlLines ?? 0,
		assistantEventCount: 0, stderrSha256: result.stderrSha256 ?? createHash("sha256").update(result.stderr).digest("hex"),
		...(constraint ?? {}),
	};
	return new MediaFailure("PROVIDER_BAD_RESPONSE", stage, stage === "narrative" ? "Pi semantic writer exited unsuccessfully" : "Pi reviewer exited unsuccessfully", true, undefined, undefined, diagnostic);
}

function constraintAttestationFailure(
	result: Awaited<ReturnType<CommandRunner["run"]>>,
	route: AuthorRoute,
	bundle: { schemaSha256: string; evidenceCatalogSha256: string; bundleSha256: string },
): MediaFailure {
	const diagnostic: ProviderFailureDiagnostic = {
		diagnosticId: randomUUID(), code: "PROVIDER_BAD_RESPONSE", stage: "narrative", phase: "transport", retryable: false,
		requiresNewRevision: true, suggestedAction: "Verify the isolated native JSON Schema hook, then resume explicitly with newRevision=true.",
		parserVersion: STRUCTURED_OUTPUT_PARSER_VERSION, provider: route.provider, modelId: route.modelId,
		constraintVersion: PRESENTATION_RESPONSE_CONSTRAINT_VERSION,
		constraintSchemaSha256: bundle.schemaSha256,
		evidenceCatalogSha256: bundle.evidenceCatalogSha256,
		constraintBundleSha256: bundle.bundleSha256,
		constraintApplied: false,
		durationMs: result.durationMs, exitCode: result.exitCode, stdoutBytes: result.stdoutBytes, stdoutCapturedBytes: result.stdoutCapturedBytes,
		stdoutTruncated: result.stdoutTruncated, ...(result.stdoutFilteredBytes !== undefined ? { stdoutFilteredBytes: result.stdoutFilteredBytes } : {}),
		stderrBytes: result.stderrBytes, stderrCapturedBytes: result.stderrCapturedBytes, stderrTruncated: result.stderrTruncated,
		totalLines: result.stdoutTotalLines ?? 0, validJsonlLines: result.stdoutValidJsonlLines ?? 0, invalidJsonlLines: result.stdoutInvalidJsonlLines ?? 0,
		assistantEventCount: 0, stderrSha256: result.stderrSha256 ?? createHash("sha256").update(result.stderr).digest("hex"),
	};
	return new MediaFailure("PROVIDER_BAD_RESPONSE", "narrative", "Native presentation constraint attestation was missing or invalid", false, undefined, undefined, diagnostic);
}

export { STRUCTURED_OUTPUT_PARSER_VERSION };

function fixtureClaimMatches(claim: string, fact: string): boolean {
	const normalize = (value: string) => value.toLocaleLowerCase().replace(/[\s…]+/g, " ").replace(/[^\p{L}\p{N} ]/gu, "").trim();
	const left = normalize(claim);
	const right = normalize(fact);
	return left === right || (claim.endsWith("…") && right.startsWith(left));
}
