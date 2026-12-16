import type {
	AuthoringResult,
	EvidenceRecord,
	NormalizedBrief,
	PresentationBuildRequest,
	PresentationVisualRequirement,
	StructuredSchemaIssue,
} from "../types.ts";
import { MediaFailure } from "../types.ts";
import { canonicalJson, sha256 } from "../idempotency.ts";
import { assertPresentationContract, validateAuthoringResult, validateEvidenceBindings } from "./contracts.ts";

export const PRESENTATION_AUTHORING_DRAFT_VERSION = "presentation-authoring-draft-v2";
export const PRESENTATION_AUTHORING_COMPILER_VERSION = "presentation-authoring-compiler-v2";
export const PRESENTATION_DRAFT_TEMPLATE_VERSION = "professional-v7";

export interface PresentationEvidenceCatalogV1 {
	schemaVersion: 1;
	records: Array<{ ordinal: number; id: string; sourceHash: string | null; factCount: number }>;
}

export interface PresentationClaimRefV2 {
	table: "supported" | "authored";
	index: number;
}

export interface PresentationAuthoringDraftV2 {
	schemaVersion: 2;
	evidenceMode: "evidence_bound" | "authored_only";
	supportedClaims: Array<{ evidenceRecordRef: number; extractedFactRef: number }>;
	authoredClaims: Array<{ text: string; disposition: "inference" | "opinion" | "unverified" }>;
	assets: Array<{ concept: string; placementSlideRef: number; claimRefs: PresentationClaimRefV2[] }>;
	deck: {
		title: string;
		subtitle?: string;
		slides: Array<{
			title: string;
			subtitle?: string;
			bullets: string[];
			bodyBlocks: Array<{ heading?: string; text: string }>;
			metrics: Array<{ value: string; label: string }>;
			claimRefs: PresentationClaimRefV2[];
			speakerNarrative: string;
		}>;
	};
}

export interface PresentationDraftValidationContext {
	slideCount: number;
	evidenceCatalog: PresentationEvidenceCatalogV1;
	visualRequirement?: PresentationVisualRequirement;
}

export class PresentationDraftCompilationFailure extends MediaFailure {
	constructor(readonly issue: StructuredSchemaIssue) {
		super("STRUCTURED_OUTPUT_INVALID", "narrative", `Presentation authoring draft invalid: ${issue.code} at ${issue.path || "/"}`);
		this.name = "PresentationDraftCompilationFailure";
	}
}

export function buildPresentationEvidenceCatalog(evidence: EvidenceRecord[]): PresentationEvidenceCatalogV1 {
	return {
		schemaVersion: 1,
		records: evidence.map((record, index) => ({
			ordinal: index + 1,
			id: record.id,
			sourceHash: record.sourceHash ?? null,
			factCount: record.extractedFacts.length,
		})),
	};
}

export function presentationEvidenceCatalogSha256(catalog: PresentationEvidenceCatalogV1): string {
	return sha256(canonicalJson(catalog));
}

/** Content-free exact runtime validation for the v2 model-facing draft wire contract. */
export function validatePresentationDraft(value: unknown, context: PresentationDraftValidationContext): { valid: boolean; issues: StructuredSchemaIssue[]; value?: PresentationAuthoringDraftV2 } {
	const issues: StructuredSchemaIssue[] = [];
	if (!isRecord(value)) return invalid([{ code: "type", path: "" }]);
	closed(value, ["schemaVersion", "evidenceMode", "supportedClaims", "authoredClaims", "assets", "deck"], "", issues);
	if (value.schemaVersion !== 2) issue(issues, "enum", "/schemaVersion");
	const hasFacts = context.evidenceCatalog.records.some((record) => record.factCount > 0);
	const expectedMode = hasFacts ? "evidence_bound" : "authored_only";
	if (value.evidenceMode !== expectedMode) issue(issues, "enum", "/evidenceMode");
	validateSupportedClaims(value.supportedClaims, hasFacts, context.evidenceCatalog, issues);
	validateAuthoredClaims(value.authoredClaims, hasFacts, issues);
	validateAssets(value.assets, context.visualRequirement, hasFacts, issues);
	validateDeck(value.deck, context.slideCount, hasFacts, issues);
	return issues.length ? invalid(issues) : { valid: true, issues: [], value: value as unknown as PresentationAuthoringDraftV2 };
}

/** Pure deterministic compiler from ordinal draft data to the final schema-v1 authoring contract. */
export function compilePresentationDraft(
	draft: PresentationAuthoringDraftV2,
	normalizedBrief: NormalizedBrief,
	evidence: EvidenceRecord[],
	request: PresentationBuildRequest,
	inputHash: string,
): AuthoringResult {
	const context: PresentationDraftValidationContext = {
		slideCount: request.slideCount ?? 6,
		evidenceCatalog: buildPresentationEvidenceCatalog(evidence),
		...(request.visualRequirement ? { visualRequirement: request.visualRequirement } : {}),
	};
	const structural = validatePresentationDraft(draft, context);
	if (!structural.valid) fail(structural.issues[0]!);

	const supportedPairs = new Set<string>();
	for (const [index, claim] of draft.supportedClaims.entries()) {
		const recordPointer = `/supportedClaims/${index}/evidenceRecordRef`;
		const factPointer = `/supportedClaims/${index}/extractedFactRef`;
		validatePositiveInteger(claim.evidenceRecordRef, recordPointer);
		validatePositiveInteger(claim.extractedFactRef, factPointer);
		const record = evidence[claim.evidenceRecordRef - 1];
		if (!record || record.extractedFacts.length === 0) fail({ code: "reference", path: recordPointer });
		if (claim.extractedFactRef > record.extractedFacts.length) fail({ code: "reference", path: factPointer });
		const pair = `${claim.evidenceRecordRef}:${claim.extractedFactRef}`;
		if (supportedPairs.has(pair)) fail({ code: "duplicate", path: `/supportedClaims/${index}` });
		supportedPairs.add(pair);
	}

	const supportedReferenced = draft.supportedClaims.map(() => false);
	const authoredReferenced = draft.authoredClaims.map(() => false);
	const slideClaimIds: string[][] = [];
	for (const [slideIndex, slide] of draft.deck.slides.entries()) {
		if (slide.claimRefs.length === 0) fail({ code: "required", path: `/deck/slides/${slideIndex}/claimRefs` });
		validateClaimRefs(slide.claimRefs, draft, `/deck/slides/${slideIndex}/claimRefs`);
		slideClaimIds.push(slide.claimRefs.map((reference) => {
			markReferenced(reference, supportedReferenced, authoredReferenced);
			return finalClaimId(reference, draft.supportedClaims.length);
		}));
	}
	for (const [index, referenced] of supportedReferenced.entries()) if (!referenced) fail({ code: "orphan", path: `/supportedClaims/${index}` });
	for (const [index, referenced] of authoredReferenced.entries()) if (!referenced) fail({ code: "orphan", path: `/authoredClaims/${index}` });

	for (const [assetIndex, asset] of draft.assets.entries()) {
		validatePositiveInteger(asset.placementSlideRef, `/assets/${assetIndex}/placementSlideRef`);
		if (asset.placementSlideRef > draft.deck.slides.length) fail({ code: "reference", path: `/assets/${assetIndex}/placementSlideRef` });
		validateClaimRefs(asset.claimRefs, draft, `/assets/${assetIndex}/claimRefs`);
	}

	const supportedFinal = draft.supportedClaims.map((claim, index) => {
		const record = evidence[claim.evidenceRecordRef - 1]!;
		return {
			id: stableId("claim", index),
			text: record.extractedFacts[claim.extractedFactRef - 1]!,
			disposition: "supported" as const,
			evidenceIds: [record.id],
			usedIn: [] as Array<{ artifact: string; location: string }>,
		};
	});
	const authoredFinal = draft.authoredClaims.map((claim, index) => ({
		id: stableId("claim", draft.supportedClaims.length + index),
		text: claim.text,
		disposition: claim.disposition,
		evidenceIds: [] as string[],
		usedIn: [] as Array<{ artifact: string; location: string }>,
	}));
	const claims = [...supportedFinal, ...authoredFinal];
	for (const [slideIndex, claimIds] of slideClaimIds.entries()) {
		for (const claimId of claimIds) claims[claimOrdinal(claimId) - 1]!.usedIn.push({ artifact: "presentation", location: stableId("slide", slideIndex) });
	}

	const visualIdsBySlide = draft.deck.slides.map(() => [] as string[]);
	const assetRequests = draft.assets.map((asset, index) => {
		const id = stableId("asset", index);
		visualIdsBySlide[asset.placementSlideRef - 1]!.push(id);
		const visual = request.visualRequirement;
		const concept = asset.concept;
		return {
			id,
			kind: "image" as const,
			purpose: `Abstract visual concept: ${concept}`,
			prompt: `${concept}\nAbstract image. Prohibit letters, logos, watermarks, and UI text.`,
			negativePrompt: "letters, logos, watermarks, UI text",
			dimensions: visual ? { ...visual.dimensions } : { width: 1024, height: 576 },
			qualityTier: visual?.qualityTier ?? "draft" as const,
			seed: deterministicAssetSeed(inputHash, index),
			claimIds: asset.claimRefs.map((reference) => finalClaimId(reference, draft.supportedClaims.length)),
		};
	});

	const result: AuthoringResult = {
		brief: structuredClone(normalizedBrief),
		claims,
		assetRequests,
		presentation: {
			schemaVersion: 1,
			title: draft.deck.title,
			...(draft.deck.subtitle !== undefined ? { subtitle: draft.deck.subtitle } : {}),
			audience: request.audience ?? normalizedBrief.audience,
			aspectRatio: request.aspectRatio ?? "16:9",
			themeId: request.theme?.name ?? "midnight-cobalt",
			slides: draft.deck.slides.map((slide, index) => {
				const claimIds = slideClaimIds[index]!;
				const evidenceIds = stableDistinct(claimIds.flatMap((id) => claims[claimOrdinal(id) - 1]!.evidenceIds));
				return {
					id: stableId("slide", index),
					order: index + 1,
					layout: derivedLayout(index, draft.deck.slides.length, visualIdsBySlide[index]!.length > 0, slide.bodyBlocks.length, slide.metrics.length),
					title: slide.title,
					...(slide.subtitle !== undefined ? { subtitle: slide.subtitle } : {}),
					bullets: [...slide.bullets],
					bodyBlocks: slide.bodyBlocks.map((block) => ({ ...block })),
					metrics: slide.metrics.map((metric) => ({ ...metric })),
					claimIds,
					sourceFootnotes: evidenceIds,
					visualAssetIds: [...visualIdsBySlide[index]!],
					speakerNotes: appendCitationSuffix(slide.speakerNarrative, evidenceIds),
				};
			}),
		},
	};

	const finalShape = validateAuthoringResult(result);
	if (!finalShape.valid) fail(finalShape.issues[0] ?? { code: "postcondition", path: "" });
	try { assertPresentationContract(result.presentation, result.claims, result.assetRequests); }
	catch { fail({ code: "postcondition", path: "/presentation" }); }
	const bindings = validateEvidenceBindings(result.presentation, result.claims, evidence);
	if (!bindings.accepted) fail({ code: bindings.findings[0]?.id ?? "postcondition", path: bindingPath(bindings.findings[0]?.id) });
	return result;
}

function validateSupportedClaims(value: unknown, hasFacts: boolean, catalog: PresentationEvidenceCatalogV1, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", "/supportedClaims"); return; }
	if (hasFacts && value.length === 0) issue(issues, "range", "/supportedClaims");
	if (!hasFacts && value.length !== 0) issue(issues, "range", "/supportedClaims");
	const eligible = new Set(catalog.records.filter((record) => record.factCount > 0).map((record) => record.ordinal));
	for (const [index, claim] of value.entries()) {
		const base = `/supportedClaims/${index}`;
		if (!isRecord(claim)) { issue(issues, "type", base); continue; }
		closed(claim, ["evidenceRecordRef", "extractedFactRef"], base, issues);
		integer(claim.evidenceRecordRef, `${base}/evidenceRecordRef`, issues);
		integer(claim.extractedFactRef, `${base}/extractedFactRef`, issues);
		if (Number.isInteger(claim.evidenceRecordRef) && !eligible.has(Number(claim.evidenceRecordRef))) issue(issues, "reference", `${base}/evidenceRecordRef`);
	}
}

function validateAuthoredClaims(value: unknown, hasFacts: boolean, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", "/authoredClaims"); return; }
	if (!hasFacts && value.length === 0) issue(issues, "range", "/authoredClaims");
	for (const [index, claim] of value.entries()) {
		const base = `/authoredClaims/${index}`;
		if (!isRecord(claim)) { issue(issues, "type", base); continue; }
		closed(claim, ["text", "disposition"], base, issues);
		text(claim.text, `${base}/text`, issues);
		if (!["inference", "opinion", "unverified"].includes(String(claim.disposition))) issue(issues, "enum", `${base}/disposition`);
	}
}

function validateAssets(value: unknown, visual: PresentationVisualRequirement | undefined, hasFacts: boolean, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", "/assets"); return; }
	if (visual && value.length !== 1) issue(issues, "count", "/assets");
	for (const [index, asset] of value.entries()) {
		const base = `/assets/${index}`;
		if (!isRecord(asset)) { issue(issues, "type", base); continue; }
		closed(asset, ["concept", "placementSlideRef", "claimRefs"], base, issues);
		text(asset.concept, `${base}/concept`, issues);
		integer(asset.placementSlideRef, `${base}/placementSlideRef`, issues);
		validateClaimRefArray(asset.claimRefs, `${base}/claimRefs`, true, issues, hasFacts ? ["supported", "authored"] : ["authored"]);
	}
}

function validateDeck(value: unknown, slideCount: number, hasFacts: boolean, issues: StructuredSchemaIssue[]): void {
	if (!isRecord(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", "/deck"); return; }
	closed(value, ["title", "subtitle", "slides"], "/deck", issues);
	text(value.title, "/deck/title", issues);
	if (value.subtitle !== undefined) text(value.subtitle, "/deck/subtitle", issues);
	if (!Array.isArray(value.slides)) { issue(issues, typeof value.slides === "undefined" ? "required" : "type", "/deck/slides"); return; }
	if (value.slides.length !== slideCount) issue(issues, "count", "/deck/slides");
	for (const [index, slide] of value.slides.entries()) {
		const base = `/deck/slides/${index}`;
		if (!isRecord(slide)) { issue(issues, "type", base); continue; }
		closed(slide, ["title", "subtitle", "bullets", "bodyBlocks", "metrics", "claimRefs", "speakerNarrative"], base, issues);
		for (const key of ["title", "speakerNarrative"] as const) text(slide[key], `${base}/${key}`, issues);
		if (slide.subtitle !== undefined) text(slide.subtitle, `${base}/subtitle`, issues);
		stringArray(slide.bullets, `${base}/bullets`, issues);
		if (Array.isArray(slide.bullets) && slide.bullets.length > 5) issue(issues, "range", `${base}/bullets`);
		validateClaimRefArray(slide.claimRefs, `${base}/claimRefs`, false, issues, hasFacts ? ["supported", "authored"] : ["authored"]);
		validateBlocks(slide.bodyBlocks, `${base}/bodyBlocks`, issues);
		validateMetrics(slide.metrics, `${base}/metrics`, issues);
	}
}

function validateClaimRefArray(value: unknown, path: string, allowEmpty: boolean, issues: StructuredSchemaIssue[], tables: string[] = ["supported", "authored"]): void {
	if (!Array.isArray(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", path); return; }
	if (!allowEmpty && value.length === 0) issue(issues, "range", path);
	for (const [index, reference] of value.entries()) {
		const base = `${path}/${index}`;
		if (!isRecord(reference)) { issue(issues, "type", base); continue; }
		closed(reference, ["table", "index"], base, issues);
		if (!tables.includes(String(reference.table))) issue(issues, "enum", `${base}/table`);
		integer(reference.index, `${base}/index`, issues);
	}
}

function validateClaimRefs(references: PresentationClaimRefV2[], draft: PresentationAuthoringDraftV2, path: string): void {
	const seen = new Set<string>();
	for (const [index, reference] of references.entries()) {
		const pointer = `${path}/${index}`;
		validatePositiveInteger(reference.index, `${pointer}/index`);
		const maximum = reference.table === "supported" ? draft.supportedClaims.length : reference.table === "authored" ? draft.authoredClaims.length : 0;
		if (maximum === 0 || reference.index > maximum) fail({ code: "reference", path: `${pointer}/index` });
		const key = `${reference.table}:${reference.index}`;
		if (seen.has(key)) fail({ code: "duplicate", path: pointer });
		seen.add(key);
	}
}

function markReferenced(reference: PresentationClaimRefV2, supported: boolean[], authored: boolean[]): void {
	(reference.table === "supported" ? supported : authored)[reference.index - 1] = true;
}

function finalClaimId(reference: PresentationClaimRefV2, supportedCount: number): string {
	return stableId("claim", reference.table === "supported" ? reference.index - 1 : supportedCount + reference.index - 1);
}

function derivedLayout(index: number, count: number, hasAsset: boolean, bodyBlockCount: number, metricCount: number) {
	if (hasAsset) return "image-focus" as const;
	if (metricCount > 0) return "metrics" as const;
	if (bodyBlockCount === 2) return "two-column" as const;
	if (index === 0) return "title" as const;
	if (index === count - 1) return "closing" as const;
	return "bullets" as const;
}

function deterministicAssetSeed(inputHash: string, index: number): number {
	return Number.parseInt(sha256(`${inputHash}:asset:${index + 1}`).slice(0, 8), 16);
}

function appendCitationSuffix(narrative: string, evidenceIds: string[]): string {
	const suffix = evidenceIds.length === 1 ? `Source: ${evidenceIds[0]}.` : evidenceIds.length ? `Sources: ${evidenceIds.join(", ")}.` : "Sources: none.";
	return `${narrative}\n\n${suffix}`;
}

function stableDistinct(values: string[]): string[] {
	const seen = new Set<string>();
	return values.filter((value) => !seen.has(value) && Boolean(seen.add(value)));
}

function stableId(kind: "claim" | "asset" | "slide", index: number): string { return `${kind}-${String(index + 1).padStart(3, "0")}`; }
function claimOrdinal(id: string): number { return Number(id.slice("claim-".length)); }

function bindingPath(id?: string): string {
	if (id === "claim_evidence_mismatch") return "/claims";
	if (id === "footnote_binding") return "/presentation/slides/sourceFootnotes";
	if (id === "notes_binding") return "/presentation/slides/speakerNotes";
	return "/presentation";
}

function validatePositiveInteger(value: number, path: string): void {
	if (!Number.isInteger(value)) fail({ code: "type", path });
	if (value <= 0) fail({ code: "range", path });
}

function fail(issue: StructuredSchemaIssue): never { throw new PresentationDraftCompilationFailure(issue); }
function invalid(issues: StructuredSchemaIssue[]) { return { valid: false as const, issues: unique(issues).slice(0, 20) }; }
function unique(issues: StructuredSchemaIssue[]): StructuredSchemaIssue[] { return [...new Map(issues.map((entry) => [`${entry.code}\0${entry.path}`, entry])).values()]; }
function issue(issues: StructuredSchemaIssue[], code: string, path: string): void { if (issues.length < 20) issues.push({ code, path }); }
function isRecord(value: unknown): value is Record<string, unknown> { return Boolean(value && typeof value === "object" && !Array.isArray(value)); }
function closed(value: Record<string, unknown>, keys: readonly string[], path: string, issues: StructuredSchemaIssue[]): void { if (Object.keys(value).some((key) => !keys.includes(key))) issue(issues, "additional", path); }
function text(value: unknown, path: string, issues: StructuredSchemaIssue[]): void { if (typeof value !== "string" || !value.trim()) issue(issues, typeof value === "undefined" ? "required" : "type", path); }
function stringArray(value: unknown, path: string, issues: StructuredSchemaIssue[]): void { if (!Array.isArray(value)) issue(issues, typeof value === "undefined" ? "required" : "type", path); else if (value.some((item) => typeof item !== "string")) issue(issues, "type", path); }
function integer(value: unknown, path: string, issues: StructuredSchemaIssue[]): void { if (!Number.isInteger(value)) issue(issues, typeof value === "undefined" ? "required" : "type", path); else if (Number(value) <= 0) issue(issues, "range", path); }

function validateBlocks(value: unknown, path: string, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", path); return; }
	for (const [index, block] of value.entries()) {
		const base = `${path}/${index}`;
		if (!isRecord(block)) { issue(issues, "type", base); continue; }
		closed(block, ["heading", "text"], base, issues);
		text(block.text, `${base}/text`, issues);
		if (block.heading !== undefined && typeof block.heading !== "string") issue(issues, "type", `${base}/heading`);
	}
}

function validateMetrics(value: unknown, path: string, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { issue(issues, typeof value === "undefined" ? "required" : "type", path); return; }
	for (const [index, metric] of value.entries()) {
		const base = `${path}/${index}`;
		if (!isRecord(metric)) { issue(issues, "type", base); continue; }
		closed(metric, ["value", "label"], base, issues);
		text(metric.value, `${base}/value`, issues);
		text(metric.label, `${base}/label`, issues);
	}
}
