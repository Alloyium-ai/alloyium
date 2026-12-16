import type { AssetRequest, AuthoringResult, ContentClaim, NormalizedBrief, PresentationSpec, QaFinding, QaReport, SlideLayout, SlideSpec, StructuredSchemaIssue } from "../types.ts";
import { MediaFailure } from "../types.ts";

export const PRESENTATION_SCHEMA_VERSION = 1;
export const PRESENTATION_TEMPLATE_VERSION = "professional-v5";
export const CLOSED_LAYOUTS: readonly SlideLayout[] = [
	"title",
	"section",
	"bullets",
	"two-column",
	"image-focus",
	"quote",
	"metrics",
	"timeline",
	"closing",
];

export function validateNormalizedBrief(value: unknown): value is NormalizedBrief {
	if (!isRecord(value) || value.schemaVersion !== 1) return false;
	return strings(value, ["objective", "audience", "desiredAction"])
		&& stringArray(value.constraints)
		&& stringArray(value.tone)
		&& stringArray(value.deliverables)
		&& stringArray(value.factsRequired)
		&& stringArray(value.assumptions);
}

export function validatePresentationSpec(value: unknown): value is PresentationSpec {
	if (!isRecord(value) || value.schemaVersion !== 1 || typeof value.title !== "string" || typeof value.audience !== "string") return false;
	if (value.aspectRatio !== "16:9" && value.aspectRatio !== "4:3") return false;
	if (typeof value.themeId !== "string" || !Array.isArray(value.slides) || value.slides.length < 3 || value.slides.length > 60) return false;
	return value.slides.every((slide, index) => validateSlide(slide, index));
}

export function validateClaims(value: unknown): value is ContentClaim[] {
	return Array.isArray(value) && value.every((claim) => {
		if (!isRecord(claim) || typeof claim.id !== "string" || typeof claim.text !== "string") return false;
		if (!["supported", "inference", "opinion", "unverified"].includes(String(claim.disposition))) return false;
		return stringArray(claim.evidenceIds) && Array.isArray(claim.usedIn) && claim.usedIn.every((use) => isRecord(use) && typeof use.artifact === "string" && typeof use.location === "string");
	});
}

export function validateAssetRequests(value: unknown): value is AssetRequest[] {
	return Array.isArray(value) && value.every((request) => {
		if (!isRecord(request) || typeof request.id !== "string" || request.kind !== "image") return false;
		if (typeof request.purpose !== "string" || !["draft", "standard", "premium"].includes(String(request.qualityTier))) return false;
		if (!Number.isInteger(request.seed) || Number(request.seed) < 0 || !stringArray(request.claimIds)) return false;
		if (typeof request.prompt !== "string" || !request.prompt.trim()) return false;
		if (request.negativePrompt !== undefined && (typeof request.negativePrompt !== "string" || !request.negativePrompt.trim())) return false;
		return request.dimensions === undefined || (isRecord(request.dimensions)
			&& Number.isInteger(request.dimensions.width) && Number(request.dimensions.width) > 0
			&& Number.isInteger(request.dimensions.height) && Number(request.dimensions.height) > 0);
	});
}

/** Content-free validation for model output. Issues contain only stable codes and JSON Pointers. */
export function validateAuthoringResult(value: unknown): { valid: boolean; issues: StructuredSchemaIssue[]; value?: AuthoringResult } {
	const issues: StructuredSchemaIssue[] = [];
	if (!isRecord(value)) return { valid: false, issues: [{ code: "type", path: "" }] };
	diagnoseAdditionalProperties(value, issues);
	for (const key of ["brief", "presentation", "claims", "assetRequests"] as const) {
		if (!(key in value)) addIssue(issues, "required", `/${key}`);
	}
	if ("brief" in value && !validateNormalizedBrief(value.brief)) diagnoseBrief(value.brief, issues);
	if ("presentation" in value && !validatePresentationSpec(value.presentation)) diagnosePresentation(value.presentation, issues);
	if ("claims" in value && !validateClaims(value.claims)) diagnoseClaims(value.claims, issues);
	if ("assetRequests" in value && !validateAssetRequests(value.assetRequests)) diagnoseAssets(value.assetRequests, issues);
	if (issues.length === 0) {
		const authored = value as unknown as AuthoringResult;
		const assetIds = new Set(authored.assetRequests.map((request) => request.id));
		for (const [slideIndex, slide] of authored.presentation.slides.entries()) {
			for (const [assetIndex, id] of slide.visualAssetIds.entries()) {
				if (!assetIds.has(id)) addIssue(issues, "reference", `/presentation/slides/${slideIndex}/visualAssetIds/${assetIndex}`);
			}
		}
		if (issues.length === 0) return { valid: true, issues: [], value: authored };
	}
	return { valid: false, issues: uniqueIssues(issues).slice(0, 20) };
}

function diagnoseAdditionalProperties(root: Record<string, unknown>, issues: StructuredSchemaIssue[]): void {
	closed(root, ["brief", "presentation", "claims", "assetRequests"], "", issues);
	if (isRecord(root.brief)) closed(root.brief, ["schemaVersion", "objective", "audience", "desiredAction", "constraints", "tone", "deliverables", "factsRequired", "assumptions"], "/brief", issues);
	if (isRecord(root.presentation)) {
		closed(root.presentation, ["schemaVersion", "title", "subtitle", "audience", "aspectRatio", "themeId", "slides"], "/presentation", issues);
		if (Array.isArray(root.presentation.slides)) for (const [index, slide] of root.presentation.slides.entries()) if (isRecord(slide)) {
			const base = `/presentation/slides/${index}`;
			closed(slide, ["id", "order", "layout", "title", "subtitle", "bullets", "bodyBlocks", "metrics", "visualAssetIds", "speakerNotes", "claimIds", "sourceFootnotes"], base, issues);
			if (Array.isArray(slide.bodyBlocks)) for (const [childIndex, block] of slide.bodyBlocks.entries()) if (isRecord(block)) closed(block, ["heading", "text"], `${base}/bodyBlocks/${childIndex}`, issues);
			if (Array.isArray(slide.metrics)) for (const [childIndex, metric] of slide.metrics.entries()) if (isRecord(metric)) closed(metric, ["value", "label"], `${base}/metrics/${childIndex}`, issues);
		}
	}
	if (Array.isArray(root.claims)) for (const [index, claim] of root.claims.entries()) if (isRecord(claim)) {
		closed(claim, ["id", "text", "disposition", "evidenceIds", "usedIn", "reviewerVerdict"], `/claims/${index}`, issues);
		if (Array.isArray(claim.usedIn)) for (const [childIndex, use] of claim.usedIn.entries()) if (isRecord(use)) closed(use, ["artifact", "location"], `/claims/${index}/usedIn/${childIndex}`, issues);
	}
	if (Array.isArray(root.assetRequests)) for (const [index, asset] of root.assetRequests.entries()) if (isRecord(asset)) {
		closed(asset, ["id", "kind", "purpose", "prompt", "negativePrompt", "dimensions", "qualityTier", "seed", "claimIds"], `/assetRequests/${index}`, issues);
		if (isRecord(asset.dimensions)) closed(asset.dimensions, ["width", "height"], `/assetRequests/${index}/dimensions`, issues);
	}
}

function closed(value: Record<string, unknown>, allowed: readonly string[], path: string, issues: StructuredSchemaIssue[]): void {
	const allow = new Set(allowed);
	if (Object.keys(value).some((key) => !allow.has(key))) addIssue(issues, "additional", path);
}

export function validateEvidenceBindings(spec: PresentationSpec, claims: ContentClaim[], evidence: Array<{ id: string; extractedFacts: string[] }>): QaReport {
	const findings: QaFinding[] = [];
	const evidenceById = new Map(evidence.map((item) => [item.id, item]));
	const slidesById = new Map(spec.slides.map((slide) => [slide.id, slide]));
	for (const claim of claims) {
		if (claim.disposition === "supported") {
			if (!claim.evidenceIds.length) finding(findings, "claim_evidence_missing", `Supported claim ${claim.id} has no evidence`);
			for (const evidenceId of claim.evidenceIds) {
				const source = evidenceById.get(evidenceId);
				if (!source) finding(findings, "claim_evidence_unknown", `Claim ${claim.id} cites unknown evidence ${evidenceId}`);
				else if (!source.extractedFacts.some((fact) => semanticallyEqualFixtureText(claim.text, fact))) finding(findings, "claim_evidence_mismatch", `Claim ${claim.id} is not bound to an extracted fact from ${evidenceId}`);
			}
		}
		for (const use of claim.usedIn) {
			if (use.artifact !== "presentation") finding(findings, "claim_artifact", `Claim ${claim.id} has unsupported artifact binding ${use.artifact}`);
			const slide = slidesById.get(use.location);
			if (!slide || !slide.claimIds.includes(claim.id)) finding(findings, "claim_used_in", `Claim ${claim.id} has inconsistent usedIn binding ${use.location}`);
		}
	}
	for (const slide of spec.slides) {
		for (const claimId of slide.claimIds) {
			const claim = claims.find((item) => item.id === claimId);
			if (!claim || !claim.usedIn.some((use) => use.artifact === "presentation" && use.location === slide.id)) finding(findings, "slide_claim_binding", `Slide ${slide.id} is missing reverse usedIn binding for ${claimId}`, slide.id);
			if (!claim) continue;
			for (const evidenceId of claim.evidenceIds) {
				if (!slide.sourceFootnotes.some((footnote) => footnote.includes(evidenceId))) finding(findings, "footnote_binding", `Slide ${slide.id} does not footnote ${evidenceId}`, slide.id);
				if (!slide.speakerNotes.includes(evidenceId)) finding(findings, "notes_binding", `Slide ${slide.id} speaker notes do not cite ${evidenceId}`, slide.id);
			}
		}
	}
	return { accepted: findings.length === 0, checks: { claims: claims.length, evidenceRecords: evidence.length, deterministicBindings: findings.length === 0 }, findings };
}

export function enforcePresentationContract(spec: PresentationSpec, claims: ContentClaim[], assetRequests: AssetRequest[] = []): QaReport {
	const findings: QaFinding[] = [];
	const claimIds = new Set(claims.map((claim) => claim.id));
	const assetIds = new Set(assetRequests.map((request) => request.id));
	const order = spec.slides.map((slide) => slide.order);
	if (new Set(order).size !== order.length || order.some((value, index) => value !== index + 1)) finding(findings, "slide_order", "Slide order must be contiguous and one-based");
	for (const slide of spec.slides) {
		if (slide.title.length > 90) finding(findings, "title_length", "Slide title exceeds 90 characters", slide.id);
		if (slide.bullets.length > 5) finding(findings, "bullet_count", "Slide exceeds five bullets", slide.id);
		for (const bullet of slide.bullets) {
			if (wordCount(bullet) > 18) finding(findings, "bullet_length", "Bullet exceeds 18 words", slide.id);
		}
		if (!slide.speakerNotes.trim()) finding(findings, "notes_missing", "Speaker notes are required", slide.id);
		for (const claimId of slide.claimIds) if (!claimIds.has(claimId)) finding(findings, "claim_missing", `Unknown claim ID ${claimId}`, slide.id);
		for (const assetId of slide.visualAssetIds) if (!assetIds.has(assetId)) finding(findings, "asset_missing", `Unknown visual asset ID ${assetId}`, slide.id);
	}
	return {
		accepted: findings.every((item) => item.severity !== "error"),
		checks: {
			closedLayouts: spec.slides.every((slide) => CLOSED_LAYOUTS.includes(slide.layout)),
			nativeTextPlanned: true,
			slideCount: spec.slides.length,
			speakerNotes: spec.slides.every((slide) => Boolean(slide.speakerNotes.trim())),
		},
		findings,
	};
}

export function assertPresentationContract(spec: PresentationSpec, claims: ContentClaim[], assetRequests: AssetRequest[] = []): QaReport {
	const report = enforcePresentationContract(spec, claims, assetRequests);
	if (!report.accepted) throw new MediaFailure("STRUCTURED_OUTPUT_INVALID", "slide_contract", report.findings.map((item) => `${item.location ?? "deck"}: ${item.message}`).join("; "));
	return report;
}

function validateSlide(value: unknown, index: number): value is SlideSpec {
	if (!isRecord(value) || typeof value.id !== "string" || value.order !== index + 1 || !CLOSED_LAYOUTS.includes(value.layout as SlideLayout)) return false;
	if (typeof value.title !== "string" || value.title.length === 0 || value.title.length > 90) return false;
	if (value.subtitle !== undefined && typeof value.subtitle !== "string") return false;
	if (!stringArray(value.bullets) || value.bullets.length > 5 || value.bullets.some((item) => wordCount(item) > 18)) return false;
	if (!Array.isArray(value.bodyBlocks) || !value.bodyBlocks.every((block) => isRecord(block) && typeof block.text === "string" && (block.heading === undefined || typeof block.heading === "string"))) return false;
	if (!Array.isArray(value.metrics) || !value.metrics.every((metric) => isRecord(metric) && typeof metric.value === "string" && typeof metric.label === "string")) return false;
	return stringArray(value.visualAssetIds) && typeof value.speakerNotes === "string" && value.speakerNotes.length > 0 && stringArray(value.claimIds) && stringArray(value.sourceFootnotes);
}

function diagnoseBrief(value: unknown, issues: StructuredSchemaIssue[]): void {
	if (!isRecord(value)) { addIssue(issues, "type", "/brief"); return; }
	if (value.schemaVersion !== 1) addIssue(issues, "enum", "/brief/schemaVersion");
	for (const key of ["objective", "audience", "desiredAction"] as const) if (typeof value[key] !== "string" || !value[key].trim()) addIssue(issues, typeof value[key] === "undefined" ? "required" : "type", `/brief/${key}`);
	for (const key of ["constraints", "tone", "deliverables", "factsRequired", "assumptions"] as const) if (!stringArray(value[key])) addIssue(issues, typeof value[key] === "undefined" ? "required" : "type", `/brief/${key}`);
}

function diagnosePresentation(value: unknown, issues: StructuredSchemaIssue[]): void {
	if (!isRecord(value)) { addIssue(issues, "type", "/presentation"); return; }
	if (value.schemaVersion !== 1) addIssue(issues, "enum", "/presentation/schemaVersion");
	for (const key of ["title", "audience", "themeId"] as const) if (typeof value[key] !== "string") addIssue(issues, typeof value[key] === "undefined" ? "required" : "type", `/presentation/${key}`);
	if (value.aspectRatio !== "16:9" && value.aspectRatio !== "4:3") addIssue(issues, "enum", "/presentation/aspectRatio");
	if (!Array.isArray(value.slides)) { addIssue(issues, typeof value.slides === "undefined" ? "required" : "type", "/presentation/slides"); return; }
	if (value.slides.length < 3 || value.slides.length > 60) addIssue(issues, "range", "/presentation/slides");
	for (const [index, slide] of value.slides.entries()) {
		if (validateSlide(slide, index)) continue;
		if (!isRecord(slide)) { addIssue(issues, "type", `/presentation/slides/${index}`); continue; }
		if (slide.order !== index + 1) addIssue(issues, "range", `/presentation/slides/${index}/order`);
		if (!CLOSED_LAYOUTS.includes(slide.layout as SlideLayout)) addIssue(issues, "enum", `/presentation/slides/${index}/layout`);
		for (const key of ["id", "title", "speakerNotes"] as const) if (typeof slide[key] !== "string" || !slide[key]) addIssue(issues, typeof slide[key] === "undefined" ? "required" : "type", `/presentation/slides/${index}/${key}`);
		for (const key of ["bullets", "bodyBlocks", "metrics", "visualAssetIds", "claimIds", "sourceFootnotes"] as const) if (!Array.isArray(slide[key])) addIssue(issues, typeof slide[key] === "undefined" ? "required" : "type", `/presentation/slides/${index}/${key}`);
		if (issues.length >= 20) return;
	}
}

function diagnoseClaims(value: unknown, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { addIssue(issues, "type", "/claims"); return; }
	for (const [index, claim] of value.entries()) {
		if (!isRecord(claim)) { addIssue(issues, "type", `/claims/${index}`); continue; }
		for (const key of ["id", "text"] as const) if (typeof claim[key] !== "string") addIssue(issues, typeof claim[key] === "undefined" ? "required" : "type", `/claims/${index}/${key}`);
		if (!["supported", "inference", "opinion", "unverified"].includes(String(claim.disposition))) addIssue(issues, "enum", `/claims/${index}/disposition`);
		if (!stringArray(claim.evidenceIds)) addIssue(issues, typeof claim.evidenceIds === "undefined" ? "required" : "type", `/claims/${index}/evidenceIds`);
		if (!Array.isArray(claim.usedIn)) addIssue(issues, typeof claim.usedIn === "undefined" ? "required" : "type", `/claims/${index}/usedIn`);
		if (issues.length >= 20) return;
	}
}

function diagnoseAssets(value: unknown, issues: StructuredSchemaIssue[]): void {
	if (!Array.isArray(value)) { addIssue(issues, "type", "/assetRequests"); return; }
	for (const [index, request] of value.entries()) {
		if (!isRecord(request)) { addIssue(issues, "type", `/assetRequests/${index}`); continue; }
		for (const key of ["id", "purpose", "prompt"] as const) if (typeof request[key] !== "string" || !request[key]) addIssue(issues, typeof request[key] === "undefined" ? "required" : "type", `/assetRequests/${index}/${key}`);
		if (request.kind !== "image") addIssue(issues, "enum", `/assetRequests/${index}/kind`);
		if (!["draft", "standard", "premium"].includes(String(request.qualityTier))) addIssue(issues, "enum", `/assetRequests/${index}/qualityTier`);
		if (!Number.isInteger(request.seed) || Number(request.seed) < 0) addIssue(issues, "range", `/assetRequests/${index}/seed`);
		if (!stringArray(request.claimIds)) addIssue(issues, typeof request.claimIds === "undefined" ? "required" : "type", `/assetRequests/${index}/claimIds`);
		if (request.negativePrompt !== undefined && (typeof request.negativePrompt !== "string" || !request.negativePrompt.trim())) addIssue(issues, "type", `/assetRequests/${index}/negativePrompt`);
		if (request.dimensions !== undefined) {
			if (!isRecord(request.dimensions)) addIssue(issues, "type", `/assetRequests/${index}/dimensions`);
			else {
				if (!Number.isInteger(request.dimensions.width) || Number(request.dimensions.width) <= 0) addIssue(issues, "range", `/assetRequests/${index}/dimensions/width`);
				if (!Number.isInteger(request.dimensions.height) || Number(request.dimensions.height) <= 0) addIssue(issues, "range", `/assetRequests/${index}/dimensions/height`);
			}
		}
		if (issues.length >= 20) return;
	}
}

function addIssue(issues: StructuredSchemaIssue[], code: string, path: string): void {
	const issue = { code: code.slice(0, 40), path: path.slice(0, 200) };
	if (issues.length < 20 && !issues.some((existing) => existing.code === issue.code && existing.path === issue.path)) issues.push(issue);
}

function uniqueIssues(issues: StructuredSchemaIssue[]): StructuredSchemaIssue[] {
	return [...new Map(issues.map((issue) => [`${issue.code}\u0000${issue.path}`, issue])).values()];
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function strings(value: Record<string, unknown>, keys: string[]): boolean {
	return keys.every((key) => typeof value[key] === "string" && String(value[key]).trim().length > 0);
}

function stringArray(value: unknown): value is string[] {
	return Array.isArray(value) && value.every((item) => typeof item === "string");
}

function wordCount(value: string): number {
	return value.trim().split(/\s+/).filter(Boolean).length;
}

function finding(findings: QaFinding[], id: string, message: string, location?: string): void {
	findings.push({ id, severity: "error", message, ...(location ? { location } : {}) });
}

function semanticallyEqualFixtureText(claim: string, fact: string): boolean {
	const normalize = (value: string) => value.toLocaleLowerCase().replace(/[\s…]+/g, " ").replace(/[^\p{L}\p{N} ]/gu, "").trim();
	const left = normalize(claim);
	const right = normalize(fact);
	return left === right || (claim.endsWith("…") && right.startsWith(left));
}
