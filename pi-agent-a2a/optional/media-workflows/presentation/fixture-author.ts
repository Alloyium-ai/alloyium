import type { AuthoringResult, ContentClaim, EvidenceRecord, NormalizedBrief, PresentationBuildRequest, PresentationSpec, SlideLayout, SlideSpec } from "../types.ts";
import type { PresentationAuthoringDraftV2, PresentationClaimRefV2 } from "./authoring-draft.ts";

export function fixtureAuthoring(request: PresentationBuildRequest, evidence: EvidenceRecord[]): AuthoringResult {
	const count = request.slideCount ?? 6;
	const brief: NormalizedBrief = {
		schemaVersion: 1,
		objective: request.brief.trim(),
		audience: request.audience ?? "Technical and business stakeholders",
		desiredAction: "Agree on the next bounded implementation milestone",
		constraints: ["Use only attributable source facts", "Keep the presentation editable"],
		tone: ["clear", "confident", "evidence-led"],
		deliverables: ["Editable PPTX", "PDF", "slide images", "QA package"],
		factsRequired: evidence.flatMap((item) => item.extractedFacts).slice(0, 8),
		assumptions: evidence.length ? [] : ["No external source material was supplied"],
	};
	const facts = evidence.flatMap((item) => item.extractedFacts.map((text) => ({ text, evidenceId: item.id })));
	const claimSeeds = facts.length ? facts : [
		{ text: "The proposed workflow keeps authored presentation copy editable.", evidenceId: "" },
		{ text: "A staged build makes review and resume behavior observable.", evidenceId: "" },
	];
	const claims: ContentClaim[] = claimSeeds.slice(0, Math.max(2, count)).map((item, index) => ({
		id: `claim-${String(index + 1).padStart(3, "0")}`,
		text: item.text.replace(/\s+/g, " ").trim(),
		disposition: item.evidenceId ? "supported" : "opinion",
		evidenceIds: item.evidenceId ? [item.evidenceId] : [],
		usedIn: [],
	}));
	const themes = [
		["title", "A practical path from intent to artifact"],
		["section", "Why this workflow matters"],
		["image-focus", "The operating model"],
		["two-column", "Evidence and execution stay connected"],
		["metrics", "Quality is visible at every boundary"],
		["closing", "Start with one reviewable vertical slice"],
	] as const;
	const layouts: SlideLayout[] = ["title", "section", "bullets", "two-column", "metrics", "closing", "timeline", "image-focus", "quote"];
	const slides: SlideSpec[] = Array.from({ length: count }, (_, index) => {
		const theme = themes[index] ?? [layouts[index % layouts.length]!, `Milestone ${index + 1}: keep progress reviewable`] as const;
		const claim = claims[index % claims.length]!;
		const slide: SlideSpec = {
			id: `slide-${String(index + 1).padStart(2, "0")}`,
			order: index + 1,
			layout: theme[0],
			title: theme[1],
			...(index === 0 ? { subtitle: summarizeWords(request.brief, 24) } : {}),
			bullets: index === 0 ? [] : bulletSet(index, claim.text),
			bodyBlocks: index === 3 ? [
				{ heading: "Evidence", text: "Source facts remain linked to the claims they support." },
				{ heading: "Execution", text: "Each stage records inputs, outputs, validation, and resume state." },
			] : [],
			metrics: index === 4 ? [
				{ value: "1", label: "semantic writer" },
				{ value: "100%", label: "native slide copy" },
				{ value: "0", label: "silent capability fallbacks" },
			] : [],
			visualAssetIds: index === 2 ? ["visual-workflow"] : [],
			speakerNotes: `Explain ${theme[1].toLowerCase()}. Connect the point to ${claim.text}${claim.evidenceIds.length ? `. Evidence: ${claim.evidenceIds.join(", ")}.` : ""}`,
			claimIds: [claim.id],
			sourceFootnotes: claim.evidenceIds.map((id) => `${id}: fixture source`),
		};
		claim.usedIn.push({ artifact: "presentation", location: slide.id });
		return slide;
	});
	const presentation: PresentationSpec = {
		schemaVersion: 1,
		title: "Professional Media Workflow",
		subtitle: summarizeWords(request.brief, 24),
		audience: brief.audience,
		aspectRatio: request.aspectRatio ?? "16:9",
		themeId: request.theme?.name ?? "midnight-cobalt",
		slides,
	};
	return {
		brief,
		presentation,
		claims,
		assetRequests: [{
			id: "visual-workflow",
			kind: "image",
			purpose: "Abstract evidence-to-artifact workflow visual",
			prompt: "Abstract cobalt and cyan workflow pathways on a deep navy field, elegant editorial technology illustration, no letters, no logos, no watermark, no UI text",
			negativePrompt: "letters, words, logo, watermark, interface text",
			dimensions: { width: 1024, height: 576 },
			qualityTier: "draft",
			seed: 619,
			claimIds: [],
		}],
	};
}

export function fixtureAuthoringDraft(request: PresentationBuildRequest, evidence: EvidenceRecord[]): PresentationAuthoringDraftV2 {
	const authored = fixtureAuthoring(request, evidence);
	const sourceFacts = evidence.flatMap((record, recordIndex) => record.extractedFacts.map((_text, factIndex) => ({ recordIndex, factIndex })));
	const supportedClaims: PresentationAuthoringDraftV2["supportedClaims"] = [];
	const authoredClaims: PresentationAuthoringDraftV2["authoredClaims"] = [];
	const claimRefs = new Map<string, PresentationClaimRefV2>();
	for (const [claimIndex, claim] of authored.claims.entries()) {
		if (claim.disposition === "supported" && sourceFacts[claimIndex]) {
			const { recordIndex, factIndex } = sourceFacts[claimIndex];
			if (evidence[recordIndex]?.id === claim.evidenceIds[0]) {
				supportedClaims.push({ evidenceRecordRef: recordIndex + 1, extractedFactRef: factIndex + 1 });
				claimRefs.set(claim.id, { table: "supported", index: supportedClaims.length });
				continue;
			}
		}
		authoredClaims.push({ text: claim.text, disposition: claim.disposition === "supported" ? "unverified" : claim.disposition });
		claimRefs.set(claim.id, { table: "authored", index: authoredClaims.length });
	}
	const exactThree = request.dryRun && !request.visualRequirement && (request.slideCount ?? 6) === 3 && evidence.length === 1 && evidence[0]!.extractedFacts.length === 3;
	const assets = exactThree ? [] : authored.assetRequests.map((asset) => ({
		concept: asset.purpose,
		placementSlideRef: Math.max(1, authored.presentation.slides.findIndex((slide) => slide.visualAssetIds.includes(asset.id)) + 1),
		claimRefs: asset.claimIds.map((id) => claimRefs.get(id)).filter((reference): reference is PresentationClaimRefV2 => Boolean(reference)).map((reference) => ({ ...reference })),
	}));
	return {
		schemaVersion: 2,
		evidenceMode: evidence.some((record) => record.extractedFacts.length > 0) ? "evidence_bound" : "authored_only",
		supportedClaims,
		authoredClaims,
		assets,
		deck: {
			title: authored.presentation.title,
			...(authored.presentation.subtitle !== undefined ? { subtitle: authored.presentation.subtitle } : {}),
			slides: authored.presentation.slides.map((slide) => ({
				title: slide.title,
				...(slide.subtitle !== undefined ? { subtitle: slide.subtitle } : {}),
				bullets: [...slide.bullets],
				bodyBlocks: slide.bodyBlocks.map((block) => ({ ...block })),
				metrics: slide.metrics.map((metric) => ({ ...metric })),
				claimRefs: slide.claimIds.map((id) => claimRefs.get(id)).filter((reference): reference is PresentationClaimRefV2 => Boolean(reference)).map((reference) => ({ ...reference })),
				speakerNarrative: slide.speakerNotes,
			})),
		},
	};
}

function bulletSet(index: number, claim: string): string[] {
	if (index === 5) return ["Approve the bounded presentation pilot", "Review evidence, artifacts, and QA together", "Use findings to shape the next phase"];
	return [summarizeWords(claim, 16), "Preserve provenance beside every material claim", "Resume from validated outputs instead of repeating work"];
}

function summarizeWords(value: string, maximumWords: number): string {
	return value.replace(/\s+/g, " ").trim().split(" ").filter(Boolean).slice(0, maximumWords).join(" ");
}
