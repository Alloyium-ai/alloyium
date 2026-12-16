import { describe, expect, test } from "bun:test";
import { canonicalJson } from "../../idempotency.ts";
import {
	compilePresentationDraft,
	type PresentationAuthoringDraftV2,
} from "../../presentation/authoring-draft.ts";
import { assertPresentationContract, validateAuthoringResult, validateEvidenceBindings } from "../../presentation/contracts.ts";
import type { EvidenceRecord, NormalizedBrief, PresentationBuildRequest, PresentationVisualRequirement } from "../../types.ts";
import { MediaFailure } from "../../types.ts";

const factA = "  **Verified fact A** retains spacing, Markdown, and punctuation.  ";
const factB = "Verified fact B comes from the same bounded record.";
const factC = "Verified fact C comes from an independent record.";
const evidence: EvidenceRecord[] = [
	{ id: "evidence-alpha", sourcePathOrUrl: "/tmp/a.md", locator: "lines 1-2", summary: "A", extractedFacts: [factA, factB], collectedAt: new Date(0).toISOString(), sourceHash: "a".repeat(64) },
	{ id: "evidence-beta", sourcePathOrUrl: "/tmp/b.md", locator: "line 1", summary: "B", extractedFacts: [factC], collectedAt: new Date(0).toISOString(), sourceHash: "b".repeat(64) },
];
const brief: NormalizedBrief = {
	schemaVersion: 1,
	objective: "Use the authoritative normalized brief",
	audience: "Brief audience",
	desiredAction: "Approve",
	constraints: ["Evidence only"],
	tone: ["clear"],
	deliverables: ["Deck"],
	factsRequired: [],
	assumptions: [],
};
const request: PresentationBuildRequest = {
	brief: "The human request is not the normalized brief.",
	cwd: "/tmp",
	slideCount: 3,
	audience: "Request audience",
	aspectRatio: "4:3",
	theme: { name: "request-theme", primaryColor: "#001122", accentColor: "#00aaff" },
};
const visualRequirement: PresentationVisualRequirement = {
	kind: "image",
	exactCount: 1,
	style: "abstract",
	qualityTier: "premium",
	textPolicy: "prohibit-letters-logos-watermarks-ui",
	placementLayout: "image-focus",
	dimensions: { width: 1280, height: 720 },
};

describe("presentation authoring draft v2 compiler", () => {
	test("copies supported facts from ordinal evidence and derives the complete final graph", () => {
		const draft = mixedDraft();
		const result = compilePresentationDraft(draft, brief, evidence, request, "1".repeat(64));
		expect(result.brief).toEqual(brief);
		expect(result.presentation).toMatchObject({ audience: "Request audience", aspectRatio: "4:3", themeId: "request-theme" });
		expect(result.claims.map((claim) => ({ id: claim.id, text: claim.text, disposition: claim.disposition, evidenceIds: claim.evidenceIds }))).toEqual([
			{ id: "claim-001", text: factA, disposition: "supported", evidenceIds: ["evidence-alpha"] },
			{ id: "claim-002", text: factC, disposition: "supported", evidenceIds: ["evidence-beta"] },
			{ id: "claim-003", text: "  Explicit authored judgment.  ", disposition: "opinion", evidenceIds: [] },
		]);
		expect(result.claims[0]!.usedIn).toEqual([
			{ artifact: "presentation", location: "slide-001" },
			{ artifact: "presentation", location: "slide-002" },
		]);
		expect(result.claims[1]!.usedIn).toEqual([{ artifact: "presentation", location: "slide-003" }]);
		expect(result.claims[2]!.usedIn).toEqual([{ artifact: "presentation", location: "slide-001" }]);
		expect(result.presentation.slides.map((slide) => slide.claimIds)).toEqual([
			["claim-001", "claim-003"],
			["claim-001"],
			["claim-002"],
		]);
		expect(result.presentation.slides.map((slide) => slide.sourceFootnotes)).toEqual([
			["evidence-alpha"],
			["evidence-alpha"],
			["evidence-beta"],
		]);
		expect(result.presentation.slides[0]!.speakerNotes).toBe("  Narrative bytes stay exact.  \n\nSource: evidence-alpha.");
		expect(validateAuthoringResult(result).valid).toBeTrue();
		expect(assertPresentationContract(result.presentation, result.claims, result.assetRequests).accepted).toBeTrue();
		expect(validateEvidenceBindings(result.presentation, result.claims, evidence).accepted).toBeTrue();
	});

	test("derives stable multi-source citations in claim-reference order", () => {
		const draft = mixedDraft();
		draft.deck.slides[0]!.claimRefs = [supported(2), supported(1), authored(1)];
		draft.deck.slides[2]!.claimRefs = [supported(2)];
		const result = compilePresentationDraft(draft, brief, evidence, request, "2".repeat(64));
		expect(result.presentation.slides[0]!.sourceFootnotes).toEqual(["evidence-beta", "evidence-alpha"]);
		expect(result.presentation.slides[0]!.speakerNotes).toBe("  Narrative bytes stay exact.  \n\nSources: evidence-beta, evidence-alpha.");
	});

	test("compiles authored-only mode without manufacturing evidence", () => {
		const draft = authoredOnlyDraft();
		const result = compilePresentationDraft(draft, brief, [], request, "3".repeat(64));
		expect(result.claims).toHaveLength(1);
		expect(result.claims[0]).toMatchObject({ id: "claim-001", text: "  A bounded authored opinion.  ", disposition: "opinion", evidenceIds: [] });
		expect(result.presentation.slides.every((slide) => slide.sourceFootnotes.length === 0)).toBeTrue();
		expect(result.presentation.slides[0]!.speakerNotes).toBe("Narrative one.\n\nSources: none.");
		expect(validateEvidenceBindings(result.presentation, result.claims, []).accepted).toBeTrue();
	});

	test("enforces typed visual policy, placement layout, dimensions, quality, and deterministic seed", () => {
		const draft = mixedDraft();
		draft.assets = [{ concept: "  A cobalt evidence-to-outcome pathway.  ", placementSlideRef: 2, claimRefs: [supported(1)] }];
		const visualRequest: PresentationBuildRequest = { ...request, visualRequirement };
		const first = compilePresentationDraft(draft, brief, evidence, visualRequest, "4".repeat(64));
		const again = compilePresentationDraft(draft, brief, evidence, visualRequest, "4".repeat(64));
		const changed = compilePresentationDraft(draft, brief, evidence, visualRequest, "5".repeat(64));
		expect(first.assetRequests).toHaveLength(1);
		expect(first.assetRequests[0]).toMatchObject({
			id: "asset-001",
			kind: "image",
			purpose: "Abstract visual concept:   A cobalt evidence-to-outcome pathway.  ",
			negativePrompt: "letters, logos, watermarks, UI text",
			dimensions: { width: 1280, height: 720 },
			qualityTier: "premium",
			claimIds: ["claim-001"],
		});
		expect(first.assetRequests[0]!.prompt).toContain("  A cobalt evidence-to-outcome pathway.  \nAbstract image. Prohibit letters, logos, watermarks, and UI text.");
		expect(first.presentation.slides[1]).toMatchObject({ layout: "image-focus", visualAssetIds: ["asset-001"] });
		expect(first.assetRequests[0]!.seed).toBe(again.assetRequests[0]!.seed);
		expect(first.assetRequests[0]!.seed).not.toBe(changed.assetRequests[0]!.seed);
	});

	test("uses documented deterministic defaults for optional untyped assets and derives all layouts", () => {
		const draft = mixedDraft();
		const result = compilePresentationDraft(draft, brief, evidence, request, "6".repeat(64));
		expect(result.assetRequests[0]).toMatchObject({ dimensions: { width: 1024, height: 576 }, qualityTier: "draft" });
		expect(result.presentation.slides.map((slide) => slide.layout)).toEqual(["image-focus", "metrics", "two-column"]);
	});

	test("accepts an ordinary request with no assets and derives title/bullets/closing layouts", () => {
		const draft = mixedDraft();
		draft.assets = [];
		draft.deck.slides[1]!.metrics = [];
		draft.deck.slides[2]!.bodyBlocks = [];
		const result = compilePresentationDraft(draft, brief, evidence, request, "7".repeat(64));
		expect(result.assetRequests).toEqual([]);
		expect(result.presentation.slides.map((slide) => slide.layout)).toEqual(["title", "bullets", "closing"]);
	});

	test("is byte-deterministic and mutates no input", () => {
		const draft = mixedDraft();
		const before = [canonicalJson(draft), canonicalJson(brief), canonicalJson(evidence), canonicalJson(request)];
		const first = canonicalJson(compilePresentationDraft(draft, brief, evidence, request, "8".repeat(64)));
		const second = canonicalJson(compilePresentationDraft(draft, brief, evidence, request, "8".repeat(64)));
		expect(first).toBe(second);
		expect([canonicalJson(draft), canonicalJson(brief), canonicalJson(evidence), canonicalJson(request)]).toEqual(before);
	});

	for (const scenario of invalidScenarios()) {
		test(`rejects ${scenario.name} with exact content-free code and pointer`, () => {
			const draft = mixedDraft();
			scenario.mutate(draft);
			expectFailure(() => compilePresentationDraft(draft, brief, evidence, scenario.visual ? { ...request, visualRequirement } : request, "9".repeat(64)), scenario.code, scenario.path);
		});
	}

	test("rejects supported tables in authored-only mode", () => {
		const draft = authoredOnlyDraft();
		draft.deck.slides[0]!.claimRefs = [supported(1)];
		expectFailure(() => compilePresentationDraft(draft, brief, [], request, "a".repeat(64)), "enum", "/deck/slides/0/claimRefs/0/table");
	});
});

function mixedDraft(): PresentationAuthoringDraftV2 {
	return {
		schemaVersion: 2,
		evidenceMode: "evidence_bound",
		supportedClaims: [
			{ evidenceRecordRef: 1, extractedFactRef: 1 },
			{ evidenceRecordRef: 2, extractedFactRef: 1 },
		],
		authoredClaims: [{ text: "  Explicit authored judgment.  ", disposition: "opinion" }],
		assets: [{ concept: "Abstract evidence pathway", placementSlideRef: 1, claimRefs: [supported(1), authored(1)] }],
		deck: {
			title: "Deterministic compilation",
			subtitle: "Compiler-owned policy",
			slides: [
				{ title: "One", bullets: [], bodyBlocks: [], metrics: [], claimRefs: [supported(1), authored(1)], speakerNarrative: "  Narrative bytes stay exact.  " },
				{ title: "Two", bullets: ["Reuse the first claim"], bodyBlocks: [], metrics: [{ value: "1", label: "compiler" }], claimRefs: [supported(1)], speakerNarrative: "Second narrative." },
				{ title: "Three", bullets: ["Use independent evidence"], bodyBlocks: [{ heading: "Evidence", text: "Bounded." }, { heading: "Outcome", text: "Reviewable." }], metrics: [], claimRefs: [supported(2)], speakerNarrative: "Third narrative." },
			],
		},
	};
}

function authoredOnlyDraft(): PresentationAuthoringDraftV2 {
	return {
		schemaVersion: 2,
		evidenceMode: "authored_only",
		supportedClaims: [],
		authoredClaims: [{ text: "  A bounded authored opinion.  ", disposition: "opinion" }],
		assets: [],
		deck: {
			title: "Authored only",
			slides: [
				{ title: "One", bullets: [], bodyBlocks: [], metrics: [], claimRefs: [authored(1)], speakerNarrative: "Narrative one." },
				{ title: "Two", bullets: [], bodyBlocks: [], metrics: [], claimRefs: [authored(1)], speakerNarrative: "Narrative two." },
				{ title: "Three", bullets: [], bodyBlocks: [], metrics: [], claimRefs: [authored(1)], speakerNarrative: "Narrative three." },
			],
		},
	};
}

function supported(index: number) { return { table: "supported" as const, index }; }
function authored(index: number) { return { table: "authored" as const, index }; }

function expectFailure(operation: () => unknown, code: string, path: string): void {
	let failure: MediaFailure | undefined;
	try { operation(); }
	catch (error) { failure = error as MediaFailure; }
	expect(failure).toBeInstanceOf(MediaFailure);
	expect(failure?.code).toBe("STRUCTURED_OUTPUT_INVALID");
	expect(failure?.stage).toBe("narrative");
	expect(failure?.message).toBe(`Presentation authoring draft invalid: ${code} at ${path}`);
	for (const secret of [factA, factB, factC]) expect(JSON.stringify(failure?.toToolError())).not.toContain(secret);
}

function invalidScenarios(): Array<{ name: string; code: string; path: string; visual?: boolean; mutate: (draft: PresentationAuthoringDraftV2) => void }> {
	return [
		{ name: "duplicate supported pairs", code: "duplicate", path: "/supportedClaims/1", mutate: (draft) => { draft.supportedClaims[1] = { ...draft.supportedClaims[0]! }; } },
		{ name: "out-of-range evidence record ordinals", code: "reference", path: "/supportedClaims/0/evidenceRecordRef", mutate: (draft) => { draft.supportedClaims[0]!.evidenceRecordRef = 3; } },
		{ name: "out-of-range fact ordinals", code: "reference", path: "/supportedClaims/0/extractedFactRef", mutate: (draft) => { draft.supportedClaims[0]!.extractedFactRef = 3; } },
		{ name: "noninteger fact ordinals", code: "type", path: "/supportedClaims/0/extractedFactRef", mutate: (draft) => { draft.supportedClaims[0]!.extractedFactRef = 1.5; } },
		{ name: "nonpositive evidence ordinals", code: "range", path: "/supportedClaims/0/evidenceRecordRef", mutate: (draft) => { draft.supportedClaims[0]!.evidenceRecordRef = 0; } },
		{ name: "duplicate slide claim refs", code: "duplicate", path: "/deck/slides/0/claimRefs/1", mutate: (draft) => { draft.deck.slides[0]!.claimRefs = [supported(1), supported(1)]; } },
		{ name: "out-of-range slide claim refs", code: "reference", path: "/deck/slides/0/claimRefs/0/index", mutate: (draft) => { draft.deck.slides[0]!.claimRefs = [supported(3)]; } },
		{ name: "empty slide claim refs", code: "range", path: "/deck/slides/0/claimRefs", mutate: (draft) => { draft.deck.slides[0]!.claimRefs = []; } },
		{ name: "orphan supported claims", code: "orphan", path: "/supportedClaims/1", mutate: (draft) => { draft.deck.slides[2]!.claimRefs = [supported(1)]; } },
		{ name: "orphan authored claims", code: "orphan", path: "/authoredClaims/1", mutate: (draft) => { draft.authoredClaims.push({ text: "Unused authored claim", disposition: "unverified" }); } },
		{ name: "invalid asset placement", code: "reference", path: "/assets/0/placementSlideRef", mutate: (draft) => { draft.assets[0]!.placementSlideRef = 4; } },
		{ name: "compiler-owned asset policy fields", code: "additional", path: "/assets/0", mutate: (draft) => { (draft.assets[0] as unknown as Record<string, unknown>).prompt = "forbidden"; } },
		{ name: "zero typed assets", code: "count", path: "/assets", visual: true, mutate: (draft) => { draft.assets = []; } },
		{ name: "two typed assets", code: "count", path: "/assets", visual: true, mutate: (draft) => { draft.assets.push({ ...draft.assets[0]!, claimRefs: [] }); } },
	];
}
