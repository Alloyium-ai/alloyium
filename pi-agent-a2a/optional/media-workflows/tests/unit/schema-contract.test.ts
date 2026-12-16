import { describe, expect, test } from "bun:test";
import { Check } from "typebox/value";
import { MediaAssetGenerateParams, MediaCapabilitiesParams, MediaPresentationBuildParams } from "../../schemas.ts";
import { enforcePresentationContract, validateAssetRequests, validateAuthoringResult, validateEvidenceBindings } from "../../presentation/contracts.ts";
import { fixtureAuthoring } from "../../presentation/fixture-author.ts";

describe("strict public schemas", () => {
	test("reject unknown fields and phase-2 asset kinds", () => {
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", surprise: true })).toBeFalse();
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", slideCount: 6 })).toBeTrue();
		expect(Check(MediaAssetGenerateParams, { kind: "speech" })).toBeFalse();
		expect(Check(MediaAssetGenerateParams, { kind: "image", prompt: "blueprint" })).toBeTrue();
		expect(Check(MediaAssetGenerateParams, { kind: "image", prompt: "blueprint", inputPaths: ["in.png"] })).toBeFalse();
		expect(Check(MediaAssetGenerateParams, { kind: "upscale" })).toBeFalse();
		expect(Check(MediaAssetGenerateParams, { kind: "upscale", inputPaths: ["in.png"], prompt: "illegal" })).toBeFalse();
		expect(Check(MediaAssetGenerateParams, { kind: "upscale", inputPaths: ["in.png"] })).toBeTrue();
		expect(Check(MediaCapabilitiesParams, {})).toBeTrue();
		expect(Check(MediaCapabilitiesParams, { kinds: ["workflow"] })).toBeTrue();
		expect(Check(MediaCapabilitiesParams, { kinds: ["presentation.pptx"] })).toBeTrue();
		expect(Check(MediaCapabilitiesParams, { kinds: ["not-a-capability"] })).toBeFalse();
	});

	test("accepts only the closed typed presentation visual requirement", () => {
		const visualRequirement = {
			kind: "image",
			exactCount: 1,
			style: "abstract",
			qualityTier: "standard",
			textPolicy: "prohibit-letters-logos-watermarks-ui",
			placementLayout: "image-focus",
			dimensions: { width: 1280, height: 720 },
		};
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", visualRequirement })).toBeTrue();
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", visualRequirement: { ...visualRequirement, exactCount: 2 } })).toBeFalse();
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", visualRequirement: { ...visualRequirement, surprise: true } })).toBeFalse();
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", visualRequirement: { ...visualRequirement, dimensions: { width: 255, height: 720 } } })).toBeFalse();
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", visualRequirement: { ...visualRequirement, dimensions: { width: 1280, height: 4097 } } })).toBeFalse();
		expect(Check(MediaPresentationBuildParams, { brief: "Build it", visualRequirement: { ...visualRequirement, dimensions: { width: 1280, height: 720, depth: 1 } } })).toBeFalse();
	});

	test("presentation asset requests are image-only", () => {
		const valid = { id: "a", kind: "image", purpose: "visual", prompt: "no text", negativePrompt: "letters and logos", dimensions: { width: 1024, height: 576 }, qualityTier: "draft", seed: 1, claimIds: [] };
		expect(validateAssetRequests([valid])).toBeTrue();
		expect(validateAssetRequests([{ id: "a", kind: "upscale", purpose: "visual", qualityTier: "draft", seed: 1, claimIds: [] }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, negativePrompt: "" }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, negativePrompt: "   " }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, negativePrompt: 9 }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, dimensions: { width: 0, height: 576 } }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, dimensions: { width: 1024, height: -1 } }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, dimensions: { width: 1024.5, height: 576 } }])).toBeFalse();
		expect(validateAssetRequests([{ ...valid, dimensions: { width: 1024 } }])).toBeFalse();
	});

	test("accepts a complete source fact and rejects its label-only prefix", () => {
		const fact = "**Sequential Execution**: The agent follows the complete bounded task loop.";
		const evidence = [{ id: "evidence-001", sourcePathOrUrl: "fixture", locator: "line", summary: "fact", extractedFacts: [fact], collectedAt: new Date(0).toISOString() }];
		const authored = fixtureAuthoring({ brief: "Explain the task loop", cwd: "/tmp", slideCount: 3 }, evidence);
		expect(authored.claims[0]!.text).toBe(fact);
		expect(validateEvidenceBindings(authored.presentation, authored.claims, evidence).accepted).toBeTrue();
		authored.claims[0]!.text = "Sequential Execution";
		const report = validateEvidenceBindings(authored.presentation, authored.claims, evidence);
		expect(report.accepted).toBeFalse();
		expect(report.findings.some((item) => item.id === "claim_evidence_mismatch")).toBeTrue();
	});

	test("rejects mismatched evidence, usedIn, footnote, and speaker-note bindings", () => {
		const evidence = [{ id: "evidence-001", sourcePathOrUrl: "fixture", locator: "line", summary: "fact", extractedFacts: ["Lantern is a bounded workflow."], collectedAt: new Date(0).toISOString() }];
		const authored = fixtureAuthoring({ brief: "Explain Lantern", cwd: "/tmp", slideCount: 3 }, evidence);
		expect(validateEvidenceBindings(authored.presentation, authored.claims, evidence).accepted).toBeTrue();
		authored.claims[0]!.text = "A fact the evidence never stated";
		authored.claims[0]!.usedIn = [];
		authored.presentation.slides[0]!.sourceFootnotes = [];
		authored.presentation.slides[0]!.speakerNotes = "No source reference";
		const report = validateEvidenceBindings(authored.presentation, authored.claims, evidence);
		expect(report.accepted).toBeFalse();
		expect(new Set(report.findings.map((item) => item.id))).toEqual(new Set(["claim_evidence_mismatch", "slide_claim_binding", "footnote_binding", "notes_binding"]));
	});

	test("reports exactly the six required pointers when three slides omit claim arrays", () => {
		const authored = fixtureAuthoring({ brief: "Explain the required arrays", cwd: "/tmp", slideCount: 3 }, []);
		for (const slide of authored.presentation.slides) {
			delete (slide as unknown as Record<string, unknown>).claimIds;
			delete (slide as unknown as Record<string, unknown>).sourceFootnotes;
		}
		const validation = validateAuthoringResult(authored);
		expect(validation.valid).toBeFalse();
		expect(validation.issues).toEqual([
			{ code: "required", path: "/presentation/slides/0/claimIds" },
			{ code: "required", path: "/presentation/slides/0/sourceFootnotes" },
			{ code: "required", path: "/presentation/slides/1/claimIds" },
			{ code: "required", path: "/presentation/slides/1/sourceFootnotes" },
			{ code: "required", path: "/presentation/slides/2/claimIds" },
			{ code: "required", path: "/presentation/slides/2/sourceFootnotes" },
		]);
	});

	test("accepts complete slides with empty or populated claim arrays", () => {
		const empty = fixtureAuthoring({ brief: "Explain empty arrays", cwd: "/tmp", slideCount: 3 }, []);
		for (const slide of empty.presentation.slides) {
			slide.claimIds = [];
			slide.sourceFootnotes = [];
		}
		expect(validateAuthoringResult(empty).valid).toBeTrue();

		const evidence = [{ id: "evidence-001", sourcePathOrUrl: "fixture", locator: "line", summary: "fact", extractedFacts: ["The complete arrays remain schema-valid."], collectedAt: new Date(0).toISOString() }];
		const populated = fixtureAuthoring({ brief: "Explain populated arrays", cwd: "/tmp", slideCount: 3 }, evidence);
		expect(populated.presentation.slides.every((slide) => slide.claimIds.length > 0 && slide.sourceFootnotes.length > 0)).toBeTrue();
		expect(validateAuthoringResult(populated).valid).toBeTrue();
	});
});

describe("presentation contract", () => {
	test("fixture author produces a valid six-slide closed contract", () => {
		const authored = fixtureAuthoring({ brief: "Explain a bounded pilot", cwd: "/tmp", slideCount: 6 }, []);
		const report = enforcePresentationContract(authored.presentation, authored.claims, authored.assetRequests);
		expect(report.accepted).toBeTrue();
		expect(authored.presentation.slides).toHaveLength(6);
		expect(authored.presentation.slides.every((slide) => Boolean(slide.speakerNotes))).toBeTrue();
	});
});
