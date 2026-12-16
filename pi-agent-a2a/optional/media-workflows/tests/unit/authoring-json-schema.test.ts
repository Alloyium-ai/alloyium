import { describe, expect, test } from "bun:test";
import { presentationInputHash, presentationNarrativeProvenance } from "../../coordinator.ts";
import { canonicalJson, sha256 } from "../../idempotency.ts";
import {
	buildPresentationConstraintDocument,
	expectedPresentationConstraintAttestation,
	hasExactPresentationConstraintAttestation,
} from "../../presentation/authoring-constraint.ts";
import {
	buildPresentationAuthoringDraftJsonSchema,
	PRESENTATION_RESPONSE_CONSTRAINT_VERSION,
	presentationAuthoringDraftSchemaSha256,
	type ConservativeJsonSchema,
} from "../../presentation/authoring-json-schema.ts";
import {
	buildPresentationEvidenceCatalog,
	PRESENTATION_AUTHORING_COMPILER_VERSION,
	PRESENTATION_AUTHORING_DRAFT_VERSION,
	PRESENTATION_DRAFT_TEMPLATE_VERSION,
	presentationEvidenceCatalogSha256,
} from "../../presentation/authoring-draft.ts";
import { fixtureAuthoring, fixtureAuthoringDraft } from "../../presentation/fixture-author.ts";
import { fixtureConfig } from "../../testing/fakes.ts";
import type { EvidenceRecord, PresentationBuildRequest, PresentationVisualRequirement } from "../../types.ts";
import registerExtension, { createConstraintHook, EXTENSION_CONSTRAINT_VERSION, validateConstraintDocument } from "../../presentation/vllm-presentation-constraint-extension.ts";

const request: PresentationBuildRequest = { brief: "Compare bounded loops", cwd: "/tmp", slideCount: 3, dryRun: false };
const evidence: EvidenceRecord[] = [{
	id: "evidence-001",
	sourcePathOrUrl: "/tmp/source.md",
	sourceHash: "a".repeat(64),
	locator: "lines 1-3",
	summary: "Facts",
	extractedFacts: ["Fact one is exact.", "Fact two is exact.", "Fact three is exact."],
	collectedAt: new Date(0).toISOString(),
}];
const visualRequirement: PresentationVisualRequirement = {
	kind: "image",
	exactCount: 1,
	style: "abstract",
	qualityTier: "draft",
	textPolicy: "prohibit-letters-logos-watermarks-ui",
	placementLayout: "image-focus",
	dimensions: { width: 1024, height: 576 },
};

describe("vLLM presentation authoring draft-v2 JSON Schema", () => {
	test("is conservative, closed, exact-count, evidence-bound, and accepts only the ordinal wire shape", () => {
		const catalog = buildPresentationEvidenceCatalog(evidence);
		const schema = buildPresentationAuthoringDraftJsonSchema(request, catalog);
		const draft = fixtureAuthoringDraft(request, evidence);
		expect(PRESENTATION_RESPONSE_CONSTRAINT_VERSION).toBe("vllm-presentation-draft-json-schema-v3");
		expect(presentationAuthoringDraftSchemaSha256(request, catalog)).toMatch(/^[0-9a-f]{64}$/);
		expect(validateAgainstSchema(schema, draft)).toBeTrue();
		expect(validateAgainstSchema(schema, fixtureAuthoring(request, evidence))).toBeFalse();
		expect(collectSchemaKeywords(schema)).toEqual(new Set(["additionalProperties", "enum", "items", "maxItems", "minimum", "minItems", "properties", "required", "type"]));
		expect(JSON.stringify(schema)).not.toMatch(/"(?:\$ref|oneOf|anyOf|allOf|if|pattern)"\s*:/);
	});

	test("rejects v1 and every compiler-owned field while enforcing exact slides and evidence modes", () => {
		const catalog = buildPresentationEvidenceCatalog(evidence);
		const schema = buildPresentationAuthoringDraftJsonSchema(request, catalog);
		const draft = fixtureAuthoringDraft(request, evidence);
		const mutations: unknown[] = [];
		const oldVersion = structuredClone(draft) as unknown as Record<string, unknown>;
		oldVersion.schemaVersion = 1;
		mutations.push(oldVersion);
		for (const [target, field, value] of [
			["root", "brief", {}],
			["supported", "text", "forbidden"],
			["supported", "disposition", "supported"],
			["supported", "evidenceIds", ["evidence-001"]],
			["asset", "prompt", "forbidden"],
			["asset", "dimensions", { width: 1, height: 1 }],
			["slide", "layout", "image-focus"],
			["slide", "speakerNotes", "forbidden"],
			["slide", "visualAssetIds", []],
			["deck", "audience", "forbidden"],
		] as const) {
			const mutation = structuredClone(draft) as unknown as { supportedClaims: Array<Record<string, unknown>>; assets: Array<Record<string, unknown>>; deck: Record<string, unknown> & { slides: Array<Record<string, unknown>> } } & Record<string, unknown>;
			if (target === "root") mutation[field] = value;
			else if (target === "supported") mutation.supportedClaims[0]![field] = value;
			else if (target === "asset") mutation.assets[0]![field] = value;
			else if (target === "slide") mutation.deck.slides[0]![field] = value;
			else mutation.deck[field] = value;
			mutations.push(mutation);
		}
		const wrongCount = structuredClone(draft);
		wrongCount.deck.slides.pop();
		mutations.push(wrongCount);
		const wrongMode = structuredClone(draft);
		wrongMode.evidenceMode = "authored_only";
		mutations.push(wrongMode);
		for (const mutation of mutations) expect(validateAgainstSchema(schema, mutation)).toBeFalse();

		const noEvidenceCatalog = buildPresentationEvidenceCatalog([]);
		const authoredOnly = fixtureAuthoringDraft(request, []);
		expect(validateAgainstSchema(buildPresentationAuthoringDraftJsonSchema(request, noEvidenceCatalog), authoredOnly)).toBeTrue();
		const invalidSupported = structuredClone(authoredOnly);
		invalidSupported.supportedClaims.push({ evidenceRecordRef: 1, extractedFactRef: 1 });
		expect(validateAgainstSchema(buildPresentationAuthoringDraftJsonSchema(request, noEvidenceCatalog), invalidSupported)).toBeFalse();
	});

	test("typed visual requirement enforces exactly one concept while ordinary omission remains valid", () => {
		const catalog = buildPresentationEvidenceCatalog(evidence);
		const typedRequest = { ...request, visualRequirement };
		const schema = buildPresentationAuthoringDraftJsonSchema(typedRequest, catalog);
		const draft = fixtureAuthoringDraft(typedRequest, evidence);
		expect(validateAgainstSchema(schema, draft)).toBeTrue();
		const zero = structuredClone(draft);
		zero.assets = [];
		expect(validateAgainstSchema(schema, zero)).toBeFalse();
		const two = structuredClone(draft);
		two.assets.push(structuredClone(two.assets[0]!));
		expect(validateAgainstSchema(schema, two)).toBeFalse();
		expect(validateAgainstSchema(buildPresentationAuthoringDraftJsonSchema(request, catalog), { ...draft, assets: [] })).toBeTrue();
	});

	test("schema, catalog, and bundle hashes track only safe evidence shape and typed visual shape", () => {
		const catalog = buildPresentationEvidenceCatalog(evidence);
		const noFacts = buildPresentationEvidenceCatalog([{ ...evidence[0]!, extractedFacts: [] }]);
		const twoFacts = buildPresentationEvidenceCatalog([{ ...evidence[0]!, extractedFacts: evidence[0]!.extractedFacts.slice(0, 2) }]);
		const model = "vllm-local/Qwen/Qwen3-8B-AWQ";
		const base = buildPresentationConstraintDocument(request, catalog, model);
		const changedShape = buildPresentationConstraintDocument(request, noFacts, model);
		const changedVisual = buildPresentationConstraintDocument({ ...request, visualRequirement }, catalog, model);
		const changedFactCount = buildPresentationConstraintDocument(request, twoFacts, model);
		expect(base.constraintSchemaSha256).not.toBe(changedShape.constraintSchemaSha256);
		expect(base.constraintSchemaSha256).not.toBe(changedVisual.constraintSchemaSha256);
		expect(base.evidenceCatalogSha256).not.toBe(changedShape.evidenceCatalogSha256);
		expect(base.evidenceCatalogSha256).not.toBe(changedFactCount.evidenceCatalogSha256);
		expect(base.constraintBundleSha256).not.toBe(changedShape.constraintBundleSha256);
		expect(base.constraintBundleSha256).not.toBe(changedVisual.constraintBundleSha256);
		expect(base.constraintBundleSha256).not.toBe(changedFactCount.constraintBundleSha256);
		const serialized = JSON.stringify(base);
		for (const fact of evidence[0]!.extractedFacts) expect(serialized).not.toContain(fact);
		expect(presentationEvidenceCatalogSha256(catalog)).toBe(base.evidenceCatalogSha256);
	});

	test("qualifies all v7 hashes only for configured fast vllm-local and leaves request identity neutral", () => {
		const config = fixtureConfig(`/tmp/media-schema-provenance-${crypto.randomUUID()}`);
		expect(presentationInputHash(request)).toBe(sha256(canonicalJson(request)));
		for (const route of [
			{ modelId: config.deepModel, provider: "lemonade", reasons: ["DEEP_FORCED"] },
			{ modelId: "fixture-author-v1", provider: "fixture", reasons: ["FIXTURE_DETERMINISTIC"] },
			{ modelId: config.fastModel, provider: "other-openai-compatible", reasons: ["FAST_FORCED"] },
		]) {
			const provenance = presentationNarrativeProvenance(request, evidence, route, config);
			expect(provenance.templateVersions).toEqual(["professional-v5", "pi-json-object-v2"]);
			expect(provenance.constraintSchemaSha256).toBeUndefined();
			expect(provenance.evidenceCatalogSha256).toBeUndefined();
			expect(provenance.constraintBundleSha256).toBeUndefined();
			const serialized = JSON.stringify(provenance);
			for (const marker of [PRESENTATION_DRAFT_TEMPLATE_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]) expect(serialized).not.toContain(marker);
		}
		const qualifying = presentationNarrativeProvenance(request, evidence, { modelId: config.fastModel, provider: "vllm-local", reasons: ["FAST_FORCED"] }, config);
		expect(qualifying.templateVersions).toEqual([PRESENTATION_DRAFT_TEMPLATE_VERSION, "pi-json-object-v2", PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]);
		for (const hash of [qualifying.constraintSchemaSha256, qualifying.evidenceCatalogSha256, qualifying.constraintBundleSha256]) expect(String(hash)).toMatch(/^[0-9a-f]{64}$/);
	});
});

describe("isolated vLLM v3 constraint hook", () => {
	test("applies exact bundle and attests schema plus bundle hashes without fact text", () => {
		const document = buildPresentationConstraintDocument(request, buildPresentationEvidenceCatalog(evidence), "vllm-local/Qwen/Qwen3-8B-AWQ");
		expect(EXTENSION_CONSTRAINT_VERSION).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		const validated = validateConstraintDocument(document)!;
		const attestations: string[] = [];
		const payload = { model: "Qwen/Qwen3-8B-AWQ", messages: [{ role: "user", content: "PRIVATE" }] };
		const output = createConstraintHook(validated, (line) => attestations.push(line))({ payload }, { model: { provider: "vllm-local", id: "Qwen/Qwen3-8B-AWQ" } }) as Record<string, unknown>;
		expect(output.response_format).toEqual(document.response_format);
		expect(attestations).toEqual([expectedPresentationConstraintAttestation(document.constraintSchemaSha256, document.constraintBundleSha256)]);
		expect(JSON.stringify(attestations)).not.toContain(evidence[0]!.extractedFacts[0]!);
	});

	test("rejects old v2/v1 documents, old attestations, and bundle/hash conflicts", () => {
		const document = buildPresentationConstraintDocument(request, buildPresentationEvidenceCatalog(evidence), "vllm-local/Qwen/Qwen3-8B-AWQ");
		for (const version of ["vllm-presentation-draft-json-schema-v2", "vllm-presentation-json-schema-v1"]) {
			const old = structuredClone(document) as unknown as Record<string, unknown>;
			old.constraintVersion = version;
			expect(validateConstraintDocument(old)).toBeUndefined();
			const oldAttestation = `[pi-media-presentation-constraint] version=${version} sha256=${document.constraintSchemaSha256}`;
			expect(hasExactPresentationConstraintAttestation(oldAttestation, false, document.constraintSchemaSha256, document.constraintBundleSha256)).toBeFalse();
		}
		const badBundle = structuredClone(document);
		badBundle.constraintBundleSha256 = "0".repeat(64);
		expect(validateConstraintDocument(badBundle)).toBeUndefined();
		const badCatalog = structuredClone(document);
		badCatalog.evidenceCatalogSha256 = "1".repeat(64);
		expect(validateConstraintDocument(badCatalog)).toBeUndefined();
		const handlers: unknown[] = [];
		registerExtension({ on: (_name, handler) => handlers.push(handler) });
		expect(handlers).toEqual([]);
	});
});

function validateAgainstSchema(schema: ConservativeJsonSchema, value: unknown): boolean {
	if (schema.enum && !schema.enum.some((item) => Object.is(item, value))) return false;
	if (schema.type === "string") return typeof value === "string";
	if (schema.type === "integer") return Number.isInteger(value) && (schema.minimum === undefined || Number(value) >= schema.minimum);
	if (schema.type === "array") {
		if (!Array.isArray(value)) return false;
		if (schema.minItems !== undefined && value.length < schema.minItems) return false;
		if (schema.maxItems !== undefined && value.length > schema.maxItems) return false;
		return !schema.items || value.every((item) => validateAgainstSchema(schema.items!, item));
	}
	if (!value || typeof value !== "object" || Array.isArray(value)) return false;
	const record = value as Record<string, unknown>;
	if (schema.required?.some((key) => !Object.prototype.hasOwnProperty.call(record, key))) return false;
	if (schema.additionalProperties === false && Object.keys(record).some((key) => !Object.prototype.hasOwnProperty.call(schema.properties ?? {}, key))) return false;
	return Object.entries(schema.properties ?? {}).every(([key, child]) => !(key in record) || validateAgainstSchema(child, record[key]));
}

function collectSchemaKeywords(schema: ConservativeJsonSchema, result = new Set<string>()): Set<string> {
	for (const key of Object.keys(schema)) result.add(key);
	if (schema.properties) for (const child of Object.values(schema.properties)) collectSchemaKeywords(child, result);
	if (schema.items) collectSchemaKeywords(schema.items, result);
	return result;
}
