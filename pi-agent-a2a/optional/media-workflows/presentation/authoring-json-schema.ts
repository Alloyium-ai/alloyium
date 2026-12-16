import type { PresentationBuildRequest } from "../types.ts";
import { canonicalJson, sha256 } from "../idempotency.ts";
import type { PresentationEvidenceCatalogV1 } from "./authoring-draft.ts";

export const PRESENTATION_RESPONSE_CONSTRAINT_VERSION = "vllm-presentation-draft-json-schema-v3";

export type ConservativeJsonSchema = {
	type: "object" | "array" | "string" | "integer";
	properties?: Record<string, ConservativeJsonSchema>;
	required?: string[];
	additionalProperties?: boolean;
	items?: ConservativeJsonSchema;
	enum?: Array<string | number>;
	minimum?: number;
	minItems?: number;
	maxItems?: number;
};

const stringSchema = (): ConservativeJsonSchema => ({ type: "string" });
const closedObject = (properties: Record<string, ConservativeJsonSchema>, required: string[]): ConservativeJsonSchema => ({ type: "object", properties, required, additionalProperties: false });

export function buildPresentationAuthoringDraftJsonSchema(
	request: Pick<PresentationBuildRequest, "slideCount" | "visualRequirement">,
	catalog: PresentationEvidenceCatalogV1,
): ConservativeJsonSchema {
	const slideCount = request.slideCount ?? 6;
	if (!Number.isInteger(slideCount) || slideCount < 3 || slideCount > 60) throw new RangeError("slideCount must be an integer from 3 through 60");
	const eligible = catalog.records.filter((record) => record.factCount > 0).map((record) => record.ordinal);
	const hasFacts = eligible.length > 0;
	const allowedTables = hasFacts ? ["supported", "authored"] : ["authored"];

	const claimRef = closedObject({
		table: { type: "string", enum: allowedTables },
		index: { type: "integer", minimum: 1 },
	}, ["table", "index"]);
	const claimRefArray = (minItems?: number): ConservativeJsonSchema => ({ type: "array", items: claimRef, ...(minItems !== undefined ? { minItems } : {}) });
	const bodyBlock = closedObject({ heading: stringSchema(), text: stringSchema() }, ["text"]);
	const metric = closedObject({ value: stringSchema(), label: stringSchema() }, ["value", "label"]);
	const slide = closedObject({
		title: stringSchema(),
		subtitle: stringSchema(),
		bullets: { type: "array", items: stringSchema(), maxItems: 5 },
		bodyBlocks: { type: "array", items: bodyBlock },
		metrics: { type: "array", items: metric },
		claimRefs: claimRefArray(1),
		speakerNarrative: stringSchema(),
	}, ["title", "bullets", "bodyBlocks", "metrics", "claimRefs", "speakerNarrative"]);
	const supportedClaim = closedObject({
		evidenceRecordRef: hasFacts ? { type: "integer", enum: eligible, minimum: 1 } : { type: "integer", minimum: 1 },
		extractedFactRef: { type: "integer", minimum: 1 },
	}, ["evidenceRecordRef", "extractedFactRef"]);
	const authoredClaim = closedObject({
		text: stringSchema(),
		disposition: { type: "string", enum: ["inference", "opinion", "unverified"] },
	}, ["text", "disposition"]);
	const asset = closedObject({
		concept: stringSchema(),
		placementSlideRef: { type: "integer", minimum: 1 },
		claimRefs: claimRefArray(),
	}, ["concept", "placementSlideRef", "claimRefs"]);

	return closedObject({
		schemaVersion: { type: "integer", enum: [2] },
		evidenceMode: { type: "string", enum: [hasFacts ? "evidence_bound" : "authored_only"] },
		supportedClaims: { type: "array", items: supportedClaim, ...(hasFacts ? { minItems: 1 } : { maxItems: 0 }) },
		authoredClaims: { type: "array", items: authoredClaim, ...(!hasFacts ? { minItems: 1 } : {}) },
		assets: { type: "array", items: asset, ...(request.visualRequirement ? { minItems: 1, maxItems: 1 } : {}) },
		deck: closedObject({
			title: stringSchema(),
			subtitle: stringSchema(),
			slides: { type: "array", items: slide, minItems: slideCount, maxItems: slideCount },
		}, ["title", "slides"]),
	}, ["schemaVersion", "evidenceMode", "supportedClaims", "authoredClaims", "assets", "deck"]);
}

export function presentationAuthoringDraftSchemaSha256(
	request: Pick<PresentationBuildRequest, "slideCount" | "visualRequirement">,
	catalog: PresentationEvidenceCatalogV1,
): string {
	return sha256(canonicalJson(buildPresentationAuthoringDraftJsonSchema(request, catalog)));
}
