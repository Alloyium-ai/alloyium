import { chmod, copyFile, writeFile } from "node:fs/promises";
import * as path from "node:path";
import type { PresentationBuildRequest } from "../types.ts";
import { canonicalJson, sha256 } from "../idempotency.ts";
import { presentationEvidenceCatalogSha256, type PresentationEvidenceCatalogV1 } from "./authoring-draft.ts";
import { buildPresentationAuthoringDraftJsonSchema, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, presentationAuthoringDraftSchemaSha256 } from "./authoring-json-schema.ts";

export const PRESENTATION_CONSTRAINT_FILENAME = "presentation-constraint.json";
export const PRESENTATION_CONSTRAINT_EXTENSION_FILENAME = "vllm-presentation-constraint-extension.ts";
export const PRESENTATION_CONSTRAINT_ATTESTATION_PREFIX = "[pi-media-presentation-constraint]";

export interface PresentationConstraintDocument {
	schemaVersion: 2;
	constraintVersion: typeof PRESENTATION_RESPONSE_CONSTRAINT_VERSION;
	expectedModelId: string;
	evidenceCatalogSha256: string;
	response_format: {
		type: "json_schema";
		json_schema: {
			name: "professional_presentation_authoring_draft_v2";
			strict: true;
			schema: ReturnType<typeof buildPresentationAuthoringDraftJsonSchema>;
		};
	};
	constraintSchemaSha256: string;
	constraintBundleSha256: string;
}

type ConstraintBundleBase = Omit<PresentationConstraintDocument, "constraintBundleSha256">;

export function buildPresentationConstraintDocument(
	request: Pick<PresentationBuildRequest, "slideCount" | "visualRequirement">,
	catalog: PresentationEvidenceCatalogV1,
	expectedModelId: string,
): PresentationConstraintDocument {
	const schema = buildPresentationAuthoringDraftJsonSchema(request, catalog);
	const base: ConstraintBundleBase = {
		schemaVersion: 2,
		constraintVersion: PRESENTATION_RESPONSE_CONSTRAINT_VERSION,
		expectedModelId,
		evidenceCatalogSha256: presentationEvidenceCatalogSha256(catalog),
		response_format: { type: "json_schema", json_schema: { name: "professional_presentation_authoring_draft_v2", strict: true, schema } },
		constraintSchemaSha256: presentationAuthoringDraftSchemaSha256(request, catalog),
	};
	return { ...base, constraintBundleSha256: presentationConstraintBundleSha256(base) };
}

export function presentationConstraintBundleSha256(base: ConstraintBundleBase): string {
	return sha256(canonicalJson(base));
}

export function expectedPresentationConstraintAttestation(schemaSha256: string, bundleSha256: string): string {
	return `${PRESENTATION_CONSTRAINT_ATTESTATION_PREFIX} version=${PRESENTATION_RESPONSE_CONSTRAINT_VERSION} sha256=${schemaSha256} bundleSha256=${bundleSha256}`;
}

export function hasExactPresentationConstraintAttestation(stderr: string, stderrTruncated: boolean, schemaSha256: string, bundleSha256: string): boolean {
	if (stderrTruncated) return false;
	const expected = expectedPresentationConstraintAttestation(schemaSha256, bundleSha256);
	const attestations = stderr.split(/\r?\n/).filter((line) => line.startsWith(PRESENTATION_CONSTRAINT_ATTESTATION_PREFIX));
	return attestations.length === 1 && attestations[0] === expected;
}

export async function preparePresentationConstraintBundle(
	directory: string,
	request: Pick<PresentationBuildRequest, "slideCount" | "visualRequirement">,
	catalog: PresentationEvidenceCatalogV1,
	expectedModelId: string,
): Promise<{ extensionPath: string; constraintPath: string; schemaSha256: string; evidenceCatalogSha256: string; bundleSha256: string }> {
	await chmod(directory, 0o700);
	const extensionPath = path.join(directory, PRESENTATION_CONSTRAINT_EXTENSION_FILENAME);
	const constraintPath = path.join(directory, PRESENTATION_CONSTRAINT_FILENAME);
	const sourcePath = path.join(import.meta.dirname, "vllm-presentation-constraint-extension.ts");
	const document = buildPresentationConstraintDocument(request, catalog, expectedModelId);
	await copyFile(sourcePath, extensionPath);
	await chmod(extensionPath, 0o600);
	await writeFile(constraintPath, `${canonicalJson(document)}\n`, { mode: 0o600 });
	await chmod(constraintPath, 0o600);
	return {
		extensionPath,
		constraintPath,
		schemaSha256: document.constraintSchemaSha256,
		evidenceCatalogSha256: document.evidenceCatalogSha256,
		bundleSha256: document.constraintBundleSha256,
	};
}
