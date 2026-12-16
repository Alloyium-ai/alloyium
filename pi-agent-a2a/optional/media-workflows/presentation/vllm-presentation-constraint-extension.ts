import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import * as path from "node:path";
import { fileURLToPath } from "node:url";

export const EXTENSION_CONSTRAINT_VERSION = "vllm-presentation-draft-json-schema-v3";
export const EXTENSION_CONSTRAINT_FILENAME = "presentation-constraint.json";
export const EXTENSION_ATTESTATION_PREFIX = "[pi-media-presentation-constraint]";

interface ConstraintDocument {
	schemaVersion: 2;
	constraintVersion: string;
	expectedModelId: string;
	evidenceCatalogSha256: string;
	response_format: {
		type: "json_schema";
		json_schema: { name: "professional_presentation_authoring_draft_v2"; strict: true; schema: Record<string, unknown> };
	};
	constraintSchemaSha256: string;
	constraintBundleSha256: string;
}

interface HookEvent { payload: unknown }
interface HookContext { model?: { provider?: string; id?: string } }
interface ExtensionApi { on(name: "before_provider_request", handler: (event: HookEvent, context: HookContext) => unknown): void }

function canonicalValue(value: unknown): unknown {
	if (typeof value === "string") return value.normalize("NFC");
	if (Array.isArray(value)) return value.map(canonicalValue);
	if (value && typeof value === "object") {
		const result: Record<string, unknown> = {};
		for (const key of Object.keys(value as Record<string, unknown>).sort()) {
			const child = (value as Record<string, unknown>)[key];
			if (child !== undefined) result[key.normalize("NFC")] = canonicalValue(child);
		}
		return result;
	}
	return value;
}

function canonicalSha256(value: unknown): string {
	return createHash("sha256").update(JSON.stringify(canonicalValue(value))).digest("hex");
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function exactKeys(value: Record<string, unknown>, keys: string[]): boolean {
	return Object.keys(value).sort().join("\u0000") === [...keys].sort().join("\u0000");
}

export function validateConstraintDocument(value: unknown): ConstraintDocument | undefined {
	if (!isRecord(value) || !exactKeys(value, ["schemaVersion", "constraintVersion", "expectedModelId", "evidenceCatalogSha256", "response_format", "constraintSchemaSha256", "constraintBundleSha256"])) return undefined;
	if (value.schemaVersion !== 2 || value.constraintVersion !== EXTENSION_CONSTRAINT_VERSION || typeof value.expectedModelId !== "string" || !value.expectedModelId) return undefined;
	if (typeof value.constraintSchemaSha256 !== "string" || !/^[0-9a-f]{64}$/.test(value.constraintSchemaSha256)) return undefined;
	if (typeof value.evidenceCatalogSha256 !== "string" || !/^[0-9a-f]{64}$/.test(value.evidenceCatalogSha256)) return undefined;
	if (typeof value.constraintBundleSha256 !== "string" || !/^[0-9a-f]{64}$/.test(value.constraintBundleSha256)) return undefined;
	if (!isRecord(value.response_format) || !exactKeys(value.response_format, ["type", "json_schema"]) || value.response_format.type !== "json_schema") return undefined;
	const jsonSchema = value.response_format.json_schema;
	if (!isRecord(jsonSchema) || !exactKeys(jsonSchema, ["name", "strict", "schema"]) || jsonSchema.name !== "professional_presentation_authoring_draft_v2" || jsonSchema.strict !== true || !isRecord(jsonSchema.schema)) return undefined;
	if (canonicalSha256(jsonSchema.schema) !== value.constraintSchemaSha256) return undefined;
	const { constraintBundleSha256, ...base } = value;
	if (canonicalSha256(base) !== constraintBundleSha256) return undefined;
	return value as unknown as ConstraintDocument;
}

export function constraintAttestation(document: ConstraintDocument): string {
	return `${EXTENSION_ATTESTATION_PREFIX} version=${document.constraintVersion} sha256=${document.constraintSchemaSha256} bundleSha256=${document.constraintBundleSha256}`;
}

function invalidProviderPayload(payload: unknown): Record<string, unknown> {
	return {
		...(isRecord(payload) ? payload : {}),
		response_format: { type: "pi_media_constraint_guard_failed" },
	};
}

export function createConstraintHook(document: ConstraintDocument, attest: (line: string) => void = (line) => process.stderr.write(`${line}\n`)) {
	return (event: HookEvent, context: HookContext): unknown => {
		const payload = event.payload;
		const model = context.model;
		const selectedModelId = model?.provider && model.id ? `${model.provider}/${model.id}` : "";
		const payloadModelMatches = isRecord(payload) && typeof payload.model === "string" && Boolean(model?.id) && (payload.model === model!.id || payload.model === document.expectedModelId);
		if (!isRecord(payload) || selectedModelId !== document.expectedModelId || !payloadModelMatches || Object.prototype.hasOwnProperty.call(payload, "response_format")) return invalidProviderPayload(payload);
		const constrained = { ...payload, response_format: document.response_format };
		attest(constraintAttestation(document));
		return constrained;
	};
}

export default function register(pi: ExtensionApi): void {
	try {
		const extensionPath = fileURLToPath(import.meta.url);
		const raw = JSON.parse(readFileSync(path.join(path.dirname(extensionPath), EXTENSION_CONSTRAINT_FILENAME), "utf8")) as unknown;
		const document = validateConstraintDocument(raw);
		if (!document) return;
		pi.on("before_provider_request", createConstraintHook(document));
	} catch {
		// No hook and no attestation: the parent writer rejects the downgrade.
	}
}
