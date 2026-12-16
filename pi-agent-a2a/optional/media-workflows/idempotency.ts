import { createHash } from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import type { WorkflowType } from "./types.ts";
import { MediaFailure } from "./types.ts";

export function canonicalJson(value: unknown): string {
	return JSON.stringify(canonicalValue(value));
}

export function sha256(value: string | Uint8Array): string {
	return createHash("sha256").update(value).digest("hex");
}

export async function sha256File(filePath: string): Promise<string> {
	const handle = await fs.open(filePath, "r");
	const hash = createHash("sha256");
	try {
		for await (const chunk of handle.readableWebStream()) hash.update(Buffer.from(chunk));
		return hash.digest("hex");
	} finally {
		await handle.close();
	}
}

export function stageKey(input: {
	schemaVersion: number;
	workflow: WorkflowType;
	revision: number;
	stageInputs: unknown;
	sourceHashes: string[];
	configurationFingerprint: string;
	modelIds: string[];
	templateVersions: string[];
	rendererVersions: string[];
	seeds: number[];
}): string {
	return sha256(canonicalJson(input));
}

interface IdempotencyRecord {
	schemaVersion: 1;
	workflow: WorkflowType;
	key: string;
	requestHash: string;
	runId: string;
}

export class IdempotencyStore {
	constructor(private readonly directory: string) {}

	async resolve(workflow: WorkflowType, key: string | undefined, requestHash: string, createRunId: () => string): Promise<{ runId: string; existing: boolean }> {
		if (!key) return { runId: createRunId(), existing: false };
		await fs.mkdir(this.directory, { recursive: true, mode: 0o700 });
		const recordPath = path.join(this.directory, `${sha256(`${workflow}:${key}`)}.json`);
		const record: IdempotencyRecord = { schemaVersion: 1, workflow, key, requestHash, runId: createRunId() };
		try {
			const handle = await fs.open(recordPath, "wx", 0o600);
			try {
				await handle.writeFile(`${canonicalJson(record)}\n`);
				await handle.sync();
			} finally {
				await handle.close();
			}
			return { runId: record.runId, existing: false };
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
			const existing = JSON.parse(await fs.readFile(recordPath, "utf8")) as IdempotencyRecord;
			if (existing.requestHash !== requestHash || existing.workflow !== workflow || existing.key !== key) {
				throw new MediaFailure("IDEMPOTENCY_KEY_CONFLICT", "idempotency", "Idempotency key was already used with a different request");
			}
			return { runId: existing.runId, existing: true };
		}
	}
}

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
	if (typeof value === "number" && !Number.isFinite(value)) throw new MediaFailure("INVALID_INPUT", "canonical", "Canonical JSON rejects non-finite numbers");
	return value;
}
