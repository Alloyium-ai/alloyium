import { randomUUID } from "node:crypto";
import { constants as fsConstants } from "node:fs";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { ensurePrivateDir } from "./files.ts";
import type { MediaLedgerEvent, MediaLedgerInput } from "./types.ts";
import { MediaFailure, redactSensitiveText } from "./types.ts";

const FORBIDDEN_KEY = /^(?:content|contents|rawprompt|prompt|systemprompt|environment|env|authorization|cookie|base64|referencepath|referencetranscript|voicebytes|privatekey)$/i;

export class MediaLedger {
	private queue: Promise<void> = Promise.resolve();
	private initialized?: Promise<void>;

	constructor(readonly filePath: string, private readonly now: () => Date = () => new Date(), private readonly uuid: () => string = randomUUID) {}

	append(input: MediaLedgerInput): Promise<void> {
		const event: MediaLedgerEvent = {
			schemaVersion: 1,
			eventId: this.uuid(),
			timestamp: this.now().toISOString(),
			runId: input.runId,
			revision: input.revision,
			mode: input.mode,
			workflow: input.workflow,
			type: input.type,
			...(input.stage ? { stage: input.stage } : {}),
			...(input.attempt !== undefined ? { attempt: input.attempt } : {}),
			...(input.durationMs !== undefined ? { durationMs: input.durationMs } : {}),
			...(input.modelId ? { modelId: input.modelId } : {}),
			...(input.provider ? { provider: input.provider } : {}),
			...(input.seed !== undefined ? { seed: input.seed } : {}),
			...(input.requestHash ? { requestHash: input.requestHash } : {}),
			...(input.artifactIds ? { artifactIds: input.artifactIds } : {}),
			details: input.details,
		};
		// Capture the sanitized snapshot before returning control to the caller.
		const line = JSON.stringify(event, ledgerField) + "\n";
		const task = this.queue.then(async () => {
			await this.ensure();
			const handle = await fs.open(this.filePath, fsConstants.O_APPEND | fsConstants.O_WRONLY | fsConstants.O_NOFOLLOW, 0o600);
			try {
				await handle.writeFile(line, "utf8");
				await handle.sync();
			} finally {
				await handle.close();
			}
		});
		this.queue = task.catch(() => undefined);
		return task.catch((error) => {
			throw new MediaFailure("INTERNAL_ERROR", "ledger", "Failed to append media ledger", false, redactSensitiveText(error instanceof Error ? error.message : String(error)));
		});
	}

	async readRun(runId: string, limit = 50): Promise<MediaLedgerEvent[]> {
		try {
			await this.queue;
			const text = await fs.readFile(this.filePath, "utf8");
			const endsWithNewline = text.endsWith("\n");
			const lines = text.split("\n");
			if (endsWithNewline) lines.pop();
			const result: MediaLedgerEvent[] = [];
			for (const [index, line] of lines.entries()) {
				try {
					const event = parseLedgerLine(line.replace(/\r$/, ""));
					if (event.runId === runId) result.push(event);
				} catch (error) {
					if (!endsWithNewline && index === lines.length - 1) continue;
					throw error;
				}
			}
			return result.slice(-limit);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
			throw error;
		}
	}

	private ensure(): Promise<void> {
		return this.initialized ??= prepareLedger(this.filePath);
	}
}

async function prepareLedger(file: string): Promise<void> {
	await ensurePrivateDir(path.dirname(file));
	const { O_RDWR, O_APPEND, O_NOFOLLOW, O_CREAT } = fsConstants;
	const output = await fs.open(file, O_RDWR | O_APPEND | O_CREAT | O_NOFOLLOW, 0o600);
	try {
		if (!(await output.stat()).isFile()) throw new MediaFailure("INTERNAL_ERROR", "ledger", "Ledger must be a file");
		await output.chmod(0o600);
		await repairTerminalPartial(output);
		await output.sync();
	} finally {
		await output.close();
	}
}

async function repairTerminalPartial(handle: fs.FileHandle): Promise<void> {
	const details = await handle.stat();
	if (details.size === 0) return;
	const contents = Buffer.alloc(details.size);
	await handle.read(contents, 0, contents.length, 0);
	const endsWithNewline = contents.at(-1) === 0x0a;
	const lastNewline = contents.lastIndexOf(0x0a);
	const completeEnd = endsWithNewline ? contents.length : lastNewline + 1;
	const completeText = contents.subarray(0, completeEnd).toString("utf8");
	for (const line of completeText.split("\n").slice(0, -1)) parseLedgerLine(line.replace(/\r$/, ""));
	if (endsWithNewline) return;

	const tailStart = lastNewline + 1;
	const tail = contents.subarray(tailStart).toString("utf8").replace(/\r$/, "");
	try {
		parseLedgerLine(tail);
		await handle.write("\n", undefined, "utf8");
	} catch {
		await handle.truncate(tailStart);
	}
}

function parseLedgerLine(line: string): MediaLedgerEvent {
	if (!line) throw new MediaFailure("INTERNAL_ERROR", "ledger", "Corrupt non-terminal ledger line");
	let value: unknown;
	try {
		value = JSON.parse(line);
	} catch {
		throw new MediaFailure("INTERNAL_ERROR", "ledger", "Corrupt non-terminal ledger line");
	}
	if (!value || typeof value !== "object" || Array.isArray(value)) {
		throw new MediaFailure("INTERNAL_ERROR", "ledger", "Invalid ledger event record");
	}
	const event = value as Partial<MediaLedgerEvent>;
	if (
		event.schemaVersion !== 1
		|| typeof event.eventId !== "string"
		|| typeof event.timestamp !== "string"
		|| typeof event.runId !== "string"
		|| !Number.isSafeInteger(event.revision)
		|| (event.mode !== "dev" && event.mode !== "enforced")
		|| (event.workflow !== "presentation" && event.workflow !== "asset")
		|| typeof event.type !== "string"
		|| typeof event.details !== "object"
		|| event.details === null
		|| Array.isArray(event.details)
	) {
		throw new MediaFailure("INTERNAL_ERROR", "ledger", "Invalid ledger event record");
	}
	return event as MediaLedgerEvent;
}

// JSON's replacer visits every object field, including objects within arrays.
function ledgerField(key: string, field: unknown): unknown {
	const canonical = key.toLowerCase().replaceAll(/[^a-z0-9]/g, "");
	if (FORBIDDEN_KEY.test(canonical) || /(?:token|apikey|password|secret)$/.test(canonical)) return undefined;
	return typeof field === "string" ? redactSensitiveText(field) : field;
}
