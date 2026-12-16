import { createHash, randomUUID } from "node:crypto";
import type { CommandResult } from "./commands.ts";
import type { AssistantStopReason, PrivateFailureDiagnostic, StructuredOutputMetadata, StructuredSchemaIssue } from "./types.ts";
import { MediaFailure } from "./types.ts";

export const STRUCTURED_OUTPUT_PARSER_VERSION = "pi-json-object-v2";
const MAX_CANDIDATES = 4;

export interface StructuredValidator<T> {
	(value: unknown): { valid: boolean; issues: StructuredSchemaIssue[]; value?: T };
}

export interface StructuredOutputSuccess<T> {
	value: T;
	metadata: StructuredOutputMetadata;
}

export function parsePiStructuredOutput<T>(
	result: CommandResult,
	context: { modelId: string; provider: string },
	validator: StructuredValidator<T>,
): StructuredOutputSuccess<T> {
	const base: StructuredOutputMetadata = {
		parserVersion: STRUCTURED_OUTPUT_PARSER_VERSION,
		provider: context.provider,
		modelId: context.modelId,
		durationMs: result.durationMs,
		exitCode: result.exitCode,
		stdoutBytes: result.stdoutBytes,
		stdoutCapturedBytes: result.stdoutCapturedBytes,
		stdoutTruncated: result.stdoutTruncated,
		...(result.stdoutFilteredBytes !== undefined ? { stdoutFilteredBytes: result.stdoutFilteredBytes } : {}),
		stderrBytes: result.stderrBytes,
		stderrCapturedBytes: result.stderrCapturedBytes,
		stderrTruncated: result.stderrTruncated,
		totalLines: 0,
		validJsonlLines: 0,
		invalidJsonlLines: 0,
		assistantEventCount: 0,
	};
	if (result.stdoutTruncated) fail("response_capture_truncated", "transport", base, undefined, undefined, []);

	const decoded = decodePiJsonl(result.stdout);
	Object.assign(base, decoded.counts);
	if (result.stdoutTotalLines !== undefined) base.totalLines = result.stdoutTotalLines;
	if (result.stdoutValidJsonlLines !== undefined) base.validJsonlLines = result.stdoutValidJsonlLines;
	if (result.stdoutInvalidJsonlLines !== undefined) base.invalidJsonlLines = result.stdoutInvalidJsonlLines;
	if (!decoded.selected) {
		const kind = decoded.counts.validJsonlLines === 0 && decoded.counts.invalidJsonlLines > 0 ? "pi_jsonl_invalid" : "assistant_message_missing";
		fail(kind, kind === "pi_jsonl_invalid" ? "event_decode" : "extract", base, undefined, undefined, []);
	}
	base.selectedEventType = decoded.selected.eventType;
	if (decoded.selected.stopReason) base.stopReason = decoded.selected.stopReason;
	if (decoded.selected.inputTokens !== undefined) base.inputTokens = decoded.selected.inputTokens;
	if (decoded.selected.outputTokens !== undefined) base.outputTokens = decoded.selected.outputTokens;
	base.responseChars = decoded.selected.text.length;
	const assistantHash = sha256(decoded.selected.text);
	if (!decoded.selected.text.trim()) fail("assistant_text_empty", "extract", base, assistantHash, undefined, []);
	if (isLengthStop(decoded.selected.stopReason)) fail("assistant_stop_length", "extract", base, assistantHash, undefined, []);
	if (isErrorStop(decoded.selected.stopReason)) fail("assistant_stop_error", "extract", base, assistantHash, undefined, []);

	const parsed = extractObject(decoded.selected.text, validator);
	if (parsed.ok) {
		base.extractionStrategy = parsed.strategy;
		base.schemaIssueCount = 0;
		return { value: parsed.value, metadata: base };
	}
	base.schemaIssueCount = parsed.issues.length;
	fail(parsed.kind, parsed.kind === "schema_invalid" ? "schema" : "parse", base, assistantHash, parsed.candidateHash, parsed.issues);
}

interface DecodedMessage {
	eventType: "message_end" | "turn_end";
	text: string;
	stopReason?: AssistantStopReason;
	inputTokens?: number;
	outputTokens?: number;
}

function decodePiJsonl(output: string): {
	selected?: DecodedMessage;
	counts: Pick<StructuredOutputMetadata, "totalLines" | "validJsonlLines" | "invalidJsonlLines" | "assistantEventCount">;
} {
	const lines = output.split(/\n/).filter((line, index, all) => !(index === all.length - 1 && line === ""));
	let validJsonlLines = 0;
	let invalidJsonlLines = 0;
	const primary: DecodedMessage[] = [];
	const fallback: DecodedMessage[] = [];
	for (const rawLine of lines) {
		const line = rawLine.replace(/\r$/, "");
		if (!line.trim()) continue;
		let event: Record<string, unknown>;
		try {
			const value = JSON.parse(line) as unknown;
			if (!isRecord(value)) throw new Error("not an event object");
			event = value;
			validJsonlLines += 1;
		} catch {
			invalidJsonlLines += 1;
			continue;
		}
		if (event.type === "message_end") {
			const message = decodeMessage(event.message, "message_end", event);
			if (message) primary.push(message);
		} else if (event.type === "turn_end") {
			const message = decodeMessage(event.message, "turn_end", event);
			if (message) fallback.push(message);
		}
	}
	const selectedPool = primary.length ? primary : fallback;
	return {
		...(selectedPool.at(-1) ? { selected: selectedPool.at(-1)! } : {}),
		counts: { totalLines: lines.length, validJsonlLines, invalidJsonlLines, assistantEventCount: primary.length + fallback.length },
	};
}

function decodeMessage(value: unknown, eventType: DecodedMessage["eventType"], event: Record<string, unknown>): DecodedMessage | undefined {
	if (!isRecord(value) || value.role !== "assistant" || !Array.isArray(value.content)) return undefined;
	const text = value.content
		.filter(isRecord)
		.filter((item) => item.type === "text")
		.map((item) => typeof item.text === "string" ? item.text : "")
		.join("");
	const rawStop = firstString(value.stopReason, value.stop_reason, value.finishReason, value.finish_reason, event.stopReason, event.stop_reason, event.finishReason, event.finish_reason);
	const stop = canonicalStopReason(rawStop);
	const usage = isRecord(value.usage) ? value.usage : isRecord(event.usage) ? event.usage : undefined;
	const inputTokens = firstSafeInteger(usage?.input, usage?.inputTokens, usage?.input_tokens, usage?.promptTokens, usage?.prompt_tokens);
	const outputTokens = firstSafeInteger(usage?.output, usage?.outputTokens, usage?.output_tokens, usage?.completionTokens, usage?.completion_tokens);
	return { eventType, text, ...(rawStop ? { stopReason: stop } : {}), ...(inputTokens !== undefined ? { inputTokens } : {}), ...(outputTokens !== undefined ? { outputTokens } : {}) };
}

type ExtractionFailure<T> = { ok: false; kind: "json_syntax_invalid" | "json_root_invalid" | "json_candidate_ambiguous" | "schema_invalid"; issues: StructuredSchemaIssue[]; candidateHash?: string };
type ExtractionResult<T> = { ok: true; value: T; strategy: "exact" | "outer_fence" | "balanced_object" } | ExtractionFailure<T>;

function extractObject<T>(text: string, validator: StructuredValidator<T>): ExtractionResult<T> {
	const clean = text.replace(/^\uFEFF/, "").trim();
	const exact = parseDocument(clean, validator);
	if (exact.parsed) return exactResult(exact, "exact");

	const fence = clean.match(/^```(?:json)?[ \t]*\r?\n([\s\S]*?)\r?\n```$/i);
	if (fence?.[1] !== undefined) {
		const outer = parseDocument(fence[1].trim(), validator);
		if (outer.parsed) return exactResult(outer, "outer_fence");
	}

	const scan = balancedObjects(clean);
	if (scan.overflow) return { ok: false, kind: "json_candidate_ambiguous", issues: [] };
	const parsedCandidates = scan.candidates.map((candidate) => ({ candidate, parsed: parseDocument(candidate, validator) })).filter((item) => item.parsed.parsed && item.parsed.rootObject);
	const valid = parsedCandidates.filter((item) => item.parsed.valid);
	if (valid.length > 1) return { ok: false, kind: "json_candidate_ambiguous", issues: [] };
	if (valid.length === 1) return { ok: true, value: valid[0]!.parsed.value as T, strategy: "balanced_object" };
	if (parsedCandidates.length) {
		const first = parsedCandidates[0]!;
		return { ok: false, kind: "schema_invalid", issues: first.parsed.issues, candidateHash: sha256(first.candidate) };
	}
	return { ok: false, kind: "json_syntax_invalid", issues: [] };
}

function parseDocument<T>(text: string, validator: StructuredValidator<T>): { parsed: boolean; rootObject: boolean; valid: boolean; value?: T; issues: StructuredSchemaIssue[]; hash?: string } {
	let value: unknown;
	try { value = JSON.parse(text); } catch { return { parsed: false, rootObject: false, valid: false, issues: [] }; }
	if (!isRecord(value)) return { parsed: true, rootObject: false, valid: false, issues: [], hash: sha256(text) };
	const checked = validator(value);
	return { parsed: true, rootObject: true, valid: checked.valid, ...(checked.value !== undefined ? { value: checked.value } : {}), issues: checked.issues.slice(0, 20), hash: sha256(text) };
}

function exactResult<T>(parsed: ReturnType<typeof parseDocument<T>>, strategy: "exact" | "outer_fence"): ExtractionResult<T> {
	if (!parsed.rootObject) return { ok: false, kind: "json_root_invalid", issues: [], ...(parsed.hash ? { candidateHash: parsed.hash } : {}) };
	if (!parsed.valid) return { ok: false, kind: "schema_invalid", issues: parsed.issues, ...(parsed.hash ? { candidateHash: parsed.hash } : {}) };
	return { ok: true, value: parsed.value as T, strategy };
}

function balancedObjects(text: string): { candidates: string[]; overflow: boolean } {
	const candidates: string[] = [];
	let start = -1;
	let depth = 0;
	let inString = false;
	let escaped = false;
	for (let index = 0; index < text.length; index += 1) {
		const char = text[index]!;
		if (inString) {
			if (escaped) escaped = false;
			else if (char === "\\") escaped = true;
			else if (char === '"') inString = false;
			continue;
		}
		if (char === '"' && depth > 0) { inString = true; continue; }
		if (char === "{") {
			if (depth === 0) start = index;
			depth += 1;
		} else if (char === "}" && depth > 0) {
			depth -= 1;
			if (depth === 0 && start >= 0) {
				candidates.push(text.slice(start, index + 1));
				if (candidates.length > MAX_CANDIDATES) return { candidates: candidates.slice(0, MAX_CANDIDATES), overflow: true };
				start = -1;
			}
		}
	}
	return { candidates, overflow: false };
}

function fail(
	kind: PrivateFailureDiagnostic["kind"],
	phase: PrivateFailureDiagnostic["phase"],
	metadata: StructuredOutputMetadata,
	assistantTextSha256: string | undefined,
	candidateSha256: string | undefined,
	schemaIssues: StructuredSchemaIssue[],
): never {
	const diagnostic: PrivateFailureDiagnostic = {
		...metadata,
		diagnosticId: randomUUID(),
		code: "STRUCTURED_OUTPUT_INVALID",
		stage: "narrative",
		phase,
		kind,
		retryable: false,
		requiresNewRevision: true,
		responseCapturedBytes: metadata.stdoutCapturedBytes,
		responseTruncated: metadata.stdoutTruncated,
		suggestedAction: "Resume explicitly with newRevision=true after reviewing the content-free diagnostic.",
		...(assistantTextSha256 ? { assistantTextSha256 } : {}),
		...(candidateSha256 ? { candidateSha256 } : {}),
		...(schemaIssues.length ? { schemaIssues: schemaIssues.slice(0, 20) } : {}),
	};
	throw new MediaFailure("STRUCTURED_OUTPUT_INVALID", "narrative", structuredMessage(kind), false, undefined, diagnostic);
}

function structuredMessage(kind: PrivateFailureDiagnostic["kind"]): string {
	if (kind === "schema_invalid") return "Semantic writer returned JSON that did not match the presentation contract";
	if (kind === "assistant_stop_length") return "Semantic writer response ended at its output limit";
	if (kind === "response_capture_truncated") return "Semantic writer response exceeded the bounded capture";
	return "Semantic writer did not return one valid presentation JSON object";
}

function firstString(...values: unknown[]): string | undefined {
	return values.find((value): value is string => typeof value === "string" && value.length > 0);
}

function firstSafeInteger(...values: unknown[]): number | undefined {
	return values.find((value): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0);
}

function canonicalStopReason(value?: string): AssistantStopReason {
	if (!value) return "unknown";
	if (/^(?:stop|end_turn|eos|complete|completed)$/i.test(value)) return "stop";
	if (/^(?:length|max_tokens|token_limit)$/i.test(value)) return "length";
	if (/^error$/i.test(value)) return "error";
	if (/^(?:aborted|abort)$/i.test(value)) return "aborted";
	if (/^(?:cancelled|canceled)$/i.test(value)) return "cancelled";
	return "unknown";
}
function isLengthStop(value?: AssistantStopReason): boolean { return value === "length"; }
function isErrorStop(value?: AssistantStopReason): boolean { return value === "error" || value === "aborted" || value === "cancelled"; }
function isRecord(value: unknown): value is Record<string, unknown> { return Boolean(value && typeof value === "object" && !Array.isArray(value)); }
function sha256(value: string): string { return createHash("sha256").update(value).digest("hex"); }
