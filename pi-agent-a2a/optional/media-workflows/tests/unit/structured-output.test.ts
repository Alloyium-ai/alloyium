import { describe, expect, test } from "bun:test";
import type { CommandResult } from "../../commands.ts";
import { fixtureAuthoring } from "../../presentation/fixture-author.ts";
import { validateAuthoringResult } from "../../presentation/contracts.ts";
import { parsePiStructuredOutput } from "../../structured-output.ts";
import type { StructuredOutputFailureKind } from "../../types.ts";
import { MediaFailure } from "../../types.ts";

const request = { brief: "Explain the fixture", cwd: "/tmp", slideCount: 3, aspectRatio: "16:9" as const, forceModel: "fast" as const };
const authored = fixtureAuthoring(request, []);

describe("bounded Pi structured output", () => {
	test("accepts exact, outer fence, prefaced fence, and trailing prose representations", () => {
		const json = JSON.stringify(authored);
		expect(parse(json).metadata.extractionStrategy).toBe("exact");
		expect(parse(`\n\`\`\`json\n${json}\n\`\`\`\n`).metadata.extractionStrategy).toBe("outer_fence");
		expect(parse(`Here is the result:\n\`\`\`json\n${json}\n\`\`\``).metadata.extractionStrategy).toBe("balanced_object");
		expect(parse(`${json}\nFinished.`).metadata.extractionStrategy).toBe("balanced_object");
	});

	test("uses only assistant text blocks and supports CRLF", () => {
		const output = `${JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "thinking", text: "SENTINEL_THINKING" }, { type: "text", text: JSON.stringify(authored) }] } })}\r\n`;
		const parsed = parseOutput(output);
		expect(parsed.value).toEqual(authored);
		expect(parsed.metadata.totalLines).toBe(1);
	});

	test("counts malformed JSONL and accepts a later primary assistant event", () => {
		const output = `not-json\n${event(JSON.stringify(authored))}\n`;
		const parsed = parseOutput(output);
		expect(parsed.metadata.invalidJsonlLines).toBe(1);
		expect(parsed.metadata.validJsonlLines).toBe(1);
	});

	test("uses turn_end only as fallback and selects the latest primary event", () => {
		const fallback = JSON.stringify({ type: "turn_end", message: { role: "assistant", content: [{ type: "text", text: JSON.stringify(authored) }] } });
		expect(parseOutput(`${fallback}\n`).metadata.selectedEventType).toBe("turn_end");
		const output = `${event("{}")}\n${fallback}\n${event(JSON.stringify(authored))}\n`;
		expect(parseOutput(output).metadata.selectedEventType).toBe("message_end");
	});

	for (const [name, output, kind] of [
		["malformed-only JSONL", "not-json\n", "pi_jsonl_invalid"],
		["missing assistant", `${JSON.stringify({ type: "message_end", message: { role: "user", content: [] } })}\n`, "assistant_message_missing"],
		["empty text", `${event("")}\n`, "assistant_text_empty"],
		["unterminated JSON", `${event('{"brief":')}\n`, "json_syntax_invalid"],
		["array root", `${event("[]")}\n`, "json_root_invalid"],
	] as const) {
		test(`classifies ${name}`, () => expectKind(() => parseOutput(output), kind));
	}

	test("rejects length and error stops even when JSON is complete", () => {
		expectKind(() => parseOutput(`${event(JSON.stringify(authored), "length")}\n`), "assistant_stop_length");
		expectKind(() => parseOutput(`${event(JSON.stringify(authored), "aborted")}\n`), "assistant_stop_error");
	});

	test("rejects typed capture truncation before parsing a valid prefix", () => {
		const result = command(`${event(JSON.stringify(authored))}\n`, { stdoutTruncated: true, stdoutBytes: 3_000_000, stdoutCapturedBytes: 2_000_000 });
		expectKind(() => parsePiStructuredOutput(result, context, validateAuthoringResult), "response_capture_truncated");
	});

	test("rejects two valid objects and more than four candidates", () => {
		const json = JSON.stringify(authored);
		expectKind(() => parse(`${json}\n${json}`), "json_candidate_ambiguous");
		expectKind(() => parse(`${json}\n${json}\n${json}\n${json}\n${json}`), "json_candidate_ambiguous");
	});

	test("balances braces and escapes inside strings", () => {
		const changed = structuredClone(authored);
		changed.brief.objective = 'Explain {safe} and "quoted" details';
		expect(parse(`prefix ${JSON.stringify(changed)} suffix`).value.brief.objective).toContain("{safe}");
	});

	test("rejects JSON5 comments, trailing commas, and semantic coercion", () => {
		expectKind(() => parse(`{/*comment*/"brief":{}}`), "json_syntax_invalid");
		expectKind(() => parse(`{"brief":{},}`), "json_syntax_invalid");
		expectKind(() => parse(JSON.stringify({ ...authored, claims: "not-an-array" })), "schema_invalid");
	});

	test("schema diagnostics are capped content-free JSON Pointers", () => {
		try { parse(JSON.stringify({ brief: "SECRET_VALUE", presentation: {}, claims: {}, assetRequests: {} })); }
		catch (error) {
			expect(error).toBeInstanceOf(MediaFailure);
			const diagnostic = (error as MediaFailure).diagnostic!;
			expect(diagnostic.kind).toBe("schema_invalid");
			expect(diagnostic.schemaIssues!.length).toBeLessThanOrEqual(20);
			expect(diagnostic.schemaIssues!.every((issue) => issue.path.startsWith("/") && !JSON.stringify(issue).includes("SECRET_VALUE"))).toBeTrue();
			expect(JSON.stringify(diagnostic)).not.toContain("SECRET_VALUE");
		}
	});

	test("rejects additional keys at every object level without persisting key names or values", () => {
		const changed = structuredClone(authored) as unknown as Record<string, unknown>;
		changed.SENTINEL_ROOT_KEY = "SENTINEL_EXTRA_VALUE";
		(changed.brief as Record<string, unknown>).SENTINEL_BRIEF_KEY = true;
		const presentation = changed.presentation as Record<string, unknown>;
		presentation.SENTINEL_PRESENTATION_KEY = 1;
		const slide = (presentation.slides as Array<Record<string, unknown>>)[0]!;
		slide.SENTINEL_SLIDE_KEY = "hidden";
		const claims = changed.claims as Array<Record<string, unknown>>;
		if (claims[0]) claims[0].SENTINEL_CLAIM_KEY = "hidden";
		try { parse(JSON.stringify(changed)); }
		catch (error) {
			const diagnostic = (error as MediaFailure).diagnostic!;
			expect(diagnostic.kind).toBe("schema_invalid");
			expect(diagnostic.schemaIssues).toContainEqual({ code: "additional", path: "" });
			expect(diagnostic.schemaIssues).toContainEqual({ code: "additional", path: "/brief" });
			expect(diagnostic.schemaIssues).toContainEqual({ code: "additional", path: "/presentation" });
			expect(diagnostic.schemaIssues).toContainEqual({ code: "additional", path: "/presentation/slides/0" });
			const serialized = JSON.stringify(diagnostic);
			expect(serialized).not.toContain("SENTINEL");
			expect(serialized).not.toContain("hidden");
		}
	});

	test("canonicalizes unknown provider stop strings and decodes Pi usage input/output", () => {
		const stdout = `${JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: JSON.stringify(authored) }], stopReason: "SENTINEL_RAW_STOP", usage: { input: 321, output: 123 } } })}\n`;
		const parsed = parseOutput(stdout);
		expect(parsed.metadata.stopReason).toBe("unknown");
		expect(parsed.metadata.inputTokens).toBe(321);
		expect(parsed.metadata.outputTokens).toBe(123);
		expect(JSON.stringify(parsed.metadata)).not.toContain("SENTINEL_RAW_STOP");
	});
});

const context = { modelId: "vllm-local/Qwen/Qwen3-8B-AWQ", provider: "vllm-local" };
function parse(text: string) { return parseOutput(`${event(text)}\n`); }
function parseOutput(stdout: string) { return parsePiStructuredOutput(command(stdout), context, validateAuthoringResult); }
function event(text: string, stopReason?: string): string {
	return JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text }], ...(stopReason ? { stopReason } : {}) } });
}
function command(stdout: string, override: Partial<CommandResult> = {}): CommandResult {
	const bytes = Buffer.byteLength(stdout);
	return { executable: "pi", args: [], exitCode: 0, stdout, stderr: "", durationMs: 11, timedOut: false, stdoutBytes: bytes, stdoutCapturedBytes: bytes, stdoutTruncated: false, stderrBytes: 0, stderrCapturedBytes: 0, stderrTruncated: false, ...override };
}
function expectKind(action: () => unknown, kind: StructuredOutputFailureKind): void {
	try { action(); throw new Error("expected parse failure"); }
	catch (error) {
		if (!(error instanceof MediaFailure)) throw error;
		expect(error.code).toBe("STRUCTURED_OUTPUT_INVALID");
		expect(error.stage).toBe("narrative");
		expect(error.retryable).toBeFalse();
		expect(error.diagnostic?.kind).toBe(kind);
		expect(error.diagnostic?.requiresNewRevision).toBeTrue();
	}
}
