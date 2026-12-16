import { tmpdir } from "node:os";
import { describe, expect, test } from "bun:test";
import { readFile, stat } from "node:fs/promises";
import * as path from "node:path";
import type { CommandResult, CommandRunner } from "../../commands.ts";
import { PiPresentationAuthor } from "../../pi-author.ts";
import { expectedPresentationConstraintAttestation, PRESENTATION_CONSTRAINT_FILENAME, type PresentationConstraintDocument } from "../../presentation/authoring-constraint.ts";
import { PRESENTATION_RESPONSE_CONSTRAINT_VERSION } from "../../presentation/authoring-json-schema.ts";
import { PRESENTATION_TEMPLATE_VERSION } from "../../presentation/contracts.ts";
import { PRESENTATION_AUTHORING_COMPILER_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_DRAFT_TEMPLATE_VERSION } from "../../presentation/authoring-draft.ts";
import { fixtureAuthoring, fixtureAuthoringDraft } from "../../presentation/fixture-author.ts";
import { fixtureConfig } from "../../testing/fakes.ts";
import { MediaScheduler } from "../../scheduler.ts";
import type { EvidenceRecord, PresentationBuildRequest } from "../../types.ts";
import { MediaFailure } from "../../types.ts";

const request = { brief: "Explain the fixture", cwd: "/tmp", slideCount: 3, aspectRatio: "16:9" as const, forceModel: "fast" as const };

describe("route-qualified professional-v7 draft author profile", () => {
	test("pins route, thinking-off profile, and one bounded structured invocation", async () => {
		const calls: string[][] = [];
		const authored = fixtureAuthoringDraft(request, []);
		const runner = fakeRunner(calls, JSON.stringify(authored));
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const adapter = new PiPresentationAuthor(config, runner);
		const route = adapter.resolveRoute(request, []);
		const result = await adapter.author("run-1", request, [], route);
		expect(result.draft).toEqual(authored);
		expect(result.result).toBeUndefined();
		expect(result.structuredOutput?.parserVersion).toBe("pi-json-object-v2");
		expect(result.structuredOutput?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(result.structuredOutput?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(result.structuredOutput?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(result.structuredOutput?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(result.structuredOutput?.constraintApplied).toBeTrue();
		expect(result.structuredOutput?.constraintSchemaSha256).toMatch(/^[0-9a-f]{64}$/);
		expect(result.structuredOutput?.evidenceCatalogSha256).toMatch(/^[0-9a-f]{64}$/);
		expect(result.structuredOutput?.constraintBundleSha256).toMatch(/^[0-9a-f]{64}$/);
		expect(calls).toHaveLength(1);
		for (const flag of ["--no-tools", "--no-session", "--approve", "--no-extensions", "--extension", "--no-skills", "--no-prompt-templates", "--no-context-files"]) expect(calls[0]).toContain(flag);
		expect(calls[0]?.slice(calls[0]!.indexOf("--thinking"), calls[0]!.indexOf("--thinking") + 2)).toEqual(["--thinking", "off"]);
		expect(calls[0]?.slice(calls[0]!.indexOf("--model"), calls[0]!.indexOf("--model") + 2)).toEqual(["--model", config.fastModel]);
		expect(PRESENTATION_TEMPLATE_VERSION).toBe("professional-v5");
		expect(PRESENTATION_DRAFT_TEMPLATE_VERSION).toBe("professional-v7");
		expect(PRESENTATION_AUTHORING_DRAFT_VERSION).toBe("presentation-authoring-draft-v2");
		expect(PRESENTATION_AUTHORING_COMPILER_VERSION).toBe("presentation-authoring-compiler-v2");
		expect(PRESENTATION_RESPONSE_CONSTRAINT_VERSION).toBe("vllm-presentation-draft-json-schema-v3");
		const prompt = calls[0]?.at(-1) ?? "";
		expect(prompt).toContain(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(prompt).toContain(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(prompt).toContain("Produce exactly 3 slides");
		expect(prompt).toContain("supportedClaims MUST contain ordinals only: never output supported text, disposition, or evidence IDs");
		expect(prompt).toContain("The compiler owns brief, audience, aspect ratio, theme, all layouts, IDs, order, citations, speakerNotes, sourceFootnotes, usedIn, visualAssetIds, and every final image policy field");
		expect(prompt).toContain('"claimRefs":[{"table":"supported|authored","index":1}]');
		expect(prompt).toContain("Do not output any compiler-owned field");
	});

	test("uses the exact-three shortcut only for exactly three extracted facts", async () => {
		const exactFacts = evidenceWithFacts([
			"**Fact one**: The first complete source fact.",
			"**Fact two**: The second complete source fact.",
			"**Fact three**: The third complete source fact.",
		]);
		const fiveFacts = evidenceWithFacts([
			...exactFacts[0]!.extractedFacts,
			"**Fact four**: The fourth complete source fact.",
			"**Fact five**: The fifth complete source fact.",
		]);
		const dryRequest: PresentationBuildRequest = { ...request, dryRun: true };

		const exactCalls: string[][] = [];
		const exactConfig = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const exactAdapter = new PiPresentationAuthor(exactConfig, fakeRunner(exactCalls, JSON.stringify(fixtureAuthoringDraft(dryRequest, exactFacts))));
		await exactAdapter.author("run-exact-three", dryRequest, exactFacts, exactAdapter.resolveRoute(dryRequest, exactFacts));
		const exactPrompt = exactCalls[0]?.at(-1) ?? "";
		expect(exactCalls).toHaveLength(1);
		expect(exactPrompt).toContain("Exact three-fact plan-only specialization");
		expect(exactPrompt).toContain('supportedClaims MUST equal [{"evidenceRecordRef":1,"extractedFactRef":1},{"evidenceRecordRef":1,"extractedFactRef":2},{"evidenceRecordRef":1,"extractedFactRef":3}]');
		expect(exactPrompt).toContain("authoredClaims MUST equal []");
		expect(exactPrompt).toContain('slide positions 1, 2, and 3 MUST use claimRefs [{"table":"supported","index":1}], [{"table":"supported","index":2}], and [{"table":"supported","index":3}]');
		expect(exactPrompt).toContain("assets MUST equal []");
		expect(exactPrompt).toContain("use one concise bullet and speakerNarrative per slide");
		expect(exactPrompt).not.toContain("evidence-001");
		expect(exactPrompt).not.toContain('"sourceFootnotes":');

		const fiveCalls: string[][] = [];
		const fiveConfig = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const fiveAdapter = new PiPresentationAuthor(fiveConfig, fakeRunner(fiveCalls, JSON.stringify(fixtureAuthoringDraft(dryRequest, fiveFacts))));
		await fiveAdapter.author("run-five-facts", dryRequest, fiveFacts, fiveAdapter.resolveRoute(dryRequest, fiveFacts));
		const fivePrompt = fiveCalls[0]?.at(-1) ?? "";
		expect(fiveCalls).toHaveLength(1);
		expect(fivePrompt).toContain("Produce exactly 3 slides");
		expect(fivePrompt).not.toContain("Exact three-fact plan-only specialization");
		expect(fivePrompt).toContain("Use evidenceMode evidence_bound and at least one supportedClaims ordinal pair");
		expect(fivePrompt).toContain("supportedClaims MUST contain ordinals only");
		expect(fivePrompt).toContain("OrdinalEvidence=");
		expect(fivePrompt).not.toContain("evidence-001");
	});

	test("uses typed visual requirements for exact-one draft assets and never infers them from brief prose", async () => {
		const typedCalls: string[][] = [];
		let typedDocument: PresentationConstraintDocument | undefined;
		const typedRequest = {
			...request,
			brief: "Explain the fixture with a restrained supporting visual.",
			visualRequirement: {
				kind: "image",
				exactCount: 1,
				style: "abstract",
				qualityTier: "standard",
				textPolicy: "prohibit-letters-logos-watermarks-ui",
				placementLayout: "image-focus",
				dimensions: { width: 1280, height: 720 },
			},
		} satisfies PresentationBuildRequest;
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const typedAdapter = new PiPresentationAuthor(config, fakeRunner(typedCalls, JSON.stringify(fixtureAuthoringDraft(typedRequest, [])), {
			inspect: async (args) => {
				typedDocument = JSON.parse(await readFile(path.join(constraintDirectory(args), PRESENTATION_CONSTRAINT_FILENAME), "utf8")) as PresentationConstraintDocument;
			},
		}));
		const typedResult = await typedAdapter.author("run-typed-visual-schema", typedRequest, [], typedAdapter.resolveRoute(typedRequest, []));
		const typedPrompt = typedCalls[0]?.at(-1) ?? "";
		expect(typedCalls).toHaveLength(1);
		expect(typedPrompt).toContain("The typed visualRequirement requires exactly one assets entry containing only a concise concept, one placementSlideRef, and claimRefs");
		expect(typedPrompt).toContain("The compiler owns image kind, purpose, prompt, negative prompt, dimensions, quality, seed, final placement layout, and IDs");
		expect(typedPrompt).not.toContain('"qualityTier":"standard"');
		expect(typedPrompt).not.toContain('"width":1280');
		expect(typedDocument?.response_format.json_schema.schema.properties?.assets?.minItems).toBe(1);
		expect(typedDocument?.response_format.json_schema.schema.properties?.assets?.maxItems).toBe(1);
		expect(typedResult.structuredOutput?.evidenceCatalogSha256).toBe(typedDocument?.evidenceCatalogSha256);
		expect(typedResult.structuredOutput?.constraintBundleSha256).toBe(typedDocument?.constraintBundleSha256);

		const proseCalls: string[][] = [];
		let proseDocument: PresentationConstraintDocument | undefined;
		const proseOnlyRequest: PresentationBuildRequest = {
			...request,
			brief: "Create exactly one image with premium quality at 1280x720.",
		};
		const proseAdapter = new PiPresentationAuthor(config, fakeRunner(proseCalls, JSON.stringify(fixtureAuthoringDraft(proseOnlyRequest, [])), {
			inspect: async (args) => {
				proseDocument = JSON.parse(await readFile(path.join(constraintDirectory(args), PRESENTATION_CONSTRAINT_FILENAME), "utf8")) as PresentationConstraintDocument;
			},
		}));
		await proseAdapter.author("run-prose-only-visual", proseOnlyRequest, [], proseAdapter.resolveRoute(proseOnlyRequest, []));
		const prosePrompt = proseCalls[0]?.at(-1) ?? "";
		expect(proseCalls).toHaveLength(1);
		expect(prosePrompt).toContain("No typed visualRequirement was supplied");
		expect(prosePrompt).toContain("do not infer a machine visual requirement from brief prose");
		expect(proseDocument?.response_format.json_schema.schema.properties?.assets?.minItems).toBeUndefined();
		expect(proseDocument?.response_format.json_schema.schema.properties?.assets?.maxItems).toBeUndefined();
	});

	test("does not make a format-repair model call after response bytes", async () => {
		const calls: string[][] = [];
		let bundleDirectory = "";
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const adapter = new PiPresentationAuthor(config, fakeRunner(calls, "not-json", { inspect: async (args) => { bundleDirectory = constraintDirectory(args); } }));
		try { await adapter.author("run-2", request, [], adapter.resolveRoute(request, [])); }
		catch (error) {
			expect(error).toBeInstanceOf(MediaFailure);
			expect((error as MediaFailure).diagnostic?.kind).toBe("json_syntax_invalid");
		}
		expect(calls).toHaveLength(1);
		expect(await stat(bundleDirectory).catch(() => undefined)).toBeUndefined();
	});

	test("bundle preparation failure starts no runner or child and cleans its private temporary directory", async () => {
		const calls: string[][] = [];
		let bundleDirectory = "";
		let spawned = 0;
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const adapter = new PiPresentationAuthor(
			config,
			fakeRunner(calls, JSON.stringify(fixtureAuthoringDraft(request, []))),
			new MediaScheduler(config),
			async (directory) => {
				bundleDirectory = directory;
				throw new Error("constraint bundle initialization failed");
			},
		);
		let failure: unknown;
		try { await adapter.author("run-preparation-failure", request, [], adapter.resolveRoute(request, []), undefined, () => { spawned += 1; }); }
		catch (error) { failure = error; }
		expect(failure).toBeInstanceOf(Error);
		expect(calls).toHaveLength(0);
		expect(spawned).toBe(0);
		expect(bundleDirectory.startsWith(path.join(tmpdir(), "media-author-"))).toBeTrue();
		expect(await stat(bundleDirectory).catch(() => undefined)).toBeUndefined();
	});

	test("requires exactly one untruncated native-constraint attestation before parsing valid JSON", async () => {
		const authored = JSON.stringify(fixtureAuthoringDraft(request, []));
		for (const attestationMode of ["missing", "mismatch", "duplicate", "truncated"] as const) {
			const calls: string[][] = [];
			let bundleDirectory = "";
			const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
			const adapter = new PiPresentationAuthor(config, fakeRunner(calls, authored, { attestationMode, inspect: async (args) => { bundleDirectory = constraintDirectory(args); } }));
			try { await adapter.author(`run-attestation-${attestationMode}`, request, [], adapter.resolveRoute(request, [])); }
			catch (error) {
				const failure = error as MediaFailure;
				expect(failure).toMatchObject({ code: "PROVIDER_BAD_RESPONSE", stage: "narrative", retryable: false });
				expect(failure.providerDiagnostic).toMatchObject({ requiresNewRevision: true, constraintVersion: PRESENTATION_RESPONSE_CONSTRAINT_VERSION, constraintApplied: false });
				expect(failure.providerDiagnostic?.constraintSchemaSha256).toMatch(/^[0-9a-f]{64}$/);
				expect(failure.providerDiagnostic?.evidenceCatalogSha256).toMatch(/^[0-9a-f]{64}$/);
				expect(failure.providerDiagnostic?.constraintBundleSha256).toMatch(/^[0-9a-f]{64}$/);
				expect(JSON.stringify(failure.providerDiagnostic)).not.toContain("Explain the fixture");
			}
			expect(calls).toHaveLength(1);
			expect(await stat(bundleDirectory).catch(() => undefined)).toBeUndefined();
		}
	});

	test("provider exit diagnostics hash but never expose stderr", async () => {
		const sentinel = "SENTINEL_PROVIDER_STDERR api_key=do-not-leak";
		const calls: string[][] = [];
		let bundleDirectory = "";
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const runner = fakeRunner(calls, "", { exitCode: 17, stderrPrefix: sentinel, stderrSha256: "c".repeat(64), inspect: async (args) => { bundleDirectory = constraintDirectory(args); } });
		const adapter = new PiPresentationAuthor(config, runner);
		try { await adapter.author("run-3", request, [], adapter.resolveRoute(request, [])); }
		catch (error) {
			const failure = error as MediaFailure;
			expect(failure.message).toBe("Pi semantic writer exited unsuccessfully");
			expect(failure.toToolError().message).not.toContain("SENTINEL");
			expect(failure.providerDiagnostic?.stderrSha256).toBe("c".repeat(64));
			expect(JSON.stringify(failure.providerDiagnostic)).not.toContain("SENTINEL");
		}
		expect(calls).toHaveLength(1);
		expect(await stat(bundleDirectory).catch(() => undefined)).toBeUndefined();
	});

	test("leaves the Lemonade deep author path unconstrained and single-call", async () => {
		const calls: string[][] = [];
		const deepRequest: PresentationBuildRequest = { ...request, forceModel: "deep" };
		const authored = fixtureAuthoring(deepRequest, []);
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const adapter = new PiPresentationAuthor(config, fakeRunner(calls, JSON.stringify(authored)));
		const route = adapter.resolveRoute(deepRequest, []);
		const result = await adapter.author("run-deep-author", deepRequest, [], route);
		expect(route).toMatchObject({ modelId: config.deepModel, provider: "lemonade" });
		expect(calls).toHaveLength(1);
		expect(calls[0]).not.toContain("--extension");
		expect(calls[0]).not.toContain("--no-extensions");
		expect(result.structuredOutput?.constraintApplied).toBeUndefined();
		expect(result.result).toEqual(authored);
		expect(result.draft).toBeUndefined();
		const prompt = calls[0]?.at(-1) ?? "";
		expect(prompt).toContain(PRESENTATION_TEMPLATE_VERSION);
		expect(prompt).toContain('"brief":{"schemaVersion":1');
		for (const marker of [PRESENTATION_DRAFT_TEMPLATE_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]) expect(prompt).not.toContain(marker);
	});

	test("does not attach constraint metadata for fake or non-vllm fast routes", async () => {
		const nonVllmCalls: string[][] = [];
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false" });
		const authored = fixtureAuthoring(request, []);
		const nonVllm = new PiPresentationAuthor(config, fakeRunner(nonVllmCalls, JSON.stringify(authored)));
		const nonVllmResult = await nonVllm.author("run-non-vllm-fast", request, [], { modelId: config.fastModel, provider: "other-openai-compatible", reasons: ["FAST_FORCED"] });
		expect(nonVllmCalls).toHaveLength(1);
		expect(nonVllmCalls[0]).not.toContain("--extension");
		expect(nonVllmResult.structuredOutput?.constraintVersion).toBeUndefined();
		expect(nonVllmResult.structuredOutput?.constraintSchemaSha256).toBeUndefined();
		expect(nonVllmResult.structuredOutput?.evidenceCatalogSha256).toBeUndefined();
		expect(nonVllmResult.structuredOutput?.constraintBundleSha256).toBeUndefined();
		expect(nonVllmResult.structuredOutput?.constraintApplied).toBeUndefined();
		expect(nonVllmResult.result).toEqual(authored);
		expect(nonVllmResult.draft).toBeUndefined();
		const nonVllmSerialized = JSON.stringify(nonVllmResult);
		for (const marker of [PRESENTATION_DRAFT_TEMPLATE_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]) expect(nonVllmSerialized).not.toContain(marker);

		const fakeCalls: string[][] = [];
		const fakeConfig = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`);
		const fake = new PiPresentationAuthor(fakeConfig, fakeRunner(fakeCalls, JSON.stringify(authored)));
		const fakeRoute = fake.resolveRoute(request, []);
		const fakeResult = await fake.author("run-fixture", request, [], fakeRoute);
		expect(fakeCalls).toHaveLength(0);
		expect(fakeResult.structuredOutput).toBeUndefined();
		const fakeSerialized = JSON.stringify(fakeResult);
		expect(fakeSerialized).not.toMatch(/constraintVersion|constraintSchemaSha256|evidenceCatalogSha256|constraintBundleSha256|constraintApplied/);
		for (const marker of [PRESENTATION_DRAFT_TEMPLATE_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]) expect(fakeSerialized).not.toContain(marker);
	});

	test("uses private unique bundles with fixed sources and cleans concurrent successes", async () => {
		const calls: string[][] = [];
		const directories: string[] = [];
		const modes: Array<{ directory: number; system: number; extension: number; constraint: number }> = [];
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false", MEDIA_FAST_CONCURRENCY: "4", MEDIA_FAST_PER_RUN: "2" });
		const runner = fakeRunner(calls, JSON.stringify(fixtureAuthoringDraft(request, [])), {
			inspect: async (args) => {
				const directory = constraintDirectory(args);
				const extensionPath = args[args.indexOf("--extension") + 1]!;
				const systemPath = args[args.indexOf("--append-system-prompt") + 1]!;
				const constraintPath = path.join(directory, PRESENTATION_CONSTRAINT_FILENAME);
				directories.push(directory);
				modes.push({ directory: (await stat(directory)).mode & 0o777, system: (await stat(systemPath)).mode & 0o777, extension: (await stat(extensionPath)).mode & 0o777, constraint: (await stat(constraintPath)).mode & 0o777 });
				const extensionSource = await readFile(extensionPath, "utf8");
				const constraintSource = await readFile(constraintPath, "utf8");
				expect(extensionSource).not.toContain(request.brief);
				expect(constraintSource).not.toContain(request.brief);
			},
		});
		const adapter = new PiPresentationAuthor(config, runner);
		const route = adapter.resolveRoute(request, []);
		await Promise.all([
			adapter.author("run-concurrent-a", request, [], route),
			adapter.author("run-concurrent-b", request, [], route),
		]);
		expect(calls).toHaveLength(2);
		expect(new Set(directories).size).toBe(2);
		expect(modes).toEqual([{ directory: 0o700, system: 0o600, extension: 0o600, constraint: 0o600 }, { directory: 0o700, system: 0o600, extension: 0o600, constraint: 0o600 }]);
		for (const directory of directories) expect(await stat(directory).catch(() => undefined)).toBeUndefined();
	});

	test("queued cancellation never reaches the child spawn callback", async () => {
		const calls: string[][] = [];
		const config = fixtureConfig(`/tmp/media-adapter-${crypto.randomUUID()}`, { MEDIA_FAKE_PROVIDERS: "false", MEDIA_FAST_CONCURRENCY: "1", MEDIA_FAST_PER_RUN: "1" });
		const scheduler = new MediaScheduler(config);
		let release!: () => void;
		let occupied!: () => void;
		const entered = new Promise<void>((resolve) => { occupied = resolve; });
		const blocker = scheduler.withAuthor("blocker", "fast", undefined, async () => { occupied(); await new Promise<void>((resolve) => { release = resolve; }); });
		await entered;
		const adapter = new PiPresentationAuthor(config, fakeRunner(calls, JSON.stringify(fixtureAuthoringDraft(request, []))), scheduler);
		const controller = new AbortController();
		let spawned = 0;
		const queued = adapter.author("queued", request, [], adapter.resolveRoute(request, []), controller.signal, () => { spawned += 1; });
		controller.abort();
		await expect(queued).rejects.toMatchObject({ code: "CANCELLED" });
		expect(spawned).toBe(0);
		expect(calls).toHaveLength(0);
		release();
		await blocker;
	});
});

function evidenceWithFacts(extractedFacts: string[]): EvidenceRecord[] {
	return [{
		id: "evidence-001",
		sourcePathOrUrl: "/tmp/source.md",
		locator: "lines 1-5",
		summary: "Five bounded source facts.",
		extractedFacts,
		collectedAt: new Date(0).toISOString(),
	}];
}

interface FakeRunnerOptions {
	attestationMode?: "valid" | "missing" | "mismatch" | "duplicate" | "truncated";
	exitCode?: number;
	stderrPrefix?: string;
	stderrSha256?: string;
	inspect?: (args: readonly string[]) => Promise<void>;
}

function constraintDirectory(args: readonly string[]): string {
	const extensionPath = args[args.indexOf("--extension") + 1];
	if (!extensionPath) throw new Error("constraint extension path missing");
	return path.dirname(extensionPath);
}

async function constraintAttestationForArgs(args: readonly string[]): Promise<string> {
	const document = JSON.parse(await readFile(path.join(constraintDirectory(args), PRESENTATION_CONSTRAINT_FILENAME), "utf8")) as PresentationConstraintDocument;
	return expectedPresentationConstraintAttestation(document.constraintSchemaSha256, document.constraintBundleSha256);
}

function fakeRunner(calls: string[][], assistant: string, options: FakeRunnerOptions = {}): CommandRunner {
	return {
		async run(_executable: string, args: readonly string[], runOptions: Parameters<CommandRunner["run"]>[2]): Promise<CommandResult> {
			calls.push([...args]);
			await runOptions.onSpawn?.();
			await options.inspect?.(args);
			const stdout = `${JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: assistant }], stopReason: "stop" } })}\n`;
			const stdoutBytes = Buffer.byteLength(stdout);
			const constrained = args.includes("--extension");
			const attestation = constrained ? await constraintAttestationForArgs(args) : "";
			const mode = options.attestationMode ?? "valid";
			const lines = [options.stderrPrefix, ...(!constrained || mode === "missing" ? [] : mode === "mismatch" ? [`${attestation}-mismatch`] : mode === "duplicate" ? [attestation, attestation] : [attestation])].filter(Boolean);
			const stderr = lines.length ? `${lines.join("\n")}\n` : "";
			const stderrBytes = Buffer.byteLength(stderr);
			return { executable: "pi", args: [...args], exitCode: options.exitCode ?? 0, stdout, stderr, durationMs: 7, timedOut: false, stdoutBytes, stdoutCapturedBytes: stdoutBytes, stdoutTruncated: false, stderrBytes, stderrCapturedBytes: stderrBytes, stderrTruncated: mode === "truncated", ...(options.stderrSha256 ? { stderrSha256: options.stderrSha256 } : {}) };
		},
	} as unknown as CommandRunner;
}
