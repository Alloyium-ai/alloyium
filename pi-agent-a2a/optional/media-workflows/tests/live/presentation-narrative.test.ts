import { expect, test } from "bun:test";
import { mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import * as path from "node:path";
import { PRESENTATION_RESPONSE_CONSTRAINT_VERSION } from "../../presentation/authoring-json-schema.ts";
import { PRESENTATION_AUTHORING_COMPILER_VERSION, PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_DRAFT_TEMPLATE_VERSION } from "../../presentation/authoring-draft.ts";
import { createFixtureHarness } from "../../testing/harness.ts";

const live = process.env.MEDIA_LIVE_TEST === "1" ? test : test.skip;

live("local fast model produces one validated plan-only narrative without media work", async () => {
	const workspace = process.env.MEDIA_WORKSPACE_ROOT;
	if (!workspace || !path.isAbsolute(workspace) || !workspace.startsWith("/tmp/pi-media-narrative-live-")) throw new Error("MEDIA_WORKSPACE_ROOT must be a unique /tmp/pi-media-narrative-live-* directory");
	const sourceRoot = path.join(workspace, "synthetic-source");
	const sentinel = `PRIVATE_FACT_${crypto.randomUUID().replaceAll("-", "")}`;
	const facts = [
		`The bounded demo identifier is ${sentinel}.`,
		"The demonstration has exactly three planned slides.",
		"The workflow must finish without creating media assets.",
	];
	await mkdir(sourceRoot, { recursive: true, mode: 0o700 });
	await writeFile(path.join(sourceRoot, "facts.md"), ["# Facts", ...facts].join("\n"), { mode: 0o600 });
	try {
		const harness = createFixtureHarness(workspace, undefined, { MEDIA_FAKE_PROVIDERS: "false", MEDIA_ALLOW_MODEL_PULL: "false" });
		const result = await harness.coordinator.presentationBuild({
			brief: "Create a concise professional overview of the three supplied facts.", cwd: sourceRoot, sourcePaths: ["facts.md"], audience: "Local engineering reviewers",
			slideCount: 3, aspectRatio: "16:9", forceModel: "fast", dryRun: true, idempotencyKey: `live-narrative-${crypto.randomUUID()}`,
		});
		if (!result.ok) {
			const diagnostic = JSON.parse(await readFile(path.join(workspace, "runs", result.runId!, "diagnostics", "narrative-r001-attempt-001.json"), "utf8").catch(() => "{}"));
			throw new Error(`Live narrative failed: ${JSON.stringify({ errors: result.errors, capture: { stdoutBytes: diagnostic.stdoutBytes, stdoutCapturedBytes: diagnostic.stdoutCapturedBytes, stdoutTruncated: diagnostic.stdoutTruncated, durationMs: diagnostic.durationMs, responseChars: diagnostic.responseChars, stopReason: diagnostic.stopReason, validJsonlLines: diagnostic.validJsonlLines, invalidJsonlLines: diagnostic.invalidJsonlLines, schemaIssues: diagnostic.schemaIssues } })}`);
		}
		expect(result.ok).toBeTrue();
		expect(result.value?.state).toBe("completed");
		expect(result.value?.review).toBeUndefined();
		expect(result.value?.artifacts).toHaveLength(4);
		const status = await harness.coordinator.status(result.runId!, true, 100);
		expect(status.value?.progress).toEqual({ completedStages: 5, totalStages: 5 });
		expect(status.value?.lastFailure).toBeNull();
		const events = status.value?.events as Array<{ type: string; details: Record<string, unknown> }>;
		const route = events.find((item) => item.type === "media.route.decided");
		expect(route?.details).toMatchObject({ modelId: harness.config.fastModel, provider: "vllm-local", rules: "FAST_FORCED" });
		const acceptedDetails = events.find((item) => item.type === "media.structured_output.accepted")?.details;
		const acceptedBefore = JSON.stringify(acceptedDetails);
		expect(acceptedDetails?.modelId).toBe(harness.config.fastModel);
		expect(acceptedDetails?.provider).toBe("vllm-local");
		expect(acceptedDetails?.parserVersion).toBe("pi-json-object-v2");
		expect(acceptedDetails?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(acceptedDetails?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(acceptedDetails?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(acceptedDetails?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(acceptedDetails?.constraintApplied).toBeTrue();
		expect(String(acceptedDetails?.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(acceptedDetails?.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(acceptedDetails?.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(acceptedDetails)).toBe(acceptedBefore);
		const providerDetails = events.find((item) => item.type === "media.provider.response")?.details;
		const providerBefore = JSON.stringify(providerDetails);
		expect(providerDetails?.modelId).toBe(harness.config.fastModel);
		expect(providerDetails?.provider).toBe("vllm-local");
		expect(providerDetails?.parserVersion).toBe("pi-json-object-v2");
		expect(providerDetails?.templateVersion).toBe(PRESENTATION_DRAFT_TEMPLATE_VERSION);
		expect(providerDetails?.wireVersion).toBe(PRESENTATION_AUTHORING_DRAFT_VERSION);
		expect(providerDetails?.compilerVersion).toBe(PRESENTATION_AUTHORING_COMPILER_VERSION);
		expect(providerDetails?.constraintVersion).toBe(PRESENTATION_RESPONSE_CONSTRAINT_VERSION);
		expect(providerDetails?.constraintApplied).toBeTrue();
		expect(String(providerDetails?.constraintSchemaSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(providerDetails?.evidenceCatalogSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(String(providerDetails?.constraintBundleSha256)).toMatch(/^[0-9a-f]{64}$/);
		expect(JSON.stringify(providerDetails)).toBe(providerBefore);
		expect(events.some((item) => item.type === "media.claim.released")).toBeTrue();
		const narrative = JSON.parse(await readFile(path.join(workspace, "runs", result.runId!, "stages", "r001", "narrative", "record.json"), "utf8"));
		expect(narrative.state).toBe("completed");
		expect(narrative.modelIds).toEqual([harness.config.fastModel]);
		expect(narrative.templateVersions).toEqual([PRESENTATION_DRAFT_TEMPLATE_VERSION, "pi-json-object-v2", PRESENTATION_AUTHORING_DRAFT_VERSION, PRESENTATION_RESPONSE_CONSTRAINT_VERSION, PRESENTATION_AUTHORING_COMPILER_VERSION]);
		expect(narrative.attempts).toHaveLength(1);
		const rawDraftPath = path.join(workspace, "runs", result.runId!, "plan", "authoring-draft-r001.json");
		expect((await stat(rawDraftPath)).mode & 0o777).toBe(0o600);
		const plan = JSON.parse(await readFile(path.join(workspace, "runs", result.runId!, "plan", "presentation-r001.json"), "utf8"));
		expect(plan.claims).toHaveLength(3);
		expect(plan.presentation.slides).toHaveLength(3);
		for (const [index, slide] of plan.presentation.slides.entries()) {
			const claim = plan.claims[index];
			expect(claim).toMatchObject({ id: `claim-00${index + 1}`, text: facts[index], disposition: "supported", evidenceIds: ["evidence-001"], usedIn: [{ artifact: "presentation", location: slide.id }] });
			expect(slide.claimIds).toEqual([claim.id]);
			expect(slide.sourceFootnotes).toContain("evidence-001");
			expect(slide.speakerNotes).toContain("evidence-001");
		}
		for (const stage of ["storyboard", "slide_contract"]) expect(JSON.parse(await readFile(path.join(workspace, "runs", result.runId!, "stages", "r001", stage, "record.json"), "utf8")).state).toBe("completed");
		for (const stage of ["immutable_assets", "pptx", "pdf", "package"]) expect(await readFile(path.join(workspace, "runs", result.runId!, "stages", "r001", stage, "record.json"), "utf8").catch(() => "missing")).toBe("missing");
		expect(harness.client.imageCalls).toHaveLength(0);
		expect(harness.client.loadCalls).toHaveLength(0);
		expect(harness.client.unloadCalls).toHaveLength(0);
		const publicAndLedger = `${JSON.stringify(status)}\n${await readFile(harness.config.ledgerPath, "utf8")}`;
		expect(publicAndLedger).not.toContain(sentinel);
	} finally {
		await rm(workspace, { recursive: true, force: true });
	}
}, 120_000);
