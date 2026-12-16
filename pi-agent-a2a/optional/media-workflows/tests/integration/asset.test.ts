import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { createFixtureHarness } from "../../testing/harness.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("image asset tool path", () => {
	test("generates a validated content-addressed image and resolves idempotently", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const request = { kind: "image" as const, prompt: "A clean workflow architecture diagram", width: 640, height: 360, seed: 7, idempotencyKey: "asset-image-test", cwd: workspace };
		const first = await harness.coordinator.assetGenerate(request);
		const second = await harness.coordinator.assetGenerate(request);
		expect(first.ok).toBeTrue();
		expect(second.ok).toBeTrue();
		expect(second.runId).toBe(first.runId);
		expect(first.value?.path).toContain(path.join("assets", "sha256", first.value!.asset.sha256.slice(0, 2)));
		expect(first.value?.asset.mediaType).toBe("image/png");
	});

	test("retries a failed asset run instead of assuming a final manifest exists", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const invalid = { kind: "image" as const, prompt: "diagram", inputPaths: ["illegal.png"], idempotencyKey: "asset-failed-resume", cwd: workspace };
		const first = await harness.coordinator.assetGenerate(invalid);
		expect(first.ok).toBeFalse();
		expect(first.errors[0]?.code).toBe("INVALID_INPUT");
		const repeated = await harness.coordinator.assetGenerate(invalid);
		expect(repeated.ok).toBeFalse();
		expect(repeated.errors[0]?.code).toBe("INVALID_INPUT");
		expect(repeated.errors[0]?.message).not.toContain("asset.json");
	});

	test("generic workflow resume dispatches asset runs and rebuilds a missing final manifest", async () => {
		const workspace = await temp();
		const harness = createFixtureHarness(workspace);
		const first = await harness.coordinator.assetGenerate({ kind: "image", prompt: "diagram", idempotencyKey: "asset-generic-resume", cwd: workspace });
		expect(first.ok).toBeTrue();
		await rm(path.join(workspace, "runs", first.runId!, "final", "asset.json"));
		const resumed = await harness.coordinator.resume(first.runId!);
		expect(resumed.ok).toBeTrue();
		expect((resumed.value as { state: string }).state).toBe("completed");
	});
});

async function temp(): Promise<string> { const directory = await mkdtemp(path.join(os.tmpdir(), "media-asset-")); temporary.push(directory); return directory; }
