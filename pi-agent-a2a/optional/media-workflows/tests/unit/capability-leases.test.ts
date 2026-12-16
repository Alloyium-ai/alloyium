import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { CapabilityRegistry } from "../../capability-registry.ts";
import { ModelLeaseManager } from "../../model-leases.ts";
import { DevMediaPolicy } from "../../policy.ts";
import { alwaysAvailableProbe, FakeLemonadeApi, fixtureConfig } from "../../testing/fakes.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("capability discovery", () => {
	test("merges exact recipes and reports missing video without model mutation", async () => {
		const directory = await temp();
		const client = new FakeLemonadeApi();
		const registry = new CapabilityRegistry(fixtureConfig(directory), client, undefined, alwaysAvailableProbe);
		const snapshot = await registry.discover();
		expect(snapshot.records.find((item) => item.modelId === "SD-Turbo-GGUF")?.lifecycle).toBe("downloaded");
		expect(snapshot.records.find((item) => item.kind === "video.generate")?.lifecycle).toBe("missing");
		expect(client.loadCalls).toEqual([]);
		expect(client.pullCalls).toEqual([]);
	});
});

describe("model ownership", () => {
	test("never unloads preloaded deep/external models and unloads only an owned idle model", async () => {
		const directory = await temp();
		const client = new FakeLemonadeApi();
		const leases = new ModelLeaseManager(fixtureConfig(directory), client, new DevMediaPolicy());
		await leases.withLease("run", "Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL", "lemonade.media.gpu", undefined, async () => "deep");
		await leases.withLease("run", "SD-Turbo-GGUF", "lemonade.media.gpu", undefined, async () => "image");
		expect(client.unloadCalls).toEqual(["SD-Turbo-GGUF"]);
		expect(client.unloadCalls).not.toContain("Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL");
		expect(client.pullCalls).toEqual([]);
	});
});

async function temp(): Promise<string> { const directory = await mkdtemp(path.join(os.tmpdir(), "media-unit-")); temporary.push(directory); return directory; }
