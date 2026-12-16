import { afterEach, describe, expect, test } from "bun:test";
import { appendFile, chmod, mkdtemp, readFile, rm, stat, symlink, truncate } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { CapabilityRegistry } from "../../capability-registry.ts";
import { loadMediaConfig } from "../../config.ts";
import { ensurePrivateDir } from "../../files.ts";
import { LemonadeClient } from "../../lemonade-client.ts";
import { MediaLedger } from "../../ledger.ts";
import { ModelLeaseManager } from "../../model-leases.ts";
import { DevMediaPolicy } from "../../policy.ts";
import { FakeLemonadeApi, fixtureConfig, fixtureModels } from "../../testing/fakes.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("safe media configuration", () => {
	test("rejects filesystem and shared roots without touching their permissions", async () => {
		const rootMode = (await stat("/")).mode & 0o777;
		expect(() => loadMediaConfig({ PI_ASSISTANT_MODE: "dev", MEDIA_WORKSPACE_ROOT: "/" })).toThrow(/shared directory root/);
		expect(() => loadMediaConfig({ PI_ASSISTANT_MODE: "dev", MEDIA_WORKSPACE_ROOT: os.tmpdir() })).toThrow(/shared directory root/);
		await expect(ensurePrivateDir("/")).rejects.toMatchObject({ code: "INVALID_INPUT" });
		const directory = await temp();
		const rootAlias = path.join(directory, "root-alias");
		await symlink("/", rootAlias);
		expect(() => loadMediaConfig({ PI_ASSISTANT_MODE: "dev", MEDIA_WORKSPACE_ROOT: rootAlias })).toThrow(/shared directory root/);
		await expect(ensurePrivateDir(rootAlias)).rejects.toMatchObject({ code: "INVALID_INPUT" });
		expect((await stat("/")).mode & 0o777).toBe(rootMode);
	});

	test("accepts a private child root and preserves exact model defaults", async () => {
		const directory = await temp();
		const config = loadMediaConfig({ PI_ASSISTANT_MODE: "dev", MEDIA_WORKSPACE_ROOT: directory });
		expect(config.workspaceRoot).toBe(directory);
		expect(config.allowModelPull).toBeFalse();
		expect([config.imageDraftModel, config.imageModel, config.upscaleModel, config.upscaleAnimeModel]).toEqual([
			"SD-Turbo-GGUF", "Flux-2-Klein-4B", "RealESRGAN-x4plus", "RealESRGAN-x4plus-anime",
		]);
	});

	test("rejects a ledger whose parent would chmod the filesystem root", async () => {
		const directory = await temp();
		expect(() => loadMediaConfig({ PI_ASSISTANT_MODE: "dev", MEDIA_WORKSPACE_ROOT: directory, MEDIA_LEDGER_PATH: "/events.jsonl" })).toThrow(/MEDIA_LEDGER_PATH parent/);
	});
});

describe("Lemonade dialect and lifecycle boundaries", () => {
	test("resolves dialect with health and never treats a model 404 as dialect discovery", async () => {
		const directory = await temp();
		const calls: string[] = [];
		const fetcher = async (input: string | URL | Request) => {
			const url = String(input);
			calls.push(url);
			if (url.endsWith("/v1/health")) return Response.json({ status: "ok", all_models_loaded: [] });
			if (url.endsWith("/v1/models?show_all=true")) return new Response("unknown model route", { status: 404 });
			return Response.json({ data: [] });
		};
		const client = new LemonadeClient(fixtureConfig(directory), fetcher as typeof fetch);
		await client.health();
		await expect(client.models(true)).rejects.toMatchObject({ code: "PROVIDER_BAD_RESPONSE" });
		expect(client.dialect).toBe("/v1");
		expect(calls.some((url) => url.includes("/api/v1/models"))).toBeFalse();
	});

	test("polls health before classifying a load as owned and an unload as released", async () => {
		const directory = await temp();
		const client = new EventuallyConsistentLemonade();
		const leases = new ModelLeaseManager(fixtureConfig(directory), client, new DevMediaPolicy());
		await leases.withLease("run", "SD-Turbo-GGUF", "lemonade.media.gpu", undefined, async () => "done");
		expect(client.loadCalls).toEqual(["SD-Turbo-GGUF"]);
		expect(client.unloadCalls).toEqual(["SD-Turbo-GGUF"]);
		expect(client.lifecycleHealthCalls).toBeGreaterThanOrEqual(4);
		expect(leases.snapshot().owned).toEqual([]);
	});

	test("fails within the configured bound when health never confirms a requested load", async () => {
		const directory = await temp();
		const client = new NeverConfirmLemonade();
		const leases = new ModelLeaseManager(fixtureConfig(directory, { MEDIA_MODEL_LOAD_TIMEOUT_MS: "30" }), client, new DevMediaPolicy());
		await expect(leases.withLease("run", "SD-Turbo-GGUF", "lemonade.media.gpu", undefined, async () => undefined)).rejects.toMatchObject({ code: "MODEL_LOAD_FAILED" });
		expect(client.loadCalls).toEqual(["SD-Turbo-GGUF"]);
		expect(client.unloadCalls).toEqual([]);
		expect(leases.snapshot().owned).toEqual([]);
	});

	test("retries an allocation failure exactly once", async () => {
		const directory = await temp();
		const client = new OomOnceLemonade();
		const leases = new ModelLeaseManager(fixtureConfig(directory), client, new DevMediaPolicy());
		await leases.withLease("run", "SD-Turbo-GGUF", "lemonade.media.gpu", undefined, async () => undefined);
		expect(client.loadAttempts).toBe(2);
		expect(client.unloadCalls).toEqual(["SD-Turbo-GGUF"]);
	});

	test("does not own or unload a model the server reports as pinned", async () => {
		const directory = await temp();
		const client = new PinnedOnLoadLemonade();
		const leases = new ModelLeaseManager(fixtureConfig(directory), client, new DevMediaPolicy());
		await leases.withLease("run", "SD-Turbo-GGUF", "lemonade.media.gpu", undefined, async () => undefined);
		expect(client.loadCalls).toEqual(["SD-Turbo-GGUF"]);
		expect(client.unloadCalls).toEqual([]);
	});

	test("never unloads a model observed from an unknown client after baseline capture", async () => {
		const directory = await temp();
		const client = new ExternalAfterBaselineLemonade();
		const leases = new ModelLeaseManager(fixtureConfig(directory), client, new DevMediaPolicy());
		await leases.initialize();
		client.loaded.add("SD-Turbo-GGUF");
		await leases.withLease("run", "SD-Turbo-GGUF", "lemonade.media.gpu", undefined, async () => undefined);
		expect(client.loadCalls).toEqual([]);
		expect(client.unloadCalls).toEqual([]);
	});
});

describe("read-only capability merge", () => {
	test("probes the complete presentation executable set and reports catalog lifecycle and storage", async () => {
		const directory = await temp();
		const client = new CatalogDeepLemonade();
		const probed: string[] = [];
		const registry = new CapabilityRegistry(fixtureConfig(directory), client, undefined, async (executable) => {
			probed.push(executable);
			return { available: true, version: `${executable} test` };
		});
		const snapshot = await registry.discover(true);
		expect(probed).toEqual(expect.arrayContaining(["unzip", "pdfinfo", "pdftotext"]));
		expect(snapshot.resources.diskFreeBytes).toBe(123456789);
		expect(snapshot.records.find((record) => record.kind === "llm.deep")?.lifecycle).toBe("downloaded");
		expect(client.loadCalls).toEqual([]);
		expect(client.unloadCalls).toEqual([]);
		expect(client.pullCalls).toEqual([]);
	});
});

describe("durable ledger repair", () => {
	test("truncates only a malformed terminal partial before a future append", async () => {
		const directory = await temp();
		const ledgerPath = path.join(directory, "ledger", "events.jsonl");
		await appendEvent(ledgerPath, "one");
		await appendFile(ledgerPath, '{"schemaVersion":1,"eventId":"partial"', "utf8");
		await appendEvent(ledgerPath, "two");
		const text = await readFile(ledgerPath, "utf8");
		expect(text).not.toContain("partial");
		expect(text.endsWith("\n")).toBeTrue();
		expect(text.trim().split("\n").map((line) => JSON.parse(line).runId)).toEqual(["one", "two"]);
		expect((await stat(ledgerPath)).mode & 0o777).toBe(0o600);
		expect((await stat(path.dirname(ledgerPath))).mode & 0o777).toBe(0o700);
	});

	test("fails closed on a corrupt complete line", async () => {
		const directory = await temp();
		const ledgerPath = path.join(directory, "ledger", "events.jsonl");
		await appendEvent(ledgerPath, "one");
		await appendFile(ledgerPath, "{corrupt}\n", "utf8");
		await expect(appendEvent(ledgerPath, "two")).rejects.toMatchObject({ code: "INTERNAL_ERROR", stage: "ledger" });
		const text = await readFile(ledgerPath, "utf8");
		expect(text).not.toContain('"runId":"two"');
	});

	test("preserves a valid terminal event that was missing only its newline", async () => {
		const directory = await temp();
		const ledgerPath = path.join(directory, "ledger", "events.jsonl");
		await appendEvent(ledgerPath, "one");
		const original = await readFile(ledgerPath, "utf8");
		await truncate(ledgerPath, Buffer.byteLength(original) - 1);
		await appendEvent(ledgerPath, "two");
		const lines = (await readFile(ledgerPath, "utf8")).trim().split("\n");
		expect(lines.map((line) => JSON.parse(line).runId)).toEqual(["one", "two"]);
	});
});

class EventuallyConsistentLemonade extends FakeLemonadeApi {
	lifecycleHealthCalls = 0;
	private pendingLoad: string | undefined;
	private pendingUnload: string | undefined;

	override async health() {
		this.lifecycleHealthCalls += 1;
		if (this.pendingLoad && this.lifecycleHealthCalls % 2 === 0) {
			this.loaded.add(this.pendingLoad);
			this.pendingLoad = undefined;
		}
		if (this.pendingUnload && this.lifecycleHealthCalls % 2 === 0) {
			this.loaded.delete(this.pendingUnload);
			this.pendingUnload = undefined;
		}
		return super.health();
	}
	override async loadModel(modelId: string): Promise<void> { this.loadCalls.push(modelId); this.pendingLoad = modelId; }
	override async unloadModel(modelId: string): Promise<void> { this.unloadCalls.push(modelId); this.pendingUnload = modelId; }
}

class PinnedOnLoadLemonade extends FakeLemonadeApi {
	readonly newlyPinned = new Set<string>();
	override async health() {
		const health = await super.health();
		return { ...health, all_models_loaded: health.all_models_loaded.map((item) => this.newlyPinned.has(item.model_name) ? { ...item, pinned: true } : item) };
	}
	override async loadModel(modelId: string): Promise<void> { await super.loadModel(modelId); this.newlyPinned.add(modelId); }
}

class NeverConfirmLemonade extends FakeLemonadeApi {
	override async loadModel(modelId: string): Promise<void> { this.loadCalls.push(modelId); }
}

class OomOnceLemonade extends FakeLemonadeApi {
	loadAttempts = 0;
	override async loadModel(modelId: string): Promise<void> {
		this.loadAttempts += 1;
		if (this.loadAttempts === 1) throw new Error("backend out of memory");
		await super.loadModel(modelId);
	}
}

class ExternalAfterBaselineLemonade extends FakeLemonadeApi {}

class CatalogDeepLemonade extends FakeLemonadeApi {
	constructor() { super(); this.loaded.delete("Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL"); }
	override async models() { return [...fixtureModels(), { id: "Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL", downloaded: true, recipe: "llamacpp", labels: ["chat"] }]; }
	override async systemStats() { return { memory_gb: 12, vram_gb: 3, model_storage: { free_bytes: "123456789" } }; }
}

async function appendEvent(ledgerPath: string, runId: string): Promise<void> {
	await new MediaLedger(ledgerPath).append({ runId, revision: 1, mode: "dev", workflow: "presentation", type: "test", details: { safe: true } });
}

async function temp(): Promise<string> {
	const directory = await mkdtemp(path.join(os.tmpdir(), "media-lifecycle-unit-"));
	await chmod(directory, 0o700);
	temporary.push(directory);
	return directory;
}
