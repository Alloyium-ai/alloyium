import { redactSensitiveText } from "../../types.ts";
import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { LemonadeClient } from "../../lemonade-client.ts";
import { MediaLedger } from "../../ledger.ts";
import { fixtureConfig } from "../../testing/fakes.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("Lemonade lifecycle translation", () => {
	test("falls back only after /v1 404 and always sends a specific model for unload", async () => {
		const directory = await temp();
		const calls: Array<{ url: string; body?: string }> = [];
		const fetcher = async (input: string | URL | Request, init?: RequestInit) => {
			const url = String(input);
			calls.push({ url, ...(typeof init?.body === "string" ? { body: init.body } : {}) });
			if (url.endsWith("/api/v1/health")) return Response.json({ status: "ok", all_models_loaded: [] });
			if (url.endsWith("/v1/health")) return new Response("missing", { status: 404 });
			return Response.json({ ok: true });
		};
		const client = new LemonadeClient(fixtureConfig(directory), fetcher as typeof fetch);
		await client.health();
		expect(client.dialect).toBe("/api/v1");
		await client.loadModel("SD-Turbo-GGUF");
		await client.unloadModel("SD-Turbo-GGUF");
		await client.pullModel("SD-Turbo-GGUF");
		expect(calls.at(-3)?.body).toBe('{"model_name":"SD-Turbo-GGUF"}');
		expect(calls.at(-2)?.body).toBe('{"model_name":"SD-Turbo-GGUF"}');
		expect(calls.at(-1)?.body).toBe('{"model_name":"SD-Turbo-GGUF","stream":false}');
		await expect(client.unloadModel("")).rejects.toMatchObject({ code: "INVALID_INPUT" });
	});

	test("does not hide a load OOM behind generic HTTP retries", async () => {
		const directory = await temp();
		let loadCalls = 0;
		const fetcher = async (input: string | URL | Request) => {
			const url = String(input);
			if (url.endsWith("/v1/health")) return Response.json({ status: "ok", all_models_loaded: [] });
			if (url.endsWith("/v1/load")) {
				loadCalls += 1;
				return new Response("backend out of memory", { status: 500 });
			}
			return Response.json({ ok: true });
		};
		const client = new LemonadeClient(fixtureConfig(directory), fetcher as typeof fetch);
		await expect(client.loadModel("SD-Turbo-GGUF")).rejects.toMatchObject({ code: "RESOURCE_EXHAUSTED" });
		expect(loadCalls).toBe(1);
	});
});

describe("private redacted ledger", () => {
	test("removes forbidden fields, redacts token text, and writes mode 0600", async () => {
		const directory = await temp();
		const ledgerPath = path.join(directory, "ledger", "events.jsonl");
		const ledger = new MediaLedger(ledgerPath);
		await ledger.append({ runId: "run", revision: 1, mode: "dev", workflow: "presentation", type: "media.policy.decision", details: { authorization: "Bearer secret-token-value", note: "token=secret-token-value", safe: true } });
		const text = await readFile(ledgerPath, "utf8");
		expect(text).not.toContain("secret-token-value");
		expect(text).not.toContain("authorization");
		expect(text).toContain("[REDACTED]");
		expect((await stat(ledgerPath)).mode & 0o777).toBe(0o600);
	});
});

async function temp(): Promise<string> { const directory = await mkdtemp(path.join(os.tmpdir(), "media-unit-")); temporary.push(directory); return directory; }

test("filters nested records and captures the submitted revision", async () => {
	const file = path.join(await temp(), "events.jsonl");
	const ledger = new MediaLedger(file);
	const details = { list: [{ api_key: "omit-me", systemPrompt: "omit-me", status: "ok", label: "Bearer private-example" }] };
	// Simulate runtime input from an untyped extension.
	const pending = ledger.append({ runId: "test", revision: 1, mode: "dev", workflow: "asset", type: "media.policy.decision", details: Object.assign({} as Record<string, string>, details) });
	details.list[0]!.status = "changed";
	await pending;
	const raw = await readFile(file, "utf8");
	expect(raw).not.toContain("omit-me");
	expect(JSON.parse(raw).details.list[0]).toEqual({ status: "ok", label: "[REDACTED]" });
});

test("removes truncated or quoted credentials from errors", () => {
	for (const entry of ['{"access_token":"unsafe value"}', "password='unsafe phrase'", 'api-key="unsafe input', "Bearer unsafe", "-----BEGIN " + "PRIVATE KEY-----unsafe"]) {
		expect(redactSensitiveText(entry)).not.toContain("unsafe");
	}
});
