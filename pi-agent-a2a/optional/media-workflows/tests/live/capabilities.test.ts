import { describe, expect, test } from "bun:test";
import { CapabilityRegistry } from "../../capability-registry.ts";
import { loadMediaConfig } from "../../config.ts";
import { LemonadeClient } from "../../lemonade-client.ts";

const live = process.env.MEDIA_LIVE_TEST === "1";
const exactRecipes = ["SD-Turbo-GGUF", "Flux-2-Klein-4B", "RealESRGAN-x4plus", "RealESRGAN-x4plus-anime", "kokoro-v1", "OpenMOSS-TTS", "MOSS-VoiceGen", "Whisper-Large-v3-Turbo", "ACE-Step-Music", "ThinkSound-SFX"];

describe("live capability discovery", () => {
	(live ? test : test.skip)("discovers exact recipes without loading, unloading, or pulling any model", async () => {
		const config = loadMediaConfig();
		expect(config.allowModelPull).toBeFalse();
		const client = new LemonadeClient(config);
		const before = (await client.health()).all_models_loaded.map((item) => item.model_name).sort();
		const lifecycleMutations: string[] = [];
		const guardedClient = new Proxy(client, {
			get(target, property) {
				if (property === "loadModel" || property === "unloadModel" || property === "pullModel") {
					return async () => {
						lifecycleMutations.push(String(property));
						throw new Error(`Capability discovery attempted forbidden lifecycle mutation: ${String(property)}`);
					};
				}
				const value = Reflect.get(target, property, target) as unknown;
				return typeof value === "function" ? value.bind(target) : value;
			},
		});
		const snapshot = await new CapabilityRegistry(config, guardedClient).discover(true);
		const after = (await client.health()).all_models_loaded.map((item) => item.model_name).sort();
		expect(after).toEqual(before);
		expect(lifecycleMutations).toEqual([]);
		for (const modelId of exactRecipes) {
			const record = snapshot.records.find((item) => item.modelId === modelId);
			expect(record, `missing registry record for ${modelId}`).toBeDefined();
			expect(["downloaded", "loaded"]).toContain(record!.lifecycle);
		}
		expect(snapshot.records.find((item) => item.kind === "video.generate")?.lifecycle).toBe("missing");
		console.log(JSON.stringify({ dialect: snapshot.dialect, loadedModels: before, recipes: snapshot.records.filter((item) => item.modelId && exactRecipes.includes(item.modelId)).map((item) => ({ modelId: item.modelId, lifecycle: item.lifecycle, backend: item.backend })) }, null, 2));
	});
});
