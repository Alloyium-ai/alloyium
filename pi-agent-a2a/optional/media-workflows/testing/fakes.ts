import * as path from "node:path";
import type { MediaConfig } from "../config.ts";
import { loadMediaConfig } from "../config.ts";
import type { ImageGenerationRequest, LemonadeApi, LemonadeHealth, LemonadeModel, UpscaleRequest } from "../lemonade-client.ts";

export class FakeLemonadeApi implements LemonadeApi {
	dialect = "/v1" as const;
	readonly loaded = new Set(["Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL"]);
	readonly loadCalls: string[] = [];
	readonly unloadCalls: string[] = [];
	readonly pullCalls: string[] = [];
	readonly imageCalls: ImageGenerationRequest[] = [];
	readonly upscaleCalls: UpscaleRequest[] = [];

	async health(): Promise<LemonadeHealth> {
		return { status: "ok", version: "fixture-11.0.0", all_models_loaded: [...this.loaded].map((model_name) => ({ model_name, pinned: model_name.startsWith("Qwen"), recipe: "fixture" })) };
	}
	async models(): Promise<LemonadeModel[]> { return fixtureModels(); }
	async systemInfo(): Promise<Record<string, unknown>> { return { "Physical Memory": "64 GB" }; }
	async systemStats(): Promise<Record<string, unknown>> { return { memory_gb: 12, vram_gb: 3 }; }
	async loadModel(modelId: string): Promise<void> { this.loadCalls.push(modelId); this.loaded.add(modelId); }
	async unloadModel(modelId: string): Promise<void> { this.unloadCalls.push(modelId); this.loaded.delete(modelId); }
	async pullModel(modelId: string): Promise<void> { this.pullCalls.push(modelId); }
	async generateImage(request: ImageGenerationRequest): Promise<Buffer> { this.imageCalls.push(request); return fixturePng(); }
	async upscaleImage(request: UpscaleRequest): Promise<Buffer> { this.upscaleCalls.push(request); return request.image; }
}

export function fixtureConfig(workspaceRoot: string, overrides: NodeJS.ProcessEnv = {}): MediaConfig {
	return loadMediaConfig({
		PI_ASSISTANT_MODE: "dev",
		MEDIA_WORKSPACE_ROOT: path.resolve(workspaceRoot),
		MEDIA_LEDGER_PATH: path.resolve(workspaceRoot, "ledger", "events.jsonl"),
		MEDIA_LEMONADE_BASE_URL: "http://127.0.0.1:9",
		MEDIA_FAKE_PROVIDERS: "true",
		MEDIA_UNLOAD_OWNED_MEDIA: "true",
		MEDIA_ALLOW_MODEL_PULL: "false",
		...overrides,
	});
}

export function alwaysAvailableProbe(executable: string): Promise<{ available: boolean; version: string }> {
	return Promise.resolve({ available: true, version: `${executable} fixture-1.0` });
}

export function fixtureModels(): LemonadeModel[] {
	return [
		model("SD-Turbo-GGUF", ["image"]), model("Flux-2-Klein-4B", ["image", "edit"]),
		model("RealESRGAN-x4plus", ["upscaling"]), model("RealESRGAN-x4plus-anime", ["upscaling"]),
		model("kokoro-v1", ["tts"]), model("OpenMOSS-TTS", ["tts"]), model("MOSS-VoiceGen", ["voice-design"]),
		model("Whisper-Large-v3-Turbo", ["transcription"]), model("ACE-Step-Music", ["audio-generation"]), model("ThinkSound-SFX", ["audio-generation"]),
	];
}

export function fixturePng(): Buffer {
	return Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAYAAABytg0kAAAAFElEQVR42mNkYPj/n4GBgYGJAQoAHgQCAZHLqL8AAAAASUVORK5CYII=", "base64");
}

function model(id: string, labels: string[]): LemonadeModel { return { id, downloaded: true, recipe: "fixture", labels }; }
