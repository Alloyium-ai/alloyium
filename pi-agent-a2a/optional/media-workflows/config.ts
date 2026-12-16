import * as os from "node:os";
import * as path from "node:path";
import { realpathSync } from "node:fs";
import type { AssistantMode } from "./types.ts";
import { MediaFailure } from "./types.ts";

export interface MediaConfig {
	readonly mode: AssistantMode;
	readonly workspaceRoot: string;
	readonly ledgerPath: string;
	readonly lemonadeBaseUrl: string;
	readonly lemonadeApiKey?: string;
	readonly fastModel: string;
	readonly deepModel: string;
	readonly imageDraftModel: string;
	readonly imageModel: string;
	readonly upscaleModel: string;
	readonly upscaleAnimeModel: string;
	readonly ttsDraftModel: string;
	readonly ttsModel: string;
	readonly voiceModel: string;
	readonly transcribeModel: string;
	readonly musicModel: string;
	readonly sfxModel: string;
	readonly fastConcurrency: number;
	readonly fastPerRun: number;
	readonly deepConcurrency: number;
	readonly gpuConcurrency: number;
	readonly renderConcurrency: number;
	readonly unloadOwnedMedia: boolean;
	readonly allowModelPull: boolean;
	readonly providerTimeoutMs: number;
	readonly modelLoadTimeoutMs: number;
	readonly renderTimeoutMs: number;
	readonly snapshotMaxBytes: number;
	readonly maxResponseBytes: number;
	readonly ffmpegBin: string;
	readonly ffprobeBin: string;
	readonly libreOfficeBin: string;
	readonly pdftoppmBin: string;
	readonly pdfinfoBin: string;
	readonly pdftotextBin: string;
	readonly unzipBin: string;
	readonly fakeProviders: boolean;
}

export function loadMediaConfig(env: NodeJS.ProcessEnv = process.env): MediaConfig {
	const mode = env.PI_ASSISTANT_MODE;
	if (mode !== "dev" && mode !== "enforced") {
		throw new MediaFailure("INVALID_MODE", "config", "PI_ASSISTANT_MODE must be explicitly set to dev or enforced");
	}
	const workspaceRoot = safeWorkspaceRoot(env.MEDIA_WORKSPACE_ROOT ?? path.join(os.homedir(), ".pi", "agent", "media-workflows"));
	const ledgerPath = absolute(env.MEDIA_LEDGER_PATH ?? path.join(workspaceRoot, "ledger", "events.jsonl"), "MEDIA_LEDGER_PATH");
	assertSafePrivateDirectory(path.dirname(ledgerPath), "MEDIA_LEDGER_PATH parent");
	const config: MediaConfig = {
		mode,
		workspaceRoot,
		ledgerPath,
		lemonadeBaseUrl: url(env.MEDIA_LEMONADE_BASE_URL ?? "http://127.0.0.1:13305"),
		...(env.MEDIA_LEMONADE_API_KEY ? { lemonadeApiKey: env.MEDIA_LEMONADE_API_KEY } : {}),
		fastModel: env.MEDIA_FAST_MODEL ?? "vllm/qwen3.6-27b",
		deepModel: env.MEDIA_DEEP_MODEL ?? "lemonade/Qwen3.6-27B-MTP-GGUF-UD-Q8_K_XL",
		imageDraftModel: env.MEDIA_IMAGE_DRAFT_MODEL ?? "SD-Turbo-GGUF",
		imageModel: env.MEDIA_IMAGE_MODEL ?? "Flux-2-Klein-4B",
		upscaleModel: env.MEDIA_UPSCALE_MODEL ?? "RealESRGAN-x4plus",
		upscaleAnimeModel: env.MEDIA_UPSCALE_ANIME_MODEL ?? "RealESRGAN-x4plus-anime",
		ttsDraftModel: env.MEDIA_TTS_DRAFT_MODEL ?? "kokoro-v1",
		ttsModel: env.MEDIA_TTS_MODEL ?? "OpenMOSS-TTS",
		voiceModel: env.MEDIA_VOICE_MODEL ?? "MOSS-VoiceGen",
		transcribeModel: env.MEDIA_TRANSCRIBE_MODEL ?? "Whisper-Large-v3-Turbo",
		musicModel: env.MEDIA_MUSIC_MODEL ?? "ACE-Step-Music",
		sfxModel: env.MEDIA_SFX_MODEL ?? "ThinkSound-SFX",
		fastConcurrency: positiveInt(env.MEDIA_FAST_CONCURRENCY, 4, "MEDIA_FAST_CONCURRENCY"),
		fastPerRun: positiveInt(env.MEDIA_FAST_PER_RUN, 2, "MEDIA_FAST_PER_RUN"),
		deepConcurrency: positiveInt(env.MEDIA_DEEP_CONCURRENCY, 1, "MEDIA_DEEP_CONCURRENCY"),
		gpuConcurrency: positiveInt(env.MEDIA_GPU_CONCURRENCY, 1, "MEDIA_GPU_CONCURRENCY"),
		renderConcurrency: positiveInt(env.MEDIA_RENDER_CONCURRENCY, 1, "MEDIA_RENDER_CONCURRENCY"),
		unloadOwnedMedia: bool(env.MEDIA_UNLOAD_OWNED_MEDIA, true, "MEDIA_UNLOAD_OWNED_MEDIA"),
		allowModelPull: bool(env.MEDIA_ALLOW_MODEL_PULL, false, "MEDIA_ALLOW_MODEL_PULL"),
		providerTimeoutMs: positiveInt(env.MEDIA_PROVIDER_TIMEOUT_MS, 600_000, "MEDIA_PROVIDER_TIMEOUT_MS"),
		modelLoadTimeoutMs: positiveInt(env.MEDIA_MODEL_LOAD_TIMEOUT_MS, 900_000, "MEDIA_MODEL_LOAD_TIMEOUT_MS"),
		renderTimeoutMs: positiveInt(env.MEDIA_RENDER_TIMEOUT_MS, 900_000, "MEDIA_RENDER_TIMEOUT_MS"),
		snapshotMaxBytes: positiveInt(env.MEDIA_SNAPSHOT_MAX_BYTES, 52_428_800, "MEDIA_SNAPSHOT_MAX_BYTES"),
		maxResponseBytes: positiveInt(env.MEDIA_MAX_RESPONSE_BYTES, 1_073_741_824, "MEDIA_MAX_RESPONSE_BYTES"),
		ffmpegBin: env.FFMPEG_BIN ?? "ffmpeg",
		ffprobeBin: env.FFPROBE_BIN ?? "ffprobe",
		libreOfficeBin: env.LIBREOFFICE_BIN ?? "libreoffice",
		pdftoppmBin: env.PDFTOPPM_BIN ?? "pdftoppm",
		pdfinfoBin: env.PDFINFO_BIN ?? "pdfinfo",
		pdftotextBin: env.PDFTOTEXT_BIN ?? "pdftotext",
		unzipBin: env.UNZIP_BIN ?? "unzip",
		fakeProviders: bool(env.MEDIA_FAKE_PROVIDERS, false, "MEDIA_FAKE_PROVIDERS"),
	};
	if (config.fastPerRun > config.fastConcurrency) {
		throw new MediaFailure("INVALID_INPUT", "config", "MEDIA_FAST_PER_RUN cannot exceed MEDIA_FAST_CONCURRENCY");
	}
	return Object.freeze(config);
}

function positiveInt(raw: string | undefined, fallback: number, name: string): number {
	if (raw === undefined) return fallback;
	if (!/^[1-9]\d*$/.test(raw)) throw new MediaFailure("INVALID_INPUT", "config", `${name} must be an exact positive integer`);
	const value = Number(raw);
	if (!Number.isSafeInteger(value)) throw new MediaFailure("INVALID_INPUT", "config", `${name} is too large`);
	return value;
}

function bool(raw: string | undefined, fallback: boolean, name: string): boolean {
	if (raw === undefined) return fallback;
	if (raw === "true") return true;
	if (raw === "false") return false;
	throw new MediaFailure("INVALID_INPUT", "config", `${name} must be true or false`);
}

function absolute(value: string, name: string): string {
	if (!path.isAbsolute(value)) throw new MediaFailure("INVALID_INPUT", "config", `${name} must be absolute`);
	return path.normalize(value);
}

export function assertSafePrivateDirectory(value: string, name = "private directory"): string {
	const normalized = absolute(value, name);
	let resolved = normalized;
	try {
		resolved = realpathSync.native(normalized);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
			throw new MediaFailure("INVALID_INPUT", "config", `${name} cannot be resolved safely`);
		}
	}
	const sharedRoots = new Set([
		path.parse(resolved).root,
		path.normalize(os.tmpdir()),
		path.normalize(os.homedir()),
		"/dev/shm",
		"/etc",
		"/home",
		"/opt",
		"/usr",
		"/var",
		"/var/tmp",
	]);
	if (sharedRoots.has(resolved)) {
		throw new MediaFailure("INVALID_INPUT", "config", `${name} must not be a filesystem or shared directory root`);
	}
	return normalized;
}

function safeWorkspaceRoot(value: string): string {
	return assertSafePrivateDirectory(value, "MEDIA_WORKSPACE_ROOT");
}

function url(value: string): string {
	try {
		const parsed = new URL(value);
		if (parsed.protocol !== "http:" && parsed.protocol !== "https:") throw new Error("protocol");
		return parsed.toString().replace(/\/$/, "");
	} catch {
		throw new MediaFailure("INVALID_INPUT", "config", "MEDIA_LEMONADE_BASE_URL must be an HTTP(S) URL");
	}
}
