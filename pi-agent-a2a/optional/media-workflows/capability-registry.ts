import type { MediaConfig } from "./config.ts";
import { CommandRunner, probeExecutable } from "./commands.ts";
import type { LemonadeApi, LemonadeModel } from "./lemonade-client.ts";
import type { CapabilityKind, CapabilityRecord, CapabilitySnapshot, QualityTier, ResourceSnapshot } from "./types.ts";
import { MediaFailure } from "./types.ts";

interface CatalogEntry {
	id: string;
	kind: CapabilityKind;
	modelId: string;
	qualityTier: QualityTier;
	endpoint: string;
	concurrencyKey: string;
	supportsSeed: boolean;
	downloadBytes: number;
	requiredLabel: string;
}

const CATALOG: readonly CatalogEntry[] = [
	{ id: "image.sd-turbo", kind: "image.generate", modelId: "SD-Turbo-GGUF", qualityTier: "draft", endpoint: "/v1/images/generations", concurrencyKey: "lemonade.media.gpu", supportsSeed: true, downloadBytes: 2_020_000_000, requiredLabel: "image" },
	{ id: "image.flux", kind: "image.generate", modelId: "Flux-2-Klein-4B", qualityTier: "standard", endpoint: "/v1/images/generations", concurrencyKey: "lemonade.media.gpu", supportsSeed: true, downloadBytes: 16_100_000_000, requiredLabel: "image" },
	{ id: "image.flux-edit", kind: "image.edit", modelId: "Flux-2-Klein-4B", qualityTier: "standard", endpoint: "/v1/images/edits", concurrencyKey: "lemonade.media.gpu", supportsSeed: true, downloadBytes: 16_100_000_000, requiredLabel: "edit" },
	{ id: "upscale.general", kind: "image.upscale", modelId: "RealESRGAN-x4plus", qualityTier: "standard", endpoint: "/v1/images/upscale", concurrencyKey: "lemonade.media.gpu", supportsSeed: false, downloadBytes: 64_000_000, requiredLabel: "upscaling" },
	{ id: "upscale.illustration", kind: "image.upscale", modelId: "RealESRGAN-x4plus-anime", qualityTier: "standard", endpoint: "/v1/images/upscale", concurrencyKey: "lemonade.media.gpu", supportsSeed: false, downloadBytes: 17_000_000, requiredLabel: "upscaling" },
	{ id: "tts.kokoro", kind: "audio.tts", modelId: "kokoro-v1", qualityTier: "draft", endpoint: "/v1/audio/speech", concurrencyKey: "lemonade.audio.cpu", supportsSeed: false, downloadBytes: 354_000_000, requiredLabel: "tts" },
	{ id: "tts.openmoss", kind: "audio.voice_clone", modelId: "OpenMOSS-TTS", qualityTier: "standard", endpoint: "/v1/audio/speech", concurrencyKey: "lemonade.media.gpu", supportsSeed: false, downloadBytes: 12_500_000_000, requiredLabel: "tts" },
	{ id: "voice.moss-design", kind: "audio.voice_design", modelId: "MOSS-VoiceGen", qualityTier: "standard", endpoint: "/v1/audio/speech", concurrencyKey: "lemonade.media.gpu", supportsSeed: false, downloadBytes: 7_300_000_000, requiredLabel: "voice-design" },
	{ id: "transcribe.whisper", kind: "audio.transcribe", modelId: "Whisper-Large-v3-Turbo", qualityTier: "standard", endpoint: "/v1/audio/transcriptions", concurrencyKey: "lemonade.audio.cpu", supportsSeed: false, downloadBytes: 1_620_000_000, requiredLabel: "transcription" },
	{ id: "music.ace", kind: "audio.music", modelId: "ACE-Step-Music", qualityTier: "standard", endpoint: "/v1/audio/generations", concurrencyKey: "lemonade.media.gpu", supportsSeed: true, downloadBytes: 10_500_000_000, requiredLabel: "audio-generation" },
	{ id: "sfx.thinksound", kind: "audio.sfx", modelId: "ThinkSound-SFX", qualityTier: "standard", endpoint: "/v1/audio/generations", concurrencyKey: "lemonade.media.gpu", supportsSeed: true, downloadBytes: 6_400_000_000, requiredLabel: "audio-generation" },
];

export type ExecutableProbe = (executable: string, args: string[]) => Promise<{ available: boolean; version?: string; reason?: string }>;

export class CapabilityRegistry {
	private cached?: CapabilitySnapshot;

	constructor(private readonly config: MediaConfig, private readonly client: LemonadeApi, runner = new CommandRunner(), private readonly probe: ExecutableProbe = (bin, args) => probeExecutable(runner, bin, args)) {}

	async discover(force = false, signal?: AbortSignal): Promise<CapabilitySnapshot> {
		if (this.cached && !force) return this.cached;
		const warnings: string[] = [];
		const now = new Date().toISOString();
		const [health, models, info, stats, ffmpeg, ffprobe, office, pdftoppm, pdfinfo, pdftotext, unzip] = await Promise.all([
			this.client.health(signal),
			this.client.models(true, signal),
			this.client.systemInfo(signal).catch((error) => (warnings.push(`system-info: ${String(error)}`), {})),
			this.client.systemStats(signal).catch((error) => (warnings.push(`system-stats: ${String(error)}`), {})),
			this.probe(this.config.ffmpegBin, ["-version"]),
			this.probe(this.config.ffprobeBin, ["-version"]),
			this.probe(this.config.libreOfficeBin, ["--version"]),
			this.probe(this.config.pdftoppmBin, ["-v"]),
			this.probe(this.config.pdfinfoBin, ["-v"]),
			this.probe(this.config.pdftotextBin, ["-v"]),
			this.probe(this.config.unzipBin, ["-v"]),
		]);
		const loaded = new Map(health.all_models_loaded.map((item) => [item.model_name, item]));
		const byId = new Map(models.map((model) => [model.id, model]));
		const deepModelId = unqualified(this.config.deepModel);
		const records: CapabilityRecord[] = [
			llm("llm.fast", "llm.fast", this.config.fastModel, "pi", "available", "llm.fast", now),
			deepLlm(this.config.deepModel, byId.get(deepModelId), loaded.get(deepModelId), now),
			...CATALOG.map((entry) => catalogRecord(entry, byId.get(entry.modelId), loaded.get(entry.modelId), now)),
			local("presentation.pptx", "presentation.pptx", unzip.available, unzip.reason, "render.pptx", now, ["PptxGenJS native editable text", unzip.version ?? ""]),
			local(
				"presentation.pdf",
				"presentation.pdf",
				office.available && pdftoppm.available && pdfinfo.available && pdftotext.available,
				firstUnavailable([office, pdftoppm, pdfinfo, pdftotext]),
				"render.pptx",
				now,
				[office.version ?? "", pdftoppm.version ?? "", pdfinfo.version ?? "", pdftotext.version ?? ""],
			),
			local("video.compose", "video.compose", false, "Phase 2 not implemented", "render.ffmpeg", now, [ffmpeg.version ?? "", ffprobe.version ?? ""]),
			missing("avatar.render", "avatar.render", "No healthy avatar sidecar is configured", now),
			missing("video.generate", "video.generate", "Lemonade v11 has no video generation endpoint", now),
			missing("publish.local", "publish.local", "Publishing is deferred to Phase 4", now),
			missing("publish.youtube", "publish.youtube", "No YouTube publisher is configured", now),
		];
		const infoRecord: Record<string, unknown> = info;
		const statsRecord: Record<string, unknown> = stats;
		const diskFreeBytes = nestedNumber(statsRecord, "model_storage", "free_bytes") ?? nestedNumber(infoRecord, "model_storage", "free_bytes");
		const resources: ResourceSnapshot = {
			fitPrediction: "unknown",
			...(typeof infoRecord["Physical Memory"] === "string" || typeof infoRecord["Physical Memory"] === "number" ? { totalPhysicalMemory: infoRecord["Physical Memory"] } : {}),
			...(number(statsRecord.memory_gb) !== undefined ? { usedMemoryGb: number(statsRecord.memory_gb)! } : {}),
			...(number(statsRecord.vram_gb) !== undefined ? { vramUsedGb: number(statsRecord.vram_gb)! } : {}),
			...(diskFreeBytes !== undefined ? { diskFreeBytes } : {}),
			loadedModels: [...loaded.keys()],
			backends: models.map((model) => model.recipe).filter((value): value is string => Boolean(value)).filter((value, index, all) => all.indexOf(value) === index),
		};
		this.cached = { records, resources, dialect: this.client.dialect, warnings };
		return this.cached;
	}

	async require(kind: CapabilityKind, modelId?: string, signal?: AbortSignal): Promise<CapabilityRecord> {
		const snapshot = await this.discover(false, signal);
		const record = snapshot.records.find((item) => item.kind === kind && (!modelId || item.modelId === modelId));
		if (!record || record.lifecycle === "missing" || record.lifecycle === "unhealthy") {
			throw new MediaFailure("CAPABILITY_UNAVAILABLE", "capability", record?.reason ?? `Capability unavailable: ${kind}`);
		}
		return record;
	}
}

function catalogRecord(entry: CatalogEntry, model: LemonadeModel | undefined, loaded: { recipe?: string; device?: string } | undefined, now: string): CapabilityRecord {
	const compatible = Boolean(model?.labels.includes(entry.requiredLabel));
	const lifecycle = loaded ? "loaded" : model?.downloaded && compatible ? "downloaded" : model?.downloaded ? "unhealthy" : "missing";
	return {
		id: entry.id,
		kind: entry.kind,
		provider: "lemonade",
		modelId: entry.modelId,
		endpoint: entry.endpoint,
		qualityTier: entry.qualityTier,
		lifecycle,
		...((loaded?.recipe ?? model?.recipe) ? { backend: (loaded?.recipe ?? model?.recipe)! } : {}),
		concurrencyKey: entry.concurrencyKey,
		supportsSeed: entry.supportsSeed,
		supports: model?.labels ?? [],
		downloadBytes: entry.downloadBytes,
		lastCheckedAt: now,
		...(!model ? { reason: "Recipe is not present in Lemonade catalog discovery" } : !compatible ? { reason: `Recipe lacks required label ${entry.requiredLabel}` } : {}),
	};
}

function llm(id: string, kind: "llm.fast" | "llm.deep", modelId: string, provider: "pi", lifecycle: "available" | "loaded", key: string, now: string): CapabilityRecord {
	return { id, kind, provider, modelId, qualityTier: kind === "llm.fast" ? "draft" : "premium", lifecycle, concurrencyKey: key, supportsSeed: false, lastCheckedAt: now };
}

function deepLlm(configuredModelId: string, model: LemonadeModel | undefined, loaded: { recipe?: string; device?: string } | undefined, now: string): CapabilityRecord {
	const lifecycle = loaded ? "loaded" : model?.downloaded ? "downloaded" : "missing";
	return {
		id: "llm.deep",
		kind: "llm.deep",
		provider: "pi",
		modelId: configuredModelId,
		qualityTier: "premium",
		lifecycle,
		...((loaded?.recipe ?? model?.recipe) ? { backend: (loaded?.recipe ?? model?.recipe)! } : {}),
		concurrencyKey: "llm.deep",
		supportsSeed: false,
		lastCheckedAt: now,
		...(!model && !loaded ? { reason: "Configured deep model is absent from Lemonade catalog and health discovery" } : !loaded && !model?.downloaded ? { reason: "Configured deep model is not downloaded" } : {}),
	};
}

function local(id: string, kind: CapabilityKind, available: boolean, reason: string | undefined, key: string, now: string, supports: string[] = []): CapabilityRecord {
	return { id, kind, provider: "local", qualityTier: "standard", lifecycle: available ? "available" : "missing", concurrencyKey: key, supportsSeed: false, supports: supports.filter(Boolean), lastCheckedAt: now, ...(!available ? { reason: reason ?? "Executable missing" } : {}) };
}

function missing(id: string, kind: CapabilityKind, reason: string, now: string): CapabilityRecord {
	return { id, kind, provider: kind.startsWith("publish") ? "sidecar" : "sidecar", qualityTier: "standard", lifecycle: "missing", concurrencyKey: id, supportsSeed: false, lastCheckedAt: now, reason };
}

function unqualified(model: string): string {
	return model.includes("/") ? model.split("/").slice(1).join("/") : model;
}

function number(value: unknown): number | undefined {
	return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function nestedNumber(value: Record<string, unknown>, parent: string, child: string): number | undefined {
	const nested = value[parent];
	if (!nested || typeof nested !== "object" || Array.isArray(nested)) return undefined;
	const candidate = (nested as Record<string, unknown>)[child];
	if (typeof candidate === "number" && Number.isFinite(candidate) && candidate >= 0) return candidate;
	if (typeof candidate === "string" && /^\d+$/.test(candidate)) {
		const parsed = Number(candidate);
		if (Number.isSafeInteger(parsed)) return parsed;
	}
	return undefined;
}

function firstUnavailable(probes: Array<{ available: boolean; reason?: string }>): string | undefined {
	return probes.find((probe) => !probe.available)?.reason;
}
