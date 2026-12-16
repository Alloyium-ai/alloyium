import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, stat, writeFile } from "node:fs/promises";
import * as path from "node:path";
import { deflateSync } from "node:zlib";
import type { CapabilityRegistry } from "./capability-registry.ts";
import type { MediaConfig } from "./config.ts";
import { canonicalJson, sha256, sha256File } from "./idempotency.ts";
import type { LemonadeApi } from "./lemonade-client.ts";
import type { ModelLeaseManager } from "./model-leases.ts";
import type { AssetGenerateRequest, GeneratedAsset } from "./types.ts";
import { MediaFailure } from "./types.ts";

export interface AssetGenerationOutput {
	asset: GeneratedAsset;
	filePath: string;
}

export class ImageAssetProvider {
	constructor(
		private readonly config: MediaConfig,
		private readonly client: LemonadeApi,
		private readonly registry: CapabilityRegistry,
		private readonly leases: ModelLeaseManager,
	) {}

	async generate(runId: string, request: AssetGenerateRequest, outputDirectory: string, signal?: AbortSignal): Promise<AssetGenerationOutput> {
		validateRequest(request);
		const started = Date.now();
		const sourceHashes: string[] = [];
		let bytes: Buffer;
		let modelId: string;
		if (request.kind === "image") {
			modelId = request.model ?? (request.qualityTier === "draft" ? this.config.imageDraftModel : this.config.imageModel);
			if (this.config.fakeProviders) bytes = fixtureVisualPng(request.width ?? 1024, request.height ?? 576, request.seed ?? 42);
			else {
				const capability = await this.registry.require("image.generate", modelId, signal);
				bytes = await this.leases.withLease(runId, modelId, capability.concurrencyKey, signal, () => this.client.generateImage({ model: modelId, prompt: request.prompt!, width: request.width ?? 1024, height: request.height ?? 576, seed: request.seed ?? 42, qualityTier: request.qualityTier ?? "standard" }, signal));
			}
		} else {
			const inputPath = request.inputPaths![0]!;
			const input = await readFile(inputPath);
			imageFormat(input);
			sourceHashes.push(sha256(input));
			modelId = request.model ?? this.config.upscaleModel;
			if (this.config.fakeProviders) bytes = input;
			else {
				const capability = await this.registry.require("image.upscale", modelId, signal);
				bytes = await this.leases.withLease(runId, modelId, capability.concurrencyKey, signal, () => this.client.upscaleImage({ model: modelId, image: input }, signal));
			}
		}
		const format = imageFormat(bytes);
		const hash = sha256(bytes);
		const contentDirectory = path.join(outputDirectory, hash.slice(0, 2));
		await mkdir(contentDirectory, { recursive: true, mode: 0o700 });
		const outputPath = path.join(contentDirectory, `${hash}.${format === "png" ? "png" : "jpg"}`);
		await writeFile(outputPath, bytes, { mode: 0o600, flag: "wx" }).catch(async (error) => {
			if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
			if (await sha256File(outputPath) !== hash) throw new MediaFailure("VALIDATION_FAILED", "asset", "Existing content-addressed image hash mismatch");
		});
		await chmod(outputPath, 0o600);
		const requestHash = sha256(canonicalJson({ ...request, cwd: undefined, inputPaths: sourceHashes }));
		const details = await stat(outputPath);
		return {
			filePath: outputPath,
			asset: {
				assetId: randomUUID(),
				sha256: hash,
				relativePath: path.relative(this.config.workspaceRoot, outputPath),
				mediaType: format === "png" ? "image/png" : "image/jpeg",
				bytes: details.size,
				modelId,
				provider: this.config.fakeProviders ? "fixture" : "lemonade",
				...(request.seed !== undefined ? { seed: request.seed } : {}),
				requestHash,
				...(request.prompt ? { promptHash: sha256(request.prompt) } : {}),
				sourceAssetHashes: sourceHashes,
				role: "content",
				sensitive: false,
				createdAt: new Date().toISOString(),
				generationSeconds: (Date.now() - started) / 1_000,
			},
		};
	}
}

function validateRequest(request: AssetGenerateRequest): void {
	if (request.kind === "image") {
		if (!request.prompt?.trim()) throw new MediaFailure("INVALID_INPUT", "asset", "Image generation requires prompt");
		if (request.inputPaths !== undefined) throw new MediaFailure("INVALID_INPUT", "asset", "Image generation does not accept inputPaths");
		return;
	}
	if (request.inputPaths?.length !== 1) throw new MediaFailure("INVALID_INPUT", "asset", "Upscale requires exactly one input image");
	if (request.prompt !== undefined || request.width !== undefined || request.height !== undefined || request.seed !== undefined) {
		throw new MediaFailure("INVALID_INPUT", "asset", "Upscale accepts exactly one input image and does not accept prompt, dimensions, or seed");
	}
}

function imageFormat(value: Buffer): "png" | "jpeg" {
	const png = value.subarray(0, 8).toString("hex") === "89504e470d0a1a0a";
	const jpeg = value[0] === 0xff && value[1] === 0xd8;
	if (!png && !jpeg) throw new MediaFailure("VALIDATION_FAILED", "asset", "Provider output is not a recognized PNG or JPEG image");
	return png ? "png" : "jpeg";
}

function fixtureVisualPng(width: number, height: number, seed: number): Buffer {
	const boundedWidth = Math.max(32, Math.min(width, 1_280));
	const boundedHeight = Math.max(32, Math.min(height, 720));
	const raw = Buffer.alloc((boundedWidth * 4 + 1) * boundedHeight);
	for (let y = 0; y < boundedHeight; y += 1) {
		const row = y * (boundedWidth * 4 + 1); raw[row] = 0;
		for (let x = 0; x < boundedWidth; x += 1) {
			const offset = row + 1 + x * 4;
			const wave = Math.sin((x + seed) / 70) * 0.5 + Math.cos((y + seed) / 55) * 0.5;
			const pathGlow = Math.abs(y - (boundedHeight * 0.52 + Math.sin(x / 95) * boundedHeight * 0.18)) < boundedHeight * 0.035;
			raw[offset] = pathGlow ? 56 : Math.round(8 + (x / boundedWidth) * 12);
			raw[offset + 1] = pathGlow ? 189 : Math.round(18 + (y / boundedHeight) * 28 + wave * 6);
			raw[offset + 2] = pathGlow ? 248 : Math.round(50 + (x / boundedWidth) * 70 + wave * 12);
			raw[offset + 3] = 255;
		}
	}
	const ihdr = Buffer.alloc(13); ihdr.writeUInt32BE(boundedWidth, 0); ihdr.writeUInt32BE(boundedHeight, 4); ihdr[8] = 8; ihdr[9] = 6;
	return Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), pngChunk("IHDR", ihdr), pngChunk("IDAT", deflateSync(raw, { level: 9 })), pngChunk("IEND", Buffer.alloc(0))]);
}

function pngChunk(type: string, data: Buffer): Buffer { const typeBytes = Buffer.from(type); const length = Buffer.alloc(4); length.writeUInt32BE(data.length); const crc = Buffer.alloc(4); crc.writeUInt32BE(pngChecksum(Buffer.concat([typeBytes, data]))); return Buffer.concat([length, typeBytes, data, crc]); }
function pngChecksum(data: Buffer): number { let value = 0xffffffff; for (const byte of data) { value ^= byte; for (let bit = 0; bit < 8; bit += 1) value = (value >>> 1) ^ ((value & 1) ? 0xedb88320 : 0); } return (value ^ 0xffffffff) >>> 0; }

// Phase 2 implementations must satisfy these interfaces without changing Phase 1 callers.
export interface VideoProvider { compose(): Promise<never>; }
export interface AvatarProvider { render(): Promise<never>; }
