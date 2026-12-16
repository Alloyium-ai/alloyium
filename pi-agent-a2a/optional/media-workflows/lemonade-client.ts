import type { MediaConfig } from "./config.ts";
import { MediaFailure } from "./types.ts";

export interface LemonadeModel {
	id: string;
	downloaded: boolean;
	recipe?: string;
	labels: string[];
}

export interface LoadedModel {
	model_name: string;
	type?: string;
	pinned?: boolean;
	recipe?: string;
	device?: string;
}

export interface LemonadeHealth {
	status: string;
	version?: string;
	model_loaded?: string;
	all_models_loaded: LoadedModel[];
}

export interface LemonadeApi {
	readonly dialect: "/v1" | "/api/v1";
	health(signal?: AbortSignal): Promise<LemonadeHealth>;
	models(showAll: boolean, signal?: AbortSignal): Promise<LemonadeModel[]>;
	systemInfo(signal?: AbortSignal): Promise<Record<string, unknown>>;
	systemStats(signal?: AbortSignal): Promise<Record<string, unknown>>;
	loadModel(modelId: string, signal?: AbortSignal): Promise<void>;
	unloadModel(modelId: string, signal?: AbortSignal): Promise<void>;
	pullModel(modelId: string, signal?: AbortSignal): Promise<void>;
	generateImage(request: ImageGenerationRequest, signal?: AbortSignal): Promise<Buffer>;
	upscaleImage(request: UpscaleRequest, signal?: AbortSignal): Promise<Buffer>;
}

export interface ImageGenerationRequest {
	model: string;
	prompt: string;
	width: number;
	height: number;
	seed: number;
	qualityTier: "draft" | "standard" | "premium";
}

export interface UpscaleRequest {
	model: string;
	image: Buffer;
}

type FetchLike = typeof fetch;

export class LemonadeClient implements LemonadeApi {
	dialect: "/v1" | "/api/v1" = "/v1";
	private dialectResolved = false;
	private dialectResolution: Promise<unknown> | undefined;

	constructor(private readonly config: MediaConfig, private readonly fetchImpl: FetchLike = fetch) {}

	async health(signal?: AbortSignal): Promise<LemonadeHealth> {
		const value = this.dialectResolved
			? await this.json("GET", "/health", undefined, signal)
			: await this.resolveDialect(signal);
		if (!record(value)) throw bad("Invalid health response");
		return {
			status: typeof value.status === "string" ? value.status : "unknown",
			...(typeof value.version === "string" ? { version: value.version } : {}),
			...(typeof value.model_loaded === "string" ? { model_loaded: value.model_loaded } : {}),
			all_models_loaded: Array.isArray(value.all_models_loaded)
				? value.all_models_loaded.filter(record).map((item) => ({
					model_name: String(item.model_name ?? ""),
					...(typeof item.type === "string" ? { type: item.type } : {}),
					...(typeof item.pinned === "boolean" ? { pinned: item.pinned } : {}),
					...(typeof item.recipe === "string" ? { recipe: item.recipe } : {}),
					...(typeof item.device === "string" ? { device: item.device } : {}),
				}))
				: [],
		};
	}

	async models(showAll: boolean, signal?: AbortSignal): Promise<LemonadeModel[]> {
		const value = await this.json("GET", `/models${showAll ? "?show_all=true" : ""}`, undefined, signal);
		if (!record(value) || !Array.isArray(value.data)) throw bad("Invalid models response");
		return value.data.filter(record).map((item) => ({
			id: String(item.id ?? ""),
			downloaded: item.downloaded === true,
			...(typeof item.recipe === "string" ? { recipe: item.recipe } : {}),
			labels: Array.isArray(item.labels) ? item.labels.filter((label): label is string => typeof label === "string") : [],
		}));
	}

	systemInfo(signal?: AbortSignal): Promise<Record<string, unknown>> {
		return this.json("GET", "/system-info", undefined, signal).then(expectRecord);
	}

	systemStats(signal?: AbortSignal): Promise<Record<string, unknown>> {
		return this.json("GET", "/system-stats", undefined, signal).then(expectRecord);
	}

	async loadModel(modelId: string, signal?: AbortSignal): Promise<void> {
		assertSpecificModelId(modelId);
		await this.json("POST", "/load", { model_name: modelId }, signal, this.config.modelLoadTimeoutMs);
	}

	async unloadModel(modelId: string, signal?: AbortSignal): Promise<void> {
		assertSpecificModelId(modelId);
		await this.json("POST", "/unload", { model_name: modelId }, signal, this.config.modelLoadTimeoutMs);
	}

	async pullModel(modelId: string, signal?: AbortSignal): Promise<void> {
		assertSpecificModelId(modelId);
		await this.json("POST", "/pull", { model_name: modelId, stream: false }, signal, this.config.modelLoadTimeoutMs);
	}

	async generateImage(request: ImageGenerationRequest, signal?: AbortSignal): Promise<Buffer> {
		const steps = request.qualityTier === "draft" ? 4 : request.qualityTier === "standard" ? 12 : 20;
		const value = await this.json(
			"POST",
			"/images/generations",
			{
				model: request.model,
				prompt: request.prompt,
				size: `${request.width}x${request.height}`,
				n: 1,
				response_format: "b64_json",
				steps,
				seed: request.seed,
			},
			signal,
		);
		return decodeImageResponse(value, this.config.maxResponseBytes);
	}

	async upscaleImage(request: UpscaleRequest, signal?: AbortSignal): Promise<Buffer> {
		const value = await this.json(
			"POST",
			"/images/upscale",
			{ model: request.model, image: request.image.toString("base64") },
			signal,
		);
		return decodeImageResponse(value, this.config.maxResponseBytes);
	}

	private async json(method: "GET" | "POST", suffix: string, body?: unknown, signal?: AbortSignal, timeoutMs = this.config.providerTimeoutMs): Promise<unknown> {
		await this.resolveDialect(signal);
		return this.requestJson(this.dialect, method, suffix, body, signal, timeoutMs, false);
	}

	private resolveDialect(signal?: AbortSignal): Promise<unknown> {
		if (this.dialectResolved) return Promise.resolve(undefined);
		if (!this.dialectResolution) {
			this.dialectResolution = this.requestJson("/v1", "GET", "/health", undefined, signal, this.config.providerTimeoutMs, true)
				.then((value) => {
					this.dialectResolved = true;
					return value;
				})
				.catch((error) => {
					this.dialect = "/v1";
					throw error;
				})
				.finally(() => {
					this.dialectResolution = undefined;
				});
		}
		return this.dialectResolution;
	}

	private async requestJson(
		initialDialect: "/v1" | "/api/v1",
		method: "GET" | "POST",
		suffix: string,
		body: unknown,
		signal: AbortSignal | undefined,
		timeoutMs: number,
		allowHealthDialectFallback: boolean,
	): Promise<unknown> {
		let lastError: unknown;
		let requestDialect = initialDialect;
		for (let attempt = 0; attempt < 3; attempt += 1) {
			if (signal?.aborted) throw new MediaFailure("CANCELLED", "provider", "Provider request cancelled");
			const controller = new AbortController();
			const timer = setTimeout(() => controller.abort(), timeoutMs);
			const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
			try {
				let response = await this.fetchImpl(`${this.config.lemonadeBaseUrl}${requestDialect}${suffix}`, {
					method,
					headers: this.headers(),
					...(body !== undefined ? { body: JSON.stringify(body) } : {}),
					signal: combined,
				});
				if (response.status === 404 && allowHealthDialectFallback && suffix === "/health" && requestDialect === "/v1") {
					requestDialect = "/api/v1";
					this.dialect = requestDialect;
					response = await this.fetchImpl(`${this.config.lemonadeBaseUrl}${requestDialect}${suffix}`, {
						method,
						headers: this.headers(),
						...(body !== undefined ? { body: JSON.stringify(body) } : {}),
						signal: combined,
					});
				}
				if (response.ok) {
					if (allowHealthDialectFallback) this.dialect = requestDialect;
					return await response.json();
				}
				const summary = (await response.text()).slice(0, 512);
				if (suffix === "/load" && response.status >= 500 && /(?:out of memory|\boom\b|allocat|resource exhausted)/i.test(summary)) {
					throw new MediaFailure("RESOURCE_EXHAUSTED", "provider", `Lemonade load allocation failure: ${summary}`);
				}
				if (response.status === 429 || response.status >= 500) {
					lastError = new MediaFailure(response.status === 429 ? "PROVIDER_RATE_LIMITED" : "PROVIDER_BAD_RESPONSE", "provider", `Lemonade returned HTTP ${response.status}: ${summary}`, true);
				} else {
					throw new MediaFailure("PROVIDER_BAD_RESPONSE", "provider", `Lemonade returned HTTP ${response.status}: ${summary}`);
				}
			} catch (error) {
				if (signal?.aborted) throw new MediaFailure("CANCELLED", "provider", "Provider request cancelled");
				if (controller.signal.aborted) lastError = new MediaFailure("PROVIDER_TIMEOUT", "provider", "Lemonade request timed out", true);
				else if (error instanceof MediaFailure && !error.retryable) throw error;
				else lastError = error;
			} finally {
				clearTimeout(timer);
			}
			if (attempt < 2) await abortableDelay(50 * 2 ** attempt, signal);
		}
		if (lastError instanceof MediaFailure) throw lastError;
		throw new MediaFailure("PROVIDER_BAD_RESPONSE", "provider", "Lemonade request failed", true, String(lastError));
	}

	private headers(): Record<string, string> {
		return {
			"content-type": "application/json",
			...(this.config.lemonadeApiKey ? { authorization: `Bearer ${this.config.lemonadeApiKey}` } : {}),
		};
	}
}

function decodeImageResponse(value: unknown, maxBytes: number): Buffer {
	if (!record(value) || !Array.isArray(value.data) || !record(value.data[0]) || typeof value.data[0].b64_json !== "string") {
		throw bad("Image response did not contain data[0].b64_json");
	}
	const encoded = value.data[0].b64_json;
	if (encoded.length > Math.ceil(maxBytes * 4 / 3) + 8) throw bad("Encoded image exceeds configured response bound");
	const decoded = Buffer.from(encoded, "base64");
	if (decoded.length === 0 || decoded.length > maxBytes) throw bad("Decoded image exceeds configured response bound");
	return decoded;
}

function record(value: unknown): value is Record<string, unknown> {
	return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function expectRecord(value: unknown): Record<string, unknown> {
	if (!record(value)) throw bad("Expected an object response");
	return value;
}

function bad(message: string): MediaFailure {
	return new MediaFailure("PROVIDER_BAD_RESPONSE", "provider", message);
}

function assertSpecificModelId(modelId: string): void {
	if (!modelId || modelId.trim() !== modelId || /[\u0000-\u001f\u007f]/.test(modelId)) {
		throw new MediaFailure("INVALID_INPUT", "model", "A specific model ID is required for lifecycle operations");
	}
}

function abortableDelay(ms: number, signal?: AbortSignal): Promise<void> {
	return new Promise((resolve, reject) => {
		const timer = setTimeout(resolve, ms);
		signal?.addEventListener("abort", () => {
			clearTimeout(timer);
			reject(new MediaFailure("CANCELLED", "provider", "Provider retry cancelled"));
		}, { once: true });
	});
}
