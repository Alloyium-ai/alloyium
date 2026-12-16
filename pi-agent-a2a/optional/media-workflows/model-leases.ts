import type { MediaConfig } from "./config.ts";
import type { LemonadeApi, LoadedModel } from "./lemonade-client.ts";
import type { MediaPolicy } from "./policy.ts";
import { MediaFailure } from "./types.ts";

type Release = () => void;

class FifoSemaphore {
	private active = 0;
	private queue: Array<{ resolve: (release: Release) => void; reject: (error: Error) => void; signal?: AbortSignal; abort?: () => void }> = [];
	constructor(private readonly cap: number) {}
	acquire(signal?: AbortSignal): Promise<Release> {
		if (signal?.aborted) return Promise.reject(new MediaFailure("CANCELLED", "lease", "Lease acquisition cancelled"));
		if (this.active < this.cap && this.queue.length === 0) {
			this.active += 1;
			return Promise.resolve(this.release());
		}
		return new Promise((resolve, reject) => {
			const item: (typeof this.queue)[number] = { resolve, reject, ...(signal ? { signal } : {}) };
			item.abort = () => {
				const index = this.queue.indexOf(item);
				if (index >= 0) this.queue.splice(index, 1);
				reject(new MediaFailure("CANCELLED", "lease", "Lease acquisition cancelled"));
			};
			signal?.addEventListener("abort", item.abort, { once: true });
			this.queue.push(item);
		});
	}
	private release(): Release {
		let released = false;
		return () => {
			if (released) return;
			released = true;
			this.active -= 1;
			while (this.active < this.cap && this.queue.length) {
				const next = this.queue.shift()!;
				if (next.abort && next.signal) next.signal.removeEventListener("abort", next.abort);
				if (next.signal?.aborted) continue;
				this.active += 1;
				next.resolve(this.release());
				break;
			}
		};
	}
}

export interface LeaseSnapshot {
	baseline: string[];
	owned: string[];
	references: Record<string, number>;
}

export class ModelLeaseManager {
	private baseline?: Set<string>;
	private readonly owned = new Set<string>();
	private readonly references = new Map<string, number>();
	private readonly semaphores: Record<string, FifoSemaphore>;

	constructor(private readonly config: MediaConfig, private readonly client: LemonadeApi, private readonly policy: MediaPolicy) {
		this.semaphores = {
			"lemonade.media.gpu": new FifoSemaphore(config.gpuConcurrency),
			"lemonade.audio.cpu": new FifoSemaphore(1),
		};
	}

	async initialize(signal?: AbortSignal): Promise<void> {
		if (this.baseline) return;
		const health = await this.client.health(signal);
		this.baseline = new Set(health.all_models_loaded.map((item) => item.model_name));
	}

	async withLease<T>(runId: string, modelId: string, concurrencyKey: string, signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
		await this.initialize(signal);
		const semaphore = this.semaphores[concurrencyKey] ?? (this.semaphores[concurrencyKey] = new FifoSemaphore(1));
		const releaseSemaphore = await semaphore.acquire(signal);
		try {
			await this.ensureLoaded(runId, modelId, signal);
			this.references.set(modelId, (this.references.get(modelId) ?? 0) + 1);
			try {
				return await operation();
			} finally {
				this.references.set(modelId, Math.max(0, (this.references.get(modelId) ?? 1) - 1));
				await this.releaseOwned(runId, modelId, signal);
			}
		} finally {
			releaseSemaphore();
		}
	}

	snapshot(): LeaseSnapshot {
		return { baseline: [...(this.baseline ?? [])], owned: [...this.owned], references: Object.fromEntries(this.references) };
	}

	private async ensureLoaded(runId: string, modelId: string, signal?: AbortSignal): Promise<void> {
		const health = await this.client.health(signal);
		if (health.all_models_loaded.some((item) => item.model_name === modelId)) return;
		const models = await this.client.models(true, signal);
		const model = models.find((item) => item.id === modelId);
		if (!model?.downloaded) {
			if (!this.config.allowModelPull) throw new MediaFailure("MODEL_NOT_INSTALLED", "lease", `Model is not downloaded: ${modelId}`);
			await this.client.pullModel(modelId, signal);
		}
		const decision = await this.policy.decide("load_model", { runId, mode: this.config.mode, provider: "lemonade" });
		if (!decision.allow) throw new MediaFailure("CAPABILITY_UNAVAILABLE", "lease", `Model load denied: ${decision.reason}`);
		let confirmed: LoadedModel;
		try {
			confirmed = await this.loadAndConfirm(modelId, signal);
		} catch (error) {
			if (!/oom|out of memory|allocat|resource/i.test(error instanceof Error ? error.message : String(error))) {
				throw new MediaFailure("MODEL_LOAD_FAILED", "lease", `Failed to load ${modelId}`, false, String(error));
			}
			await this.evictOwnedIdle(runId, signal);
			try {
				confirmed = await this.loadAndConfirm(modelId, signal);
			} catch (retryError) {
				throw new MediaFailure("RESOURCE_EXHAUSTED", "lease", `Unable to load ${modelId} after one owned-model eviction retry`, false, String(retryError));
			}
		}
		if (!this.baseline?.has(modelId) && confirmed.pinned !== true) this.owned.add(modelId);
	}

	private async releaseOwned(runId: string, modelId: string, signal?: AbortSignal): Promise<void> {
		if (!this.config.unloadOwnedMedia || !this.owned.has(modelId) || (this.references.get(modelId) ?? 0) > 0) return;
		const health = await this.client.health(signal);
		const loaded = health.all_models_loaded.find((item) => item.model_name === modelId);
		if (!loaded || loaded.pinned === true || this.baseline?.has(modelId)) {
			this.owned.delete(modelId);
			return;
		}
		const decision = await this.policy.decide("unload_owned_model", { runId, mode: this.config.mode, provider: "lemonade" });
		if (!decision.allow) return;
		const deadline = Date.now() + this.config.modelLoadTimeoutMs;
		await this.client.unloadModel(modelId, signal);
		await this.waitForModelState(modelId, false, signal, deadline);
		this.owned.delete(modelId);
	}

	private async evictOwnedIdle(runId: string, signal?: AbortSignal): Promise<void> {
		for (const modelId of [...this.owned]) {
			if ((this.references.get(modelId) ?? 0) === 0) await this.releaseOwned(runId, modelId, signal);
		}
	}

	private async loadAndConfirm(modelId: string, signal?: AbortSignal): Promise<LoadedModel> {
		const deadline = Date.now() + this.config.modelLoadTimeoutMs;
		await this.client.loadModel(modelId, signal);
		const loaded = await this.waitForModelState(modelId, true, signal, deadline);
		if (!loaded) throw new MediaFailure("MODEL_LOAD_FAILED", "lease", `Lemonade did not confirm loaded model ${modelId}`);
		return loaded;
	}

	private async waitForModelState(modelId: string, expectedLoaded: true, signal: AbortSignal | undefined, deadline: number): Promise<LoadedModel>;
	private async waitForModelState(modelId: string, expectedLoaded: false, signal: AbortSignal | undefined, deadline: number): Promise<undefined>;
	private async waitForModelState(modelId: string, expectedLoaded: boolean, signal: AbortSignal | undefined, deadline: number): Promise<LoadedModel | undefined> {
		while (true) {
			if (signal?.aborted) throw new MediaFailure("CANCELLED", "lease", "Model lifecycle confirmation cancelled");
			if (Date.now() >= deadline) {
				throw new MediaFailure("MODEL_LOAD_FAILED", "lease", `Timed out confirming ${expectedLoaded ? "load" : "unload"} for ${modelId}`, true);
			}
			const health = await this.client.health(signal);
			const loaded = health.all_models_loaded.find((item) => item.model_name === modelId);
			if ((expectedLoaded ? Boolean(loaded) : !loaded) && Date.now() <= deadline) return loaded;
			const remaining = deadline - Date.now();
			if (remaining <= 0) {
				throw new MediaFailure("MODEL_LOAD_FAILED", "lease", `Timed out confirming ${expectedLoaded ? "load" : "unload"} for ${modelId}`, true);
			}
			await abortableDelay(Math.min(25, remaining), signal);
		}
	}
}

function abortableDelay(ms: number, signal?: AbortSignal): Promise<void> {
	return new Promise((resolve, reject) => {
		if (signal?.aborted) {
			reject(new MediaFailure("CANCELLED", "lease", "Model lifecycle confirmation cancelled"));
			return;
		}
		const abort = () => {
			clearTimeout(timer);
			reject(new MediaFailure("CANCELLED", "lease", "Model lifecycle confirmation cancelled"));
		};
		const timer = setTimeout(() => {
			signal?.removeEventListener("abort", abort);
			resolve();
		}, ms);
		signal?.addEventListener("abort", abort, { once: true });
	});
}
