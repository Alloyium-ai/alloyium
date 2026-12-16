import type { MediaConfig } from "./config.ts";
import { MediaFailure } from "./types.ts";

interface Waiter {
	readonly resolve: (release: () => void) => void;
	readonly reject: (error: Error) => void;
	readonly signal?: AbortSignal;
	onAbort?: () => void;
}

/** A cancellation-aware FIFO semaphore. A permit is never bypassed by a later waiter. */
export class FifoSemaphore {
	private active = 0;
	private readonly queue: Waiter[] = [];

	constructor(readonly limit: number, private readonly label = "operation") {
		if (!Number.isSafeInteger(limit) || limit < 1) throw new MediaFailure("INVALID_INPUT", "scheduler", `${label} concurrency must be a positive integer`);
	}

	get snapshot(): { active: number; queued: number; limit: number } {
		return { active: this.active, queued: this.queue.length, limit: this.limit };
	}

	async acquire(signal?: AbortSignal): Promise<() => void> {
		if (signal?.aborted) throw cancelled(this.label);
		return new Promise<() => void>((resolve, reject) => {
			const waiter: Waiter = { resolve, reject, ...(signal ? { signal } : {}) };
			if (signal) {
				waiter.onAbort = () => {
					const index = this.queue.indexOf(waiter);
					if (index >= 0) this.queue.splice(index, 1);
					reject(cancelled(this.label));
				};
				signal.addEventListener("abort", waiter.onAbort, { once: true });
			}
			this.queue.push(waiter);
			this.drain();
		});
	}

	async withPermit<T>(signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
		const release = await this.acquire(signal);
		try {
			if (signal?.aborted) throw cancelled(this.label);
			return await operation();
		} finally {
			release();
		}
	}

	private drain(): void {
		while (this.active < this.limit && this.queue.length) {
			const waiter = this.queue.shift()!;
			if (waiter.signal?.aborted) {
				waiter.reject(cancelled(this.label));
				continue;
			}
			if (waiter.signal && waiter.onAbort) waiter.signal.removeEventListener("abort", waiter.onAbort);
			this.active += 1;
			let released = false;
			waiter.resolve(() => {
				if (released) return;
				released = true;
				this.active -= 1;
				this.drain();
			});
		}
	}
}

export class MediaScheduler {
	private readonly fast: FifoSemaphore;
	private readonly deep: FifoSemaphore;
	private readonly render: FifoSemaphore;
	private readonly perRun = new Map<string, FifoSemaphore>();

	constructor(private readonly config: Pick<MediaConfig, "fastConcurrency" | "fastPerRun" | "deepConcurrency" | "renderConcurrency">) {
		this.fast = new FifoSemaphore(config.fastConcurrency, "fast author");
		this.deep = new FifoSemaphore(config.deepConcurrency, "deep author/reviewer");
		this.render = new FifoSemaphore(config.renderConcurrency, "render");
	}

	async withAuthor<T>(runId: string, tier: "fast" | "deep", signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
		const global = tier === "fast" ? this.fast : this.deep;
		const perRun = this.perRun.get(runId) ?? new FifoSemaphore(this.config.fastPerRun, `run ${runId}`);
		this.perRun.set(runId, perRun);
		// Take the run-local permit first so one run cannot occupy global permits
		// while its excess work is merely waiting on its own cap.
		return perRun.withPermit(signal, () => global.withPermit(signal, operation));
	}

	withReviewer<T>(runId: string, signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
		return this.withAuthor(runId, "deep", signal, operation);
	}

	withRender<T>(signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
		return this.render.withPermit(signal, operation);
	}

	snapshot(): Record<string, { active: number; queued: number; limit: number }> {
		return { fast: this.fast.snapshot, deep: this.deep.snapshot, render: this.render.snapshot };
	}
}

function cancelled(label: string): MediaFailure {
	return new MediaFailure("CANCELLED", "scheduler", `Cancelled while waiting for ${label}`, true);
}
