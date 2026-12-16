import { describe, expect, test } from "bun:test";
import { FifoSemaphore, MediaScheduler } from "../../scheduler.ts";
import { fixtureConfig } from "../../testing/fakes.ts";

describe("bounded FIFO media scheduling", () => {
	test("honors FIFO order and never exceeds the cap", async () => {
		const semaphore = new FifoSemaphore(2, "fixture");
		let active = 0;
		let maximum = 0;
		const started: number[] = [];
		let releaseGate!: () => void;
		const gate = new Promise<void>((resolve) => { releaseGate = resolve; });
		const jobs = Array.from({ length: 5 }, (_, index) => semaphore.withPermit(undefined, async () => {
			active += 1;
			maximum = Math.max(maximum, active);
			started.push(index);
			await gate;
			active -= 1;
		}));
		await new Promise((resolve) => setTimeout(resolve, 10));
		expect(started).toEqual([0, 1]);
		releaseGate();
		await Promise.all(jobs);
		expect(started).toEqual([0, 1, 2, 3, 4]);
		expect(maximum).toBe(2);
	});

	test("removes a cancelled queued operation without consuming a permit", async () => {
		const semaphore = new FifoSemaphore(1, "fixture");
		const first = await semaphore.acquire();
		const abort = new AbortController();
		const waiting = semaphore.acquire(abort.signal);
		abort.abort();
		await expect(waiting).rejects.toMatchObject({ code: "CANCELLED" });
		first();
		const final = await semaphore.acquire();
		expect(semaphore.snapshot.active).toBe(1);
		final();
	});

	test("applies independent fast, deep, render, and per-run limits", () => {
		const scheduler = new MediaScheduler(fixtureConfig("/tmp/media-scheduler-test", { MEDIA_FAST_CONCURRENCY: "3", MEDIA_FAST_PER_RUN: "2", MEDIA_DEEP_CONCURRENCY: "1", MEDIA_RENDER_CONCURRENCY: "1" }));
		expect(scheduler.snapshot()).toEqual({ fast: { active: 0, queued: 0, limit: 3 }, deep: { active: 0, queued: 0, limit: 1 }, render: { active: 0, queued: 0, limit: 1 } });
	});

	test("a saturated run cannot hold global permits while waiting on its per-run cap", async () => {
		const scheduler = new MediaScheduler(fixtureConfig("/tmp/media-scheduler-fairness", { MEDIA_FAST_CONCURRENCY: "2", MEDIA_FAST_PER_RUN: "1" }));
		const started: string[] = [];
		let release!: () => void;
		const gate = new Promise<void>((resolve) => { release = resolve; });
		const jobs = [
			scheduler.withAuthor("run-a", "fast", undefined, async () => { started.push("a1"); await gate; }),
			scheduler.withAuthor("run-a", "fast", undefined, async () => { started.push("a2"); await gate; }),
			scheduler.withAuthor("run-b", "fast", undefined, async () => { started.push("b1"); await gate; }),
		];
		await new Promise((resolve) => setTimeout(resolve, 10));
		expect(started).toEqual(["a1", "b1"]);
		release();
		await Promise.all(jobs);
		expect(started).toEqual(["a1", "b1", "a2"]);
	});
});
