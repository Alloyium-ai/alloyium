import { describe, expect, test } from "bun:test";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import { CommandRunner, type SpawnedProcess } from "../../commands.ts";

describe("typed command capture", () => {
	test("counts observed and retained bytes without marker inference", async () => {
		const runner = new CommandRunner(() => fixtureProcess("abcdefghij", "error-output"));
		const result = await runner.run("fixture", [], { timeoutMs: 1_000, maxBytes: 5 });
		expect(result.stdoutBytes).toBe(10);
		expect(result.stdoutCapturedBytes).toBe(5);
		expect(result.stdoutTruncated).toBeTrue();
		expect(result.stderrBytes).toBe(12);
		expect(result.stderrCapturedBytes).toBe(5);
		expect(result.stderrTruncated).toBeTrue();
		expect(result.stdout).toContain("[truncated]");
	});

	test("filters cumulative Pi updates before the semantic cap while retaining raw counts", async () => {
		const update = `${JSON.stringify({ type: "message_update", message: { role: "assistant", content: [{ type: "text", text: "x".repeat(120) }] } })}\n`;
		const terminal = `${JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "{\"ok\":true}" }] } })}\n`;
		const raw = `${update}${update}not-json\n${terminal}`;
		const runner = new CommandRunner(() => fixtureProcess(raw, ""));
		const result = await runner.run("pi", [], { timeoutMs: 1_000, maxBytes: 200, stdoutJsonlEventTypes: ["message_end", "turn_end"] });
		expect(result.stdoutBytes).toBe(Buffer.byteLength(raw));
		expect(result.stdoutCapturedBytes).toBe(Buffer.byteLength(terminal));
		expect(result.stdoutFilteredBytes).toBe(Buffer.byteLength(raw) - Buffer.byteLength(terminal));
		expect(result.stdoutTruncated).toBeFalse();
		expect(result.stdout).toBe(terminal);
		expect(result.stdoutTotalLines).toBe(4);
		expect(result.stdoutValidJsonlLines).toBe(1);
		expect(result.stdoutInvalidJsonlLines).toBe(1);
		expect(result.stdoutRetainedCapacityBytes).toBe(200);
		expect(result.stdoutLineBufferCapacityBytes).toBe(200);
	});

	test("a 50 MiB raw single chunk retains only the fixed cap", async () => {
		const huge = Buffer.alloc(50 * 1024 * 1024, 0x61);
		const runner = new CommandRunner(() => fixtureProcess(huge, ""));
		const result = await runner.run("fixture", [], { timeoutMs: 5_000, maxBytes: 1_024 });
		expect(result.stdoutBytes).toBe(huge.length);
		expect(result.stdoutCapturedBytes).toBe(1_024);
		expect(result.stdoutRetainedCapacityBytes).toBe(1_024);
		expect(result.stdoutTruncated).toBeTrue();
		expect(result.stdoutSha256).toMatch(/^[0-9a-f]{64}$/);
	});

	test("a 50 MiB JSONL single chunk is scanned with fixed retained and line buffers", async () => {
		const huge = Buffer.alloc(50 * 1024 * 1024, 0x78);
		Buffer.from('{"type":"message_update","message":"').copy(huge, 0);
		huge[huge.length - 1] = 0x0a;
		const runner = new CommandRunner(() => fixtureProcess(huge, ""));
		const result = await runner.run("pi", [], { timeoutMs: 5_000, maxBytes: 1_024, stdoutJsonlEventTypes: ["message_end", "turn_end"] });
		expect(result.stdoutBytes).toBe(huge.length);
		expect(result.stdoutCapturedBytes).toBe(0);
		expect(result.stdoutRetainedCapacityBytes).toBe(1_024);
		expect(result.stdoutLineBufferCapacityBytes).toBe(1_024);
		expect(result.stdoutTotalLines).toBe(1);
		expect(result.stdoutInvalidJsonlLines).toBe(0);
		expect(result.stdoutTruncated).toBeFalse();
	});

	test("an oversized selected terminal event fails the semantic cap", async () => {
		const terminal = `${JSON.stringify({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "x".repeat(4_096) }] } })}\n`;
		const runner = new CommandRunner(() => fixtureProcess(terminal, ""));
		const result = await runner.run("pi", [], { timeoutMs: 1_000, maxBytes: 1_024, stdoutJsonlEventTypes: ["message_end", "turn_end"] });
		expect(result.stdoutCapturedBytes).toBe(0);
		expect(result.stdoutTruncated).toBeTrue();
		expect(result.stdoutInvalidJsonlLines).toBe(1);
	});

	test("crosses onSpawn only after a successful process spawn event", async () => {
		let invoked = 0;
		const runner = new CommandRunner(() => failedSpawnProcess());
		await expect(runner.run("missing", [], { timeoutMs: 1_000, onSpawn: () => { invoked += 1; } })).rejects.toMatchObject({ code: "CAPABILITY_UNAVAILABLE" });
		expect(invoked).toBe(0);
	});

	for (const hookKind of ["sync throw", "async rejection"] as const) {
		test(`cleans up and settles once after onSpawn ${hookKind}`, async () => {
			const fixture = hookFailureProcess();
			const signal = countingAbortSignal();
			let hookCalls = 0;
			let rejectionCallbacks = 0;
			const runner = new CommandRunner(() => fixture.child, 5);
			const hookError = new Error(`hook ${hookKind}`);
			const promise = runner.run("fixture", [], {
				timeoutMs: 60_000,
				signal: signal.value,
				onSpawn: hookKind === "sync throw"
					? () => { hookCalls += 1; throw hookError; }
					: async () => { hookCalls += 1; await Promise.resolve(); throw hookError; },
			}).catch((error) => { rejectionCallbacks += 1; throw error; });
			await expect(promise).rejects.toBe(hookError);
			fixture.events.emit("close", 0);
			fixture.events.emit("spawn");
			await new Promise((resolve) => setTimeout(resolve, 20));
			expect(hookCalls).toBe(1);
			expect(rejectionCallbacks).toBe(1);
			expect(fixture.killSignals).toEqual(["SIGTERM", "SIGKILL"]);
			expect(fixture.events.listenerCount("spawn")).toBe(0);
			expect(fixture.events.listenerCount("error")).toBe(0);
			expect(fixture.events.listenerCount("close")).toBe(0);
			expect(fixture.stdout.listenerCount("data")).toBe(0);
			expect(fixture.stderr.listenerCount("data")).toBe(0);
			expect(signal.listeners()).toBe(0);
		}, 1_000);
	}
});

function fixtureProcess(stdoutText: string | Buffer, stderrText: string | Buffer): SpawnedProcess {
	const events = new EventEmitter();
	const stdout = new PassThrough();
	const stderr = new PassThrough();
	const child = events as EventEmitter & SpawnedProcess;
	child.pid = process.pid;
	child.stdout = stdout;
	child.stderr = stderr;
	child.kill = () => true;
	queueMicrotask(() => {
		events.emit("spawn");
		stdout.end(stdoutText);
		stderr.end(stderrText);
		queueMicrotask(() => events.emit("close", 0));
	});
	return child;
}

function failedSpawnProcess(): SpawnedProcess {
	const events = new EventEmitter();
	const child = events as EventEmitter & SpawnedProcess;
	child.stdout = new PassThrough();
	child.stderr = new PassThrough();
	child.kill = () => true;
	queueMicrotask(() => {
		const error = Object.assign(new Error("missing"), { code: "ENOENT" });
		events.emit("error", error);
		events.emit("close", null);
	});
	return child;
}

function hookFailureProcess(): { child: SpawnedProcess; events: EventEmitter; stdout: PassThrough; stderr: PassThrough; killSignals: NodeJS.Signals[] } {
	const events = new EventEmitter();
	const stdout = new PassThrough();
	const stderr = new PassThrough();
	const killSignals: NodeJS.Signals[] = [];
	const child = events as EventEmitter & SpawnedProcess;
	child.stdout = stdout;
	child.stderr = stderr;
	child.kill = (signal) => { if (signal) killSignals.push(signal); return true; };
	queueMicrotask(() => events.emit("spawn"));
	return { child, events, stdout, stderr, killSignals };
}

function countingAbortSignal(): { value: AbortSignal; listeners: () => number } {
	let count = 0;
	const listeners = new Set<EventListenerOrEventListenerObject>();
	const value = {
		aborted: false,
		addEventListener: (_type: string, listener: EventListenerOrEventListenerObject) => { listeners.add(listener); count = listeners.size; },
		removeEventListener: (_type: string, listener: EventListenerOrEventListenerObject) => { listeners.delete(listener); count = listeners.size; },
	} as unknown as AbortSignal;
	return { value, listeners: () => count };
}
