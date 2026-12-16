import { spawn as nodeSpawn } from "node:child_process";
import { createHash, type Hash } from "node:crypto";
import type { Readable } from "node:stream";
import { MediaFailure } from "./types.ts";

const CAP = 64 * 1024;

export interface CommandResult {
	executable: string;
	args: string[];
	exitCode: number | null;
	stdout: string;
	stderr: string;
	durationMs: number;
	timedOut: boolean;
	stdoutBytes: number;
	stdoutCapturedBytes: number;
	stdoutTruncated: boolean;
	stderrBytes: number;
	stderrCapturedBytes: number;
	stderrTruncated: boolean;
	stdoutSha256?: string;
	stderrSha256?: string;
	stdoutFilteredBytes?: number;
	stdoutTotalLines?: number;
	stdoutValidJsonlLines?: number;
	stdoutInvalidJsonlLines?: number;
	stdoutRetainedCapacityBytes?: number;
	stdoutLineBufferCapacityBytes?: number;
}

export interface SpawnedProcess {
	pid?: number;
	stdout: Readable | null;
	stderr: Readable | null;
	kill(signal?: NodeJS.Signals): boolean;
	on(event: "spawn", listener: () => void): this;
	on(event: "error", listener: (error: NodeJS.ErrnoException) => void): this;
	on(event: "close", listener: (code: number | null) => void): this;
	removeListener(event: "spawn", listener: () => void): this;
	removeListener(event: "error", listener: (error: NodeJS.ErrnoException) => void): this;
	removeListener(event: "close", listener: (code: number | null) => void): this;
}

export type SpawnFn = (executable: string, args: readonly string[], options: { cwd?: string; env: NodeJS.ProcessEnv; shell: false; detached: boolean; stdio: ["ignore", "pipe", "pipe"] }) => SpawnedProcess;

export class CommandRunner {
	constructor(private readonly spawn: SpawnFn = nodeSpawn as unknown as SpawnFn, private readonly killGraceMs = 5_000) {}

	run(executable: string, args: readonly string[], options: { cwd?: string; timeoutMs: number; signal?: AbortSignal; maxBytes?: number; stdoutJsonlEventTypes?: readonly string[]; onSpawn?: () => void | Promise<void> }): Promise<CommandResult> {
		return new Promise((resolve, reject) => {
			const started = Date.now();
			let child: SpawnedProcess;
			try {
				child = this.spawn(executable, args, {
					...(options.cwd ? { cwd: options.cwd } : {}),
					// Child processes must never attach as the parent fleet identity.
					env: Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith("A2A_"))),
					shell: false,
					detached: process.platform !== "win32",
					stdio: ["ignore", "pipe", "pipe"],
				});
			} catch (error) {
				reject(new MediaFailure("CAPABILITY_UNAVAILABLE", "command", `Executable unavailable: ${executable}`, false, String(error)));
				return;
			}
			const stdout = options.stdoutJsonlEventTypes ? new JsonlEventCapture(options.maxBytes ?? CAP, options.stdoutJsonlEventTypes) : new Capture(options.maxBytes ?? CAP);
			const stderr = new Capture(Math.min(options.maxBytes ?? CAP, CAP));
			let settled = false;
			let timedOut = false;
			let spawned = false;
			let spawnHookFinished = false;
			let closed = false;
			let closeCode: number | null = null;
			let killTimer: ReturnType<typeof setTimeout> | undefined;
			let providerTimer: ReturnType<typeof setTimeout> | undefined;
			const onStdout = (chunk: Buffer | string): void => stdout.add(chunk);
			const onStderr = (chunk: Buffer | string): void => stderr.add(chunk);
			child.stdout?.on("data", onStdout);
			child.stderr?.on("data", onStderr);
			const cleanup = (): void => {
				if (providerTimer) clearTimeout(providerTimer);
				if (killTimer) clearTimeout(killTimer);
				options.signal?.removeEventListener("abort", onAbort);
				child.stdout?.removeListener("data", onStdout);
				child.stderr?.removeListener("data", onStderr);
				child.removeListener("spawn", onSpawnEvent);
				child.removeListener("error", onChildError);
				child.removeListener("close", onClose);
			};
			const rejectOnce = (error: unknown, terminateChild = false): void => {
				if (settled) return;
				settled = true;
				if (terminateChild) {
					killProcess(child, "SIGTERM");
					killProcess(child, "SIGKILL");
				}
				cleanup();
				reject(error);
			};
			const terminate = (): void => {
				if (settled) return;
				killProcess(child, "SIGTERM");
				if (killTimer) clearTimeout(killTimer);
				killTimer = setTimeout(() => !settled && killProcess(child, "SIGKILL"), this.killGraceMs);
			};
			const finish = (exitCode: number | null): void => {
				if (settled) return;
				settled = true;
				if (options.signal?.aborted) {
					cleanup();
					reject(new MediaFailure("CANCELLED", "command", "Command cancelled"));
					return;
				}
				stdout.finish();
				stderr.finish();
				const result: CommandResult = {
					executable, args: [...args], exitCode, stdout: stdout.text(), stderr: stderr.text(), durationMs: Date.now() - started, timedOut,
					stdoutBytes: stdout.totalBytes, stdoutCapturedBytes: stdout.capturedBytes, stdoutTruncated: stdout.isTruncated,
					stderrBytes: stderr.totalBytes, stderrCapturedBytes: stderr.capturedBytes, stderrTruncated: stderr.isTruncated,
					stdoutSha256: stdout.sha256(), stderrSha256: stderr.sha256(),
					stdoutRetainedCapacityBytes: stdout.retainedCapacityBytes,
					...(stdout instanceof JsonlEventCapture ? {
						stdoutFilteredBytes: stdout.filteredBytes, stdoutTotalLines: stdout.totalLines,
						stdoutValidJsonlLines: stdout.validJsonlLines, stdoutInvalidJsonlLines: stdout.invalidJsonlLines,
						stdoutLineBufferCapacityBytes: stdout.lineBufferCapacityBytes,
					} : {}),
				};
				cleanup();
				resolve(result);
			};
			const onSpawnEvent = (): void => {
				if (settled || spawned) return;
				spawned = true;
				// Starting from an already-resolved promise converts both a direct
				// throw and an async rejection into the same hook-failure branch.
				void Promise.resolve().then(() => options.onSpawn?.()).then(() => {
					if (settled) return;
					spawnHookFinished = true;
					if (closed) finish(closeCode);
				}, (error) => rejectOnce(error, true));
			};
			const onChildError = (error: NodeJS.ErrnoException): void => {
				const failure = error.code === "ENOENT"
					? new MediaFailure("CAPABILITY_UNAVAILABLE", "command", `Executable unavailable: ${executable}`)
					: new MediaFailure("RENDER_FAILED", "command", `Failed to run ${executable}`, false, error.message);
				rejectOnce(failure, spawned);
			};
			const onClose = (code: number | null): void => {
				if (settled) return;
				closed = true;
				closeCode = code;
				if (spawnHookFinished) finish(code);
			};
			const onAbort = (): void => terminate();
			child.on("spawn", onSpawnEvent);
			child.on("error", onChildError);
			child.on("close", onClose);
			providerTimer = setTimeout(() => {
				if (settled) return;
				timedOut = true;
				terminate();
			}, options.timeoutMs);
			if (options.signal) {
				if (options.signal.aborted) onAbort();
				else options.signal.addEventListener("abort", onAbort, { once: true });
			}
		});
	}
}

class Capture {
	private readonly buffer: Buffer;
	private observedBytes = 0;
	private retainedBytes = 0;
	private truncated = false;
	private readonly hash: Hash = createHash("sha256");
	constructor(private readonly cap: number) { this.buffer = Buffer.allocUnsafe(cap); }
	add(value: Buffer | string): void {
		const buffer = Buffer.isBuffer(value) ? value : Buffer.from(value);
		this.hash.update(buffer);
		const keep = Math.max(0, this.cap - this.retainedBytes);
		if (keep) buffer.copy(this.buffer, this.retainedBytes, 0, Math.min(keep, buffer.length));
		this.observedBytes += buffer.length;
		this.retainedBytes += Math.min(keep, buffer.length);
		if (buffer.length > keep) this.truncated = true;
	}
	get totalBytes(): number { return this.observedBytes; }
	get capturedBytes(): number { return this.retainedBytes; }
	get isTruncated(): boolean { return this.truncated; }
	get retainedCapacityBytes(): number { return this.cap; }
	finish(): void { /* raw capture has no terminal framing */ }
	sha256(): string { return this.hash.copy().digest("hex"); }
	text(): string {
		const text = this.buffer.subarray(0, this.retainedBytes).toString("utf8");
		return this.truncated ? `${text.slice(0, -20)}\n[truncated]\n` : text;
	}
}

/**
 * Incrementally decodes JSONL framing and retains only terminal event classes.
 * Streaming message_update snapshots are counted as observed bytes/lines but do
 * not consume the semantic response cap. A selected or overlong undecodable line
 * still trips the typed truncation flag.
 */
class JsonlEventCapture {
	private readonly pending: Buffer;
	private pendingLength = 0;
	private currentLineBytes = 0;
	private droppingOverflowLine = false;
	private filteredOverflowLine = false;
	private readonly retained: Capture;
	private readonly selected: Set<string>;
	private rawBytes = 0;
	private discardedBytes = 0;
	private lineOverflow = false;
	private readonly hash: Hash = createHash("sha256");
	totalLines = 0;
	validJsonlLines = 0;
	invalidJsonlLines = 0;

	constructor(private readonly cap: number, eventTypes: readonly string[]) {
		this.pending = Buffer.allocUnsafe(cap);
		this.retained = new Capture(cap);
		this.selected = new Set(eventTypes);
	}

	add(value: Buffer | string): void {
		const buffer = Buffer.isBuffer(value) ? value : Buffer.from(value);
		this.hash.update(buffer);
		this.rawBytes += buffer.length;
		let offset = 0;
		while (offset < buffer.length) {
			const newline = buffer.indexOf(0x0a, offset);
			const end = newline >= 0 ? newline : buffer.length;
			this.appendSegment(buffer.subarray(offset, end));
			if (newline < 0) break;
			this.currentLineBytes += 1;
			this.consumeLine(true);
			offset = newline + 1;
		}
	}

	finish(): void {
		if (this.currentLineBytes || this.pendingLength || this.droppingOverflowLine) this.consumeLine(false);
		this.retained.finish();
	}

	get totalBytes(): number { return this.rawBytes; }
	get capturedBytes(): number { return this.retained.capturedBytes; }
	get filteredBytes(): number { return this.discardedBytes; }
	get isTruncated(): boolean { return this.lineOverflow || this.retained.isTruncated; }
	get retainedCapacityBytes(): number { return this.retained.retainedCapacityBytes; }
	get lineBufferCapacityBytes(): number { return this.cap; }
	text(): string { return this.retained.text(); }
	sha256(): string { return this.hash.copy().digest("hex"); }

	private appendSegment(segment: Buffer): void {
		this.currentLineBytes += segment.length;
		if (this.droppingOverflowLine || segment.length === 0) return;
		const available = this.cap - this.pendingLength;
		if (segment.length > available) {
			if (available > 0) segment.copy(this.pending, this.pendingLength, 0, available);
			this.pendingLength += Math.max(0, available);
			const eventType = readJsonlEventTypePrefix(this.pending.subarray(0, this.pendingLength));
			this.filteredOverflowLine = eventType !== undefined && !this.selected.has(eventType);
			this.pendingLength = 0;
			this.droppingOverflowLine = true;
			if (!this.filteredOverflowLine) this.lineOverflow = true;
			return;
		}
		segment.copy(this.pending, this.pendingLength);
		this.pendingLength += segment.length;
	}

	private consumeLine(hasNewline: boolean): void {
		this.totalLines += 1;
		if (this.droppingOverflowLine) {
			if (!this.filteredOverflowLine) this.invalidJsonlLines += 1;
			this.discardedBytes += this.currentLineBytes;
			this.resetLine();
			return;
		}
		const content = this.pending.subarray(0, this.pendingLength);
		const normalized = content.at(-1) === 0x0d ? content.subarray(0, -1) : content;
		if (!normalized.length) { this.discardedBytes += this.currentLineBytes; this.resetLine(); return; }
		let selected = false;
		try {
			const event = JSON.parse(normalized.toString("utf8")) as unknown;
			if (!event || typeof event !== "object" || Array.isArray(event)) throw new Error("not object");
			this.validJsonlLines += 1;
			selected = this.selected.has(String((event as Record<string, unknown>).type ?? ""));
		} catch { this.invalidJsonlLines += 1; }
		if (selected) {
			this.retained.add(normalized);
			if (hasNewline) this.retained.add("\n");
		} else this.discardedBytes += this.currentLineBytes;
		this.resetLine();
	}

	private resetLine(): void {
		this.pendingLength = 0;
		this.currentLineBytes = 0;
		this.droppingOverflowLine = false;
		this.filteredOverflowLine = false;
	}
}

/** Pi emits the event discriminator first. Reading only that bounded prefix lets
 * us discard arbitrarily large cumulative update snapshots without retaining
 * or decoding their assistant text. Unknown/terminal overflow remains fatal. */
function readJsonlEventTypePrefix(prefix: Buffer): string | undefined {
	const match = /^\s*\{\s*"type"\s*:\s*"([^"\\]*)"/.exec(prefix.toString("utf8"));
	return match?.[1];
}

function killProcess(child: SpawnedProcess, signal: NodeJS.Signals): void {
	try {
		if (process.platform !== "win32" && child.pid) process.kill(-child.pid, signal);
		else child.kill(signal);
	} catch {
		try { child.kill(signal); } catch { /* already exited */ }
	}
}

export async function probeExecutable(runner: CommandRunner, executable: string, args: string[]): Promise<{ available: boolean; version?: string; reason?: string }> {
	try {
		const result = await runner.run(executable, args, { timeoutMs: 5_000 });
		if (result.exitCode !== 0) return { available: false, reason: `${executable} exited ${result.exitCode}` };
		return { available: true, version: `${result.stdout}\n${result.stderr}`.trim().split("\n")[0]?.slice(0, 300) ?? executable };
	} catch (error) {
		return { available: false, reason: error instanceof Error ? error.message : String(error) };
	}
}
