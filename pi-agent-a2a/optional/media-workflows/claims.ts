import { hostname } from "node:os";
import { randomUUID } from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import type { WriterClaim } from "./types.ts";
import { MediaFailure } from "./types.ts";
import { canonicalJson } from "./idempotency.ts";

export const CLAIM_HEARTBEAT_MS = 15_000;
export const CLAIM_EXPIRY_MS = 90_000;

interface CoordinatorLock {
	schemaVersion: 1;
	runId: string;
	host: string;
	pid: number;
	nonce: string;
	acquiredAt: string;
	heartbeatAt: string;
}

export interface StaleCoordinatorEvidence {
	lockPath: string;
	previousNonce: string;
	previousPid: number;
	previousHost: string;
	archivePath: string;
	deadPidConfirmed: true;
}

export interface WriterAbandonmentEvidence {
	runId: string;
	revision: number;
	previousNonce: string;
	previousWriterAgentId: string;
	previousPid: number;
	expiredAt: string;
	deadPidConfirmed: true;
	coordinatorLockCleared: true;
	manifestNonceMatched: true;
	manifestInputHashMatched: true;
	semanticContractCommitted: true;
	archivePath: string;
}

export interface AcquireWriterOptions {
	preliminaryManifestPath?: string;
	semanticCommitted?: boolean;
	staleCoordinatorEvidence?: StaleCoordinatorEvidence;
	onAbandon?: (evidence: WriterAbandonmentEvidence) => Promise<void>;
}

export class CoordinatorLockHandle {
	private timer: ReturnType<typeof setInterval> | undefined;

	constructor(readonly filePath: string, private lock: CoordinatorLock, private readonly now: () => Date) {}

	get value(): CoordinatorLock { return { ...this.lock }; }

	startHeartbeat(): void {
		if (this.timer) return;
		this.timer = setInterval(() => void this.heartbeat().catch(() => undefined), CLAIM_HEARTBEAT_MS);
		this.timer.unref?.();
	}

	async heartbeat(): Promise<void> {
		const current = await readOptional<CoordinatorLock>(this.filePath);
		if (!current || current.nonce !== this.lock.nonce) return;
		this.lock = { ...this.lock, heartbeatAt: this.now().toISOString() };
		await atomicPrivateJson(this.filePath, this.lock);
	}

	async release(): Promise<void> {
		if (this.timer) clearInterval(this.timer);
		this.timer = undefined;
		const current = await readOptional<CoordinatorLock>(this.filePath);
		if (!current || current.nonce !== this.lock.nonce) return;
		await fs.unlink(this.filePath).catch((error) => {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		});
		await syncDirectory(path.dirname(this.filePath));
	}
}

export class CoordinatorLockManager {
	constructor(
		private readonly host = hostname(),
		private readonly pid = process.pid,
		private readonly now: () => Date = () => new Date(),
		private readonly isPidAlive: (pid: number) => boolean = processIsAlive,
	) {}

	async acquire(runDirectory: string, runId: string): Promise<{ handle: CoordinatorLockHandle; staleEvidence?: StaleCoordinatorEvidence }> {
		const directory = path.join(runDirectory, "claims");
		await fs.mkdir(directory, { recursive: true, mode: 0o700 });
		const filePath = path.join(directory, "coordinator.lock");
		let staleEvidence: StaleCoordinatorEvidence | undefined;
		for (;;) {
			const now = this.now();
			const lock: CoordinatorLock = { schemaVersion: 1, runId, host: this.host, pid: this.pid, nonce: randomUUID(), acquiredAt: now.toISOString(), heartbeatAt: now.toISOString() };
			try {
				await exclusivePrivateJson(filePath, lock);
				const handle = new CoordinatorLockHandle(filePath, lock, this.now);
				handle.startHeartbeat();
				return { handle, ...(staleEvidence ? { staleEvidence } : {}) };
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
				const existing = await readOptional<CoordinatorLock>(filePath);
				if (!existing) continue;
				if (existing.runId !== runId) throw new MediaFailure("CLAIM_CONFLICT", "coordinator_lock", "Coordinator lock belongs to a different run");
				if (existing.host !== this.host || this.isPidAlive(existing.pid)) throw new MediaFailure("CLAIM_CONFLICT", "coordinator_lock", "A live coordinator owns this run");
				const archivePath = path.join(directory, `coordinator.${safeTimestamp(now)}.${existing.nonce}.stale.json`);
				await fs.rename(filePath, archivePath).catch((renameError) => {
					if ((renameError as NodeJS.ErrnoException).code !== "ENOENT") throw renameError;
				});
				await syncDirectory(directory);
				staleEvidence = { lockPath: filePath, previousNonce: existing.nonce, previousPid: existing.pid, previousHost: existing.host, archivePath, deadPidConfirmed: true };
			}
		}
	}
}

export class WriterClaimHandle {
	private timer: ReturnType<typeof setInterval> | undefined;

	constructor(readonly filePath: string, private claim: WriterClaim, private readonly now: () => Date) {}

	get value(): WriterClaim { return { ...this.claim }; }

	startHeartbeat(): void {
		if (this.timer) return;
		this.timer = setInterval(() => void this.heartbeat().catch(() => undefined), CLAIM_HEARTBEAT_MS);
		this.timer.unref?.();
	}

	async heartbeat(): Promise<void> {
		if (this.claim.status !== "active") return;
		const current = await readOptional<WriterClaim>(this.filePath);
		if (!current || current.nonce !== this.claim.nonce || current.status !== "active") return;
		const now = this.now();
		this.claim = { ...this.claim, heartbeatAt: now.toISOString(), expiresAt: new Date(now.getTime() + CLAIM_EXPIRY_MS).toISOString() };
		await atomicPrivateJson(this.filePath, this.claim);
	}

	async release(): Promise<void> {
		if (this.timer) clearInterval(this.timer);
		this.timer = undefined;
		if (this.claim.status === "released") return;
		const current = await readOptional<WriterClaim>(this.filePath);
		if (!current || current.nonce !== this.claim.nonce) return;
		this.claim = { ...this.claim, status: "released", heartbeatAt: this.now().toISOString() };
		await atomicPrivateJson(this.filePath, this.claim);
	}
}

export class WriterClaimManager {
	constructor(
		private readonly writerAgentId = `${hostname()}:${process.pid}`,
		private readonly now: () => Date = () => new Date(),
		private readonly writerPid = process.pid,
		private readonly isPidAlive: (pid: number) => boolean = processIsAlive,
	) {}

	async acquire(runDirectory: string, runId: string, revision: number, inputHash: string, options: AcquireWriterOptions = {}): Promise<WriterClaimHandle> {
		const directory = path.join(runDirectory, "claims");
		await fs.mkdir(directory, { recursive: true, mode: 0o700 });
		const filePath = path.join(directory, `writer-r${String(revision).padStart(3, "0")}.json`);
		const now = this.now();
		const fresh = this.newClaim(runId, revision, inputHash, now);
		try {
			await exclusivePrivateJson(filePath, fresh);
			return activeHandle(filePath, fresh, this.now);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
		}

		const existing = await readOptional<WriterClaim>(filePath);
		if (!existing) return this.acquire(runDirectory, runId, revision, inputHash, options);
		if (existing.inputHash !== inputHash || existing.runId !== runId || existing.revision !== revision) throw new MediaFailure("CLAIM_CONFLICT", "claim", "Existing writer claim does not match this run revision");
		if (existing.status === "released") {
			const resumed: WriterClaim = { ...existing, writerAgentId: this.writerAgentId, writerPid: this.writerPid, status: "active", heartbeatAt: now.toISOString(), expiresAt: new Date(now.getTime() + CLAIM_EXPIRY_MS).toISOString() };
			await atomicPrivateJson(filePath, resumed);
			return activeHandle(filePath, resumed, this.now);
		}
		if (existing.status === "abandoned") throw new MediaFailure("CLAIM_CONFLICT", "claim", "Abandoned revision requires a new revision");
		if (Date.parse(existing.expiresAt) > now.getTime()) throw new MediaFailure("CLAIM_CONFLICT", "claim", "A semantic writer already owns this revision");
		if (this.isPidAlive(existing.writerPid)) throw new MediaFailure("CLAIM_CONFLICT", "claim", "Writer heartbeat expired but its process is still alive");
		const existingHost = existing.writerAgentId.includes(":") ? existing.writerAgentId.split(":", 1)[0]! : undefined;
		if (!options.staleCoordinatorEvidence?.deadPidConfirmed || options.staleCoordinatorEvidence.previousPid !== existing.writerPid || (existingHost !== undefined && options.staleCoordinatorEvidence.previousHost !== existingHost)) throw new MediaFailure("CLAIM_CONFLICT", "claim", "Stale writer recovery requires matching evidence that the prior coordinator process is dead");
		if (!options.semanticCommitted) throw new MediaFailure("CLAIM_CONFLICT", "claim", "The semantic contract was not committed; resume with newRevision=true");
		if (!options.preliminaryManifestPath) throw new MediaFailure("CLAIM_CONFLICT", "claim", "Stale writer recovery requires the preliminary manifest");
		const manifest = await readOptional<{ writerNonce?: string; inputHash?: string }>(options.preliminaryManifestPath);
		if (!manifest || manifest.writerNonce !== existing.nonce || manifest.inputHash !== inputHash) throw new MediaFailure("CLAIM_CONFLICT", "claim", "Preliminary manifest does not bind the stale writer nonce and input hash");

		const archivePath = path.join(directory, `writer-r${String(revision).padStart(3, "0")}.${safeTimestamp(now)}.${existing.nonce}.abandoned.json`);
		const abandoned: WriterClaim = { ...existing, status: "abandoned", heartbeatAt: now.toISOString() };
		await atomicPrivateJson(filePath, abandoned);
		await exclusivePrivateJson(archivePath, abandoned);
		const evidence: WriterAbandonmentEvidence = {
			runId, revision, previousNonce: existing.nonce, previousWriterAgentId: existing.writerAgentId, previousPid: existing.writerPid,
			expiredAt: existing.expiresAt, deadPidConfirmed: true, coordinatorLockCleared: true, manifestNonceMatched: true,
			manifestInputHashMatched: true, semanticContractCommitted: true, archivePath,
		};
		await options.onAbandon?.(evidence);
		await atomicPrivateJson(filePath, fresh);
		return activeHandle(filePath, fresh, this.now);
	}

	private newClaim(runId: string, revision: number, inputHash: string, now: Date): WriterClaim {
		return { schemaVersion: 1, runId, revision, writerAgentId: this.writerAgentId, writerPid: this.writerPid, nonce: randomUUID(), inputHash, acquiredAt: now.toISOString(), heartbeatAt: now.toISOString(), expiresAt: new Date(now.getTime() + CLAIM_EXPIRY_MS).toISOString(), status: "active" };
	}
}

function activeHandle(filePath: string, claim: WriterClaim, now: () => Date): WriterClaimHandle {
	const handle = new WriterClaimHandle(filePath, claim, now);
	handle.startHeartbeat();
	return handle;
}

export async function atomicPrivateJson(filePath: string, value: unknown): Promise<void> {
	await fs.mkdir(path.dirname(filePath), { recursive: true, mode: 0o700 });
	const tempPath = path.join(path.dirname(filePath), `.${path.basename(filePath)}.${randomUUID()}.tmp`);
	await exclusivePrivateJson(tempPath, value);
	await fs.rename(tempPath, filePath);
	await syncDirectory(path.dirname(filePath));
}

async function exclusivePrivateJson(filePath: string, value: unknown): Promise<void> {
	const handle = await fs.open(filePath, "wx", 0o600);
	try {
		await handle.writeFile(`${canonicalJson(value)}\n`);
		await handle.sync();
	} finally {
		await handle.close();
	}
}

async function readOptional<T>(filePath: string): Promise<T | undefined> {
	try { return JSON.parse(await fs.readFile(filePath, "utf8")) as T; }
	catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
}

async function syncDirectory(directory: string): Promise<void> {
	const handle = await fs.open(directory, "r");
	try { await handle.sync(); } finally { await handle.close(); }
}

function safeTimestamp(value: Date): string { return value.toISOString().replace(/[:.]/g, "-"); }
function processIsAlive(pid: number): boolean {
	try { process.kill(pid, 0); return true; }
	catch (error) { return (error as NodeJS.ErrnoException).code === "EPERM"; }
}
