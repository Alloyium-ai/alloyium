import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { open, rename, stat } from "node:fs/promises";
import * as path from "node:path";
import { ensurePrivateDir, fileExists } from "./files.ts";
import { sha256, sha256File } from "./idempotency.ts";
import { MediaFailure } from "./types.ts";

export interface SourceSnapshotRecord {
	schemaVersion: 1;
	sourcePath: string;
	sourceHash: string;
	sourceBytes: number;
	device: string;
	inode: string;
	mtimeNs: string;
	snapshotPath?: string;
	snapshotHash?: string;
}

export interface SnapshotOptions {
	maxSnapshotBytes: number;
	afterRead?: () => Promise<void>;
}

/** Hash and (when bounded) snapshot bytes from one opened inode, then prove the path still names it. */
export async function snapshotSource(sourcePath: string, inputsDirectory: string, options: SnapshotOptions): Promise<SourceSnapshotRecord> {
	const handle = await open(sourcePath, "r");
	try {
		const before = await handle.stat({ bigint: true });
		if (!before.isFile()) throw new MediaFailure("INVALID_INPUT", "evidence", `Input is not a regular file: ${sourcePath}`);
		let sourceHash: string;
		let bytes: Buffer | undefined;
		if (before.size <= BigInt(options.maxSnapshotBytes)) {
			bytes = await handle.readFile();
			sourceHash = sha256(bytes);
		} else {
			sourceHash = await hashOpenFile(sourcePath, handle.fd);
		}
		await options.afterRead?.();
		const afterHandle = await handle.stat({ bigint: true });
		const afterPath = await stat(sourcePath, { bigint: true }).catch(() => undefined);
		if (!afterPath || !sameIdentity(before, afterHandle) || !sameIdentity(before, afterPath)) {
			throw new MediaFailure("SOURCE_CHANGED", "evidence", `Source changed while it was being snapshotted: ${sourcePath}`, true);
		}
		if (BigInt(bytes?.byteLength ?? before.size) !== before.size) throw new MediaFailure("SOURCE_CHANGED", "evidence", `Source size changed while it was being read: ${sourcePath}`, true);
		const base: SourceSnapshotRecord = {
			schemaVersion: 1,
			sourcePath,
			sourceHash,
			sourceBytes: Number(before.size),
			device: String(before.dev),
			inode: String(before.ino),
			mtimeNs: String(before.mtimeNs),
		};
		if (!bytes) return base;
		const snapshotPath = path.join(inputsDirectory, "sha256", sourceHash.slice(0, 2), sourceHash);
		await commitSnapshot(snapshotPath, bytes, sourceHash);
		return { ...base, snapshotPath, snapshotHash: sourceHash };
	} finally {
		await handle.close();
	}
}

export async function verifySourceSnapshot(record: SourceSnapshotRecord): Promise<void> {
	if (record.snapshotPath) {
		if (!await fileExists(record.snapshotPath) || await sha256File(record.snapshotPath) !== record.snapshotHash || record.snapshotHash !== record.sourceHash) {
			throw new MediaFailure("VALIDATION_FAILED", "evidence", `Input snapshot hash mismatch: ${record.sourcePath}`);
		}
		return;
	}
	const current = await snapshotSource(record.sourcePath, path.dirname(record.sourcePath), { maxSnapshotBytes: 0 });
	if (current.sourceHash !== record.sourceHash || current.device !== record.device || current.inode !== record.inode || current.mtimeNs !== record.mtimeNs) {
		throw new MediaFailure("SOURCE_CHANGED", "evidence", `Unsnapshotted source changed since collection: ${record.sourcePath}`, true);
	}
}

async function hashOpenFile(sourcePath: string, fd: number): Promise<string> {
	const hash = createHash("sha256");
	const stream = createReadStream(sourcePath, { fd, autoClose: false, start: 0 });
	for await (const chunk of stream) hash.update(chunk as Buffer);
	return hash.digest("hex");
}

async function commitSnapshot(snapshotPath: string, bytes: Buffer, expectedHash: string): Promise<void> {
	await ensurePrivateDir(path.dirname(snapshotPath));
	if (await fileExists(snapshotPath)) {
		if (await sha256File(snapshotPath) !== expectedHash) throw new MediaFailure("VALIDATION_FAILED", "evidence", `Existing snapshot hash mismatch: ${snapshotPath}`);
		return;
	}
	const temporary = path.join(path.dirname(snapshotPath), `.${path.basename(snapshotPath)}.${randomUUID()}.tmp`);
	const handle = await open(temporary, "wx", 0o600);
	try { await handle.writeFile(bytes); await handle.sync(); } finally { await handle.close(); }
	await rename(temporary, snapshotPath);
	const directory = await open(path.dirname(snapshotPath), "r");
	try { await directory.sync(); } finally { await directory.close(); }
	if (await sha256File(snapshotPath) !== expectedHash) throw new MediaFailure("VALIDATION_FAILED", "evidence", `Committed snapshot hash mismatch: ${snapshotPath}`);
}

function sameIdentity(left: BigIntIdentity, right: BigIntIdentity): boolean {
	return left.dev === right.dev && left.ino === right.ino && left.size === right.size && left.mtimeNs === right.mtimeNs;
}

interface BigIntIdentity { dev: bigint; ino: bigint; size: bigint; mtimeNs: bigint; }
