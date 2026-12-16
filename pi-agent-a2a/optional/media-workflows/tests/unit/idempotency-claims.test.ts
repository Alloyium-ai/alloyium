import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { CoordinatorLockManager, WriterClaimManager } from "../../claims.ts";
import { canonicalJson, IdempotencyStore } from "../../idempotency.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("canonical JSON and idempotency", () => {
	test("sorts keys, normalizes Unicode, and rejects conflicting key reuse", async () => {
		expect(canonicalJson({ z: "e\u0301", a: 1, skip: undefined })).toBe('{"a":1,"z":"é"}');
		const directory = await temp();
		const store = new IdempotencyStore(directory);
		const first = await store.resolve("presentation", "same-key", "hash-a", () => "run-a");
		const repeated = await store.resolve("presentation", "same-key", "hash-a", () => "run-b");
		expect(first).toEqual({ runId: "run-a", existing: false });
		expect(repeated).toEqual({ runId: "run-a", existing: true });
		await expect(store.resolve("presentation", "same-key", "hash-b", () => "run-c")).rejects.toMatchObject({ code: "IDEMPOTENCY_KEY_CONFLICT" });
	});
});

describe("exclusive semantic writer claim", () => {
	test("rejects a second active writer and resumes only the matching released claim", async () => {
		const directory = await temp();
		const manager = new WriterClaimManager("fixture-writer");
		const claim = await manager.acquire(directory, "run-1", 1, "input-a");
		await expect(manager.acquire(directory, "run-1", 1, "input-a")).rejects.toMatchObject({ code: "CLAIM_CONFLICT" });
		const nonce = claim.value.nonce;
		await claim.release();
		const resumed = await manager.acquire(directory, "run-1", 1, "input-a");
		expect(resumed.value.nonce).toBe(nonce);
		await resumed.release();
		const onDisk = JSON.parse(await readFile(path.join(directory, "claims", "writer-r001.json"), "utf8"));
		expect(onDisk.status).toBe("released");
		await expect(manager.acquire(directory, "run-1", 1, "different")).rejects.toMatchObject({ code: "CLAIM_CONFLICT" });
	});

	test("does not treat expiry alone as abandonment while the writer process is alive", async () => {
		const directory = await temp();
		const oldTime = new Date("2026-01-01T00:00:00.000Z");
		const first = new WriterClaimManager(`${os.hostname()}:old`, () => oldTime, 424242, () => true);
		await first.acquire(directory, "run-1", 1, "input-a");
		const later = new WriterClaimManager(`${os.hostname()}:new`, () => new Date(oldTime.getTime() + 120_000), 434343, () => true);
		await expect(later.acquire(directory, "run-1", 1, "input-a", { semanticCommitted: true })).rejects.toMatchObject({ code: "CLAIM_CONFLICT" });
	});

	test("abandons only after expired/dead writer, matching dead coordinator, and manifest binding", async () => {
		const directory = await temp();
		const oldTime = new Date("2026-01-01T00:00:00.000Z");
		const oldPid = 424242;
		const first = new WriterClaimManager(`${os.hostname()}:old`, () => oldTime, oldPid, () => false);
		const original = await first.acquire(directory, "run-1", 1, "input-a");
		const claimsDirectory = path.join(directory, "claims");
		const manifestPath = path.join(directory, "manifest.json");
		await writeFile(manifestPath, JSON.stringify({ writerNonce: original.value.nonce, inputHash: "input-a" }));
		await mkdir(claimsDirectory, { recursive: true });
		await writeFile(path.join(claimsDirectory, "coordinator.lock"), JSON.stringify({ schemaVersion: 1, runId: "run-1", host: os.hostname(), pid: oldPid, nonce: "old-lock", acquiredAt: oldTime.toISOString(), heartbeatAt: oldTime.toISOString() }));
		const laterTime = new Date(oldTime.getTime() + 120_000);
		const lock = await new CoordinatorLockManager(os.hostname(), 434343, () => laterTime, () => false).acquire(directory, "run-1");
		expect(lock.staleEvidence?.previousPid).toBe(oldPid);
		let abandonmentObserved = false;
		const recovered = await new WriterClaimManager(`${os.hostname()}:new`, () => laterTime, 434343, () => false).acquire(directory, "run-1", 1, "input-a", {
			preliminaryManifestPath: manifestPath,
			semanticCommitted: true,
			staleCoordinatorEvidence: lock.staleEvidence!,
			onAbandon: async (evidence) => { abandonmentObserved = true; expect(evidence.previousNonce).toBe(original.value.nonce); expect(await readFile(evidence.archivePath, "utf8")).toContain('"status":"abandoned"'); },
		});
		expect(abandonmentObserved).toBeTrue();
		expect(recovered.value.nonce).not.toBe(original.value.nonce);
		await original.release();
		const current = JSON.parse(await readFile(path.join(claimsDirectory, "writer-r001.json"), "utf8"));
		expect(current.nonce).toBe(recovered.value.nonce);
		await recovered.release();
		await lock.handle.release();
	});

	test("requires a new revision when stale semantic work did not commit slide_contract", async () => {
		const directory = await temp();
		const oldTime = new Date("2026-01-01T00:00:00.000Z");
		const first = new WriterClaimManager(`${os.hostname()}:old`, () => oldTime, 424242, () => false);
		const original = await first.acquire(directory, "run-1", 1, "input-a");
		await writeFile(path.join(directory, "manifest.json"), JSON.stringify({ writerNonce: original.value.nonce, inputHash: "input-a" }));
		const evidence = { lockPath: "lock", previousNonce: "lock", previousPid: 424242, previousHost: os.hostname(), archivePath: "archive", deadPidConfirmed: true as const };
		const later = new WriterClaimManager(`${os.hostname()}:new`, () => new Date(oldTime.getTime() + 120_000), 434343, () => false);
		await expect(later.acquire(directory, "run-1", 1, "input-a", { preliminaryManifestPath: path.join(directory, "manifest.json"), semanticCommitted: false, staleCoordinatorEvidence: evidence })).rejects.toMatchObject({ code: "CLAIM_CONFLICT" });
	});
});

async function temp(): Promise<string> { const directory = await mkdtemp(path.join(os.tmpdir(), "media-unit-")); temporary.push(directory); return directory; }
