import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { snapshotSource, verifySourceSnapshot } from "../../source-snapshot.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("source snapshot consistency", () => {
	test("commits and verifies exactly the bytes hashed from one opened file", async () => {
		const root = await temp();
		const source = path.join(root, "source.md");
		await writeFile(source, "A stable source record with enough content.\n");
		const record = await snapshotSource(source, path.join(root, "inputs"), { maxSnapshotBytes: 1024 });
		expect(await readFile(record.snapshotPath!, "utf8")).toBe("A stable source record with enough content.\n");
		await verifySourceSnapshot(record);
	});

	test("detects an in-place mutation between hashing and final fstat", async () => {
		const root = await temp();
		const source = path.join(root, "source.md");
		await writeFile(source, "before bytes");
		await expect(snapshotSource(source, path.join(root, "inputs"), {
			maxSnapshotBytes: 1024,
			afterRead: async () => { await writeFile(source, "after-bytes!"); },
		})).rejects.toMatchObject({ code: "SOURCE_CHANGED" });
	});

	test("rehashes an unsnapshotted source during resume validation", async () => {
		const root = await temp();
		const source = path.join(root, "source.md");
		await writeFile(source, "a source too large for the configured cutoff");
		const record = await snapshotSource(source, path.join(root, "inputs"), { maxSnapshotBytes: 1 });
		expect(record.snapshotPath).toBeUndefined();
		await writeFile(source, "changed after collection and before resume");
		await expect(verifySourceSnapshot(record)).rejects.toMatchObject({ code: "SOURCE_CHANGED" });
	});
});

async function temp(): Promise<string> { const directory = await mkdtemp(path.join(os.tmpdir(), "media-snapshot-")); temporary.push(directory); return directory; }
