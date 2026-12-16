import { constants as fsConstants } from "node:fs";
import { access, chmod, mkdir, open, readFile, realpath, rename, stat } from "node:fs/promises";
import * as path from "node:path";
import { assertSafePrivateDirectory } from "./config.ts";
import { canonicalJson } from "./idempotency.ts";
import { MediaFailure } from "./types.ts";

export async function ensurePrivateDir(directory: string): Promise<void> {
	const safeDirectory = assertSafePrivateDirectory(directory);
	await mkdir(safeDirectory, { recursive: true, mode: 0o700 });
	const resolvedDirectory = assertSafePrivateDirectory(await realpath(safeDirectory));
	await chmod(resolvedDirectory, 0o700);
}

export async function writePrivateJson(filePath: string, value: unknown): Promise<void> {
	await writePrivateText(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

export async function writePrivateCanonicalJson(filePath: string, value: unknown): Promise<void> {
	await writePrivateText(filePath, `${canonicalJson(value)}\n`);
}

async function writePrivateText(filePath: string, contents: string): Promise<void> {
	await ensurePrivateDir(path.dirname(filePath));
	const temporary = `${filePath}.${process.pid}.${crypto.randomUUID()}.tmp`;
	const handle = await open(temporary, "wx", 0o600);
	try {
		await handle.writeFile(contents, "utf8");
		await handle.sync();
	} finally {
		await handle.close();
	}
	await rename(temporary, filePath);
	await chmod(filePath, 0o600);
	const directory = await open(path.dirname(filePath), fsConstants.O_RDONLY);
	try {
		await directory.sync();
	} finally {
		await directory.close();
	}
}

export async function readJson<T>(filePath: string): Promise<T> {
	return JSON.parse(await readFile(filePath, "utf8")) as T;
}

export async function fileExists(filePath: string): Promise<boolean> {
	try {
		await access(filePath);
		return true;
	} catch {
		return false;
	}
}

export function resolveInputPath(cwd: string, input: string): string {
	const resolved = path.resolve(cwd, input);
	if (!path.isAbsolute(resolved)) throw new MediaFailure("INVALID_INPUT", "input", "Input path did not resolve absolutely");
	return resolved;
}

export async function assertRegularFile(filePath: string): Promise<void> {
	const details = await stat(filePath).catch(() => undefined);
	if (!details?.isFile()) throw new MediaFailure("INVALID_INPUT", "input", `Input is not a regular file: ${filePath}`);
}
