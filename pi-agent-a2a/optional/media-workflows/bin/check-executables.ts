import { loadMediaConfig } from "../config.ts";
import { CommandRunner, probeExecutable } from "../commands.ts";

const config = loadMediaConfig();
const runner = new CommandRunner();
const checks = await Promise.all([
	["ffmpeg", config.ffmpegBin, ["-version"]] as const,
	["ffprobe", config.ffprobeBin, ["-version"]] as const,
	["libreoffice", config.libreOfficeBin, ["--version"]] as const,
	["pdftoppm", config.pdftoppmBin, ["-v"]] as const,
	["pdfinfo", config.pdfinfoBin, ["-v"]] as const,
	["pdftotext", config.pdftotextBin, ["-v"]] as const,
	["unzip", config.unzipBin, ["-v"]] as const,
].map(async ([name, executable, args]) => ({ name, executable, ...await probeExecutable(runner, executable, [...args]) })));
console.log(JSON.stringify({ ok: checks.every((item) => item.available), checks }, null, 2));
if (checks.some((item) => !item.available)) process.exitCode = 1;
