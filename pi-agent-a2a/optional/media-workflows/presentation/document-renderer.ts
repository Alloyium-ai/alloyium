import { createHash } from "node:crypto";
import { chmod, mkdir, readdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import * as path from "node:path";
import { pathToFileURL } from "node:url";
import { deflateSync } from "node:zlib";
import type { MediaConfig } from "../config.ts";
import { CommandRunner } from "../commands.ts";
import type { QaFinding, QaReport } from "../types.ts";
import { MediaFailure } from "../types.ts";
import { analyzePng, type PngAnalysis } from "./png-analysis.ts";

export interface RenderedArtifactMetadata {
	path: string;
	sha256: string;
	bytes: number;
	mediaType: string;
	width?: number;
	height?: number;
	entropy?: number;
	variance?: number;
	pageCount?: number;
}

export interface DocumentRenderResult {
	pdfPath: string;
	slidePaths: string[];
	contactSheetPath: string;
	visualQa: QaReport;
	qaMode: "real" | "fixture";
	pageTexts: string[];
	artifacts: {
		pdf: RenderedArtifactMetadata;
		slides: RenderedArtifactMetadata[];
		contactSheet: RenderedArtifactMetadata;
	};
}

interface AuthoritativeDeckCopy {
	pages: string[][];
	widthInches: number;
	heightInches: number;
}

interface PdfDetails {
	pageCount: number;
	widthPoints: number;
	heightPoints: number;
	pageTexts: string[];
}

export class DocumentRenderer {
	constructor(private readonly config: MediaConfig, private readonly runner = new CommandRunner()) {}

	async render(pptxPath: string, artifactDirectory: string, slideCount: number, signal?: AbortSignal): Promise<DocumentRenderResult> {
		await mkdir(artifactDirectory, { recursive: true, mode: 0o700 });
		const pdfPath = path.join(artifactDirectory, "presentation.pdf");
		const slidesDirectory = path.join(artifactDirectory, "slides");
		await rm(slidesDirectory, { recursive: true, force: true });
		await mkdir(slidesDirectory, { recursive: true, mode: 0o700 });

		let visualQa: QaReport;
		let pageTexts: string[];
		let analyses: PngAnalysis[];
		let qaMode: "real" | "fixture";
		if (this.config.fakeProviders) {
			await renderFixtureDocument(pdfPath, slidesDirectory, slideCount);
			const slidePaths = await listSlidePaths(slidesDirectory);
			analyses = await Promise.all(slidePaths.map(analyzePng));
			visualQa = fixtureDocumentQa(slidePaths, analyses, slideCount);
			pageTexts = Array.from({ length: slideCount }, (_, index) => `Fixture slide ${index + 1}`);
			qaMode = "fixture";
		} else {
			const authoritative = await this.readAuthoritativeDeckCopy(pptxPath, slideCount, signal);
			const pdf = await this.renderLive(pptxPath, artifactDirectory, pdfPath, slidesDirectory, slideCount, signal);
			const slidePaths = await listSlidePaths(slidesDirectory);
			analyses = await Promise.all(slidePaths.map(analyzePng));
			visualQa = realDocumentQa(slidePaths, analyses, slideCount, authoritative, pdf);
			pageTexts = pdf.pageTexts;
			qaMode = "real";
		}

		const slidePaths = await listSlidePaths(slidesDirectory);
		const contactSheetPath = path.join(artifactDirectory, "contact-sheet.svg");
		await writeContactSheet(contactSheetPath, slidePaths, analyses);
		const pdfMetadata = await metadata(pdfPath, "application/pdf", { pageCount: slideCount });
		const slideMetadata = await Promise.all(slidePaths.map((filePath, index) => {
			const analysis = analyses[index]!;
			return metadata(filePath, "image/png", { width: analysis.width, height: analysis.height, entropy: analysis.entropy, variance: analysis.variance });
		}));
		const contactSheetMetadata = await metadata(contactSheetPath, "image/svg+xml");
		return {
			pdfPath,
			slidePaths,
			contactSheetPath,
			visualQa,
			qaMode,
			pageTexts,
			artifacts: { pdf: pdfMetadata, slides: slideMetadata, contactSheet: contactSheetMetadata },
		};
	}

	private async renderLive(pptxPath: string, artifactDirectory: string, pdfPath: string, slidesDirectory: string, slideCount: number, signal?: AbortSignal): Promise<PdfDetails> {
		const profileDirectory = path.join(artifactDirectory, ".libreoffice-profile");
		await rm(profileDirectory, { recursive: true, force: true });
		await mkdir(profileDirectory, { recursive: true, mode: 0o700 });
		try {
			const convert = await this.runner.run(this.config.libreOfficeBin, [`-env:UserInstallation=${pathToFileURL(profileDirectory).href}`, "--headless", "--convert-to", "pdf:impress_pdf_Export", "--outdir", artifactDirectory, pptxPath], { timeoutMs: this.config.renderTimeoutMs, ...(signal ? { signal } : {}) });
			if (convert.exitCode !== 0) throw new MediaFailure("RENDER_FAILED", "pdf", `LibreOffice conversion failed: ${convert.stderr.slice(0, 400)}`);
			const generated = path.join(artifactDirectory, `${path.basename(pptxPath, path.extname(pptxPath))}.pdf`);
			if (generated !== pdfPath) await rename(generated, pdfPath);
			const pdfBytes = await readFile(pdfPath).catch(() => Buffer.alloc(0));
			if (pdfBytes.length < 5 || pdfBytes.subarray(0, 5).toString("ascii") !== "%PDF-") throw new MediaFailure("VALIDATION_FAILED", "pdf", "LibreOffice did not create a valid PDF artifact");
			await chmod(pdfPath, 0o600);

			const pdfInfo = await this.runner.run("pdfinfo", [pdfPath], { timeoutMs: this.config.renderTimeoutMs, ...(signal ? { signal } : {}) });
			if (pdfInfo.exitCode !== 0) throw new MediaFailure("VALIDATION_FAILED", "pdfinfo", `pdfinfo failed: ${pdfInfo.stderr.slice(0, 400)}`);
			const pageCount = Number(/^Pages:\s+(\d+)$/m.exec(pdfInfo.stdout)?.[1] ?? 0);
			const pageSize = /^Page size:\s+([\d.]+)\s+x\s+([\d.]+)\s+pts/m.exec(pdfInfo.stdout);
			if (!pageCount || !pageSize) throw new MediaFailure("VALIDATION_FAILED", "pdfinfo", "pdfinfo did not report page count and dimensions");
			if (pageCount !== slideCount) throw new MediaFailure("VALIDATION_FAILED", "pdfinfo", `Expected ${slideCount} PDF pages, found ${pageCount}`);
			const pageTexts: string[] = [];
			for (let page = 1; page <= pageCount; page += 1) {
				const text = await this.runner.run("pdftotext", ["-f", String(page), "-l", String(page), "-layout", "-enc", "UTF-8", pdfPath, "-"], { timeoutMs: this.config.renderTimeoutMs, maxBytes: 2 * 1024 * 1024, ...(signal ? { signal } : {}) });
				if (text.exitCode !== 0) throw new MediaFailure("VALIDATION_FAILED", "pdf_text", `pdftotext failed on page ${page}: ${text.stderr.slice(0, 400)}`);
				pageTexts.push(text.stdout.replace(/\f/g, "").trim());
			}

			const prefix = path.join(slidesDirectory, "slide");
			const raster = await this.runner.run(this.config.pdftoppmBin, ["-png", "-r", "144", pdfPath, prefix], { timeoutMs: this.config.renderTimeoutMs, ...(signal ? { signal } : {}) });
			if (raster.exitCode !== 0) throw new MediaFailure("RENDER_FAILED", "slide_rasters", `pdftoppm failed: ${raster.stderr.slice(0, 400)}`);
			for (const name of await readdir(slidesDirectory)) {
				const match = /^slide-(\d+)\.png$/.exec(name);
				if (!match) continue;
				const padded = `slide-${match[1]!.padStart(2, "0")}.png`;
				if (name !== padded) await rename(path.join(slidesDirectory, name), path.join(slidesDirectory, padded));
				await chmod(path.join(slidesDirectory, padded), 0o600);
			}
			return { pageCount, widthPoints: Number(pageSize[1]), heightPoints: Number(pageSize[2]), pageTexts };
		} finally {
			await rm(profileDirectory, { recursive: true, force: true });
		}
	}

	private async readAuthoritativeDeckCopy(pptxPath: string, slideCount: number, signal?: AbortSignal): Promise<AuthoritativeDeckCopy> {
		const presentation = await this.runner.run("unzip", ["-p", pptxPath, "ppt/presentation.xml"], { timeoutMs: 20_000, ...(signal ? { signal } : {}) });
		if (presentation.exitCode !== 0) throw new MediaFailure("VALIDATION_FAILED", "authoritative_copy", "Cannot read PPTX presentation metadata");
		const dimensions = /<p:sldSz[^>]*cx="(\d+)"[^>]*cy="(\d+)"/.exec(presentation.stdout);
		if (!dimensions) throw new MediaFailure("VALIDATION_FAILED", "authoritative_copy", "PPTX does not declare slide dimensions");
		const pages: string[][] = [];
		for (let page = 1; page <= slideCount; page += 1) {
			const slide = await this.runner.run("unzip", ["-p", pptxPath, `ppt/slides/slide${page}.xml`], { timeoutMs: 20_000, maxBytes: 4 * 1024 * 1024, ...(signal ? { signal } : {}) });
			if (slide.exitCode !== 0) throw new MediaFailure("VALIDATION_FAILED", "authoritative_copy", `Cannot read native copy for slide ${page}`);
			pages.push([...slide.stdout.matchAll(/<a:t>([\s\S]*?)<\/a:t>/g)].map((match) => decodeXml(match[1] ?? "")).filter((value) => value.trim()));
		}
		return { pages, widthInches: Number(dimensions[1]) / 914400, heightInches: Number(dimensions[2]) / 914400 };
	}
}

function realDocumentQa(paths: string[], analyses: PngAnalysis[], expected: number, authoritative: AuthoritativeDeckCopy, pdf: PdfDetails): QaReport {
	const findings: QaFinding[] = [];
	if (pdf.pageCount !== expected) findings.push({ id: "pdf_page_count", severity: "error", message: `Expected ${expected} PDF pages, found ${pdf.pageCount}` });
	if (paths.length !== expected) findings.push({ id: "raster_count", severity: "error", message: `Expected ${expected} slide rasters, found ${paths.length}` });
	const expectedRatio = authoritative.widthInches / authoritative.heightInches;
	const pdfRatio = pdf.widthPoints / pdf.heightPoints;
	if (relativeDifference(pdfRatio, expectedRatio) > 0.01) findings.push({ id: "pdf_aspect_ratio", severity: "error", message: `PDF aspect ratio differs from the PPTX by more than 1%` });
	for (let index = 0; index < paths.length; index += 1) {
		const analysis = analyses[index];
		if (!analysis) {
			findings.push({ id: "png_magic", severity: "error", message: "Missing PNG analysis", location: path.basename(paths[index]!) });
			continue;
		}
		if (analysis.width < 640 || analysis.height < 480) findings.push({ id: "raster_dimensions", severity: "error", message: `Raster is only ${analysis.width}x${analysis.height}`, location: path.basename(paths[index]!) });
		if (relativeDifference(analysis.width / analysis.height, expectedRatio) > 0.01) findings.push({ id: "raster_aspect_ratio", severity: "error", message: "Raster aspect ratio differs from the PPTX by more than 1%", location: path.basename(paths[index]!) });
		if (!analysis.nonblank) findings.push({ id: "blank_raster", severity: "error", message: `Raster lacks visual entropy (entropy ${analysis.entropy.toFixed(3)}, variance ${analysis.variance.toFixed(3)})`, location: path.basename(paths[index]!) });
	}
	for (let index = 0; index < expected; index += 1) {
		const pageText = pdf.pageTexts[index] ?? "";
		const expectedRuns = authoritative.pages[index] ?? [];
		const missing = missingAuthoritativeRuns(expectedRuns, pageText);
		if (missing.length) findings.push({ id: "authoritative_copy_missing", severity: "error", message: `${missing.length} native text runs are absent from rendered page text`, location: `slide-${String(index + 1).padStart(2, "0")}` });
		const unexpectedEllipses = ellipsisCount(pageText) - expectedRuns.reduce((count, run) => count + ellipsisCount(run), 0);
		if (unexpectedEllipses > 0) findings.push({ id: "unexpected_ellipsis", severity: "error", message: `Rendered page contains ${unexpectedEllipses} unexpected ellipsis marker(s)`, location: `slide-${String(index + 1).padStart(2, "0")}` });
	}
	return {
		accepted: findings.every((finding) => finding.severity !== "error"),
		checks: {
			qaMode: "real",
			realQaPerformed: true,
			expectedSlides: expected,
			pdfPages: pdf.pageCount,
			rasterSlides: paths.length,
			pdfMagic: true,
			pdfAspectRatioWithinOnePercent: relativeDifference(pdfRatio, expectedRatio) <= 0.01,
			pngMagicAndDimensions: findings.every((finding) => finding.id !== "png_magic" && finding.id !== "raster_dimensions"),
			rasterAspectRatioWithinOnePercent: findings.every((finding) => finding.id !== "raster_aspect_ratio"),
			nonblankEntropyVariance: findings.every((finding) => finding.id !== "blank_raster"),
			authoritativeCopyPresent: findings.every((finding) => finding.id !== "authoritative_copy_missing"),
			unexpectedEllipsesAbsent: findings.every((finding) => finding.id !== "unexpected_ellipsis"),
		},
		findings,
	};
}

function fixtureDocumentQa(paths: string[], analyses: PngAnalysis[], expected: number): QaReport {
	const findings: QaFinding[] = [{ id: "fixture_not_real_qa", severity: "info", message: "Offline fixture rendering is deterministic scaffolding, not real document QA" }];
	if (paths.length !== expected) findings.push({ id: "raster_count", severity: "error", message: `Expected ${expected} fixture rasters, found ${paths.length}` });
	for (let index = 0; index < paths.length; index += 1) {
		const analysis = analyses[index];
		if (!analysis || analysis.width < 320 || analysis.height < 180) findings.push({ id: "raster_dimensions", severity: "error", message: "Fixture raster has invalid dimensions", location: path.basename(paths[index]!) });
	}
	return {
		accepted: findings.every((finding) => finding.severity !== "error"),
		checks: { qaMode: "fixture", realQaPerformed: false, expectedSlides: expected, rasterSlides: paths.length, pngMagicAndDimensions: findings.every((finding) => finding.severity !== "error") },
		findings,
	};
}

async function renderFixtureDocument(pdfPath: string, slidesDirectory: string, count: number): Promise<void> {
	await writeFile(pdfPath, minimalPdf(count), { mode: 0o600 });
	for (let index = 1; index <= count; index += 1) {
		await writeFile(path.join(slidesDirectory, `slide-${String(index).padStart(2, "0")}.png`), solidPng(640, 360, 11 + index * 5, 16 + index * 3, 32 + index * 4), { mode: 0o600 });
	}
}

async function listSlidePaths(slidesDirectory: string): Promise<string[]> {
	return (await readdir(slidesDirectory)).filter((name) => /^slide-\d+\.png$/.test(name)).sort(numericPartSort).map((name) => path.join(slidesDirectory, name));
}

async function writeContactSheet(outputPath: string, slidePaths: string[], analyses: PngAnalysis[]): Promise<void> {
	const columns = 2;
	const thumbW = 480;
	const thumbH = 300;
	const gap = 24;
	const labelHeight = 34;
	const rows = Math.ceil(slidePaths.length / columns);
	const images = await Promise.all(slidePaths.map(async (filePath, index) => {
		const x = (index % columns) * (thumbW + gap) + gap;
		const y = Math.floor(index / columns) * (thumbH + labelHeight + gap) + gap;
		const analysis = analyses[index]!;
		const ratio = Math.min(thumbW / analysis.width, thumbH / analysis.height);
		const width = analysis.width * ratio;
		const height = analysis.height * ratio;
		const imageX = x + (thumbW - width) / 2;
		const imageY = y + (thumbH - height) / 2;
		const data = (await readFile(filePath)).toString("base64");
		return `<rect x="${x}" y="${y}" width="${thumbW}" height="${thumbH}" fill="#ffffff"/><image x="${imageX.toFixed(2)}" y="${imageY.toFixed(2)}" width="${width.toFixed(2)}" height="${height.toFixed(2)}" preserveAspectRatio="xMidYMid meet" href="data:image/png;base64,${data}"/><text x="${x}" y="${y + thumbH + 22}" fill="#334155" font-family="sans-serif" font-size="14">Slide ${index + 1}</text>`;
	}));
	const canvasWidth = columns * (thumbW + gap) + gap;
	const canvasHeight = rows * (thumbH + labelHeight + gap) + gap;
	const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${canvasWidth}" height="${canvasHeight}" viewBox="0 0 ${canvasWidth} ${canvasHeight}"><rect width="100%" height="100%" fill="#e2e8f0"/>${images.join("")}</svg>`;
	await writeFile(outputPath, svg, { mode: 0o600 });
}

async function metadata(filePath: string, mediaType: string, details: Partial<RenderedArtifactMetadata> = {}): Promise<RenderedArtifactMetadata> {
	const bytes = await readFile(filePath);
	return { path: filePath, sha256: createHash("sha256").update(bytes).digest("hex"), bytes: (await stat(filePath)).size, mediaType, ...defined(details) };
}

function defined<T extends object>(value: T): T {
	return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined)) as T;
}

function normalizeCopy(value: string): string {
	return value.normalize("NFKC").replace(/\s+/g, " ").trim().toLocaleLowerCase("en-US");
}

function missingAuthoritativeRuns(expectedRuns: string[], pageText: string): string[] {
	const pageWords = wordCounts(pageText);
	const compactPage = compactCopy(pageText);
	const missing: string[] = [];
	for (const run of expectedRuns) {
		const normalized = normalizeCopy(run);
		const compact = compactCopy(run);
		const letterSpacedChrome = /[A-Z]{2}/.test(run) && run === run.toLocaleUpperCase("en-US");
		if (letterSpacedChrome && compactPage.includes(compact)) continue;
		const runWords = wordCounts(normalized);
		let present = true;
		for (const [word, count] of runWords) {
			if ((pageWords.get(word) ?? 0) < count) { present = false; break; }
		}
		if (!present) {
			missing.push(run);
			continue;
		}
		for (const [word, count] of runWords) pageWords.set(word, (pageWords.get(word) ?? 0) - count);
	}
	return missing;
}

function wordCounts(value: string): Map<string, number> {
	const counts = new Map<string, number>();
	for (const word of normalizeCopy(value).match(/[\p{L}\p{N}]+/gu) ?? []) counts.set(word, (counts.get(word) ?? 0) + 1);
	return counts;
}

function compactCopy(value: string): string {
	return normalizeCopy(value).replace(/[^\p{L}\p{N}]+/gu, "");
}

function ellipsisCount(value: string): number {
	return (value.match(/…|\.\.\./g) ?? []).length;
}

function decodeXml(value: string): string {
	return value.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, "\"").replace(/&apos;/g, "'").replace(/&amp;/g, "&");
}

function relativeDifference(actual: number, expected: number): number {
	return Math.abs(actual / expected - 1);
}

function numericPartSort(left: string, right: string): number {
	return Number(/(\d+)/.exec(left)?.[1] ?? 0) - Number(/(\d+)/.exec(right)?.[1] ?? 0);
}

function minimalPdf(pageCount: number): Buffer {
	const objects: string[] = [];
	const pageIds = Array.from({ length: pageCount }, (_, index) => 3 + index * 2);
	objects.push("<< /Type /Catalog /Pages 2 0 R >>");
	objects.push(`<< /Type /Pages /Kids [${pageIds.map((id) => `${id} 0 R`).join(" ")}] /Count ${pageCount} >>`);
	for (let index = 0; index < pageCount; index += 1) {
		const contentId = 4 + index * 2;
		const stream = `BT /F1 24 Tf 72 400 Td (Fixture slide ${index + 1}) Tj ET`;
		objects.push(`<< /Type /Page /Parent 2 0 R /MediaBox [0 0 960 540] /Resources << /Font << /F1 << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> >> >> /Contents ${contentId} 0 R >>`);
		objects.push(`<< /Length ${Buffer.byteLength(stream)} >>\nstream\n${stream}\nendstream`);
	}
	let output = "%PDF-1.4\n";
	const offsets = [0];
	objects.forEach((object, index) => { offsets.push(Buffer.byteLength(output)); output += `${index + 1} 0 obj\n${object}\nendobj\n`; });
	const xref = Buffer.byteLength(output);
	output += `xref\n0 ${objects.length + 1}\n0000000000 65535 f \n${offsets.slice(1).map((offset) => `${String(offset).padStart(10, "0")} 00000 n `).join("\n")}\ntrailer << /Size ${objects.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
	return Buffer.from(output);
}

function solidPng(width: number, height: number, red: number, green: number, blue: number): Buffer {
	const raw = Buffer.alloc((width * 4 + 1) * height);
	for (let y = 0; y < height; y += 1) {
		const row = y * (width * 4 + 1);
		raw[row] = 0;
		for (let x = 0; x < width; x += 1) {
			const offset = row + 1 + x * 4;
			raw[offset] = red; raw[offset + 1] = green; raw[offset + 2] = blue; raw[offset + 3] = 255;
		}
	}
	const ihdr = Buffer.alloc(13);
	ihdr.writeUInt32BE(width, 0); ihdr.writeUInt32BE(height, 4); ihdr[8] = 8; ihdr[9] = 6;
	return Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), chunk("IHDR", ihdr), chunk("IDAT", deflateSync(raw, { level: 9 })), chunk("IEND", Buffer.alloc(0))]);
}

function chunk(type: string, data: Buffer): Buffer {
	const typeData = Buffer.from(type);
	const length = Buffer.alloc(4); length.writeUInt32BE(data.length);
	const crc = Buffer.alloc(4); crc.writeUInt32BE(pngChecksum(Buffer.concat([typeData, data])) >>> 0);
	return Buffer.concat([length, typeData, data, crc]);
}

function pngChecksum(data: Buffer): number {
	let value = 0xffffffff;
	for (const byte of data) {
		value ^= byte;
		for (let bit = 0; bit < 8; bit += 1) value = (value >>> 1) ^ ((value & 1) ? 0xedb88320 : 0);
	}
	return (value ^ 0xffffffff) >>> 0;
}
