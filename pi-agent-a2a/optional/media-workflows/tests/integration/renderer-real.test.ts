import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { probeExecutable, CommandRunner } from "../../commands.ts";
import { loadMediaConfig } from "../../config.ts";
import { DocumentRenderer } from "../../presentation/document-renderer.ts";
import { fixtureAuthoring } from "../../presentation/fixture-author.ts";
import { NativePptxRenderer } from "../../presentation/pptx-renderer.ts";
import type { PresentationBuildRequest } from "../../types.ts";

const temporary: string[] = [];
const runner = new CommandRunner();
const executableChecks = await Promise.all([
	probeExecutable(runner, "libreoffice", ["--version"]),
	probeExecutable(runner, "pdfinfo", ["-v"]),
	probeExecutable(runner, "pdftotext", ["-v"]),
	probeExecutable(runner, "pdftoppm", ["-v"]),
	probeExecutable(runner, "unzip", ["-v"]),
]);
const executableNames = ["libreoffice", "pdfinfo", "pdftotext", "pdftoppm", "unzip"];
const missingExecutables = executableNames.filter((_, index) => !executableChecks[index]?.available);
if (process.env.MEDIA_REQUIRE_RENDERER === "1" && missingExecutables.length) {
	throw new Error("Missing required renderer tools: " + missingExecutables.join(", "));
}

afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("real presentation renderer", () => {
	for (const aspectRatio of ["16:9", "4:3"] as const) {
		if (missingExecutables.length) {
			test.skip(`renders and validates ${aspectRatio} (missing: ${missingExecutables.join(", ")})`, () => {});
			continue;
		}
		test(`renders and validates ${aspectRatio} using LibreOffice and Poppler`, async () => {
			const directory = await temp();
			const request: PresentationBuildRequest = {
				brief: "Explain the professional evidence workflow and approve a bounded implementation pilot",
				cwd: directory,
				slideCount: 6,
				aspectRatio,
			};
			const authored = fixtureAuthoring(request, []);
			authored.presentation.slides[0]!.title = "A complete evidence-led path from operator intent to an editable and independently reviewed presentation";
			authored.presentation.slides[0]!.subtitle = "This deliberately long subtitle verifies that LibreOffice preserves the entire authoritative statement without clipping its concluding words";
			authored.presentation.slides[2]!.sourceFootnotes = ["Source alpha: deterministic renderer fixture", "Source beta: concluding attribution words remain visible"];
			authored.presentation.slides[3]!.bodyBlocks = [
				{ heading: "Evidence", text: "Source facts remain linked through validation to their final authoritative presentation claims." },
				{ heading: "Execution", text: "Each stage records inputs, outputs, review status, and distinctive concluding verification words." },
			];
			const visualPath = path.join(directory, "square-source.svg");
			await writeFile(visualPath, '<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="1200" viewBox="0 0 1200 1200"><rect width="1200" height="1200" fill="#0b1020"/><circle cx="600" cy="600" r="360" fill="#38bdf8"/></svg>');
			const pptxPath = path.join(directory, "presentation.pptx");
			const pptxRenderer = new NativePptxRenderer();
			const pptx = await pptxRenderer.render(authored.presentation, undefined, pptxPath, { "visual-workflow": visualPath });
			const structuralQa = await pptxRenderer.structuralQa(pptx);
			expect(structuralQa.accepted).toBeTrue();
			expect(pptx.layoutKey).toBe(aspectRatio === "4:3" ? "LAYOUT_4x3" : "LAYOUT_WIDE");
			expect(structuralQa.checks["layout.allObjectsInBounds"]).toBeTrue();
			expect(structuralQa.checks["layout.undeclaredOverlapsAbsent"]).toBeTrue();
			expect(structuralQa.checks["layout.minimumFontsAccepted"]).toBeTrue();
			const image = pptx.layoutPlan.slides.flatMap((slide) => slide.objects).find((object) => object.kind === "image")?.image;
			if (!image) throw new Error("Expected a planned image geometry record");
			expect(image.distortion).toBeLessThanOrEqual(0.01);
			expect(image.contentRect.w / image.contentRect.h).toBeCloseTo(1, 8);

			const config = loadMediaConfig({
				...process.env,
				PI_ASSISTANT_MODE: "dev",
				MEDIA_FAKE_PROVIDERS: "false",
				MEDIA_WORKSPACE_ROOT: path.join(directory, "workspace"),
			});
			const document = await new DocumentRenderer(config).render(pptxPath, directory, 6);
			expect(document.qaMode).toBe("real");
			expect(document.visualQa.accepted).toBeTrue();
			expect(document.visualQa.checks.realQaPerformed).toBeTrue();
			expect(document.visualQa.checks.authoritativeCopyPresent).toBeTrue();
			expect(document.visualQa.checks.unexpectedEllipsesAbsent).toBeTrue();
			expect(document.slidePaths).toHaveLength(6);
			expect(document.pageTexts).toHaveLength(6);
			// PDF line breaks vary with the installed fonts. Require the full copy in order.
			const text = document.pageTexts.map(page => page.replace(/\s+/g, " ").trim());
			expect(text[0]).toContain(authored.presentation.slides[0]!.title);
			expect(text[0]).toContain(authored.presentation.slides[0]!.subtitle!);
			expect(text[2]).toContain("concluding attribution words remain visible");
			expect(text[5]).toContain("06 / 06");
			expect(document.artifacts.pdf.sha256).toMatch(/^[0-9a-f]{64}$/);
			expect(document.artifacts.slides.every((artifact) => artifact.width !== undefined && artifact.height !== undefined && (artifact.entropy ?? 0) > 0)).toBeTrue();
		});
	}
});

async function temp(): Promise<string> {
	const directory = await mkdtemp(path.join(os.tmpdir(), "media-real-renderer-"));
	temporary.push(directory);
	return directory;
}
