import * as path from "node:path";
import { createRequire } from "node:module";
import { chmod, mkdir, stat } from "node:fs/promises";
import type { PresentationSpec, PresentationTheme, QaFinding, QaReport, SlideSpec } from "../types.ts";
import { MediaFailure } from "../types.ts";
import { CommandRunner } from "../commands.ts";
import { imagePlacement, readRasterDimensions } from "./image-geometry.ts";
import { SLIDE_DIMENSIONS, SlidePlanner, type PlannedObject, type PlannedRect, type PresentationLayoutPlan, type SlideDimensions, validateLayoutPlan } from "./layout-engine.ts";

const COLORS = Object.freeze({ navy: "0B1020", blue: "2563EB", cyan: "38BDF8", white: "F8FAFC", slate: "94A3B8", ink: "172033", paper: "F7F8FC", line: "D7DCE5" });
const require = createRequire(import.meta.url);
const PptxConstructor = require("pptxgenjs") as new () => Presentation;

export interface PptxRenderResult {
	path: string;
	slideCount: number;
	nativeText: Record<string, string[]>;
	layoutKey: "LAYOUT_WIDE" | "LAYOUT_4x3";
	layoutPlan: PresentationLayoutPlan;
}

export class NativePptxRenderer {
	constructor(private readonly runner = new CommandRunner()) {}

	async render(spec: PresentationSpec, theme: PresentationTheme | undefined, outputPath: string, visualAssets: Readonly<Record<string, string>> = {}): Promise<PptxRenderResult> {
		await mkdir(path.dirname(outputPath), { recursive: true, mode: 0o700 });
		const pptx = new PptxConstructor();
		const layoutKey = spec.aspectRatio === "4:3" ? "LAYOUT_4x3" : "LAYOUT_WIDE";
		const dimensions = SLIDE_DIMENSIONS[spec.aspectRatio];
		pptx.layout = layoutKey;
		pptx.author = "Pi Media Workflows";
		pptx.company = "Local operator workflow";
		pptx.subject = "Evidence-first professional presentation";
		pptx.title = spec.title;
		pptx.revision = "1";
		const fontFace = theme?.fontFamily ?? "Aptos";
		pptx.theme = { headFontFace: fontFace, bodyFontFace: fontFace, lang: "en-US" };
		const palette = {
			primary: normalizeColor(theme?.primaryColor, COLORS.navy),
			accent: normalizeColor(theme?.accentColor, COLORS.blue),
			fontFace,
		};
		const nativeText: Record<string, string[]> = {};
		const plans = [];
		for (const slideSpec of spec.slides) {
			const slide = pptx.addSlide();
			const planner = new SlidePlanner(slideSpec.id, dimensions);
			const context: RenderContext = { pptx, slide, planner, dimensions, palette };
			const dark = isDark(slideSpec);
			slide.background = { color: dark ? palette.primary : COLORS.paper };
			addChrome(context, slideSpec, spec.slides.length, dark);
			await renderLayout(context, slideSpec, visualAssets);
			const brandAsset = theme?.brandAssetPaths?.[0];
			if (brandAsset) await addPlannedImage(context, "brand", brandAsset, { x: 0.22, y: 0.12, w: 0.38, h: 0.32 }, "contain", "Brand mark", "header", "brand");
			slide.addNotes(slideSpec.speakerNotes);
			nativeText[slideSpec.id] = expectedText(slideSpec);
			plans.push(planner.plan());
		}
		const layoutPlan: PresentationLayoutPlan = { aspectRatio: spec.aspectRatio, dimensions, slides: plans };
		const plannedQa = validateLayoutPlan(layoutPlan);
		if (!plannedQa.accepted) throw new MediaFailure("VALIDATION_FAILED", "layout_plan", plannedQa.findings.map((finding) => `${finding.location ?? "deck"}: ${finding.message}`).join("; "));
		await pptx.writeFile({ fileName: outputPath, compression: true });
		await chmod(outputPath, 0o600);
		if ((await stat(outputPath)).size < 1_000) throw new MediaFailure("RENDER_FAILED", "pptx", "PPTX output is unexpectedly small");
		return { path: outputPath, slideCount: spec.slides.length, nativeText, layoutKey, layoutPlan };
	}

	async structuralQa(result: PptxRenderResult): Promise<QaReport> {
		const listing = await this.runner.run("unzip", ["-Z1", result.path], { timeoutMs: 20_000 });
		if (listing.exitCode !== 0) throw new MediaFailure("VALIDATION_FAILED", "structural_qa", `PPTX ZIP validation failed: ${listing.stderr.slice(0, 300)}`);
		const entries = listing.stdout.split("\n").filter(Boolean);
		const findings: QaFinding[] = [];
		const required = ["[Content_Types].xml", "ppt/presentation.xml", "ppt/_rels/presentation.xml.rels"];
		for (const entry of required) if (!entries.includes(entry)) findings.push({ id: "zip_relationship", severity: "error", message: `Missing PPTX part ${entry}` });
		const slideEntries = entries.filter((entry) => /^ppt\/slides\/slide\d+\.xml$/.test(entry)).sort(numericPartSort);
		const notesEntries = entries.filter((entry) => /^ppt\/notesSlides\/notesSlide\d+\.xml$/.test(entry));
		if (slideEntries.length !== result.slideCount) findings.push({ id: "slide_count", severity: "error", message: `Expected ${result.slideCount} slide XML parts, found ${slideEntries.length}` });
		if (notesEntries.length !== result.slideCount) findings.push({ id: "notes_count", severity: "error", message: `Expected ${result.slideCount} speaker-note parts, found ${notesEntries.length}` });
		let allSlideXml = "";
		for (const entry of slideEntries) {
			const part = await this.runner.run("unzip", ["-p", result.path, entry], { timeoutMs: 20_000 });
			if (part.exitCode !== 0) findings.push({ id: "slide_xml", severity: "error", message: `Cannot read ${entry}` });
			allSlideXml += part.stdout;
		}
		const presentationPart = await this.runner.run("unzip", ["-p", result.path, "ppt/presentation.xml"], { timeoutMs: 20_000 });
		const size = /<p:sldSz[^>]*cx="(\d+)"[^>]*cy="(\d+)"/.exec(presentationPart.stdout);
		const actualWidth = size ? Number(size[1]) / 914400 : 0;
		const actualHeight = size ? Number(size[2]) / 914400 : 0;
		if (Math.abs(actualWidth - result.layoutPlan.dimensions.width) > 0.01 || Math.abs(actualHeight - result.layoutPlan.dimensions.height) > 0.01) {
			findings.push({ id: "slide_dimensions", severity: "error", message: `PPTX dimensions are ${actualWidth.toFixed(3)}x${actualHeight.toFixed(3)}, expected ${result.layoutPlan.dimensions.width}x${result.layoutPlan.dimensions.height}` });
		}
		const expected = Object.values(result.nativeText).flat();
		const missingCopy = expected.filter((value) => value && !allSlideXml.includes(xmlText(value)));
		if (missingCopy.length) findings.push({ id: "native_text", severity: "error", message: `${missingCopy.length} expected text runs are absent from native slide XML` });
		if (result.layoutPlan.slides.some((slide) => slide.objects.some((object) => object.kind === "image")) && !allSlideXml.includes("noChangeAspect=\"1\"")) {
			findings.push({ id: "image_aspect_lock", severity: "error", message: "An image is missing the native no-change-aspect lock" });
		}
		const layoutQa = validateLayoutPlan(result.layoutPlan);
		findings.push(...layoutQa.findings);
		return {
			accepted: findings.every((item) => item.severity !== "error"),
			checks: {
				zipReadable: listing.exitCode === 0,
				slideXmlCount: slideEntries.length,
				noteXmlCount: notesEntries.length,
				nativeTextRunsExpected: expected.length,
				nativeTextRunsPresent: expected.length - missingCopy.length,
				layoutKey: result.layoutKey,
				slideWidthInches: actualWidth,
				slideHeightInches: actualHeight,
				...Object.fromEntries(Object.entries(layoutQa.checks).map(([key, value]) => [`layout.${key}`, value])),
			},
			findings,
		};
	}
}

type Palette = { primary: string; accent: string; fontFace: string };
interface Slide {
	background: { color: string };
	addShape(shape: string, options: Record<string, unknown>): Slide;
	addText(text: string | Array<{ text: string; options: Record<string, unknown> }>, options: Record<string, unknown>): Slide;
	addImage(options: Record<string, unknown>): Slide;
	addNotes(notes: string): Slide;
}

interface Presentation {
	layout: string;
	author: string;
	company: string;
	subject: string;
	title: string;
	revision: string;
	theme: Record<string, unknown>;
	ShapeType: Record<string, string>;
	addSlide(): Slide;
	writeFile(options: { fileName: string; compression: boolean }): Promise<string>;
}

interface RenderContext {
	pptx: Presentation;
	slide: Slide;
	planner: SlidePlanner;
	dimensions: SlideDimensions;
	palette: Palette;
}

interface TextMetadata {
	intent: string;
	region: "content" | "header" | "footer";
	textRole: "title" | "subtitle" | "body" | "footnote" | "chrome";
	fontSize: number;
	overlapGroup?: string;
}

function addChrome(context: RenderContext, spec: SlideSpec, total: number, dark: boolean): void {
	if (!dark) addPlannedShape(context, "chrome-accent", context.pptx.ShapeType.rect!, { x: 0, y: 0, w: 0.12, h: context.dimensions.height, fill: { color: context.palette.accent }, line: { color: context.palette.accent } }, "Brand accent", "decoration");
	addPlannedText(context, "slide-counter", `${String(spec.order).padStart(2, "0")} / ${String(total).padStart(2, "0")}`, { x: context.dimensions.width - 1.48, y: 7.08, w: 1.05, h: 0.2, fontFace: context.palette.fontFace, fontSize: 9, color: dark ? "CBD5E1" : "667085", align: "right", margin: 0, breakLine: false }, { intent: "Slide counter", region: "footer", textRole: "chrome", fontSize: 9 });
}

async function renderLayout(context: RenderContext, spec: SlideSpec, visualAssets: Readonly<Record<string, string>>): Promise<void> {
	const { dimensions, palette } = context;
	const wide = dimensions.width > 11;
	const contentWidth = dimensions.width - 1.36;
	switch (spec.layout) {
		case "title":
			accentRule(context, "title-rule", 0.68, 1.03, Math.min(1.35, contentWidth));
			addPlannedText(context, "title", spec.title, { x: 0.68, y: 1.32, w: contentWidth, h: 1.65, fontFace: palette.fontFace, fontSize: 31, bold: true, color: COLORS.white, breakLine: false, margin: 0, valign: "mid" }, { intent: "Primary title", region: "content", textRole: "title", fontSize: 31 });
			if (spec.subtitle) addPlannedText(context, "subtitle", spec.subtitle, { x: 0.7, y: 3.1, w: Math.min(contentWidth, wide ? 10.6 : 8.55), h: 1.1, fontFace: palette.fontFace, fontSize: 18, color: "CBD5E1", margin: 0, breakLine: false, valign: "top" }, { intent: "Title context", region: "content", textRole: "subtitle", fontSize: 18 });
			addPlannedText(context, "title-kicker", "EVIDENCE-FIRST • EDITABLE • REVIEWABLE", { x: 0.7, y: 6.42, w: Math.min(5.8, contentWidth), h: 0.22, fontFace: palette.fontFace, fontSize: 10, bold: true, color: COLORS.cyan, charSpacing: 1.2, margin: 0, breakLine: false }, { intent: "Deck quality promise", region: "content", textRole: "chrome", fontSize: 10 });
			break;
		case "section":
			accentRule(context, "section-rule", 0.68, 1.84, 1.2);
			addPlannedText(context, "section-number", String(spec.order).padStart(2, "0"), { x: 0.68, y: 0.78, w: 1.0, h: 0.45, fontFace: palette.fontFace, fontSize: 18, bold: true, color: COLORS.cyan, margin: 0, breakLine: false }, { intent: "Section number", region: "content", textRole: "chrome", fontSize: 18 });
			addPlannedText(context, "section-title", spec.title, { x: 0.68, y: 2.06, w: contentWidth, h: 1.62, fontFace: palette.fontFace, fontSize: 28, bold: true, color: COLORS.white, margin: 0, breakLine: false, valign: "mid" }, { intent: "Section title", region: "content", textRole: "title", fontSize: 28 });
			addBullets(context, spec.bullets, 0.74, 4.0, Math.min(contentWidth - 0.1, wide ? 10.6 : 8.4), 2.15, true, "section-bullets");
			break;
		case "two-column": {
			addTitle(context, spec.title);
			const gap = 0.34;
			const columnWidth = (contentWidth - gap) / 2;
			for (let index = 0; index < 2; index += 1) {
				const block = spec.bodyBlocks[index] ?? { heading: index === 0 ? "Signal" : "Action", text: spec.bullets[index] ?? "Keep the work bounded and reviewable." };
				const x = 0.68 + index * (columnWidth + gap);
				const group = `column-${index + 1}`;
				addPlannedShape(context, `${group}-card`, context.pptx.ShapeType.roundRect!, { x, y: 1.72, w: columnWidth, h: 3.25, rectRadius: 0.08, fill: { color: "FFFFFF" }, line: { color: COLORS.line, width: 1 } }, "Column container", "content", group);
				addPlannedText(context, `${group}-heading`, block.heading ?? `Column ${index + 1}`, { x: x + 0.3, y: 2.08, w: columnWidth - 0.6, h: 0.4, fontFace: palette.fontFace, fontSize: 18, bold: true, color: index === 0 ? palette.accent : palette.primary, margin: 0, breakLine: false }, { intent: "Column heading", region: "content", textRole: "body", fontSize: 18, overlapGroup: group });
				addPlannedText(context, `${group}-body`, block.text, { x: x + 0.3, y: 2.7, w: columnWidth - 0.6, h: 1.85, fontFace: palette.fontFace, fontSize: 18, color: COLORS.ink, margin: 0, breakLine: false, valign: "top" }, { intent: "Column body", region: "content", textRole: "body", fontSize: 18, overlapGroup: group });
			}
			addBullets(context, spec.bullets, 0.76, 5.28, contentWidth - 0.16, 1.22, false, "column-bullets", 8);
			break;
		}
		case "metrics": {
			addTitle(context, spec.title);
			const metrics = (spec.metrics.length ? spec.metrics : [{ value: "1", label: "bounded workflow" }]).slice(0, wide ? 4 : 3);
			const width = contentWidth / metrics.length;
			metrics.forEach((metric, index) => {
				const x = 0.68 + index * width;
				addPlannedText(context, `metric-${index + 1}-value`, metric.value, { x, y: 1.92, w: width - 0.18, h: 1.05, fontFace: palette.fontFace, fontSize: 31, bold: true, color: palette.accent, align: "center", margin: 0, breakLine: false, valign: "mid" }, { intent: "Metric value", region: "content", textRole: "body", fontSize: 31 });
				addPlannedText(context, `metric-${index + 1}-label`, metric.label, { x, y: 3.12, w: width - 0.18, h: 0.82, fontFace: palette.fontFace, fontSize: 18, bold: true, color: COLORS.ink, align: "center", margin: 0, breakLine: false, valign: "top" }, { intent: "Metric label", region: "content", textRole: "body", fontSize: 18 });
			});
			if (spec.metrics.length > metrics.length) addBullets(context, spec.metrics.slice(metrics.length).map((metric) => `${metric.value}: ${metric.label}`), 0.88, 4.08, contentWidth - 0.4, 0.7, false, "metric-overflow", 6);
			addBullets(context, spec.bullets, 1.0, 4.88, dimensions.width - 2.0, 1.58, false, "metric-bullets", 8);
			break;
		}
		case "quote":
			addTitle(context, spec.title);
			addPlannedText(context, "quote-mark", "“", { x: 0.72, y: 1.62, w: 0.75, h: 0.92, fontFace: "Georgia", fontSize: 50, bold: true, color: palette.accent, margin: 0, breakLine: false }, { intent: "Quote decoration", region: "content", textRole: "chrome", fontSize: 50 });
			addPlannedText(context, "quote-copy", spec.bodyBlocks[0]?.text ?? spec.bullets[0] ?? spec.title, { x: 1.48, y: 1.98, w: dimensions.width - 2.35, h: 2.15, fontFace: palette.fontFace, fontSize: 25, bold: true, italic: true, color: palette.primary, margin: 0, breakLine: false, valign: "mid" }, { intent: "Quoted statement", region: "content", textRole: "body", fontSize: 25 });
			addBullets(context, spec.bullets.slice(spec.bodyBlocks.length ? 0 : 1), 1.52, 4.58, dimensions.width - 2.45, 1.65, false, "quote-support", 8);
			break;
		case "timeline": {
			addTitle(context, spec.title);
			const items = (spec.bullets.length ? spec.bullets : ["Plan", "Author", "Render", "Review"]).slice(0, 5);
			items.forEach((item, index) => {
				const y = 1.65 + index * 0.92;
				const group = `timeline-${index + 1}`;
				addPlannedShape(context, `${group}-marker`, context.pptx.ShapeType.ellipse!, { x: 0.8, y: y + 0.08, w: 0.4, h: 0.4, fill: { color: palette.accent }, line: { color: palette.accent } }, "Timeline marker", "content", group);
				addPlannedText(context, `${group}-number`, String(index + 1), { x: 0.8, y: y + 0.13, w: 0.4, h: 0.18, fontFace: palette.fontFace, fontSize: 9, bold: true, color: COLORS.white, align: "center", margin: 0, breakLine: false }, { intent: "Timeline step", region: "content", textRole: "chrome", fontSize: 9, overlapGroup: group });
				addPlannedText(context, `${group}-copy`, item, { x: 1.48, y, w: dimensions.width - 2.25, h: 0.58, fontFace: palette.fontFace, fontSize: 18, bold: true, color: COLORS.ink, margin: 0, breakLine: false, valign: "mid" }, { intent: "Timeline milestone", region: "content", textRole: "body", fontSize: 18 });
			});
			break;
		}
		case "closing":
			accentRule(context, "closing-rule", 0.68, 1.03, 1.2);
			addPlannedText(context, "closing-title", spec.title, { x: 0.68, y: 1.42, w: contentWidth, h: 1.62, fontFace: palette.fontFace, fontSize: 29, bold: true, color: COLORS.white, margin: 0, breakLine: false, valign: "mid" }, { intent: "Closing action", region: "content", textRole: "title", fontSize: 29 });
			addBullets(context, spec.bullets, 0.74, 3.28, Math.min(contentWidth - 0.1, wide ? 10.6 : 8.35), 2.55, true, "closing-bullets", 10);
			addPlannedText(context, "closing-kicker", "NEXT STEP", { x: dimensions.width - 2.1, y: 6.4, w: 1.65, h: 0.22, fontFace: palette.fontFace, fontSize: 10, bold: true, color: COLORS.cyan, align: "right", charSpacing: 1, margin: 0, breakLine: false }, { intent: "Closing label", region: "content", textRole: "chrome", fontSize: 10 });
			break;
		case "image-focus": {
			addTitle(context, spec.title);
			const visualPath = spec.visualAssetIds.map((id) => visualAssets[id]).find(Boolean);
			const box = wide ? { x: 0.68, y: 1.68, w: 7.55, h: 4.55 } : { x: 0.68, y: 1.58, w: contentWidth, h: 3.38 };
			if (visualPath) await addPlannedImage(context, "primary-visual", visualPath, box, "contain", "Primary supporting visual", "content", "primary-visual");
			else {
				addPlannedShape(context, "visual-placeholder", context.pptx.ShapeType.roundRect!, { ...box, fill: { color: "E7ECF5" }, line: { color: "CBD3E1" } }, "Visual placeholder", "content", "visual-placeholder");
				addPlannedText(context, "visual-placeholder-label", "VISUAL ASSET", { x: box.x + box.w * 0.25, y: box.y + box.h * 0.46, w: box.w * 0.5, h: 0.32, fontFace: palette.fontFace, fontSize: 18, bold: true, color: "77839A", align: "center", margin: 0, charSpacing: 1, breakLine: false }, { intent: "Visual placeholder label", region: "content", textRole: "body", fontSize: 18, overlapGroup: "visual-placeholder" });
			}
			if (wide) addBullets(context, spec.bullets, 8.62, 1.9, dimensions.width - 9.3, 4.25, false, "visual-bullets", 9);
			else addBullets(context, spec.bullets, 0.78, 5.12, contentWidth - 0.2, 1.38, false, "visual-bullets", 7);
			break;
		}
		default:
			addTitle(context, spec.title);
			addBullets(context, spec.bullets, 0.82, 1.78, contentWidth - 0.28, 4.72, false, "body-bullets", 12);
	}
	if (spec.sourceFootnotes.length && !isDark(spec)) {
		addPlannedText(context, "source-footnotes", spec.sourceFootnotes.join(" • "), { x: 0.72, y: 6.68, w: dimensions.width - 2.35, h: 0.36, fontFace: palette.fontFace, fontSize: 9, color: "77839A", margin: 0, breakLine: false, valign: "mid" }, { intent: "Source attribution", region: "footer", textRole: "footnote", fontSize: 9 });
	}
}

function addTitle(context: RenderContext, title: string): void {
	addPlannedText(context, "content-title", title, { x: 0.68, y: 0.58, w: context.dimensions.width - 1.36, h: 0.92, fontFace: context.palette.fontFace, fontSize: 25, bold: true, color: context.palette.primary, margin: 0, breakLine: false, valign: "mid" }, { intent: "Slide title", region: "content", textRole: "title", fontSize: 25 });
	addPlannedText(context, "header-label", "PI MEDIA WORKFLOWS", { x: context.dimensions.width - 2.55, y: 0.24, w: 2.0, h: 0.18, fontFace: context.palette.fontFace, fontSize: 8, bold: true, color: context.palette.accent, align: "right", margin: 0, charSpacing: 0.8, breakLine: false }, { intent: "Brand header", region: "header", textRole: "chrome", fontSize: 8 });
}

function addBullets(context: RenderContext, bullets: string[], x: number, y: number, w: number, h: number, dark: boolean, id: string, paraSpaceAfterPt = 12): void {
	if (!bullets.length) return;
	const runs = bullets.map((text, index) => ({ text, options: { bullet: { indent: 18 }, breakLine: index < bullets.length - 1, paraSpaceAfterPt } }));
	addPlannedText(context, id, runs, { x, y, w, h, fontFace: context.palette.fontFace, fontSize: 18, color: dark ? "E2E8F0" : COLORS.ink, margin: 0.05, breakLine: false, valign: "mid" }, { intent: "Supporting bullet copy", region: "content", textRole: "body", fontSize: 18 });
}

function accentRule(context: RenderContext, id: string, x: number, y: number, w: number): void {
	addPlannedShape(context, id, context.pptx.ShapeType.rect!, { x, y, w, h: 0.08, fill: { color: context.palette.accent }, line: { color: context.palette.accent } }, "Section accent", "decoration");
}

function addPlannedText(context: RenderContext, id: string, text: string | Array<{ text: string; options: Record<string, unknown> }>, options: Record<string, unknown>, metadata: TextMetadata): void {
	context.slide.addText(text, options);
	context.planner.add({ id, kind: "text", ...rectFrom(options), intent: metadata.intent, region: metadata.region, textRole: metadata.textRole, fontSize: metadata.fontSize, ...(metadata.overlapGroup ? { overlapGroup: metadata.overlapGroup } : {}) });
}

function addPlannedShape(context: RenderContext, id: string, shape: string, options: Record<string, unknown>, intent: string, region: "content" | "decoration", overlapGroup?: string): void {
	context.slide.addShape(shape, options);
	context.planner.add({ id, kind: "shape", ...rectFrom(options), intent, region, ...(overlapGroup ? { overlapGroup } : {}) });
}

async function addPlannedImage(context: RenderContext, id: string, imagePath: string, box: PlannedRect, mode: "contain" | "cover", intent: string, region: "content" | "header", overlapGroup?: string): Promise<void> {
	const source = await readRasterDimensions(imagePath);
	const placement = imagePlacement(source, box, mode);
	context.slide.addImage({ path: imagePath, ...box, sizing: { type: mode, w: box.w, h: box.h }, transparency: 0 });
	context.planner.add({
		id,
		kind: "image",
		...box,
		intent,
		region,
		...(overlapGroup ? { overlapGroup } : {}),
		image: { sourceWidth: source.width, sourceHeight: source.height, contentRect: placement.contentRect, mode, pixelDensityX: placement.pixelDensityX, pixelDensityY: placement.pixelDensityY, distortion: placement.distortion },
	});
}

function rectFrom(options: Record<string, unknown>): PlannedRect {
	return { x: numberOption(options, "x"), y: numberOption(options, "y"), w: numberOption(options, "w"), h: numberOption(options, "h") };
}

function numberOption(options: Record<string, unknown>, key: string): number {
	const value = options[key];
	if (typeof value !== "number" || !Number.isFinite(value)) throw new MediaFailure("RENDER_FAILED", "layout_plan", `Planned ${key} must be a finite number`);
	return value;
}

function isDark(spec: SlideSpec): boolean {
	return spec.layout === "title" || spec.layout === "section" || spec.layout === "closing";
}

function normalizeColor(value: string | undefined, fallback: string): string {
	return value?.replace(/^#/, "").toUpperCase() ?? fallback;
}

function expectedText(spec: SlideSpec): string[] {
	return [spec.title, spec.subtitle ?? "", ...spec.bullets, ...spec.bodyBlocks.flatMap((block) => [block.heading ?? "", block.text]), ...spec.metrics.flatMap((metric) => [metric.value, metric.label]), ...spec.sourceFootnotes].filter(Boolean);
}

function xmlText(value: string): string {
	return value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/'/g, "&apos;").replace(/"/g, "&quot;");
}

function numericPartSort(left: string, right: string): number {
	return Number(/(\d+)/.exec(left)?.[1] ?? 0) - Number(/(\d+)/.exec(right)?.[1] ?? 0);
}
