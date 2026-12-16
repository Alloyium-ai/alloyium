import type { QaFinding, QaReport } from "../types.ts";

export type PresentationAspectRatio = "16:9" | "4:3";
export type PlannedObjectKind = "text" | "shape" | "image";
export type PlannedRegion = "content" | "header" | "footer" | "decoration";

export interface SlideDimensions {
	width: number;
	height: number;
}

export interface PlannedRect {
	x: number;
	y: number;
	w: number;
	h: number;
}

export interface PlannedObject extends PlannedRect {
	id: string;
	kind: PlannedObjectKind;
	intent: string;
	region: PlannedRegion;
	fontSize?: number;
	textRole?: "title" | "subtitle" | "body" | "footnote" | "chrome";
	overlapGroup?: string;
	image?: {
		sourceWidth: number;
		sourceHeight: number;
		contentRect: PlannedRect;
		mode: "contain" | "cover";
		pixelDensityX: number;
		pixelDensityY: number;
		distortion: number;
	};
}

export interface SlideLayoutPlan {
	slideId: string;
	dimensions: SlideDimensions;
	objects: PlannedObject[];
}

export interface PresentationLayoutPlan {
	aspectRatio: PresentationAspectRatio;
	dimensions: SlideDimensions;
	slides: SlideLayoutPlan[];
}

export const SLIDE_DIMENSIONS: Readonly<Record<PresentationAspectRatio, SlideDimensions>> = Object.freeze({
	"16:9": Object.freeze({ width: 13.333, height: 7.5 }),
	"4:3": Object.freeze({ width: 10, height: 7.5 }),
});

const EDGE_EPSILON = 0.002;
const OVERLAP_TOLERANCE_SQUARE_INCHES = 2 / (72 * 72);
const HEADER_BOTTOM = 0.52;
const FOOTER_TOP = 6.7;

export class SlidePlanner {
	readonly objects: PlannedObject[] = [];

	constructor(readonly slideId: string, readonly dimensions: SlideDimensions) {}

	add(object: PlannedObject): PlannedObject {
		this.objects.push(object);
		return object;
	}

	plan(): SlideLayoutPlan {
		return { slideId: this.slideId, dimensions: this.dimensions, objects: [...this.objects] };
	}
}

export function validateLayoutPlan(plan: PresentationLayoutPlan): QaReport {
	const findings: QaFinding[] = [];
	let boundsAccepted = true;
	let protectedRegionsAccepted = true;
	let fontsAccepted = true;
	let overlapsAccepted = true;
	let imageRatiosAccepted = true;
	let pixelDensityAccepted = true;
	let objectCount = 0;

	for (const slide of plan.slides) {
		for (const object of slide.objects) {
			objectCount += 1;
			if (!finiteRect(object) || object.w <= 0 || object.h <= 0 || object.x < -EDGE_EPSILON || object.y < -EDGE_EPSILON || object.x + object.w > slide.dimensions.width + EDGE_EPSILON || object.y + object.h > slide.dimensions.height + EDGE_EPSILON) {
				boundsAccepted = false;
				findings.push({ id: "object_bounds", severity: "error", message: `${object.id} is outside the ${slide.dimensions.width}x${slide.dimensions.height} slide`, location: slide.slideId });
			}
			if (object.region === "content" && (object.y < HEADER_BOTTOM - EDGE_EPSILON || object.y + object.h > FOOTER_TOP + EDGE_EPSILON)) {
				protectedRegionsAccepted = false;
				findings.push({ id: "protected_region", severity: "error", message: `${object.id} intrudes into a protected header or footer`, location: slide.slideId });
			}
			if (object.kind === "text" && object.textRole === "body" && (object.fontSize ?? 0) < 18) {
				fontsAccepted = false;
				findings.push({ id: "minimum_body_font", severity: "error", message: `${object.id} body copy is below 18pt`, location: slide.slideId });
			}
			if (object.kind === "text" && object.textRole === "footnote" && (object.fontSize ?? 0) < 9) {
				fontsAccepted = false;
				findings.push({ id: "minimum_footnote_font", severity: "error", message: `${object.id} footnote copy is below 9pt`, location: slide.slideId });
			}
			if (object.image) {
				if (object.image.distortion > 0.01 + Number.EPSILON) {
					imageRatiosAccepted = false;
					findings.push({ id: "image_distortion", severity: "error", message: `${object.id} image distortion is ${(object.image.distortion * 100).toFixed(2)}%`, location: slide.slideId });
				}
				if (object.image.pixelDensityX < 96 || object.image.pixelDensityY < 96) {
					pixelDensityAccepted = false;
					findings.push({ id: "image_pixel_density", severity: "error", message: `${object.id} effective density is ${object.image.pixelDensityX.toFixed(1)}x${object.image.pixelDensityY.toFixed(1)} PPI; at least 96 PPI is required`, location: slide.slideId });
				}
			}
		}

		const collisionObjects = slide.objects.filter((object) => object.kind !== "shape" || object.region !== "decoration");
		for (let leftIndex = 0; leftIndex < collisionObjects.length; leftIndex += 1) {
			const left = collisionObjects[leftIndex]!;
			for (let rightIndex = leftIndex + 1; rightIndex < collisionObjects.length; rightIndex += 1) {
				const right = collisionObjects[rightIndex]!;
				if (left.overlapGroup && left.overlapGroup === right.overlapGroup) continue;
				const overlap = overlapArea(left, right);
				if (overlap <= OVERLAP_TOLERANCE_SQUARE_INCHES) continue;
				overlapsAccepted = false;
				findings.push({ id: "undeclared_overlap", severity: "error", message: `${left.id} overlaps ${right.id} by ${(overlap * 72 * 72).toFixed(1)} square points`, location: slide.slideId });
			}
		}
	}

	return {
		accepted: findings.every((finding) => finding.severity !== "error"),
		checks: {
			aspectRatio: plan.aspectRatio,
			slideWidthInches: plan.dimensions.width,
			slideHeightInches: plan.dimensions.height,
			plannedObjects: objectCount,
			allObjectsInBounds: boundsAccepted,
			protectedRegionsClear: protectedRegionsAccepted,
			minimumFontsAccepted: fontsAccepted,
			undeclaredOverlapsAbsent: overlapsAccepted,
			imageDistortionWithinOnePercent: imageRatiosAccepted,
			imagePixelDensityAccepted: pixelDensityAccepted,
		},
		findings,
	};
}

function finiteRect(rect: PlannedRect): boolean {
	return [rect.x, rect.y, rect.w, rect.h].every(Number.isFinite);
}

function overlapArea(left: PlannedRect, right: PlannedRect): number {
	const width = Math.max(0, Math.min(left.x + left.w, right.x + right.w) - Math.max(left.x, right.x));
	const height = Math.max(0, Math.min(left.y + left.h, right.y + right.h) - Math.max(left.y, right.y));
	return width * height;
}
