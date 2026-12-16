import { describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { DocumentRenderer } from "../../presentation/document-renderer.ts";
import { imagePlacement } from "../../presentation/image-geometry.ts";
import { SLIDE_DIMENSIONS, validateLayoutPlan, type PresentationLayoutPlan } from "../../presentation/layout-engine.ts";
import { fixtureConfig } from "../../testing/fakes.ts";

describe("renderer layout planning", () => {
	test("computes undistorted contain geometry and effective pixel density", () => {
		const placement = imagePlacement({ width: 1920, height: 1080 }, { x: 1, y: 1, w: 5, h: 4 }, "contain");
		expect(placement.contentRect.w / placement.contentRect.h).toBeCloseTo(16 / 9, 8);
		expect(placement.distortion).toBeLessThanOrEqual(0.01);
		expect(placement.pixelDensityX).toBeGreaterThan(300);
		expect(placement.pixelDensityY).toBeGreaterThan(300);
	});

	test("rejects out-of-bounds objects, protected-region intrusion, small body copy, and undeclared overlap", () => {
		const dimensions = SLIDE_DIMENSIONS["4:3"];
		const plan: PresentationLayoutPlan = {
			aspectRatio: "4:3",
			dimensions,
			slides: [{
				slideId: "slide-01",
				dimensions,
				objects: [
					{ id: "bad-body", kind: "text", intent: "Body", region: "content", textRole: "body", fontSize: 17, x: 0.5, y: 0.2, w: 3, h: 1 },
					{ id: "overlap", kind: "text", intent: "Other", region: "content", textRole: "body", fontSize: 18, x: 1, y: 0.6, w: 3, h: 1 },
					{ id: "outside", kind: "shape", intent: "Outside", region: "decoration", x: 9.8, y: 7.2, w: 1, h: 1 },
				],
			}],
		};
		const report = validateLayoutPlan(plan);
		expect(report.accepted).toBeFalse();
		expect(report.findings.map((finding) => finding.id)).toContainAllValues(["minimum_body_font", "object_bounds", "protected_region", "undeclared_overlap"]);
	});

	test("permits explicitly declared container/content overlap", () => {
		const dimensions = SLIDE_DIMENSIONS["16:9"];
		const plan: PresentationLayoutPlan = {
			aspectRatio: "16:9",
			dimensions,
			slides: [{
				slideId: "slide-01",
				dimensions,
				objects: [
					{ id: "card", kind: "shape", intent: "Card", region: "content", overlapGroup: "card", x: 1, y: 1, w: 4, h: 3 },
					{ id: "copy", kind: "text", intent: "Card copy", region: "content", overlapGroup: "card", textRole: "body", fontSize: 18, x: 1.3, y: 1.4, w: 3.4, h: 1 },
				],
			}],
		};
		expect(validateLayoutPlan(plan).accepted).toBeTrue();
	});

	test("labels deterministic fixture output as fixture rather than real QA", async () => {
		const directory = await mkdtemp(path.join(os.tmpdir(), "fixture-renderer-"));
		try {
			const result = await new DocumentRenderer(fixtureConfig(path.join(directory, "workspace"))).render(path.join(directory, "unused.pptx"), directory, 2);
			expect(result.qaMode).toBe("fixture");
			expect(result.visualQa.accepted).toBeTrue();
			expect(result.visualQa.checks.realQaPerformed).toBeFalse();
			expect(result.visualQa.findings.some((finding) => finding.id === "fixture_not_real_qa")).toBeTrue();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
});
