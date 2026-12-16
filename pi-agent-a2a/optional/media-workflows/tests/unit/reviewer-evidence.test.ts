import { describe, expect, test } from "bun:test";
import { PiPresentationAuthor } from "../../pi-author.ts";
import { fixtureAuthoring } from "../../presentation/fixture-author.ts";
import { fixtureConfig } from "../../testing/fakes.ts";

describe("independent evidence reviewer", () => {
	test("refutes a supported claim whose cited extracted fact does not support its text", async () => {
		const evidence = [{ id: "evidence-001", sourcePathOrUrl: "fixture", sourceHash: "hash", locator: "line", summary: "Lantern", extractedFacts: ["Lantern provides a bounded task workflow."], collectedAt: new Date(0).toISOString() }];
		const authoring = fixtureAuthoring({ brief: "Explain Lantern", cwd: "/tmp", slideCount: 3 }, evidence);
		authoring.claims[0]!.text = "Lantern guarantees unlimited concurrency.";
		const review = await new PiPresentationAuthor(fixtureConfig("/tmp/media-reviewer-fixture")).review("run", {
			authoring, evidence, qa: { accepted: true, checks: {}, findings: [] },
			renderedPages: authoring.presentation.slides.map((slide, index) => ({ page: index + 1, text: slide.title, sha256: `page-${index}` })),
			artifacts: { pdf: { path: "/tmp/deck.pdf", sha256: "pdf" }, rasters: [], contactSheet: { path: "/tmp/contact.svg", sha256: "contact" } },
		});
		expect(review.verdict).toBe("refute");
		expect(review.claimVerdicts["claim-001"]).toBe("refute");
	});
});
