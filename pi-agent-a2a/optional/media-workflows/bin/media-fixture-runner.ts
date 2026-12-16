import { readFile, rm } from "node:fs/promises";
import * as path from "node:path";
import type { PresentationBuildRequest } from "../types.ts";
import { createFixtureHarness } from "../testing/harness.ts";

const command = process.argv[2] ?? "all";
const extensionRoot = path.resolve(import.meta.dirname, "..");
const fixtureRoot = path.resolve(process.env.MEDIA_WORKSPACE_ROOT ?? path.join(extensionRoot, ".fixture-output"));
const sourceRoot = path.join(extensionRoot, "tests", "fixtures", "open-source-project");
const brief = JSON.parse(await readFile(path.join(extensionRoot, "tests", "fixtures", "briefs", "presentation.json"), "utf8")) as Omit<PresentationBuildRequest, "cwd" | "sourcePaths">;

if (command === "presentation" || command === "all") {
	await presentation("16:9");
	await presentation("4:3");
}
if (command === "resume" || command === "all") {
	for (const interruption of ["authored", "pdf", "claim_review"]) await resume(interruption);
}
if (!["presentation", "resume", "all"].includes(command)) throw new Error(`Unknown fixture command: ${command}`);

async function presentation(aspectRatio: "16:9" | "4:3"): Promise<void> {
	const workspace = path.join(fixtureRoot, `presentation-${aspectRatio.replace(":", "x")}`);
	await rm(workspace, { recursive: true, force: true });
	const { coordinator } = createFixtureHarness(workspace);
	const result = await coordinator.presentationBuild({ ...brief, aspectRatio, idempotencyKey: `fixture-presentation-${aspectRatio}`, cwd: sourceRoot, sourcePaths: ["README.md", "architecture.md"] });
	await assertComplete(coordinator, result, `presentation-${aspectRatio}`);
	console.log(JSON.stringify({ fixture: "presentation", aspectRatio, ...result.value }, null, 2));
}

async function resume(interruption: string): Promise<void> {
	const workspace = path.join(fixtureRoot, `resume-${interruption}`);
	await rm(workspace, { recursive: true, force: true });
	const interrupted = createFixtureHarness(workspace, interruption);
	const first = await interrupted.coordinator.presentationBuild({ ...brief, idempotencyKey: `fixture-resume-${interruption}`, cwd: sourceRoot, sourcePaths: ["README.md", "architecture.md"] });
	if (first.ok || !first.runId) throw new Error(`Resume fixture did not interrupt after ${interruption}`);
	const resumed = createFixtureHarness(workspace);
	const result = await resumed.coordinator.resumePresentation(first.runId);
	await assertComplete(resumed.coordinator, result, `resume-${interruption}`);
	const expectedCache = interruption === "authored" ? "slide_contract" : interruption;
	if (!result.value!.cacheHits.includes(expectedCache)) throw new Error(`Resume fixture did not reuse committed stage ${expectedCache}`);
	console.log(JSON.stringify({ fixture: "resume", interruption, ...result.value }, null, 2));
}

async function assertComplete(coordinator: ReturnType<typeof createFixtureHarness>["coordinator"], result: Awaited<ReturnType<ReturnType<typeof createFixtureHarness>["coordinator"]["presentationBuild"]>>, fixture: string): Promise<void> {
	if (!result.ok || result.value?.state !== "completed") throw new Error(`${fixture} fixture failed: ${JSON.stringify(result.errors)}`);
	const status = await coordinator.status(result.runId!);
	const progress = status.value?.progress as { completedStages?: number; totalStages?: number } | undefined;
	if (progress?.completedStages !== 13 || progress.totalStages !== 13) throw new Error(`${fixture} stage progress is not 13/13: ${JSON.stringify(progress)}`);
}
