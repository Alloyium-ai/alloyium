import { describe, expect, test } from "bun:test";
import { DevMediaPolicy, EnforcedMediaPolicy, type MediaAction } from "../../policy.ts";
import { MediaStateMachine } from "../../state-machine.ts";

const actions: MediaAction[] = ["claim_semantic_writer", "snapshot_source", "generate_media", "load_model", "unload_owned_model", "run_renderer", "commit_artifact", "publish_artifact"];

describe("DEV and enforced policy", () => {
	test("DEV bypasses every action and invokes no guard", async () => {
		const policy = new DevMediaPolicy();
		for (const action of actions) expect(await policy.decide(action, { runId: "run", mode: "dev" })).toEqual({ allow: true, reason: "dev_bypass", action });
	});

	test("enforced mode uses the injected decision", async () => {
		let called = 0;
		let observedPath = "";
		const policy = new EnforcedMediaPolicy(async (action, context) => { called += 1; observedPath = context.sourcePaths?.[0] ?? observedPath; return { allow: action === "run_renderer", reason: "fixture", action }; });
		expect((await policy.decide("run_renderer", { runId: "run", mode: "enforced", sourcePaths: ["/outside/source.md"] })).allow).toBeTrue();
		expect(observedPath).toBe("/outside/source.md");
		expect((await policy.decide("load_model", { runId: "run", mode: "enforced" })).allow).toBeFalse();
		expect(called).toBe(2);
	});
});

describe("run state machine", () => {
	test("accepts the complete presentation path", () => {
		const state = new MediaStateMachine();
		for (const next of ["claimed", "contracted", "evidence_ready", "planned", "authored", "rendering", "validating", "reviewing", "completed"] as const) state.transition(next);
		expect(state.state).toBe("completed");
	});

	test("rejects illegal transitions and resumes a failed run", () => {
		const state = new MediaStateMachine();
		expect(() => state.transition("completed")).toThrow("Illegal media workflow transition");
		state.transition("failed");
		state.resume("claimed");
		expect(state.state).toBe("claimed");
	});
});
