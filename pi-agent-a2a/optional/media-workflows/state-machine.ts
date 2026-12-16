import type { RunState } from "./types.ts";
import { MediaFailure } from "./types.ts";

const ACTIVE: RunState[] = [
	"created",
	"claimed",
	"contracted",
	"evidence_ready",
	"planned",
	"generating",
	"authored",
	"rendering",
	"validating",
	"reviewing",
];

const FORWARD: Readonly<Record<RunState, readonly RunState[]>> = Object.freeze({
	created: ["claimed", "failed", "cancelled"],
	claimed: ["contracted", "failed", "cancelled"],
	contracted: ["evidence_ready", "failed", "cancelled"],
	evidence_ready: ["planned", "failed", "cancelled"],
	planned: ["generating", "authored", "failed", "cancelled"],
	generating: ["authored", "failed", "cancelled"],
	authored: ["rendering", "completed", "failed", "cancelled"],
	rendering: ["validating", "failed", "cancelled"],
	validating: ["reviewing", "failed", "cancelled"],
	reviewing: ["completed", "failed", "cancelled"],
	completed: [],
	failed: [],
	cancelled: [],
});

export class MediaStateMachine {
	constructor(private current: RunState = "created") {}

	get state(): RunState {
		return this.current;
	}

	transition(next: RunState): void {
		if (!FORWARD[this.current].includes(next)) {
			throw new MediaFailure(
				"INVALID_STATE_TRANSITION",
				"state",
				`Illegal media workflow transition from ${this.current} to ${next}`,
			);
		}
		this.current = next;
	}

	resume(next: RunState): void {
		if (this.current !== "failed" && this.current !== "cancelled" && !ACTIVE.includes(this.current)) {
			throw new MediaFailure("INVALID_STATE_TRANSITION", "resume", `Cannot resume from ${this.current}`);
		}
		if (!ACTIVE.includes(next) || next === "created") {
			throw new MediaFailure("INVALID_STATE_TRANSITION", "resume", `Invalid resume target ${next}`);
		}
		this.current = next;
	}

	static legalFrom(state: RunState): readonly RunState[] {
		return FORWARD[state];
	}
}
