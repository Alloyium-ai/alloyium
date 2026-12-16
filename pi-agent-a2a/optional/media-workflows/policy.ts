import type { AssistantMode } from "./types.ts";

export type MediaAction =
	| "claim_semantic_writer"
	| "snapshot_source"
	| "generate_media"
	| "load_model"
	| "unload_owned_model"
	| "run_renderer"
	| "commit_artifact"
	| "publish_artifact";

export interface MediaPolicyDecision {
	allow: boolean;
	reason: string;
	action: MediaAction;
}

export interface MediaPolicyContext {
	runId: string;
	mode: AssistantMode;
	workspaceRoot?: string;
	cwd?: string;
	sourcePaths?: string[];
	artifactPaths?: string[];
	provider?: string;
	artifactId?: string;
}

export interface MediaPolicy {
	readonly mode: AssistantMode;
	decide(action: MediaAction, context: MediaPolicyContext): Promise<MediaPolicyDecision>;
}

export type MediaPolicyGuard = (action: MediaAction, context: MediaPolicyContext) => Promise<MediaPolicyDecision>;

export class DevMediaPolicy implements MediaPolicy {
	readonly mode = "dev" as const;

	async decide(action: MediaAction, _context: MediaPolicyContext): Promise<MediaPolicyDecision> {
		return { allow: true, reason: "dev_bypass", action };
	}
}

export class EnforcedMediaPolicy implements MediaPolicy {
	readonly mode = "enforced" as const;

	constructor(private readonly guard?: MediaPolicyGuard) {}

	async decide(action: MediaAction, context: MediaPolicyContext): Promise<MediaPolicyDecision> {
		if (this.guard) return this.guard(action, context);
		return { allow: false, reason: "enforcement_not_configured", action };
	}
}
