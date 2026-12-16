// SPDX-License-Identifier: AGPL-3.0-only
/**
 * Adaptive, endpoint-aware context compaction for Pi.
 *
 * Policy precedence:
 *   exact endpoint + model > endpoint > DEFAULT_POLICY
 *
 * Endpoint identity includes provider AND normalized baseUrl. This matters when
 * multiple OpenAI-compatible endpoints expose the same model ID with different
 * serving limits. Context and output limits are always read from Pi's active
 * model metadata; the policy tables only describe endpoint/model behavior.
 *
 * The extension intentionally leaves Pi's native auto-compaction enabled as a
 * late overflow-recovery safety net. It does not replace Pi's native summary.
 *
 * At the threshold, block and terminate subsequent tool calls so the run ends
 * gracefully. Automatic compaction starts only after agent_end.
 * Defer once when Pi's last assistant usage exceeds its native threshold.
 * If native compaction does not start, the next agent_end starts compaction.
 * adaptive-compaction:hold tells the bridge to queue inbound prompts.
 * adaptive-compaction:release ends that hold exactly once, with its outcome.
 * Never use ctx.abort: TUI mode moves the inbound queues into the editor.
 *
 * Handoff layer (v2). Compaction is lossy no matter how well it is tuned, so the
 * extension also preserves context across it in three ways:
 *
 *   1. Nudge  - at `warnPercent`, strictly below the compaction trigger, the model is
 *               told compaction is approaching and asked to write its own notes while
 *               it still has full context. This is the only point at which the main
 *               agent can use its own tools: `session_before_compact` fires mid-flight
 *               and cannot hand the turn back.
 *   2. Dump   - `session_before_compact` / `session_compact` (and the `/tree` pair)
 *               write the discarded transcript and the resulting summary to disk. This
 *               needs no cooperation from the model and covers `reason: "overflow"`,
 *               which the nudge structurally cannot reach.
 *   3. Pointer- `before_agent_start` appends the handoff paths to the system prompt.
 *               The system prompt is rebuilt every turn and is never summarized away,
 *               so it is the only injection point that survives future compactions.
 */

import { appendFileSync, existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";

import { buildSessionContext, calculateContextTokens, estimateTokens, getLastAssistantUsage } from "@earendil-works/pi-coding-agent";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";

const EXTENSION_VERSION = 3;
const HOLD_WATCHDOG_MS = 45 * 60 * 1000;
const STATUS_KEY = "adaptive-compaction";
const AUDIT_ENTRY_TYPE = "adaptive-compaction";

/** Model-authored handoff notes. The extension never writes or overwrites this file. */
const HANDOFF_NOTES_FILE = "NOTES.md";
/** Env override for the handoff root; relative values resolve against cwd. */
const HANDOFF_DIR_ENV = "PI_HANDOFF_DIR";
const DEFAULT_HANDOFF_DIR = ".pi/handoff";

interface ModelMetadata {
	id: string;
	name?: string;
	api?: string;
	provider: string;
	baseUrl: string;
	contextWindow: number;
	maxTokens: number;
}

interface ContextUsageLike {
	tokens: number | null;
	contextWindow: number;
	percent: number | null;
}

export interface AdaptivePolicy {
	enabled: boolean;
	/** Preferred ceiling before compaction, independent of output headroom. */
	softLimitPercent: number;
	/**
	 * Context percentage at which the model is told compaction is near, so it can write
	 * its own handoff notes while it still has full context. Clamped at runtime to stay
	 * strictly below the effective trigger, which may be lower than softLimitPercent
	 * when output headroom is the binding limiter.
	 */
	warnPercent: number;
	/** Absolute minimum space left for the next response. */
	minHeadroomTokens: number;
	/** Multiply the model's declared maxTokens when reserving output room. */
	outputHeadroomMultiplier: number;
	/** Prevent implausible maxTokens metadata from consuming over this fraction. */
	maxOutputHeadroomPercent: number;
	note: string;
}

export type AdaptivePolicyOverride = Partial<AdaptivePolicy>;

export interface ResolvedAdaptivePolicy extends AdaptivePolicy {
	source: string;
	endpointKey: string;
	modelKey: string;
}

export interface AdaptiveDecision {
	model: ModelMetadata;
	policy: ResolvedAdaptivePolicy;
	contextWindow: number;
	contextWindowSource: "usage" | "model";
	contextWindowMismatch: boolean;
	currentTokens: number | null;
	currentPercent: number | null;
	percentLimitTokens: number;
	outputHeadroomTokens: number;
	requiredHeadroomTokens: number;
	headroomLimitTokens: number;
	triggerTokens: number;
	triggerPercent: number;
	/** Handoff nudge point; always strictly below triggerTokens. */
	warnTokens: number;
	warnPercentEffective: number;
	limiter: "soft-limit" | "output-headroom" | "both";
}

/**
 * Safe fallback for any future endpoint/model not listed below.
 *
 * Effective threshold:
 *   min(softLimitPercent,
 *       100 * (contextWindow - requiredHeadroomTokens) / contextWindow)
 */
export const DEFAULT_POLICY: Readonly<AdaptivePolicy> = Object.freeze({
	enabled: true,
	softLimitPercent: 70,
	warnPercent: 60,
	minHeadroomTokens: 16_384,
	outputHeadroomMultiplier: 1,
	maxOutputHeadroomPercent: 50,
	note: "Metadata-driven fallback for unlisted endpoint/model pairs",
});

export function normalizeBaseUrl(value: string): string {
	const trimmed = value.trim();
	if (!trimmed) return "<unknown>";
	try {
		const url = new URL(trimmed);
		url.hash = "";
		url.search = "";
		url.pathname = url.pathname.replace(/\/+$/, "") || "/";
		return url.toString().replace(/\/$/, "");
	} catch {
		return trimmed.replace(/\/+$/, "");
	}
}

export function endpointPolicyKey(provider: string, baseUrl: string): string {
	return `${provider}@${normalizeBaseUrl(baseUrl)}`;
}

export function exactModelPolicyKey(provider: string, baseUrl: string, modelId: string): string {
	return `${endpointPolicyKey(provider, baseUrl)}::${modelId}`;
}

// Optional tuning belongs to this installation. By default, derive thresholds
// from the active model metadata. A per-model entry overrides its endpoint.
export const ENDPOINT_POLICY_OVERRIDES: Readonly<Record<string, AdaptivePolicyOverride>> = Object.freeze({});
export const MODEL_POLICY_OVERRIDES: Readonly<Record<string, AdaptivePolicyOverride>> = Object.freeze({});

function finitePositive(value: number): boolean {
	return Number.isFinite(value) && value > 0;
}

function validatePolicy(policy: AdaptivePolicy): void {
	if (!(policy.softLimitPercent > 0 && policy.softLimitPercent < 100)) {
		throw new Error(`softLimitPercent must be between 0 and 100; received ${policy.softLimitPercent}`);
	}
	if (!(policy.warnPercent > 0 && policy.warnPercent < policy.softLimitPercent)) {
		throw new Error(
			`warnPercent must be between 0 and softLimitPercent (${policy.softLimitPercent}); received ${policy.warnPercent}`,
		);
	}
	if (!finitePositive(policy.minHeadroomTokens)) {
		throw new Error(`minHeadroomTokens must be positive; received ${policy.minHeadroomTokens}`);
	}
	if (!finitePositive(policy.outputHeadroomMultiplier)) {
		throw new Error(`outputHeadroomMultiplier must be positive; received ${policy.outputHeadroomMultiplier}`);
	}
	if (!(policy.maxOutputHeadroomPercent > 0 && policy.maxOutputHeadroomPercent <= 50)) {
		throw new Error(
			`maxOutputHeadroomPercent must be between 0 and 50; received ${policy.maxOutputHeadroomPercent}`,
		);
	}
}

export function resolveAdaptivePolicy(model: ModelMetadata): ResolvedAdaptivePolicy {
	const endpointKey = endpointPolicyKey(model.provider, model.baseUrl);
	const modelKey = exactModelPolicyKey(model.provider, model.baseUrl, model.id);
	const endpointOverride = ENDPOINT_POLICY_OVERRIDES[endpointKey];
	const modelOverride = MODEL_POLICY_OVERRIDES[modelKey];
	const source = modelOverride
		? `model:${modelKey}`
		: endpointOverride
			? `endpoint:${endpointKey}`
			: "default";
	const policy: AdaptivePolicy = {
		...DEFAULT_POLICY,
		...endpointOverride,
		...modelOverride,
	};
	validatePolicy(policy);
	return { ...policy, source, endpointKey, modelKey };
}

export function computeAdaptiveDecision(
	model: ModelMetadata,
	usage?: ContextUsageLike,
): AdaptiveDecision {
	const policy = resolveAdaptivePolicy(model);
	const usageWindow = usage?.contextWindow;
	const contextWindow = finitePositive(usageWindow ?? 0) ? (usageWindow as number) : model.contextWindow;
	const contextWindowSource = finitePositive(usageWindow ?? 0) ? "usage" : "model";
	if (!finitePositive(contextWindow)) {
		throw new Error(`No positive contextWindow for ${policy.modelKey}`);
	}

	const declaredMaxOutput = finitePositive(model.maxTokens) ? model.maxTokens : policy.minHeadroomTokens;
	const outputHeadroomCap = Math.floor((contextWindow * policy.maxOutputHeadroomPercent) / 100);
	const outputHeadroomTokens = Math.min(
		Math.ceil(declaredMaxOutput * policy.outputHeadroomMultiplier),
		outputHeadroomCap,
	);
	const requiredHeadroomTokens = Math.max(policy.minHeadroomTokens, outputHeadroomTokens);
	if (requiredHeadroomTokens >= contextWindow) {
		throw new Error(
			`Required headroom ${requiredHeadroomTokens} is not smaller than context window ${contextWindow} for ${policy.modelKey}`,
		);
	}

	const percentLimitTokens = Math.floor((contextWindow * policy.softLimitPercent) / 100);
	const headroomLimitTokens = contextWindow - requiredHeadroomTokens;
	const triggerTokens = Math.min(percentLimitTokens, headroomLimitTokens);
	if (!finitePositive(triggerTokens)) {
		throw new Error(`Computed non-positive trigger for ${policy.modelKey}`);
	}

	const limiter =
		percentLimitTokens === headroomLimitTokens
			? "both"
			: percentLimitTokens < headroomLimitTokens
				? "soft-limit"
				: "output-headroom";
	const warnTokens = Math.max(
		1,
		Math.min(Math.floor((contextWindow * policy.warnPercent) / 100), triggerTokens - 1),
	);
	const currentTokens = typeof usage?.tokens === "number" && Number.isFinite(usage.tokens) && usage.tokens >= 0 ? usage.tokens : null;
	const currentPercent =
		currentTokens === null ? null : usage?.percent ?? (currentTokens / contextWindow) * 100;

	return {
		model,
		policy,
		contextWindow,
		contextWindowSource,
		contextWindowMismatch:
			finitePositive(model.contextWindow) && model.contextWindow !== contextWindow,
		currentTokens,
		currentPercent,
		percentLimitTokens,
		outputHeadroomTokens,
		requiredHeadroomTokens,
		headroomLimitTokens,
		triggerTokens,
		triggerPercent: (triggerTokens / contextWindow) * 100,
		warnTokens,
		warnPercentEffective: (warnTokens / contextWindow) * 100,
		limiter,
	};
}

/* --------------------------------------------------------------- handoff --- */

export interface HandoffPaths {
	/** Per-session directory holding NOTES.md and the numbered auto-dumps. */
	dir: string;
	/** Model-authored notes file. Written by the agent, never by this extension. */
	notes: string;
}

function expandHome(value: string): string {
	return value === "~" ? homedir() : value.startsWith("~/") ? join(homedir(), value.slice(2)) : value;
}

export function resolveHandoffRoot(cwd: string, env: Record<string, string | undefined>): string {
	const configured = env[HANDOFF_DIR_ENV]?.trim();
	if (configured) {
		const expanded = expandHome(configured);
		return isAbsolute(expanded) ? expanded : resolve(cwd, expanded);
	}
	return resolve(cwd, DEFAULT_HANDOFF_DIR);
}

function sanitizeSegment(value: string): string {
	const cleaned = value
		.replace(/[^A-Za-z0-9._-]/g, "-")
		// Collapse dot runs so a session id can never produce a ".." path component.
		.replace(/\.{2,}/g, "-")
		.replace(/-{2,}/g, "-")
		.replace(/^[-.]+|[-.]+$/g, "");
	return cleaned || "session";
}

/** Keyed by session id, not cwd: parallel pi sessions in one repo must not collide. */
export function handoffPaths(root: string, sessionId: string): HandoffPaths {
	const dir = join(root, sanitizeSegment(sessionId));
	return { dir, notes: join(dir, HANDOFF_NOTES_FILE) };
}

function safeJson(value: unknown): string {
	try {
		return JSON.stringify(value) ?? String(value);
	} catch {
		return "<unserializable>";
	}
}

function contentToText(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return "";
	const parts: string[] = [];
	for (const raw of content) {
		if (!raw || typeof raw !== "object") continue;
		const block = raw as {
			type?: unknown;
			text?: unknown;
			thinking?: unknown;
			name?: unknown;
			arguments?: unknown;
			mimeType?: unknown;
		};
		if (block.type === "text" && typeof block.text === "string") parts.push(block.text);
		else if (block.type === "thinking" && typeof block.thinking === "string")
			parts.push(`[thinking] ${block.thinking}`);
		else if (block.type === "toolCall")
			parts.push(`[toolCall ${String(block.name ?? "unknown")}] ${safeJson(block.arguments)}`);
		else if (block.type === "image") parts.push(`[image ${String(block.mimeType ?? "unknown")}]`);
	}
	return parts.join("\n");
}

/**
 * Full-fidelity transcript dump.
 *
 * Deliberately does not reuse Pi's serializeConversation(): that truncates every tool
 * result to 2000 characters, which is exactly the detail a handoff doc exists to keep.
 */
export function serializeForHandoff(messages: readonly unknown[]): string {
	const sections: string[] = [];
	for (const raw of messages) {
		if (!raw || typeof raw !== "object") continue;
		const message = raw as {
			role?: unknown;
			summary?: unknown;
			toolName?: unknown;
			customType?: unknown;
			content?: unknown;
		};
		const role = typeof message.role === "string" ? message.role : "unknown";
		if (typeof message.summary === "string") {
			sections.push(`### [prior summary]\n\n${message.summary}`);
			continue;
		}
		const label =
			role === "toolResult"
				? `tool result: ${String(message.toolName ?? "unknown")}`
				: typeof message.customType === "string"
					? `custom: ${message.customType}`
					: role;
		sections.push(`### [${label}]\n\n${contentToText(message.content) || "(empty)"}`);
	}
	return sections.length > 0 ? sections.join("\n\n") : "(nothing to record)";
}

/** Session entries carry messages; compaction/branch entries carry a summary string. */
export function entriesToMessages(entries: readonly unknown[]): unknown[] {
	const out: unknown[] = [];
	for (const raw of entries) {
		if (!raw || typeof raw !== "object") continue;
		const entry = raw as { type?: unknown; message?: unknown; summary?: unknown };
		if (entry.type === "message" && entry.message) out.push(entry.message);
		else if (
			(entry.type === "compaction" || entry.type === "branch_summary") &&
			typeof entry.summary === "string"
		)
			out.push({ role: "summary", summary: entry.summary });
	}
	return out;
}

interface FileOpsLike {
	read?: Set<string> | string[];
	written?: Set<string> | string[];
	edited?: Set<string> | string[];
}

export function renderFileOps(fileOps: FileOpsLike | undefined): string {
	if (!fileOps) return "";
	const section = (title: string, values: Set<string> | string[] | undefined): string => {
		const list = values ? [...values] : [];
		return list.length > 0 ? `**${title}**\n${list.map((value) => `- ${value}`).join("\n")}\n` : "";
	};
	const body = [section("Read", fileOps.read), section("Written", fileOps.written), section("Edited", fileOps.edited)]
		.filter(Boolean)
		.join("\n");
	return body ? `## Files\n\n${body}` : "";
}

function nextDocIndex(dir: string): number {
	if (!existsSync(dir)) return 1;
	let highest = 0;
	for (const name of readdirSync(dir)) {
		const match = /^(\d{3})-/.exec(name);
		if (match) highest = Math.max(highest, Number(match[1]));
	}
	return highest + 1;
}

function docFileName(index: number, kind: string): string {
	return `${String(index).padStart(3, "0")}-${kind}.md`;
}

export function handoffSystemPrompt(paths: HandoffPaths): string {
	return [
		"## Context handoff",
		`This session compacts its context automatically. Your own handoff notes belong at ${paths.notes}.`,
		`Pre-compaction transcripts and the resulting summaries are written alongside them in ${paths.dir}.`,
		"If context was compacted and you are missing detail, read those files before asking the user to repeat anything.",
	].join("\n");
}

interface ModelState {
	armed: boolean;
	/** Re-armed only when usage falls back below warnTokens, so the nudge fires once per climb. */
	warnArmed: boolean;
	lastTokens: number | null;
}

interface PendingTrigger {
	triggerId: string;
	decision: AdaptiveDecision;
}

function formatTokens(tokens: number | null): string {
	if (tokens === null) return "unknown";
	return tokens.toLocaleString("en-US");
}

function formatPercent(percent: number | null): string {
	return percent === null ? "unknown" : `${percent.toFixed(1)}%`;
}

function currentDecision(ctx: ExtensionContext): AdaptiveDecision | undefined {
	if (!ctx.model) return undefined;
	return computeAdaptiveDecision(ctx.model as ModelMetadata, ctx.getContextUsage());
}

interface HandoffStatus {
	enabled: boolean;
	dir?: string;
	notes?: string;
}

function handoffStatusLine(handoff: HandoffStatus): string {
	if (!handoff.enabled) return "handoff docs: off";
	return `handoff docs: on -> ${handoff.dir ?? "(path pending)"}`;
}

function statusText(
	decision: AdaptiveDecision | undefined,
	enabled: boolean,
	compacting: boolean,
	handoff: HandoffStatus,
	state?: ModelState,
): string {
	if (!decision)
		return [`Adaptive compaction: ${enabled ? "on" : "off"}; no active model`, handoffStatusLine(handoff)].join("\n");
	const { model, policy } = decision;
	return [
		`Adaptive compaction: ${enabled && policy.enabled ? "on" : "off"}`,
		`endpoint: ${policy.endpointKey}`,
		`model: ${model.id} (${model.api ?? "unknown API"})`,
		`policy: ${policy.source}`,
		`policy note: ${policy.note}`,
		`context: ${formatTokens(decision.currentTokens)} / ${formatTokens(decision.contextWindow)} (${formatPercent(decision.currentPercent)})`,
		`trigger: ${formatTokens(decision.triggerTokens)} (${decision.triggerPercent.toFixed(1)}%; limiter: ${decision.limiter})`,
		`handoff nudge: ${formatTokens(decision.warnTokens)} (${decision.warnPercentEffective.toFixed(1)}%)`,
		handoffStatusLine(handoff),
		`handoff notes: ${handoff.notes ?? "(path pending)"}`,
		`headroom: ${formatTokens(decision.requiredHeadroomTokens)} (declared max output: ${formatTokens(model.maxTokens)})`,
		`context source: ${decision.contextWindowSource}${decision.contextWindowMismatch ? " (differs from model metadata)" : ""}`,
		`state: ${compacting ? "compacting" : state?.armed === false ? "disarmed until usage falls below trigger" : "armed"}`,
		`nudge state: ${state?.warnArmed === false ? "sent; re-arms below nudge point" : "armed"}`,
	].join("\n");
}

/** Read the project override first. Invalid files or values fall back safely. */
export function readNativeReserveTokens(cwd: string, userHome: string = homedir()): number {
	for (const file of [join(cwd, ".pi/settings.json"), join(userHome, ".pi/agent/settings.json")]) {
		try {
			const value: unknown = JSON.parse(readFileSync(file, "utf8"))?.compaction?.reserveTokens;
			if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
		} catch {
			// A missing or malformed settings file must not stop the session.
		}
	}
	return 16_384;
}

type HoldOutcome = "complete" | "error" | "cancelled" | "native" | "watchdog";

export default function adaptiveCompaction(pi: ExtensionAPI): void {
	let enabled = true;
	let compacting = false;
	let stopRequested = false;
	let holdActive = false;
	let blockedCalls = 0;
	let holdStartedAt: number | undefined;
	let holdSessionId: string | undefined;
	let holdDecision: AdaptiveDecision | undefined;
	let beforeCompactSeen = false;
	let nativeDeferred = false;
	let holdTimer: ReturnType<typeof setTimeout> | undefined;
	let nativeReserveTokens = 16_384;
	// Ignore callbacks from a cycle cancelled by a session or model change.
	let cycleId = 0;
	let pending: PendingTrigger | undefined;
	let pendingWarn: PendingTrigger | undefined;
	let handoffEnabled = true;
	let handoffRoot: string | undefined;
	let lastPaths: HandoffPaths | undefined;
	let handoffErrorReported = false;
	/** Doc opened in session_before_compact, closed by appending the summary in session_compact. */
	let pendingCompactionFile: string | undefined;
	/** Same lifecycle for the /tree pair. */
	let pendingBranchFile: string | undefined;
	const states = new Map<string, ModelState>();
	const reportedPolicyErrors = new Set<string>();

	const notify = (
		ctx: ExtensionContext,
		message: string,
		level: "info" | "warning" | "error" = "info",
	): void => {
		if (ctx.hasUI) ctx.ui.notify(message, level);
	};

	const reportHandoffError = (ctx: ExtensionContext, error: unknown): void => {
		const message = error instanceof Error ? error.message : String(error);
		pi.appendEntry(AUDIT_ENTRY_TYPE, { version: EXTENSION_VERSION, event: "handoff-error", error: message });
		if (handoffErrorReported) return;
		handoffErrorReported = true;
		notify(ctx, `Handoff docs failing: ${message}`, "error");
	};

	const handoffPathsFor = (ctx: ExtensionContext): HandoffPaths | undefined => {
		try {
			const root = handoffRoot ?? resolveHandoffRoot(ctx.cwd, process.env);
			handoffRoot = root;
			lastPaths = handoffPaths(root, ctx.sessionManager.getSessionId());
			return lastPaths;
		} catch (error) {
			reportHandoffError(ctx, error);
			return undefined;
		}
	};

	const handoffStatus = (): HandoffStatus => ({
		enabled: handoffEnabled,
		dir: lastPaths?.dir,
		notes: lastPaths?.notes,
	});

	const writeHandoffDoc = (ctx: ExtensionContext, kind: string, title: string, body: string): string | undefined => {
		if (!handoffEnabled) return undefined;
		const paths = handoffPathsFor(ctx);
		if (!paths) return undefined;
		try {
			mkdirSync(paths.dir, { recursive: true });
			const file = join(paths.dir, docFileName(nextDocIndex(paths.dir), kind));
			const header = `# ${title}\n\n_session ${ctx.sessionManager.getSessionId()} - ${new Date().toISOString()}_\n\n`;
			writeFileSync(file, `${header}${body}\n`, "utf8");
			pi.appendEntry(AUDIT_ENTRY_TYPE, { version: EXTENSION_VERSION, event: "handoff-write", kind, file });
			return file;
		} catch (error) {
			reportHandoffError(ctx, error);
			return undefined;
		}
	};

	const appendHandoffSection = (ctx: ExtensionContext, file: string, body: string): void => {
		try {
			appendFileSync(file, `\n${body}\n`, "utf8");
		} catch (error) {
			reportHandoffError(ctx, error);
		}
	};

	/**
	 * The only point at which the main agent can still use its own tools. Fired below the
	 * compaction trigger, never at or above it: by then compaction is due this cycle and a
	 * nudge would only burn a turn.
	 */
	const sendHandoffNudge = (ctx: ExtensionContext, decision: AdaptiveDecision): void => {
		if (!handoffEnabled) return;
		// One-shot print mode has no further turn to deliver into.
		if (ctx.mode === "print") return;
		const paths = handoffPathsFor(ctx);
		if (!paths) return;
		const text = [
			`Context is at ${formatPercent(decision.currentPercent)} of ${formatTokens(decision.contextWindow)} tokens.`,
			`Automatic compaction runs at ${decision.triggerPercent.toFixed(0)}%, after which everything older than the recent window is replaced by a short summary.`,
			"",
			"Before that happens, write or refresh your handoff notes at:",
			`  ${paths.notes}`,
			"",
			"Record only what a fresh session could not recover on its own: the goal, decisions already made and why, work in flight, exact next steps, key file paths, and the commands that matter. Skip whatever is obvious from the repo. Overwrite the file rather than appending, then carry on with what you were doing.",
		].join("\n");
		try {
			pi.sendUserMessage(text, { deliverAs: "followUp" });
			pi.appendEntry(AUDIT_ENTRY_TYPE, {
				version: EXTENSION_VERSION,
				event: "handoff-nudge",
				notes: paths.notes,
				tokens: decision.currentTokens,
				percent: decision.currentPercent,
				warnTokens: decision.warnTokens,
				triggerTokens: decision.triggerTokens,
			});
			notify(ctx, `Handoff nudge at ${formatPercent(decision.currentPercent)}; notes: ${paths.notes}`, "info");
		} catch (error) {
			reportHandoffError(ctx, error);
		}
	};

	const getDecision = (ctx: ExtensionContext): AdaptiveDecision | undefined => {
		try {
			return currentDecision(ctx);
		} catch (error) {
			const identity = ctx.model
				? exactModelPolicyKey(
						String(ctx.model.provider),
						String(ctx.model.baseUrl),
						String(ctx.model.id),
					)
				: "<no-model>";
			if (!reportedPolicyErrors.has(identity)) {
				reportedPolicyErrors.add(identity);
				notify(ctx, `Adaptive compaction disabled for ${identity}: ${(error as Error).message}`, "error");
				pi.appendEntry(AUDIT_ENTRY_TYPE, {
					version: EXTENSION_VERSION,
					event: "policy-error",
					identity,
					error: (error as Error).message,
				});
			}
			return undefined;
		}
	};

	const getState = (modelKey: string): ModelState => {
		let state = states.get(modelKey);
		if (!state) {
			state = { armed: true, warnArmed: true, lastTokens: null };
			states.set(modelKey, state);
		}
		return state;
	};

	const updateStatus = (ctx: ExtensionContext): void => {
		if (!ctx.hasUI) return;
		const decision = getDecision(ctx);
		if (!enabled || !decision?.policy.enabled) {
			ctx.ui.setStatus(STATUS_KEY, undefined);
			return;
		}
		const state = getState(decision.policy.modelKey);
		const usage = formatPercent(decision.currentPercent);
		const threshold = `${decision.triggerPercent.toFixed(0)}%`;
		const label = compacting ? "adaptive compacting" : `adaptive ${usage}/${threshold}${stopRequested ? " stop" : ""}`;
		ctx.ui.setStatus(STATUS_KEY, ctx.ui.theme.fg(compacting ? "warning" : "muted", label));
	};

	const releaseHold = (outcome: HoldOutcome): void => {
		if (holdTimer) clearTimeout(holdTimer);
		holdTimer = undefined;
		if (!holdActive) return;
		const sessionId = holdSessionId;
		holdActive = false;
		holdStartedAt = undefined;
		holdSessionId = undefined;
		pi.events.emit("adaptive-compaction:release", { sessionId, outcome });
	};

	const resetCycle = (): void => {
		cycleId++;
		stopRequested = false;
		compacting = false;
		pending = undefined;
		pendingWarn = undefined;
		blockedCalls = 0;
		beforeCompactSeen = false;
		nativeDeferred = false;
		holdDecision = undefined;
		releaseHold("cancelled");
	};

	const startHold = (ctx: ExtensionContext, decision: AdaptiveDecision): void => {
		if (holdActive) return;
		cycleId++;
		stopRequested = true;
		holdActive = true;
		holdStartedAt = Date.now();
		holdSessionId = ctx.sessionManager.getSessionId();
		holdDecision = decision;
		blockedCalls = 0;
		beforeCompactSeen = false;
		const payload = {
			sessionId: holdSessionId, tokens: decision.currentTokens,
			triggerTokens: decision.triggerTokens, contextWindow: decision.contextWindow,
			reason: "threshold",
		};
		holdTimer = setTimeout(() => {
			if (!holdActive || beforeCompactSeen) return;
			stopRequested = false;
			const activeDecision = getDecision(ctx);
			if (activeDecision) getState(activeDecision.policy.modelKey).armed = true;
			pi.appendEntry(AUDIT_ENTRY_TYPE, {
				version: EXTENSION_VERSION, event: "watchdog", holdStartedAt,
			});
			releaseHold("watchdog");
			notify(ctx, "Adaptive compaction did not start within 45 minutes; inbound hold released", "error");
			updateStatus(ctx);
		}, HOLD_WATCHDOG_MS);
		holdTimer.unref();
		pi.events.emit("adaptive-compaction:hold", payload);
		pi.appendEntry(AUDIT_ENTRY_TYPE, { version: EXTENSION_VERSION, event: "hold", ...payload });
		notify(ctx, "Adaptive compaction is due; the next tool call will stop the run", "info");
		updateStatus(ctx);
	};

	const cancelBelowTrigger = (ctx: ExtensionContext): boolean => {
		const decision = getDecision(ctx);
		if (!stopRequested || decision?.currentTokens == null || decision.currentTokens >= decision.triggerTokens) return false;
		resetCycle();
		getState(decision.policy.modelKey).armed = true;
		updateStatus(ctx);
		return true;
	};

	const sendResume = (ctx: ExtensionContext, tokensBefore?: number, tokensAfter?: number): void => {
		if (blockedCalls === 0 || ctx.mode === "print") return;
		try {
			const decision = holdDecision ?? getDecision(ctx);
			const paths = handoffPathsFor(ctx);
			if (!decision || !paths) return;
			const window = decision.contextWindow;
			const before = tokensBefore ?? decision.currentTokens;
			// Native completion has no post-compaction usage yet. Estimate its kept context.
			const after = tokensAfter ?? ctx.getContextUsage()?.tokens ??
				buildSessionContext(ctx.sessionManager.getBranch()).messages.reduce((sum, message) => sum + estimateTokens(message), 0);
			const percent = (tokens: number | null): string => tokens === null ? "unknown" : ((tokens / window) * 100).toFixed(1);
			const text = `Context was compacted (${percent(before)}% -> ~${percent(after)}% of ${window} tokens). Your last tool call did not run because compaction was pending. Re-run that step now and continue your task. If you are missing detail, read your handoff notes at ${paths.notes} first.`;
			pi.sendUserMessage(text, { deliverAs: "followUp" });
			pi.appendEntry(AUDIT_ENTRY_TYPE, { version: EXTENSION_VERSION, event: "resume-sent", blockedCalls });
		} catch (error) {
			reportHandoffError(ctx, error);
		}
	};

	const completeCycle = (
		ctx: ExtensionContext, outcome: "complete" | "native", tokensBefore?: number, tokensAfter?: number,
	): void => {
		compacting = false;
		stopRequested = false;
		nativeDeferred = false;
		pending = undefined;
		pendingWarn = undefined;
		sendResume(ctx, tokensBefore, tokensAfter);
		releaseHold(outcome);
		blockedCalls = 0;
		holdDecision = undefined;
		updateStatus(ctx);
	};

	const observe = (ctx: ExtensionContext): void => {
		if (!enabled || compacting) return;
		const decision = getDecision(ctx);
		if (!decision || !decision.policy.enabled || decision.currentTokens === null) return;
		const state = getState(decision.policy.modelKey);
		state.lastTokens = decision.currentTokens;
		if (decision.currentTokens < decision.warnTokens) state.warnArmed = true;
		if (decision.currentTokens < decision.triggerTokens) {
			state.armed = true;
			if (pending?.decision.policy.modelKey === decision.policy.modelKey) pending = undefined;
			if (handoffEnabled && state.warnArmed && decision.currentTokens >= decision.warnTokens && !pendingWarn) {
				state.warnArmed = false;
				pendingWarn = { triggerId: `${Date.now()}-warn`, decision };
			}
			return;
		}
		state.warnArmed = false;
		pendingWarn = undefined;
		if (pending || (!state.armed && !holdActive)) return;
		state.armed = false;
		pending = {
			triggerId: `${Date.now()}-${Math.random().toString(16).slice(2)}`,
			decision,
		};
	};

	const trigger = (ctx: ExtensionContext, candidate: PendingTrigger, source: "automatic" | "command"): void => {
		if (compacting || (nativeDeferred && beforeCompactSeen)) return;
		const liveDecision = getDecision(ctx);
		if (!liveDecision) return;
		if (
			source === "automatic" &&
			(liveDecision.policy.modelKey !== candidate.decision.policy.modelKey ||
				liveDecision.currentTokens === null ||
				liveDecision.currentTokens < liveDecision.triggerTokens)
		) {
			cancelBelowTrigger(ctx);
			pending = undefined;
			return;
		}

		startHold(ctx, liveDecision);
		if (source === "automatic" && !nativeDeferred) {
			// Pi checks assistant usage, without estimates for trailing tool results.
			const usage = getLastAssistantUsage(ctx.sessionManager.getBranch());
			const nativeTokens = usage ? calculateContextTokens(usage) : 0;
			const nativeThreshold = liveDecision.contextWindow - nativeReserveTokens;
			if (usage && nativeTokens > nativeThreshold) {
				nativeDeferred = true;
				pending = candidate;
				pi.appendEntry(AUDIT_ENTRY_TYPE, {
					version: EXTENSION_VERSION, event: "defer-native", triggerId: candidate.triggerId,
					tokens: liveDecision.currentTokens, nativeTokens, nativeThreshold,
				});
				updateStatus(ctx);
				return;
			}
		}
		const activeCycle = cycleId;
		pending = undefined;
		compacting = true;
		const state = getState(liveDecision.policy.modelKey);
		state.armed = false;
		state.warnArmed = false;
		pendingWarn = undefined;
		pi.appendEntry(AUDIT_ENTRY_TYPE, {
			version: EXTENSION_VERSION,
			event: "trigger",
			source,
			triggerId: candidate.triggerId,
			endpoint: liveDecision.policy.endpointKey,
			model: liveDecision.model.id,
			api: liveDecision.model.api,
			policySource: liveDecision.policy.source,
			policy: {
				softLimitPercent: liveDecision.policy.softLimitPercent,
				minHeadroomTokens: liveDecision.policy.minHeadroomTokens,
				outputHeadroomMultiplier: liveDecision.policy.outputHeadroomMultiplier,
				maxOutputHeadroomPercent: liveDecision.policy.maxOutputHeadroomPercent,
				note: liveDecision.policy.note,
			},
			measurement: {
				tokens: liveDecision.currentTokens,
				percent: liveDecision.currentPercent,
				contextWindow: liveDecision.contextWindow,
				declaredMaxTokens: liveDecision.model.maxTokens,
				triggerTokens: liveDecision.triggerTokens,
				triggerPercent: liveDecision.triggerPercent,
				requiredHeadroomTokens: liveDecision.requiredHeadroomTokens,
				limiter: liveDecision.limiter,
			},
		});
		notify(
			ctx,
			`Adaptive compaction: ${liveDecision.model.provider}/${liveDecision.model.id} at ${formatPercent(liveDecision.currentPercent)} (trigger ${liveDecision.triggerPercent.toFixed(1)}%)`,
			"info",
		);
		updateStatus(ctx);

		ctx.compact({
			onComplete: (result) => {
				if (activeCycle !== cycleId) return;
				state.lastTokens = null;
				state.armed = false;
				pi.appendEntry(AUDIT_ENTRY_TYPE, {
					version: EXTENSION_VERSION,
					event: "complete",
					triggerId: candidate.triggerId,
					tokensBefore: result.tokensBefore,
					estimatedTokensAfter: result.estimatedTokensAfter,
				});
				completeCycle(ctx, "complete", result.tokensBefore, result.estimatedTokensAfter);
				notify(ctx, "Adaptive compaction completed", "info");
				updateStatus(ctx);
			},
			onError: (error) => {
				if (activeCycle !== cycleId) return;
				compacting = false;
				stopRequested = false;
				nativeDeferred = false;
				blockedCalls = 0;
				holdDecision = undefined;
				releaseHold("error");
				state.lastTokens = null;
				state.armed = true;
				pi.appendEntry(AUDIT_ENTRY_TYPE, {
					version: EXTENSION_VERSION,
					event: "error",
					triggerId: candidate.triggerId,
					error: error.message,
				});
				notify(ctx, `Adaptive compaction failed: ${error.message}`, "error");
				updateStatus(ctx);
			},
		});
	};

	pi.on("session_start", (_event, ctx) => {
		resetCycle();
		nativeReserveTokens = readNativeReserveTokens(ctx.cwd);
		pending = undefined;
		pendingWarn = undefined;
		pendingCompactionFile = undefined;
		pendingBranchFile = undefined;
		handoffRoot = undefined;
		lastPaths = undefined;
		handoffErrorReported = false;
		compacting = false;
		states.clear();
		handoffPathsFor(ctx);
		updateStatus(ctx);
	});

	pi.on("model_select", (_event, ctx) => {
		resetCycle();
		states.clear();
		updateStatus(ctx);
	});

	pi.on("tool_call", (event) => {
		if (!stopRequested && !compacting) return;
		blockedCalls++;
		pi.appendEntry(AUDIT_ENTRY_TYPE, {
			version: EXTENSION_VERSION, event: "tool-blocked", toolName: event.toolName, blockedCalls,
		});
		return {
			block: true, terminate: true,
			reason: "Context compaction is pending. This step did not run. It will be re-run after compaction.",
		};
	});

	pi.on("turn_end", (_event, ctx) => {
		observe(ctx);
		if (cancelBelowTrigger(ctx)) return;
		if (pending && !compacting && !stopRequested) startHold(ctx, pending.decision);
		updateStatus(ctx);
	});

	pi.on("agent_end", (_event, ctx) => {
		observe(ctx);
		if (cancelBelowTrigger(ctx)) return;
		const candidate = pending;
		if (candidate) {
			pendingWarn = undefined;
			trigger(ctx, candidate, "automatic");
			return;
		}
		const warn = pendingWarn;
		pendingWarn = undefined;
		if (warn) sendHandoffNudge(ctx, warn.decision);
		updateStatus(ctx);
	});

	pi.on("session_before_compact", (event, ctx) => {
		if (holdActive) beforeCompactSeen = true;
		if (!handoffEnabled) return;
		const { preparation, reason, willRetry, customInstructions } = event;
		// turnPrefixMessages first: on a split turn they precede the summarized span.
		const messages = [...preparation.turnPrefixMessages, ...preparation.messagesToSummarize];
		const meta = [
			`- reason: ${reason}${willRetry ? " (turn will be retried)" : ""}`,
			`- tokens before: ${formatTokens(preparation.tokensBefore)}`,
			`- split turn: ${preparation.isSplitTurn}`,
			`- first kept entry: ${preparation.firstKeptEntryId}`,
			customInstructions ? `- custom instructions: ${customInstructions}` : "",
		]
			.filter(Boolean)
			.join("\n");
		const body = [
			meta,
			renderFileOps(preparation.fileOps),
			preparation.previousSummary ? `## Previous summary\n\n${preparation.previousSummary}` : "",
			`## Discarded transcript\n\n${serializeForHandoff(messages)}`,
		]
			.filter(Boolean)
			.join("\n\n");
		pendingCompactionFile = writeHandoffDoc(ctx, "compaction", "Compaction handoff", body);
		// No return value: Pi's own summary generation still runs.
	});

	pi.on("session_compact", (event, ctx) => {
		if (handoffEnabled) {
			const entry = event.compactionEntry;
			const details = entry.details as { readFiles?: string[]; modifiedFiles?: string[] } | undefined;
			const list = (title: string, values: string[] | undefined): string =>
				values && values.length > 0 ? `**${title}**\n${values.map((v) => `- ${v}`).join("\n")}` : "";
			const body = [
				`## Summary (${event.reason}${event.willRetry ? ", turn retried" : ""}${event.fromExtension ? ", from extension" : ""})`,
				entry.summary,
				list("Read files", details?.readFiles),
				list("Modified files", details?.modifiedFiles),
			]
				.filter(Boolean)
				.join("\n\n");
			if (pendingCompactionFile) appendHandoffSection(ctx, pendingCompactionFile, body);
			else writeHandoffDoc(ctx, "compaction", "Compaction summary", body);
			pendingCompactionFile = undefined;
		}
		const decision = getDecision(ctx);
		if (decision) {
			const state = getState(decision.policy.modelKey);
			state.lastTokens = null;
			state.armed = false;
		}
		pending = undefined;
		if (holdActive && !event.fromExtension && (event.reason === "threshold" || event.reason === "overflow")) {
			completeCycle(ctx, "native", event.compactionEntry.tokensBefore);
		}
		updateStatus(ctx);
	});

	pi.on("session_before_tree", (event, ctx) => {
		if (!handoffEnabled) return;
		const { preparation } = event;
		const meta = [
			`- from leaf: ${preparation.oldLeafId ?? "unknown"}`,
			`- to entry: ${preparation.targetId}`,
			`- common ancestor: ${preparation.commonAncestorId ?? "none"}`,
			`- user asked for a summary: ${preparation.userWantsSummary}`,
		].join("\n");
		const body = [
			meta,
			`## Abandoned branch transcript\n\n${serializeForHandoff(entriesToMessages(preparation.entriesToSummarize))}`,
		].join("\n\n");
		pendingBranchFile = writeHandoffDoc(ctx, "branch", "Branch handoff", body);
		// No return value: Pi's own branch summarization still runs.
	});

	pi.on("session_tree", (event, ctx) => {
		if (!handoffEnabled) return;
		const summary = event.summaryEntry?.summary;
		const body = `## Branch summary\n\n${summary ?? "(none generated)"}`;
		if (pendingBranchFile) appendHandoffSection(ctx, pendingBranchFile, body);
		pendingBranchFile = undefined;
	});

	/**
	 * The pointer. Rebuilt every turn and never summarized away, so it is the only
	 * injection point that survives an arbitrary number of future compactions.
	 * The text is stable across turns, so it does not defeat prompt caching.
	 */
	pi.on("before_agent_start", (event, ctx) => {
		if (!handoffEnabled) return;
		const paths = handoffPathsFor(ctx);
		if (!paths) return;
		return { systemPrompt: `${event.systemPrompt}\n\n${handoffSystemPrompt(paths)}` };
	});

	pi.on("session_shutdown", (_event, ctx) => {
		resetCycle();
		if (ctx.hasUI) ctx.ui.setStatus(STATUS_KEY, undefined);
	});

	pi.registerCommand("adaptive-compaction", {
		description: "Inspect or control endpoint/model-aware automatic compaction",
		handler: async (args, ctx) => {
			const parts = args.trim().toLowerCase().split(/\s+/).filter(Boolean);
			const command = parts[0] ?? "status";
			const sub = parts[1] ?? "";
			if (command === "status" || command === "explain") {
				const decision = getDecision(ctx);
				const state = decision ? getState(decision.policy.modelKey) : undefined;
				handoffPathsFor(ctx);
				notify(ctx, [
					statusText(decision, enabled, compacting, handoffStatus(), state),
					`version: ${EXTENSION_VERSION}`,
					`stopRequested: ${stopRequested}; holdActive: ${holdActive}; blockedCalls: ${blockedCalls}`,
					`nativeThreshold: ${decision ? decision.contextWindow - nativeReserveTokens : "unknown"}`,
					`nativeDeferred: ${nativeDeferred}`,
				].join("\n"), "info");
				return;
			}
			if (command === "handoff") {
				const paths = handoffPathsFor(ctx);
				if (sub === "on" || sub === "off") {
					handoffEnabled = sub === "on";
					handoffErrorReported = false;
					notify(
						ctx,
						`Handoff docs ${handoffEnabled ? "enabled" : "disabled"} for this session${handoffEnabled && paths ? ` (${paths.dir})` : ""}`,
						handoffEnabled ? "info" : "warning",
					);
					updateStatus(ctx);
					return;
				}
				if (!paths) {
					notify(ctx, "Handoff paths unavailable", "error");
					return;
				}
				if (sub === "" || sub === "path") {
					notify(ctx, [`dir:   ${paths.dir}`, `notes: ${paths.notes}`].join("\n"), "info");
					return;
				}
				if (sub === "show") {
					const files = existsSync(paths.dir) ? readdirSync(paths.dir).sort() : [];
					const notes = existsSync(paths.notes) ? readFileSync(paths.notes, "utf8") : "";
					const head = notes ? notes.split("\n").slice(0, 40).join("\n") : "(no model-authored notes yet)";
					notify(
						ctx,
						[`dir: ${paths.dir}`, files.length ? files.map((f) => `- ${f}`).join("\n") : "- (empty)", "", head].join("\n"),
						"info",
					);
					return;
				}
				notify(ctx, "Usage: /adaptive-compaction handoff [on|off|path|show]", "warning");
				return;
			}
			if (command === "on") {
				enabled = true;
				if (!holdActive) pending = undefined;
				notify(ctx, "Adaptive compaction enabled for this session", "info");
				updateStatus(ctx);
				return;
			}
			if (command === "off") {
				enabled = false;
				if (!compacting) resetCycle();
				notify(ctx, "Adaptive compaction disabled for this session; Pi native compaction remains enabled", "warning");
				updateStatus(ctx);
				return;
			}
			if (command === "run") {
				const decision = getDecision(ctx);
				if (!decision) {
					notify(ctx, "Cannot compact: no valid active endpoint/model policy", "error");
					return;
				}
				const candidate: PendingTrigger = {
					triggerId: `${Date.now()}-command`,
					decision,
				};
				trigger(ctx, candidate, "command");
				return;
			}
			notify(ctx, "Usage: /adaptive-compaction [status|explain|on|off|run|handoff]", "warning");
		},
	});
}
