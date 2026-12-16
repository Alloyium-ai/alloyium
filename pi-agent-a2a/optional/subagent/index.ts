/**
 * Subagent Tool - Delegate tasks to specialized agents
 *
 * Spawns a separate `pi` process for each subagent invocation,
 * giving it an isolated context window.
 *
 * Supports three modes:
 *   - Single: { agent: "name", task: "..." }
 *   - Parallel: { tasks: [{ agent: "name", task: "..." }, ...] }
 *   - Chain: { chain: [{ agent: "name", task: "... {previous} ..." }, ...] }
 *
 * Uses JSON mode to capture structured output from subagents.
 *
 * Background mode (any of the three modes + `background: true`):
 *   The tool returns a job id immediately instead of blocking the model's turn
 *   until the child process exits. The job keeps running on its own
 *   AbortController; when it finishes, the result is injected into the session
 *   as a custom message (`subagent-job`) delivered as a follow-up turn
 *   (`PI_SUBAGENT_BACKGROUND_LANE=steer` switches the lane). Three companion
 *   tools manage jobs: `subagent_status`, `subagent_wait`, `subagent_cancel`.
 *   Background mode needs a long-lived session (interactive TUI or RPC). In
 *   print/JSON mode the process exits when the prompt finishes, so the tool
 *   silently runs the job inline instead.
 *
 * Early-stop detection
 *   A child can exit 0 with an intermediate assistant message and no tool call.
 *   A role may declare `report_marker` frontmatter; a run whose final assistant
 *   text lacks every declared marker (default: STATUS: / HEAD_SHA:) is resumed,
 *   up to PI_SUBAGENT_INCOMPLETE_RESUMES times (default 2), and then reported
 *   `incomplete`. Each child's raw stdout is written to
 *   <agent dir>/subagent-jobs/<job-id>.jsonl (0700 dir, 0600 file, capped, rotated)
 *   so an early stop can be diagnosed from the tail.
 *
 * `subagent_wait` yields instead of blocking forever:
 *   A wait is cooperative and bounded. It watches for queued session traffic while
 *   it waits, and it never blocks longer than one slice. The slice is configurable
 *   through PI_SUBAGENT_WAIT_SLICE_SECONDS and defaults to 5 seconds. When traffic
 *   arrives, or the slice expires, the tool returns a NONTERMINAL `yielded` result
 *   that ends the turn so the queued traffic can run. The child keeps running
 *   untouched. Call `subagent_wait(job="...")` again to resume coordination.
 *   A wait must be the only tool call in its batch; mixed batches are rejected.
 *   See README.md for the resume pattern and the seconds-not-milliseconds contract.
 */

import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { AgentToolResult, ThinkingLevel } from "@earendil-works/pi-agent-core";
import type { Message } from "@earendil-works/pi-ai";
import {
	CONFIG_DIR_NAME,
	type ExtensionAPI,
	getAgentDir,
	getMarkdownTheme,
	withFileMutationQueue,
} from "@earendil-works/pi-coding-agent";
import type { Theme } from "@earendil-works/pi-coding-agent";
import { Container, Markdown, Spacer, Text } from "@earendil-works/pi-tui";
import { Type } from "typebox";
import { type AgentConfig, type AgentScope, discoverAgents } from "./agents.ts";

const MAX_PARALLEL_TASKS = 8;
const MAX_CONCURRENCY = 4;
/** Running background jobs per session. Each parallel job may itself run up to MAX_CONCURRENCY children. */
const MAX_BACKGROUND_JOBS = 8;
/** Finished jobs kept around so subagent_status can still show them. */
const FINISHED_JOB_RETENTION = 50;
const COLLAPSED_ITEM_COUNT = 10;
const PER_TASK_OUTPUT_CAP = 50 * 1024;

/**
 * Default report markers, used when a role declares no `report_marker`.
 *
 * Every delegated job role in the fleet (coder-*, *-coder, review-worker-*)
 * ships a report contract that starts with `STATUS:` and still requires
 * `HEAD_SHA:`. Accepting either keeps the incomplete check ON for those roles
 * without inventing a heuristic. A role that reports in another vocabulary must
 * declare `report_marker`; the fallback never silently disables the check.
 */
export const DEFAULT_REPORT_MARKERS: readonly string[] = ["STATUS:", "HEAD_SHA:"];
/** Environment variable that caps how many times one child run is resumed. */
export const INCOMPLETE_RESUME_ENV = "PI_SUBAGENT_INCOMPLETE_RESUMES";
/** Default resume budget: two continuation dispatches, then `incomplete`. */
export const DEFAULT_INCOMPLETE_RESUMES = 2;
/**
 * The exact continuation prompt. Fixed text so the model sees the same
 * instruction on every resume, and so the harness can assert it verbatim.
 */
export const CONTINUATION_PROMPT = "You stopped before finishing. Continue the task; end with the required report.";
/**
 * Byte cap on the transcript carried into a continuation prompt. Defence in
 * depth only: the prompt body travels in a prompt file, never in argv, so no
 * argv element can approach the kernel limit. The newest text is kept, because
 * the tail carries the state a resume needs.
 */
const CONTINUATION_TRANSCRIPT_CAP = 200 * 1024;
/**
 * Linux refuses one argv string of `MAX_ARG_STRLEN` bytes or more. A probe on
 * this fleet showed 127 KiB accepted and 128 KiB returned `E2BIG`, so the limit
 * is 131072 bytes and it applies per argument, not to the whole argv.
 *
 * No prompt body is ever an argv element. `spawnChildOnce` passes the prompt file
 * as an `@file` attachment, and pi reads that file into the initial prompt, so the
 * argv element is only the file path. The old shape (`Task: ${promptBody}`) threw
 * `E2BIG` for a continuation of 128-200 KiB and failed the resume it exists for.
 */
export const MAX_ARG_STRLEN_BYTES = 131072;
/** Exit code recorded when the OS reports a signal kill and no numeric code. */
const SIGNAL_EXIT_CODE = 128;
/** Subdirectory of the agent dir that holds one JSONL event log per job. */
export const SUBAGENT_LOG_DIR_NAME = "subagent-jobs";
/** Subdirectory of the agent dir that holds prompt temp files (never the OS temp dir). */
export const SUBAGENT_PROMPT_DIR_NAME = "subagent-prompts";
/** Default per-log-file cap before rotation. */
const DEFAULT_LOG_MAX_BYTES = 8 * 1024 * 1024;
/** Default number of rotated generations kept beside a log file. */
const DEFAULT_LOG_GENERATIONS = 2;
/** customType of the message that carries a finished background job's result. */
const BACKGROUND_RESULT_TYPE = "subagent-job";
/** Delivery lane for finished background jobs. followUp never interrupts the running task; steer does. */
const BACKGROUND_LANE = resolveLane(process.env.PI_SUBAGENT_BACKGROUND_LANE);

function resolveLane(raw: string | undefined): "followUp" | "steer" {
	return (raw ?? "").trim().toLowerCase() === "steer" ? "steer" : "followUp";
}

/**
 * A single `subagent_wait` call never blocks the agent turn for longer than this.
 * Longer caller deadlines are cut into slices so queued session traffic can run.
 * Overridable so tests can run fast; the default is the shipped value.
 */
const MAX_WAIT_SLICE_SECONDS = readPositiveNumberEnv(process.env.PI_SUBAGENT_WAIT_SLICE_SECONDS, 5);
/** How often a blocked wait re-checks the session queue. */
const WAIT_POLL_INTERVAL_MS = readPositiveNumberEnv(process.env.PI_SUBAGENT_WAIT_POLL_MS, 100);

function readPositiveNumberEnv(raw: string | undefined, fallback: number): number {
	const value = Number((raw ?? "").trim());
	return Number.isFinite(value) && value > 0 ? value : fallback;
}

/** Read a non-negative integer from the environment, or return the fallback. */
function readNonNegativeIntEnv(raw: string | undefined, fallback: number): number {
	const text = (raw ?? "").trim();
	// Number("") is 0, so an unset or blank variable must be the fallback, not zero.
	if (!text) return fallback;
	const value = Number(text);
	return Number.isInteger(value) && value >= 0 ? value : fallback;
}

/** The configured resume budget, read per run so a test can set it per scenario. */
export function resolveIncompleteResumeBudget(): number {
	return readNonNegativeIntEnv(process.env[INCOMPLETE_RESUME_ENV], DEFAULT_INCOMPLETE_RESUMES);
}

/**
 * The report markers a child must satisfy. A role that declares none gets the
 * documented default; the check is never disabled by omission.
 */
export function resolveReportMarkers(declared: string[] | undefined): string[] {
	return declared && declared.length > 0 ? declared : [...DEFAULT_REPORT_MARKERS];
}

/** True when the final assistant text carries at least one of the markers. */
export function reportMarkersSatisfied(finalText: string, markers: readonly string[]): boolean {
	return markers.some((marker) => marker.length > 0 && finalText.includes(marker));
}

/** Outcome of one bounded wait slice, before ownership is settled. */
type WaitRace = "completed" | "pending" | "expired" | "aborted";
/** What the model is told the wait ended as. `incomplete` is not a success. */
type WaitOutcome = "completed" | "incomplete" | "yielded" | "timed_out" | "aborted";
/** Why a wait yielded. `slice_expired` is not a caller timeout. */
type WaitYieldReason = "pending_messages" | "slice_expired";

/**
 * Who may emit the canonical terminal result for a finished job.
 * `unclaimed` → `reserved` (one live waiter) → `observed`, or
 * `unclaimed` → `queued_callback` (follow-up sent) → `observed`.
 */
type TerminalOwnership = "unclaimed" | "reserved" | "queued_callback" | "observed";

export type WaitTimeoutValidation = { ok: true; seconds: number | undefined } | { ok: false; message: string };

/**
 * Validate the `timeout` argument. The unit is SECONDS, not milliseconds.
 * Undefined means no caller deadline. Zero means inspect once, immediately.
 */
export function normalizeWaitTimeoutSeconds(raw: unknown): WaitTimeoutValidation {
	if (raw === undefined || raw === null) return { ok: true, seconds: undefined };
	if (typeof raw !== "number" || !Number.isFinite(raw)) {
		return { ok: false, message: "timeout must be a finite number of seconds. Milliseconds are not accepted." };
	}
	if (raw < 0) return { ok: false, message: "timeout must be zero or a positive number of seconds." };
	return { ok: true, seconds: raw };
}

/** Plan for one wait slice: how long it may block, and what its expiry means. */
export interface WaitSlicePlan {
	sliceMs: number;
	expiryKind: "timed_out" | "slice_expired";
}

/**
 * A caller deadline at or under the slice cap ends as a real timeout. A longer
 * deadline is cut into slices, so slice expiry means "give the turn back", not
 * "you waited long enough".
 */
export function planWaitSlice(timeoutSeconds: number | undefined): WaitSlicePlan {
	if (timeoutSeconds === undefined) return { sliceMs: MAX_WAIT_SLICE_SECONDS * 1000, expiryKind: "slice_expired" };
	if (timeoutSeconds <= 0) return { sliceMs: 0, expiryKind: "timed_out" };
	const requestedMs = timeoutSeconds * 1000;
	const capMs = MAX_WAIT_SLICE_SECONDS * 1000;
	if (requestedMs <= capMs) return { sliceMs: requestedMs, expiryKind: "timed_out" };
	return { sliceMs: capMs, expiryKind: "slice_expired" };
}

/** A tool call block recorded from the assistant message that requested it. */
export interface AssistantToolCallRef {
	id: string;
	name: string;
}

/** Tool name the batch guard protects. One constant so the rule and the tool cannot drift. */
export const WAIT_TOOL_NAME = "subagent_wait";

/** How many assistant batches the ledger remembers before it evicts the oldest. */
export const BATCH_LEDGER_LIMIT = 32;

/**
 * Batches are keyed to the assistant message that OWNS them. A mutable "last
 * assistant batch" global is not: a later `message_end` overwrites it, the earlier
 * wait's own id disappears from the batch, and the guard then reads "not mixed".
 * That is a silent pass for a genuinely mixed batch.
 */
export interface BatchLedger {
	/** Record the tool calls of one assistant message. Other roles are ignored. */
	recordAssistantMessage(message: unknown): void;
	/** The batch that owns this tool call id, or undefined when unknown. */
	batchOf(toolCallId: string): readonly AssistantToolCallRef[] | undefined;
	/** Batches currently remembered. */
	trackedBatches(): number;
	/** Tool call ids currently mapped to a batch. */
	trackedCalls(): number;
}

/** Pull the tool call blocks out of a message, tolerating any shape. */
function toolCallRefsOf(message: unknown): AssistantToolCallRef[] {
	const candidate = message as { role?: unknown; content?: unknown } | undefined;
	if (!candidate || candidate.role !== "assistant") return [];
	const blocks = Array.isArray(candidate.content) ? candidate.content : [];
	return blocks
		.filter((block) => typeof block?.id === "string" && typeof block?.name === "string")
		.map((block) => ({ id: block.id as string, name: block.name as string }));
}

/**
 * A ledger of recent assistant tool call batches, indexed by call id.
 * Recording a new batch never changes the attribution of an earlier one.
 */
export function createBatchLedger(limit: number = BATCH_LEDGER_LIMIT): BatchLedger {
	const byCall = new Map<string, readonly AssistantToolCallRef[]>();
	const batches: AssistantToolCallRef[][] = [];
	return {
		recordAssistantMessage(message) {
			const batch = toolCallRefsOf(message);
			if (batch.length === 0) return;
			batches.push(batch);
			for (const call of batch) byCall.set(call.id, batch);
			while (batches.length > Math.max(1, limit)) {
				const evicted = batches.shift();
				if (!evicted) break;
				for (const call of evicted) {
					// Drop only the mapping this batch still owns.
					if (byCall.get(call.id) === evicted) byCall.delete(call.id);
				}
			}
		},
		batchOf(toolCallId) {
			return byCall.get(toolCallId);
		},
		trackedBatches() {
			return batches.length;
		},
		trackedCalls() {
			return byCall.size;
		},
	};
}

/** Why the guard blocked a call. */
export type GuardRule = "mixed_wait_batch" | "unattributed_wait";

export type ToolCallGuardDecision = { action: "allow" } | { action: "block"; rule: GuardRule; reason: string };

function reIssue(jobLabel: string | undefined): string {
	return `subagent_wait(job="${jobLabel ?? "<id>"}")`;
}

function mixedWaitReason(jobLabel: string | undefined): string {
	return (
		`${WAIT_TOOL_NAME} must be the only tool call in its batch. Mixed batches cannot end the turn, ` +
		`so a yield here would be dropped and queued traffic would starve. ` +
		`Re-issue ${reIssue(jobLabel)} on its own.`
	);
}

function siblingReason(toolName: string, jobLabel: string | undefined): string {
	return (
		`Blocked: "${toolName}" shared a batch with ${WAIT_TOOL_NAME}. ` +
		`${WAIT_TOOL_NAME} must be the only tool call in its batch, so every call in that batch is blocked. ` +
		`Re-issue "${toolName}" and ${reIssue(jobLabel)} in separate batches.`
	);
}

function unattributedReason(jobLabel: string | undefined): string {
	return (
		`${WAIT_TOOL_NAME} could not be attributed to an assistant message in this session, so the guard ` +
		`cannot prove it is the only tool call in its batch. Blocked (fail closed). ` +
		`Re-issue ${reIssue(jobLabel)} on its own.`
	);
}

/**
 * Decide one tool call against the batch that owns it.
 *
 * The SDK ends a turn early only when EVERY finalized result in the batch sets
 * `terminate`, so a wait that shares a batch cannot end it. The guard blocks the
 * whole batch: the wait, and every sibling that would otherwise run side effects
 * beside a yield that never lands. A wait we cannot attribute is blocked too —
 * an unattributable call can never be proven sole, and a silent pass is the
 * starvation this rule exists to stop.
 */
export function decideToolCallGuard(options: {
	batch: readonly AssistantToolCallRef[] | undefined;
	toolCallId: string;
	toolName: string;
	waitToolName?: string;
	jobLabel?: string;
}): ToolCallGuardDecision {
	const waitToolName = options.waitToolName ?? WAIT_TOOL_NAME;
	const isWait = options.toolName === waitToolName;
	const batch = options.batch;
	if (!batch) {
		if (!isWait) return { action: "allow" };
		return { action: "block", rule: "unattributed_wait", reason: unattributedReason(options.jobLabel) };
	}
	const mine = batch.filter((call) => call.id === options.toolCallId);
	if (mine.length !== 1) {
		if (!isWait) return { action: "allow" };
		return { action: "block", rule: "unattributed_wait", reason: unattributedReason(options.jobLabel) };
	}
	if (batch.length <= 1) return { action: "allow" };
	const hasWait = batch.some((call) => call.name === waitToolName);
	if (!hasWait) return { action: "allow" };
	return isWait
		? { action: "block", rule: "mixed_wait_batch", reason: mixedWaitReason(options.jobLabel) }
		: { action: "block", rule: "mixed_wait_batch", reason: siblingReason(options.toolName, options.jobLabel) };
}

/**
 * One completion subscription per job, fanned out to the waiters parked right now.
 *
 * A per-invocation `job.promise.then(...)` keeps one closure per wait for the whole
 * life of a long-running job, and promise reactions never raise
 * MaxListenersExceededWarning, so that growth is silent.
 */
export interface CompletionFanOut {
	/** Register a completion listener. Returns its removal function. */
	subscribe(listener: () => void): () => void;
	/** Wake and clear every parked listener. */
	notify(): void;
	/** Listeners still parked. */
	listenerCount(): number;
}

export function createCompletionFanOut(): CompletionFanOut {
	const listeners = new Set<() => void>();
	return {
		subscribe(listener) {
			listeners.add(listener);
			let armed = true;
			return () => {
				if (!armed) return;
				armed = false;
				listeners.delete(listener);
			};
		},
		notify() {
			const parked = Array.from(listeners);
			listeners.clear();
			for (const listener of parked) {
				try {
					listener();
				} catch {
					// One waiter must not break the settle path for the rest.
				}
			}
		},
		listenerCount() {
			return listeners.size;
		},
	};
}

/** Reserve the canonical terminal result for one waiter. False if someone else owns it. */
function reserveTerminalResult(job: BackgroundJob, invocationId: string): boolean {
	if (job.terminalOwnership !== "unclaimed") return false;
	job.terminalOwnership = "reserved";
	job.terminalOwner = invocationId;
	return true;
}

/**
 * Give the reservation back after a yield. The follow-up delivery path can then own
 * the result, so a finished job is never stranded by a waiter that gave up.
 */
function releaseTerminalReservation(job: BackgroundJob, invocationId: string): void {
	if (job.terminalOwnership === "reserved" && job.terminalOwner === invocationId) {
		job.terminalOwnership = "unclaimed";
		job.terminalOwner = undefined;
	}
}

function formatTokens(count: number): string {
	if (count < 1000) return count.toString();
	if (count < 10000) return `${(count / 1000).toFixed(1)}k`;
	if (count < 1000000) return `${Math.round(count / 1000)}k`;
	return `${(count / 1000000).toFixed(1)}M`;
}

function formatElapsed(ms: number): string {
	const s = Math.max(0, Math.round(ms / 1000));
	if (s < 60) return `${s}s`;
	const m = Math.floor(s / 60);
	if (m < 60) return `${m}m${s % 60}s`;
	return `${Math.floor(m / 60)}h${m % 60}m`;
}

function formatUsageStats(
	usage: {
		input: number;
		output: number;
		cacheRead: number;
		cacheWrite: number;
		cost: number;
		contextTokens?: number;
		turns?: number;
	},
	model?: string,
): string {
	const parts: string[] = [];
	if (usage.turns) parts.push(`${usage.turns} turn${usage.turns > 1 ? "s" : ""}`);
	if (usage.input) parts.push(`↑${formatTokens(usage.input)}`);
	if (usage.output) parts.push(`↓${formatTokens(usage.output)}`);
	if (usage.cacheRead) parts.push(`R${formatTokens(usage.cacheRead)}`);
	if (usage.cacheWrite) parts.push(`W${formatTokens(usage.cacheWrite)}`);
	if (usage.cost) parts.push(`$${usage.cost.toFixed(4)}`);
	if (usage.contextTokens && usage.contextTokens > 0) {
		parts.push(`ctx:${formatTokens(usage.contextTokens)}`);
	}
	if (model) parts.push(model);
	return parts.join(" ");
}

function formatToolCall(
	toolName: string,
	args: Record<string, unknown>,
	themeFg: (color: any, text: string) => string,
): string {
	const shortenPath = (p: string) => {
		const home = os.homedir();
		return p.startsWith(home) ? `~${p.slice(home.length)}` : p;
	};

	switch (toolName) {
		case "bash": {
			const command = (args.command as string) || "...";
			const preview = command.length > 60 ? `${command.slice(0, 60)}...` : command;
			return themeFg("muted", "$ ") + themeFg("toolOutput", preview);
		}
		case "read": {
			const rawPath = (args.file_path || args.path || "...") as string;
			const filePath = shortenPath(rawPath);
			const offset = args.offset as number | undefined;
			const limit = args.limit as number | undefined;
			let text = themeFg("accent", filePath);
			if (offset !== undefined || limit !== undefined) {
				const startLine = offset ?? 1;
				const endLine = limit !== undefined ? startLine + limit - 1 : "";
				text += themeFg("warning", `:${startLine}${endLine ? `-${endLine}` : ""}`);
			}
			return themeFg("muted", "read ") + text;
		}
		case "write": {
			const rawPath = (args.file_path || args.path || "...") as string;
			const filePath = shortenPath(rawPath);
			const content = (args.content || "") as string;
			const lines = content.split("\n").length;
			let text = themeFg("muted", "write ") + themeFg("accent", filePath);
			if (lines > 1) text += themeFg("dim", ` (${lines} lines)`);
			return text;
		}
		case "edit": {
			const rawPath = (args.file_path || args.path || "...") as string;
			return themeFg("muted", "edit ") + themeFg("accent", shortenPath(rawPath));
		}
		case "ls": {
			const rawPath = (args.path || ".") as string;
			return themeFg("muted", "ls ") + themeFg("accent", shortenPath(rawPath));
		}
		case "find": {
			const pattern = (args.pattern || "*") as string;
			const rawPath = (args.path || ".") as string;
			return themeFg("muted", "find ") + themeFg("accent", pattern) + themeFg("dim", ` in ${shortenPath(rawPath)}`);
		}
		case "grep": {
			const pattern = (args.pattern || "") as string;
			const rawPath = (args.path || ".") as string;
			return (
				themeFg("muted", "grep ") +
				themeFg("accent", `/${pattern}/`) +
				themeFg("dim", ` in ${shortenPath(rawPath)}`)
			);
		}
		default: {
			const argsStr = JSON.stringify(args);
			const preview = argsStr.length > 50 ? `${argsStr.slice(0, 50)}...` : argsStr;
			return themeFg("accent", toolName) + themeFg("dim", ` ${preview}`);
		}
	}
}

interface UsageStats {
	input: number;
	output: number;
	cacheRead: number;
	cacheWrite: number;
	cost: number;
	contextTokens: number;
	turns: number;
}

interface SingleResult {
	agent: string;
	agentSource: "user" | "project" | "unknown";
	task: string;
	exitCode: number;
	messages: Message[];
	stderr: string;
	usage: UsageStats;
	model?: string;
	stopReason?: string;
	errorMessage?: string;
	step?: number;
	/** Name of the signal that killed the child, when the OS reports one. */
	signal?: string;
	/** True when the child never emitted the role's report marker, even after the resume budget. */
	incomplete?: boolean;
	/** Continuation dispatches this result needed (0 = the first attempt reported). */
	resumes?: number;
}

type JobMode = "single" | "parallel" | "chain";
type JobStatus = "running" | "completed" | "failed" | "cancelled" | "incomplete";

/** Serializable snapshot of a background job, carried in tool/message details for rendering. */
interface JobSummary {
	id: string;
	status: JobStatus;
	mode: JobMode;
	agents: string[];
	label?: string;
	startedAt: number;
	finishedAt?: number;
}

interface SubagentDetails {
	mode: JobMode;
	agentScope: AgentScope;
	projectAgentsDir: string | null;
	results: SingleResult[];
	job?: JobSummary;
	/** Present on `subagent_wait` results. Describes how the wait ended. */
	wait?: WaitDetails;
}

/** Structured wait outcome, carried in tool details so tests and renderers can read it. */
interface WaitDetails {
	jobId: string;
	jobStatus: JobStatus;
	outcome: WaitOutcome;
	yieldReason?: WaitYieldReason;
	/** The canonical terminal result already reached this session by another path. */
	alreadyDelivered?: boolean;
	/** True only if the child's own controller was aborted. A wait never does this. */
	childAborted: boolean;
	/** Requested timeout in seconds, echoed back so the model cannot confuse it with ms. */
	timeoutSeconds?: number;
	/** Milliseconds this invocation actually blocked. */
	blockedMs: number;
	/** Waiters still parked on this job when this invocation exited. */
	activeWaiters?: number;
}

/** Tool result plus the error flag pi reads off tool results (not part of AgentToolResult's declared shape). */
type SubagentResult = AgentToolResult<SubagentDetails> & { isError?: boolean };

function errorResult(text: string, details: SubagentDetails): SubagentResult {
	return { content: [{ type: "text", text }], details, isError: true };
}

interface BackgroundJob extends JobSummary {
	controller: AbortController;
	/** Resolves once the job has settled (never rejects). */
	promise: Promise<SubagentResult>;
	lastUpdate?: SubagentResult;
	result?: SubagentResult;
	/**
	 * Who emits the canonical terminal result. Replaces the old waiter-count
	 * suppression, which could not tell "a waiter will report it" from
	 * "a waiter is merely parked here".
	 */
	terminalOwnership: TerminalOwnership;
	/** Wait invocation that holds the reservation, when ownership is `reserved`. */
	terminalOwner?: string;
	cancelRequested: boolean;
	/** Completion wake-ups for the waiters parked on this job right now. */
	completion: CompletionFanOut;
}

function getFinalOutput(messages: Message[]): string {
	for (let i = messages.length - 1; i >= 0; i--) {
		const msg = messages[i];
		if (msg.role === "assistant") {
			for (const part of msg.content) {
				if (part.type === "text") return part.text;
			}
		}
	}
	return "";
}

function isFailedResult(result: SingleResult): boolean {
	return result.exitCode !== 0 || result.stopReason === "error" || result.stopReason === "aborted";
}

/** True when no child attempt produced the required report. Not a failure, not a success. */
export function isIncompleteResult(result: { results?: SingleResult[] } | undefined): boolean {
	return result?.results?.some((r) => r.incomplete === true) === true;
}

function getResultOutput(result: SingleResult): string {
	if (isFailedResult(result)) {
		return result.errorMessage || result.stderr || getFinalOutput(result.messages) || "(no output)";
	}
	return getFinalOutput(result.messages) || "(no output)";
}

function truncateParallelOutput(output: string): string {
	const byteLength = Buffer.byteLength(output, "utf8");
	if (byteLength <= PER_TASK_OUTPUT_CAP) return output;

	let truncated = output.slice(0, PER_TASK_OUTPUT_CAP);
	while (Buffer.byteLength(truncated, "utf8") > PER_TASK_OUTPUT_CAP) {
		truncated = truncated.slice(0, -1);
	}
	return `${truncated}\n\n[Output truncated: ${byteLength - Buffer.byteLength(truncated, "utf8")} bytes omitted. Full output preserved in tool details.]`;
}

function contentText(content: SubagentResult["content"]): string {
	return content
		.map((c) => (c.type === "text" ? c.text : "(image)"))
		.join("\n")
		.trim();
}

function resultText(result: SubagentResult): string {
	return contentText(result.content);
}

type DisplayItem = { type: "text"; text: string } | { type: "toolCall"; name: string; args: Record<string, any> };

function getDisplayItems(messages: Message[]): DisplayItem[] {
	const items: DisplayItem[] = [];
	for (const msg of messages) {
		if (msg.role === "assistant") {
			for (const part of msg.content) {
				if (part.type === "text") items.push({ type: "text", text: part.text });
				else if (part.type === "toolCall") items.push({ type: "toolCall", name: part.name, args: part.arguments });
			}
		}
	}
	return items;
}

async function mapWithConcurrencyLimit<TIn, TOut>(
	items: TIn[],
	concurrency: number,
	fn: (item: TIn, index: number) => Promise<TOut>,
): Promise<TOut[]> {
	if (items.length === 0) return [];
	const limit = Math.max(1, Math.min(concurrency, items.length));
	const results: TOut[] = new Array(items.length);
	let nextIndex = 0;
	const workers = new Array(limit).fill(null).map(async () => {
		while (true) {
			const current = nextIndex++;
			if (current >= items.length) return;
			results[current] = await fn(items[current], current);
		}
	});
	await Promise.all(workers);
	return results;
}

/**
 * Render accumulated child messages as plain text for a continuation prompt.
 * Bounded because the prompt travels as one argv element, and argv has a hard cap.
 */
export function renderTranscript(messages: Message[], capBytes: number = CONTINUATION_TRANSCRIPT_CAP): string {
	const text = messages.map((message) => renderTranscriptMessage(message)).join("\n\n");
	if (Buffer.byteLength(text, "utf8") <= capBytes) return text;
	// Keep the newest text: the tail carries the state a resume needs.
	let tail = text.slice(-capBytes);
	while (Buffer.byteLength(tail, "utf8") > capBytes) tail = tail.slice(1);
	return `[...earlier transcript truncated...]\n\n${tail}`;
}

function safeJson(value: unknown): string {
	try {
		return JSON.stringify(value) ?? "";
	} catch {
		return "";
	}
}

function renderTranscriptMessage(message: Message): string {
	const content = (message as { content?: unknown }).content;
	const parts: string[] = [];
	if (typeof content === "string") parts.push(content);
	else if (Array.isArray(content)) {
		for (const block of content) {
			if (!block || typeof block !== "object") continue;
			const b = block as { type?: unknown; text?: unknown; name?: unknown; arguments?: unknown };
			if (b.type === "text" && typeof b.text === "string") parts.push(b.text);
			else if (b.type === "toolCall") parts.push(`[tool call ${String(b.name ?? "")}] ${safeJson(b.arguments)}`);
			else if (typeof b.text === "string") parts.push(b.text);
		}
	}
	const body = parts.join("\n").trim();
	return `## ${message.role}${body ? `\n${body}` : ""}`;
}

/**
 * Build the prompt body for a continuation dispatch. The child runs with
 * `--no-session` by design, so the accumulated transcript travels in the prompt.
 */
export function buildContinuationPrompt(originalTask: string, messages: Message[]): string {
	return [
		originalTask,
		"",
		"--- Transcript of your work so far (your previous context was not kept) ---",
		renderTranscript(messages) || "(no messages recorded)",
		"--- End of transcript ---",
		"",
		CONTINUATION_PROMPT,
	].join("\n");
}

/** Directory that holds one JSONL event log per job. */
export function subagentJobsDir(): string {
	return path.join(getAgentDir(), SUBAGENT_LOG_DIR_NAME);
}

/**
 * Append-only JSONL writer for one job's raw child event stream.
 *
 * Every raw stdout line is written as it arrives, so the tail of the file after
 * a crash is the exact last thing the child said. Rotation bounds the file at
 * `PI_SUBAGENT_LOG_MAX_BYTES` (default 8 MiB) and keeps at most
 * `PI_SUBAGENT_LOG_GENERATIONS` rotated files (default 2: `.jsonl.1`, `.jsonl.2`).
 * The directory is 0700 and each file is 0600.
 */
export interface JobEventLog {
	readonly path: string;
	writeLine(line: string): void;
	close(): void;
}

export function createJobEventLog(
	logId: string,
	options: { dir?: string; maxBytes?: number; generations?: number } = {},
): JobEventLog {
	const dir = options.dir ?? subagentJobsDir();
	const maxBytes = options.maxBytes ?? readPositiveNumberEnv(process.env.PI_SUBAGENT_LOG_MAX_BYTES, DEFAULT_LOG_MAX_BYTES);
	const generations =
		options.generations ?? readNonNegativeIntEnv(process.env.PI_SUBAGENT_LOG_GENERATIONS, DEFAULT_LOG_GENERATIONS);
	fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
	try {
		fs.chmodSync(dir, 0o700);
	} catch {
		/* best effort: the dir may predate this change */
	}
	const safeId = logId.replace(/[^\w.-]+/g, "_");
	const file = path.join(dir, `${safeId}.jsonl`);
	const generationPath = (n: number) => (n === 0 ? file : `${file}.${n}`);
	let fd = -1;
	let size = 0;
	const open = () => {
		if (fd >= 0) return;
		fd = fs.openSync(file, "a", 0o600);
		try {
			size = fs.statSync(file).size;
		} catch {
			size = 0;
		}
	};
	const rotate = () => {
		if (fd >= 0) {
			fs.closeSync(fd);
			fd = -1;
		}
		for (let n = generations; n >= 1; n--) {
			if (!fs.existsSync(generationPath(n))) continue;
			if (n === generations) {
				try {
					fs.unlinkSync(generationPath(n));
				} catch {
					/* ignore */
				}
				continue;
			}
			try {
				fs.renameSync(generationPath(n), generationPath(n + 1));
			} catch {
				/* ignore */
			}
		}
		if (generations >= 1 && fs.existsSync(file)) {
			try {
				fs.renameSync(file, generationPath(1));
			} catch {
				/* ignore */
			}
		} else if (generations < 1) {
			try {
				fs.unlinkSync(file);
			} catch {
				/* ignore */
			}
		}
		size = 0;
	};
	return {
		path: file,
		writeLine(line) {
			const raw = line.endsWith("\n") ? line : `${line}\n`;
			const bytes = Buffer.byteLength(raw, "utf8");
			open();
			if (size > 0 && size + bytes > maxBytes) {
				rotate();
				open();
			}
			fs.writeSync(fd, raw);
			size += bytes;
		},
		close() {
			if (fd < 0) return;
			fs.closeSync(fd);
			fd = -1;
		},
	};
}

/**
 * Base directory for prompt temp files. Under the agent dir, never the OS temp
 * dir: the agent dir is the operator's own 0700 tree and does not depend on
 * TMPDIR. Override with PI_SUBAGENT_PROMPT_DIR (the tests point it at a scratch
 * dir rather than the live agent tree).
 */
export function subagentPromptBaseDir(): string {
	const configured = (process.env.PI_SUBAGENT_PROMPT_DIR ?? "").trim();
	return configured || path.join(getAgentDir(), SUBAGENT_PROMPT_DIR_NAME);
}

/** Create one prompt dir (0700) under the prompt base dir. */
async function createPromptDir(): Promise<string> {
	const baseDir = subagentPromptBaseDir();
	await fs.promises.mkdir(baseDir, { recursive: true, mode: 0o700 });
	try {
		await fs.promises.chmod(baseDir, 0o700);
	} catch {
		/* best effort */
	}
	return fs.promises.mkdtemp(path.join(baseDir, "pi-subagent-"));
}

/**
 * Write one prompt file (0600) into a prompt dir and return its path. The child
 * receives the path, never the body.
 */
async function writePromptFile(dir: string, agentName: string, suffix: string, prompt: string): Promise<string> {
	const safeName = agentName.replace(/[^\w.-]+/g, "_");
	const filePath = path.join(dir, `prompt-${safeName}${suffix}.md`);
	await withFileMutationQueue(filePath, async () => {
		await fs.promises.writeFile(filePath, prompt, { encoding: "utf-8", mode: 0o600 });
	});
	return filePath;
}

/** Delete one prompt file. Cleanup never fails a job. */
function removePromptFile(filePath: string): void {
	try {
		fs.unlinkSync(filePath);
	} catch {
		/* ignore */
	}
}

/** Remove a prompt dir, whatever it still holds. Cleanup never fails a job. */
function removePromptDir(dir: string): void {
	try {
		fs.rmSync(dir, { recursive: true, force: true });
	} catch {
		/* ignore */
	}
}

function getPiInvocation(args: string[]): { command: string; args: string[] } {
	const currentScript = process.argv[1];
	const isBunVirtualScript = currentScript?.startsWith("/$bunfs/");
	if (currentScript && !isBunVirtualScript && fs.existsSync(currentScript)) {
		return { command: process.execPath, args: [currentScript, ...args] };
	}

	const execName = path.basename(process.execPath).toLowerCase();
	const isGenericRuntime = /^(node|bun)(\.exe)?$/.test(execName);
	if (!isGenericRuntime) {
		return { command: process.execPath, args };
	}

	return { command: "pi", args };
}

type OnUpdateCallback = (partial: SubagentResult) => void;

/**
 * Per-invocation context threaded into every child spawn. `logId` is the
 * background job id when there is one, so all children of one job write the same
 * JSONL log; a foreground call gets a `run-xxxxxx` id instead.
 */
interface RunContext {
	logId?: string;
}

interface DispatchDefaults {
	model?: string;
	thinkingLevel?: ThinkingLevel;
}

async function runSingleAgent(
	defaultCwd: string,
	dispatchDefaults: DispatchDefaults,
	agents: AgentConfig[],
	agentName: string,
	task: string,
	cwd: string | undefined,
	step: number | undefined,
	signal: AbortSignal | undefined,
	onUpdate: OnUpdateCallback | undefined,
	makeDetails: (results: SingleResult[]) => SubagentDetails,
	runContext: RunContext = {},
): Promise<SingleResult> {
	const agent = agents.find((a) => a.name === agentName);

	if (!agent) {
		const available = agents.map((a) => `"${a.name}"`).join(", ") || "none";
		return {
			agent: agentName,
			agentSource: "unknown",
			task,
			exitCode: 1,
			messages: [],
			stderr: `Unknown agent: "${agentName}". Available agents: ${available}.`,
			usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: 0, turns: 0 },
			step,
		};
	}

	const args: string[] = ["--mode", "json", "-p", "--no-session"];
	const inheritsDispatchConfig = !agent.model;
	const model = agent.model ?? dispatchDefaults.model;
	if (model) args.push("--model", model);
	if (inheritsDispatchConfig && dispatchDefaults.thinkingLevel) {
		args.push("--thinking", dispatchDefaults.thinkingLevel);
	}
	if (agent.tools && agent.tools.length > 0) args.push("--tools", agent.tools.join(","));

	let promptDir: string | null = null;

	const currentResult: SingleResult = {
		agent: agentName,
		agentSource: agent.source,
		task,
		exitCode: 0,
		messages: [],
		stderr: "",
		usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: 0, turns: 0 },
		model,
		step,
	};

	const emitUpdate = () => {
		if (onUpdate) {
			onUpdate({
				content: [{ type: "text", text: getFinalOutput(currentResult.messages) || "(running...)" }],
				details: makeDetails([currentResult]),
			});
		}
	};

	const markers = resolveReportMarkers(agent.reportMarker);
	const maxResumes = resolveIncompleteResumeBudget();
	const logId = runContext.logId ?? `run-${randomBytes(3).toString("hex")}`;
	const eventLog = createJobEventLog(logId);
	let resumes = 0;

	try {
		if (agent.systemPrompt.trim()) {
			promptDir = await createPromptDir();
			args.push("--append-system-prompt", await writePromptFile(promptDir, agent.name, "", agent.systemPrompt));
		}

		for (;;) {
			const attempt = resumes + 1;
			const promptBody = resumes === 0 ? task : buildContinuationPrompt(task, currentResult.messages);
			currentResult.resumes = resumes;
			promptDir ??= await createPromptDir();
			// The body goes in a 0600 prompt file and argv carries only the path: one
			// argv element of 128 KiB returns `E2BIG`, and a continuation is larger.
			const promptFile = await writePromptFile(promptDir, agent.name, `-task-${attempt}`, promptBody);
			let outcome: ChildOutcome;
			try {
				outcome = await spawnChildOnce({
					agent,
					promptFile,
					promptBytes: Buffer.byteLength(promptBody, "utf8"),
					cwd: cwd ?? defaultCwd,
					args,
					signal,
					log: eventLog,
					logId,
					attempt,
					onMessage: (message) => {
						applyMessage(currentResult, message);
						emitUpdate();
					},
					onStderr: (chunk) => {
						currentResult.stderr += chunk;
					},
				});
			} finally {
				removePromptFile(promptFile);
			}
			currentResult.exitCode = outcome.exitCode;
			if (outcome.wasAborted) throw new Error("Subagent was aborted");
			// A signal kill is a failure, not an early stop. Record it and refuse the
			// resume: a continuation would re-run work the operator or the OS ended.
			if (outcome.signal) {
				currentResult.signal = outcome.signal;
				return currentResult;
			}
			// A failed child is never resumed: the exit code already says so.
			if (isFailedResult(currentResult)) return currentResult;
			// The child exited cleanly. A clean exit is not a report: the model can end
			// its turn with an intermediate thought and no tool call, and `pi -p` then
			// exits 0. Only the role's report marker proves the task finished.
			if (reportMarkersSatisfied(getFinalOutput(currentResult.messages), markers)) return currentResult;
			if (resumes >= maxResumes) {
				currentResult.incomplete = true;
				return currentResult;
			}
			resumes += 1;
		}
	} finally {
		eventLog.close();
		if (promptDir) removePromptDir(promptDir);
	}
}

/** Fold one child message into the accumulated result (usage, model, stop reason). */
function applyMessage(result: SingleResult, message: Message): void {
	result.messages.push(message);
	if (message.role !== "assistant") return;
	result.usage.turns++;
	const usage = message.usage;
	if (usage) {
		result.usage.input += usage.input || 0;
		result.usage.output += usage.output || 0;
		result.usage.cacheRead += usage.cacheRead || 0;
		result.usage.cacheWrite += usage.cacheWrite || 0;
		result.usage.cost += usage.cost?.total || 0;
		result.usage.contextTokens = usage.totalTokens || 0;
	}
	if (!result.model && message.model) result.model = message.model;
	if (message.stopReason) result.stopReason = message.stopReason;
	if (message.errorMessage) result.errorMessage = message.errorMessage;
}

/** One child process outcome. Errors and aborts are reported, never thrown. */
interface ChildOutcome {
	exitCode: number;
	/** Signal name when the OS killed the child, else null. */
	signal: string | null;
	wasAborted: boolean;
}

/**
 * Spawn one `pi --mode json -p` child, write every raw stdout line to the job log
 * as it arrives, and resolve when the stream closes. Each call is one attempt;
 * a resume is another call with a continuation prompt.
 */
async function spawnChildOnce(options: {
	agent: AgentConfig;
	/** Path of the 0600 prompt file that holds the body. Never the body itself. */
	promptFile: string;
	promptBytes: number;
	cwd: string;
	args: string[];
	signal: AbortSignal | undefined;
	log: JobEventLog;
	logId: string;
	attempt: number;
	onMessage: (message: Message) => void;
	onStderr: (chunk: string) => void;
}): Promise<ChildOutcome> {
	const { agent, promptFile, promptBytes, cwd, args, signal, log, logId, attempt, onMessage, onStderr } = options;
	// Logging must never break a job; a failed write drops the line.
	const logLine = (line: string) => {
		try {
			log.writeLine(line);
		} catch {
			/* ignore */
		}
	};
	return new Promise<ChildOutcome>((resolve) => {
		// One `@file` element: pi reads the file into the initial prompt, so the child
		// receives the whole body and the argv element is only the path.
		const invocation = getPiInvocation([...args, `@${path.resolve(promptFile)}`]);
		const proc = spawn(invocation.command, invocation.args, {
			cwd,
			// Child processes must never attach as the parent fleet identity.
			env: Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith("A2A_"))),
			shell: false,
			stdio: ["ignore", "pipe", "pipe"],
		});
		logLine(
			JSON.stringify({
				type: "subagent.child_start",
				logId,
				attempt,
				agent: agent.name,
				pid: proc.pid ?? null,
				cwd,
				promptFile,
				promptBytes,
			}),
		);
		let buffer = "";
		let wasAborted = false;

		const processLine = (line: string) => {
			if (!line.trim()) return;
			logLine(line);
			let event: any;
			try {
				event = JSON.parse(line);
			} catch {
				return;
			}
			if (event.type === "message_end" && event.message) {
				onMessage(event.message as Message);
			}
			if (event.type === "tool_result_end" && event.message) {
				onMessage(event.message as Message);
			}
		};

		proc.stdout.on("data", (data) => {
			buffer += data.toString();
			const lines = buffer.split("\n");
			buffer = lines.pop() || "";
			for (const line of lines) processLine(line);
		});

		proc.stderr.on("data", (data) => {
			onStderr(data.toString());
		});

		proc.on("close", (code, signal) => {
			if (buffer.trim()) processLine(buffer);
			logLine(JSON.stringify({ type: "subagent.child_exit", attempt, exitCode: code, signal: signal ?? null }));
			// `code` is null when a signal killed the child. Recording 0 there claimed
			// success for a kill, so the caller could resume a child the OS ended.
			resolve({ exitCode: code ?? (signal ? SIGNAL_EXIT_CODE : 0), signal: signal ?? null, wasAborted });
		});

		proc.on("error", () => {
			logLine(JSON.stringify({ type: "subagent.child_error", attempt, message: "spawn error" }));
			resolve({ exitCode: 1, signal: null, wasAborted });
		});

		if (signal) {
			const killProc = () => {
				wasAborted = true;
				proc.kill("SIGTERM");
				setTimeout(() => {
					if (!proc.killed) proc.kill("SIGKILL");
				}, 5000);
			};
			if (signal.aborted) killProc();
			else signal.addEventListener("abort", killProc, { once: true });
		}
	});
}

const TaskItem = Type.Object({
	agent: Type.String({ description: "Name of the agent to invoke" }),
	task: Type.String({ description: "Task to delegate to the agent" }),
	cwd: Type.Optional(Type.String({ description: "Working directory for the agent process" })),
});

const ChainItem = Type.Object({
	agent: Type.String({ description: "Name of the agent to invoke" }),
	task: Type.String({ description: "Task with optional {previous} placeholder for prior output" }),
	cwd: Type.Optional(Type.String({ description: "Working directory for the agent process" })),
});

const AgentScopeSchema = Type.Enum(["user", "project", "both"], {
	type: "string",
	description: 'Which agent directories to use. Default: "user". Use "both" to include project-local agents.',
	default: "user",
});

const SubagentParams = Type.Object({
	agent: Type.Optional(Type.String({ description: "Name of the agent to invoke (for single mode)" })),
	task: Type.Optional(Type.String({ description: "Task to delegate (for single mode)" })),
	tasks: Type.Optional(Type.Array(TaskItem, { description: "Array of {agent, task} for parallel execution" })),
	chain: Type.Optional(Type.Array(ChainItem, { description: "Array of {agent, task} for sequential execution" })),
	agentScope: Type.Optional(AgentScopeSchema),
	confirmProjectAgents: Type.Optional(
		Type.Boolean({ description: "Prompt before running project-local agents. Default: true.", default: true }),
	),
	cwd: Type.Optional(Type.String({ description: "Working directory for the agent process (single mode)" })),
	background: Type.Optional(
		Type.Boolean({
			description:
				"Run in the background: return a job id immediately instead of waiting. The result is delivered later as a follow-up message. Manage with subagent_status / subagent_wait / subagent_cancel. Default: false.",
			default: false,
		}),
	),
	label: Type.Optional(Type.String({ description: "Short label for a background job (shown in status listings)" })),
});

const JobIdParams = Type.Object({
	job: Type.String({ description: "Background job id, e.g. job-3f9a1c" }),
});

const StatusParams = Type.Object({
	job: Type.Optional(Type.String({ description: "Job id to inspect. Omit to list every background job." })),
});

const WaitParams = Type.Object({
	job: Type.String({ description: "Background job id to wait for" }),
	timeout: Type.Optional(
		Type.Number({
			description:
				"SECONDS to wait before giving up (the job keeps running). Not milliseconds: 3000 means 3000 seconds. " +
				"Omit for no caller deadline. Zero inspects the job once without blocking. " +
				`Each call blocks at most ${MAX_WAIT_SLICE_SECONDS} seconds, then yields so queued session traffic can run.`,
		}),
	),
});

type JobRunner = (signal: AbortSignal | undefined, onUpdate: OnUpdateCallback | undefined) => Promise<SubagentResult>;

interface JobRequest {
	mode: JobMode;
	agent?: string;
	task?: string;
	cwd?: string;
	tasks?: Array<{ agent: string; task: string; cwd?: string }>;
	chain?: Array<{ agent: string; task: string; cwd?: string }>;
}

/**
 * Build a runner for one subagent request. The runner owns the whole
 * chain/parallel/single logic and is invoked either inline (foreground, with the
 * tool call's own signal) or detached (background, with the job's controller).
 */
function createJobRunner(
	request: JobRequest,
	defaultCwd: string,
	dispatchDefaults: DispatchDefaults,
	agents: AgentConfig[],
	makeDetails: (mode: JobMode) => (results: SingleResult[]) => SubagentDetails,
	runContext: RunContext,
): JobRunner {
	return async (signal, onUpdate) => {
		if (request.mode === "chain" && request.chain) {
			const results: SingleResult[] = [];
			let previousOutput = "";

			for (let i = 0; i < request.chain.length; i++) {
				const step = request.chain[i];
				const taskWithContext = step.task.replace(/\{previous\}/g, previousOutput);

				// Create update callback that includes all previous results
				const chainUpdate: OnUpdateCallback | undefined = onUpdate
					? (partial) => {
							// Combine completed results with current streaming result
							const currentResult = partial.details?.results[0];
							if (currentResult) {
								const allResults = [...results, currentResult];
								onUpdate({
									content: partial.content,
									details: makeDetails("chain")(allResults),
								});
							}
						}
					: undefined;

				const result = await runSingleAgent(
					defaultCwd,
					dispatchDefaults,
					agents,
					step.agent,
					taskWithContext,
					step.cwd,
					i + 1,
					signal,
					chainUpdate,
					makeDetails("chain"),
					runContext,
				);
				results.push(result);

				const isError = isFailedResult(result);
				if (isError) {
					const errorMsg = getResultOutput(result);
					return {
						content: [{ type: "text", text: `Chain stopped at step ${i + 1} (${step.agent}): ${errorMsg}` }],
						details: makeDetails("chain")(results),
						isError: true,
					};
				}
				// An incomplete step has no report to pass forward, so the chain stops.
				if (result.incomplete) {
					return {
						content: [
							{
								type: "text",
								text: `Chain stopped at step ${i + 1} (${step.agent}): incomplete, the child stopped before emitting the required report.`,
							},
						],
						details: makeDetails("chain")(results),
						isError: true,
					};
				}
				previousOutput = getFinalOutput(result.messages);
			}
			return {
				content: [{ type: "text", text: getFinalOutput(results[results.length - 1].messages) || "(no output)" }],
				details: makeDetails("chain")(results),
			};
		}

		if (request.mode === "parallel" && request.tasks) {
			const tasks = request.tasks;
			// Track all results for streaming updates
			const allResults: SingleResult[] = new Array(tasks.length);

			// Initialize placeholder results
			for (let i = 0; i < tasks.length; i++) {
				allResults[i] = {
					agent: tasks[i].agent,
					agentSource: "unknown",
					task: tasks[i].task,
					exitCode: -1, // -1 = still running
					messages: [],
					stderr: "",
					usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: 0, turns: 0 },
				};
			}

			const emitParallelUpdate = () => {
				if (onUpdate) {
					const running = allResults.filter((r) => r.exitCode === -1).length;
					const done = allResults.filter((r) => r.exitCode !== -1).length;
					onUpdate({
						content: [{ type: "text", text: `Parallel: ${done}/${allResults.length} done, ${running} running...` }],
						details: makeDetails("parallel")([...allResults]),
					});
				}
			};

			const results = await mapWithConcurrencyLimit(tasks, MAX_CONCURRENCY, async (t, index) => {
				const result = await runSingleAgent(
					defaultCwd,
					dispatchDefaults,
					agents,
					t.agent,
					t.task,
					t.cwd,
					undefined,
					signal,
					// Per-task update callback
					(partial) => {
						if (partial.details?.results[0]) {
							allResults[index] = partial.details.results[0];
							emitParallelUpdate();
						}
					},
					makeDetails("parallel"),
					runContext,
				);
				allResults[index] = result;
				emitParallelUpdate();
				return result;
			});

			const successCount = results.filter((r) => !isFailedResult(r) && r.incomplete !== true).length;
			const summaries = results.map((r) => {
				const output = truncateParallelOutput(getResultOutput(r));
				const status = isFailedResult(r)
					? `failed${r.stopReason && r.stopReason !== "end" ? ` (${r.stopReason})` : ""}`
					: r.incomplete
						? "incomplete"
						: "completed";
				return `### [${r.agent}] ${status}\n\n${output}`;
			});
			return {
				content: [
					{
						type: "text",
						text: `Parallel: ${successCount}/${results.length} succeeded\n\n${summaries.join("\n\n---\n\n")}`,
					},
				],
				details: makeDetails("parallel")(results),
				isError: successCount === 0,
			};
		}

		if (request.mode === "single" && request.agent && request.task) {
			const result = await runSingleAgent(
				defaultCwd,
				dispatchDefaults,
				agents,
				request.agent,
				request.task,
				request.cwd,
				undefined,
				signal,
				onUpdate,
				makeDetails("single"),
				runContext,
			);
			const isError = isFailedResult(result);
			if (isError) {
				const errorMsg = getResultOutput(result);
				return {
					content: [{ type: "text", text: `Agent ${result.stopReason || "failed"}: ${errorMsg}` }],
					details: makeDetails("single")([result]),
					isError: true,
				};
			}
			const output = getFinalOutput(result.messages) || "(no output)";
			// An incomplete run is not a result. Say so in the text the model reads.
			const text = result.incomplete
				? `[incomplete] The child stopped before emitting the required report marker. Treat this as unfinished work, not a result.\n\n${output}`
				: output;
			return {
				content: [{ type: "text", text }],
				details: makeDetails("single")([result]),
				isError: result.incomplete === true,
			};
		}

		return {
			content: [{ type: "text", text: "Invalid subagent request." }],
			details: makeDetails(request.mode)([]),
			isError: true,
		};
	};
}

function summarizeJob(job: BackgroundJob): JobSummary {
	return {
		id: job.id,
		status: job.status,
		mode: job.mode,
		agents: [...job.agents],
		label: job.label,
		startedAt: job.startedAt,
		finishedAt: job.finishedAt,
	};
}

function describeJob(job: JobSummary): string {
	const agents = job.agents.join(", ");
	const elapsed = formatElapsed((job.finishedAt ?? Date.now()) - job.startedAt);
	const label = job.label ? ` "${job.label}"` : "";
	return `${job.mode}: ${agents}${label} · ${elapsed}`;
}

function jobStatusIcon(status: JobStatus, theme: Theme): string {
	switch (status) {
		case "running":
			return theme.fg("warning", "⏳");
		case "completed":
			return theme.fg("success", "✓");
		case "failed":
			return theme.fg("error", "✗");
		case "cancelled":
			return theme.fg("muted", "⊘");
		case "incomplete":
			// Never a success icon: the child stopped before it reported.
			return theme.fg("warning", "⚠");
	}
}

/** A finished job that never reported is not a completed one. */
function isIncompleteStatus(status: JobStatus): boolean {
	return status === "incomplete";
}

/** Map a finished job's status onto the outcome the wait reports. */
function waitOutcomeForStatus(status: JobStatus): WaitOutcome {
	return isIncompleteStatus(status) ? "incomplete" : "completed";
}

/**
 * Shared renderer for subagent results. Used by the `subagent` tool's
 * renderResult, by the job tools, and by the `subagent-job` custom message that
 * carries a finished background job.
 */
function renderSubagentResult(result: { content: SubagentResult["content"]; details?: unknown }, expanded: boolean, theme: Theme) {
	const details = result.details as SubagentDetails | undefined;
	const plainText = () => {
		const text = result.content[0];
		return new Text(text?.type === "text" ? text.text : "(no output)", 0, 0);
	};

	const body = renderResultBody(result, details, expanded, theme);
	if (!details?.job) return body ?? plainText();

	// Background job: prefix a status line, then the normal result body (if any).
	const job = details.job;
	const header =
		`${jobStatusIcon(job.status, theme)} ${theme.fg("toolTitle", theme.bold("subagent job "))}` +
		`${theme.fg("accent", job.id)} ${theme.fg("muted", job.status)} ${theme.fg("dim", `· ${describeJob(job)}`)}`;
	if (!body) {
		let text = header;
		if (details.results.length === 0) {
			text += `\n${theme.fg("muted", job.status === "running" ? "running in the background; result arrives as a follow-up" : "(no output)")}`;
		}
		return new Text(text, 0, 0);
	}
	const container = new Container();
	container.addChild(new Text(header, 0, 0));
	container.addChild(body);
	return container;
}

function renderResultBody(
	result: { content: SubagentResult["content"] },
	details: SubagentDetails | undefined,
	expanded: boolean,
	theme: Theme,
) {
	if (!details || details.results.length === 0) {
		if (details?.job) return undefined;
		const text = result.content[0];
		return new Text(text?.type === "text" ? text.text : "(no output)", 0, 0);
	}

	const mdTheme = getMarkdownTheme();

	const renderDisplayItems = (items: DisplayItem[], limit?: number) => {
		const toShow = limit ? items.slice(-limit) : items;
		const skipped = limit && items.length > limit ? items.length - limit : 0;
		let text = "";
		if (skipped > 0) text += theme.fg("muted", `... ${skipped} earlier items\n`);
		for (const item of toShow) {
			if (item.type === "text") {
				const preview = expanded ? item.text : item.text.split("\n").slice(0, 3).join("\n");
				text += `${theme.fg("toolOutput", preview)}\n`;
			} else {
				text += `${theme.fg("muted", "→ ") + formatToolCall(item.name, item.args, theme.fg.bind(theme))}\n`;
			}
		}
		return text.trimEnd();
	};

	if (details.mode === "single" && details.results.length === 1) {
		const r = details.results[0];
		const isError = isFailedResult(r);
		const isRunning = details.job?.status === "running";
		const isIncomplete = r.incomplete === true || isIncompleteStatus(details.job?.status ?? "completed");
		const icon = isRunning
			? theme.fg("warning", "⏳")
			: isError
				? theme.fg("error", "✗")
				: isIncomplete
					? theme.fg("warning", "⚠")
					: theme.fg("success", "✓");
		const displayItems = getDisplayItems(r.messages);
		const finalOutput = getFinalOutput(r.messages);

		if (expanded) {
			const container = new Container();
			let header = `${icon} ${theme.fg("toolTitle", theme.bold(r.agent))}${theme.fg("muted", ` (${r.agentSource})`)}`;
			if (isError && r.stopReason) header += ` ${theme.fg("error", `[${r.stopReason}]`)}`;
			if (isIncomplete) header += ` ${theme.fg("warning", "[incomplete: no report marker]")}`;
			container.addChild(new Text(header, 0, 0));
			if (isError && r.errorMessage) container.addChild(new Text(theme.fg("error", `Error: ${r.errorMessage}`), 0, 0));
			container.addChild(new Spacer(1));
			container.addChild(new Text(theme.fg("muted", "─── Task ───"), 0, 0));
			container.addChild(new Text(theme.fg("dim", r.task), 0, 0));
			container.addChild(new Spacer(1));
			container.addChild(new Text(theme.fg("muted", "─── Output ───"), 0, 0));
			if (displayItems.length === 0 && !finalOutput) {
				container.addChild(new Text(theme.fg("muted", "(no output)"), 0, 0));
			} else {
				for (const item of displayItems) {
					if (item.type === "toolCall")
						container.addChild(
							new Text(theme.fg("muted", "→ ") + formatToolCall(item.name, item.args, theme.fg.bind(theme)), 0, 0),
						);
				}
				if (finalOutput) {
					container.addChild(new Spacer(1));
					container.addChild(new Markdown(finalOutput.trim(), 0, 0, mdTheme));
				}
			}
			const usageStr = formatUsageStats(r.usage, r.model);
			if (usageStr) {
				container.addChild(new Spacer(1));
				container.addChild(new Text(theme.fg("dim", usageStr), 0, 0));
			}
			return container;
		}

		let text = `${icon} ${theme.fg("toolTitle", theme.bold(r.agent))}${theme.fg("muted", ` (${r.agentSource})`)}`;
		if (isError && r.stopReason) text += ` ${theme.fg("error", `[${r.stopReason}]`)}`;
		if (isError && r.errorMessage) text += `\n${theme.fg("error", `Error: ${r.errorMessage}`)}`;
		else if (displayItems.length === 0) text += `\n${theme.fg("muted", isRunning ? "(running...)" : "(no output)")}`;
		else {
			text += `\n${renderDisplayItems(displayItems, COLLAPSED_ITEM_COUNT)}`;
			if (displayItems.length > COLLAPSED_ITEM_COUNT) text += `\n${theme.fg("muted", "(Ctrl+O to expand)")}`;
		}
		const usageStr = formatUsageStats(r.usage, r.model);
		if (usageStr) text += `\n${theme.fg("dim", usageStr)}`;
		return new Text(text, 0, 0);
	}

	const aggregateUsage = (results: SingleResult[]) => {
		const total = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0, turns: 0 };
		for (const r of results) {
			total.input += r.usage.input;
			total.output += r.usage.output;
			total.cacheRead += r.usage.cacheRead;
			total.cacheWrite += r.usage.cacheWrite;
			total.cost += r.usage.cost;
			total.turns += r.usage.turns;
		}
		return total;
	};

	if (details.mode === "chain") {
		const successCount = details.results.filter((r) => r.exitCode === 0 && r.incomplete !== true).length;
		const hasIncomplete = details.results.some((r) => r.incomplete === true);
		const icon =
			successCount === details.results.length
				? theme.fg("success", "✓")
				: hasIncomplete
					? theme.fg("warning", "⚠")
					: theme.fg("error", "✗");

		if (expanded) {
			const container = new Container();
			container.addChild(
				new Text(
					`${icon} ${theme.fg("toolTitle", theme.bold("chain "))}${theme.fg("accent", `${successCount}/${details.results.length} steps`)}`,
					0,
					0,
				),
			);

			for (const r of details.results) {
				const rIcon = r.incomplete
					? theme.fg("warning", "⚠")
					: r.exitCode === 0
						? theme.fg("success", "✓")
						: theme.fg("error", "✗");
				const displayItems = getDisplayItems(r.messages);
				const finalOutput = getFinalOutput(r.messages);

				container.addChild(new Spacer(1));
				container.addChild(
					new Text(`${theme.fg("muted", `─── Step ${r.step}: `) + theme.fg("accent", r.agent)} ${rIcon}`, 0, 0),
				);
				container.addChild(new Text(theme.fg("muted", "Task: ") + theme.fg("dim", r.task), 0, 0));

				// Show tool calls
				for (const item of displayItems) {
					if (item.type === "toolCall") {
						container.addChild(
							new Text(theme.fg("muted", "→ ") + formatToolCall(item.name, item.args, theme.fg.bind(theme)), 0, 0),
						);
					}
				}

				// Show final output as markdown
				if (finalOutput) {
					container.addChild(new Spacer(1));
					container.addChild(new Markdown(finalOutput.trim(), 0, 0, mdTheme));
				}

				const stepUsage = formatUsageStats(r.usage, r.model);
				if (stepUsage) container.addChild(new Text(theme.fg("dim", stepUsage), 0, 0));
			}

			const usageStr = formatUsageStats(aggregateUsage(details.results));
			if (usageStr) {
				container.addChild(new Spacer(1));
				container.addChild(new Text(theme.fg("dim", `Total: ${usageStr}`), 0, 0));
			}
			return container;
		}

		// Collapsed view
		let text = `${icon} ${theme.fg("toolTitle", theme.bold("chain "))}${theme.fg("accent", `${successCount}/${details.results.length} steps`)}`;
		for (const r of details.results) {
			const rIcon = r.incomplete
				? theme.fg("warning", "⚠")
				: r.exitCode === 0
					? theme.fg("success", "✓")
					: theme.fg("error", "✗");
			const displayItems = getDisplayItems(r.messages);
			text += `\n\n${theme.fg("muted", `─── Step ${r.step}: `)}${theme.fg("accent", r.agent)} ${rIcon}`;
			if (displayItems.length === 0) text += `\n${theme.fg("muted", "(no output)")}`;
			else text += `\n${renderDisplayItems(displayItems, 5)}`;
		}
		const usageStr = formatUsageStats(aggregateUsage(details.results));
		if (usageStr) text += `\n\n${theme.fg("dim", `Total: ${usageStr}`)}`;
		text += `\n${theme.fg("muted", "(Ctrl+O to expand)")}`;
		return new Text(text, 0, 0);
	}

	if (details.mode === "parallel") {
		const running = details.results.filter((r) => r.exitCode === -1).length;
		const successCount = details.results.filter((r) => r.exitCode !== -1 && !isFailedResult(r) && r.incomplete !== true).length;
		const failCount = details.results.filter((r) => r.exitCode !== -1 && isFailedResult(r)).length;
		const incompleteCount = details.results.filter((r) => r.exitCode !== -1 && r.incomplete === true).length;
		const isRunning = running > 0;
		const icon = isRunning
			? theme.fg("warning", "⏳")
			: failCount > 0 || incompleteCount > 0
				? theme.fg("warning", "◐")
				: theme.fg("success", "✓");
		const status = isRunning
			? `${successCount + failCount + incompleteCount}/${details.results.length} done, ${running} running`
			: `${successCount}/${details.results.length} tasks`;

		if (expanded && !isRunning) {
			const container = new Container();
			container.addChild(
				new Text(`${icon} ${theme.fg("toolTitle", theme.bold("parallel "))}${theme.fg("accent", status)}`, 0, 0),
			);

			for (const r of details.results) {
				const rIcon = r.incomplete
					? theme.fg("warning", "⚠")
					: isFailedResult(r)
						? theme.fg("error", "✗")
						: theme.fg("success", "✓");
				const displayItems = getDisplayItems(r.messages);
				const finalOutput = getFinalOutput(r.messages);

				container.addChild(new Spacer(1));
				container.addChild(new Text(`${theme.fg("muted", "─── ") + theme.fg("accent", r.agent)} ${rIcon}`, 0, 0));
				container.addChild(new Text(theme.fg("muted", "Task: ") + theme.fg("dim", r.task), 0, 0));

				// Show tool calls
				for (const item of displayItems) {
					if (item.type === "toolCall") {
						container.addChild(
							new Text(theme.fg("muted", "→ ") + formatToolCall(item.name, item.args, theme.fg.bind(theme)), 0, 0),
						);
					}
				}

				// Show final output as markdown
				if (finalOutput) {
					container.addChild(new Spacer(1));
					container.addChild(new Markdown(finalOutput.trim(), 0, 0, mdTheme));
				}

				const taskUsage = formatUsageStats(r.usage, r.model);
				if (taskUsage) container.addChild(new Text(theme.fg("dim", taskUsage), 0, 0));
			}

			const usageStr = formatUsageStats(aggregateUsage(details.results));
			if (usageStr) {
				container.addChild(new Spacer(1));
				container.addChild(new Text(theme.fg("dim", `Total: ${usageStr}`), 0, 0));
			}
			return container;
		}

		// Collapsed view (or still running)
		let text = `${icon} ${theme.fg("toolTitle", theme.bold("parallel "))}${theme.fg("accent", status)}`;
		for (const r of details.results) {
			const rIcon =
				r.exitCode === -1
					? theme.fg("warning", "⏳")
					: r.incomplete
						? theme.fg("warning", "⚠")
						: isFailedResult(r)
							? theme.fg("error", "✗")
							: theme.fg("success", "✓");
			const displayItems = getDisplayItems(r.messages);
			text += `\n\n${theme.fg("muted", "─── ")}${theme.fg("accent", r.agent)} ${rIcon}`;
			if (displayItems.length === 0) text += `\n${theme.fg("muted", r.exitCode === -1 ? "(running...)" : "(no output)")}`;
			else text += `\n${renderDisplayItems(displayItems, 5)}`;
		}
		if (!isRunning) {
			const usageStr = formatUsageStats(aggregateUsage(details.results));
			if (usageStr) text += `\n\n${theme.fg("dim", `Total: ${usageStr}`)}`;
		}
		if (!expanded) text += `\n${theme.fg("muted", "(Ctrl+O to expand)")}`;
		return new Text(text, 0, 0);
	}

	const text = result.content[0];
	return new Text(text?.type === "text" ? text.text : "(no output)", 0, 0);
}

/**
 * Race one bounded wait slice against completion, traffic, abort, and the slice cap.
 * Every exit removes both timers and the abort listener.
 */
async function raceWaitSlice(
	job: BackgroundJob,
	plan: WaitSlicePlan,
	signal: AbortSignal | undefined,
	ctx: { hasPendingMessages?: () => boolean } | undefined,
): Promise<WaitRace> {
	return new Promise<WaitRace>((resolve) => {
		let settled = false;
		let pollTimer: ReturnType<typeof setInterval> | undefined;
		let sliceTimer: ReturnType<typeof setTimeout> | undefined;
		let onAbort: (() => void) | undefined;
		let unsubscribeCompletion: (() => void) | undefined;
		const cleanup = () => {
			if (pollTimer) clearInterval(pollTimer);
			if (sliceTimer) clearTimeout(sliceTimer);
			if (signal && onAbort) signal.removeEventListener("abort", onAbort);
			unsubscribeCompletion?.();
			unsubscribeCompletion = undefined;
			pollTimer = undefined;
			sliceTimer = undefined;
			onAbort = undefined;
		};
		const finish = (race: WaitRace) => {
			if (settled) return;
			settled = true;
			cleanup();
			resolve(race);
		};
		// Cancellation is local to the wait. This path never calls job.controller.abort().
		if (signal) {
			onAbort = () => finish("aborted");
			if (signal.aborted) {
				finish("aborted");
				return;
			}
			signal.addEventListener("abort", onAbort, { once: true });
		}
		// One subscription per waiter, removed on every exit path by `cleanup`.
		unsubscribeCompletion = job.completion.subscribe(() => finish("completed"));
		// Close the gap between the caller's status check and this subscription.
		if (job.status !== "running") {
			finish("completed");
			return;
		}
		const hasTraffic = () => ctx?.hasPendingMessages?.() === true;
		// Check for traffic immediately, then every WAIT_POLL_INTERVAL_MS.
		if (hasTraffic()) {
			finish("pending");
			return;
		}
		// timeout: 0 means inspect once and return without blocking.
		if (plan.sliceMs <= 0) {
			finish("expired");
			return;
		}
		pollTimer = setInterval(() => {
			if (hasTraffic()) finish("pending");
		}, WAIT_POLL_INTERVAL_MS);
		sliceTimer = setTimeout(() => finish("expired"), plan.sliceMs);
	});
}

function waitProgressLine(job: BackgroundJob): string {
	const partial = job.lastUpdate;
	return `Progress so far:\n${partial ? resultText(partial) : "(no output yet)"}`;
}

function yieldedText(job: BackgroundJob, reason: WaitYieldReason): string {
	const why =
		reason === "pending_messages"
			? "Queued session traffic arrived while waiting."
			: `This wait reached its ${MAX_WAIT_SLICE_SECONDS} second slice limit.`;
	return [
		`[subagent wait yielded: ${reason}] ${job.id} is still running (${describeJob(job)}).`,
		`${why} This turn ends so that traffic can run.`,
		waitProgressLine(job),
		`The child was not stopped. After you handle the traffic, call subagent_wait(job="${job.id}") to resume coordination.`,
	].join("\n\n");
}

function timedOutText(job: BackgroundJob, timeoutSeconds: number): string {
	return [
		`[subagent job ${job.id} still running after ${timeoutSeconds}s] ${describeJob(job)}.`,
		waitProgressLine(job),
		`The child was not stopped. Call subagent_wait(job="${job.id}") to wait again, or subagent_status(job="${job.id}") to inspect it.`,
	].join("\n\n");
}

function abortedWaitText(job: BackgroundJob): string {
	return [
		`Stopped waiting for ${job.id}; it is still running in the background.`,
		`This wait did not abort the child. Call subagent_wait(job="${job.id}") to resume coordination.`,
	].join("\n");
}

export default function (pi: ExtensionAPI) {
	/** Background jobs for this session, keyed by id. Insertion order = start order. */
	const jobs = new Map<string, BackgroundJob>();

	const emptyDetails = (mode: JobMode, job?: BackgroundJob): SubagentDetails => ({
		mode,
		agentScope: "user",
		projectAgentsDir: null,
		results: [],
		job: job ? summarizeJob(job) : undefined,
	});

	const runningJobs = () => Array.from(jobs.values()).filter((j) => j.status === "running");

	const pruneFinishedJobs = () => {
		const finished = Array.from(jobs.values()).filter((j) => j.status !== "running");
		const excess = finished.length - FINISHED_JOB_RETENTION;
		for (let i = 0; i < excess; i++) jobs.delete(finished[i].id);
	};

	const jobHelp = (id: string) =>
		`subagent_status(job="${id}") shows progress, subagent_wait(job="${id}") blocks until it finishes, subagent_cancel(job="${id}") stops it.`;

	const unknownJob = (id: string): SubagentResult =>
		errorResult(`Unknown job "${id}". Known jobs: ${Array.from(jobs.keys()).join(", ") || "none"}.`, emptyDetails("single"));

	const finishedText = (job: BackgroundJob): string => {
		const result = job.result;
		const body = result ? resultText(result) : "(no output)";
		const note = isIncompleteStatus(job.status)
			? "\n\nINCOMPLETE: the child stopped before emitting the required report marker, after the resume budget. " +
				"Treat this as unfinished work, not a result."
			: "";
		return `[subagent job ${job.id} ${job.status}] ${describeJob(job)}${note}\n\n${body}`;
	};

	/**
	 * `wait` is optional only because some callers build the result before they know
	 * how the wait ended. Every `subagent_wait` return path must pass it: the contract
	 * on SubagentDetails says `wait` is present on those results, and a caller that
	 * reads `result.details.wait.outcome` throws when it is missing.
	 */
	const finishedResult = (job: BackgroundJob, wait?: WaitDetails): SubagentResult => ({
		content: [{ type: "text", text: finishedText(job) }],
		details: {
			...(job.result?.details ?? emptyDetails(job.mode)),
			job: summarizeJob(job),
			...(wait ? { wait } : {}),
		},
		isError: job.status === "failed",
	});

	/**
	 * Reference to a terminal result that already reached this session. It names the
	 * result without repeating it, so the canonical text is emitted exactly once.
	 */
	const alreadyDeliveredResult = (job: BackgroundJob, wait: WaitDetails): SubagentResult => ({
		content: [
			{
				type: "text",
				text:
					`[subagent job ${job.id} ${job.status}] already delivered to this session. ` +
					`The result is in the conversation; use subagent_status(job="${job.id}") to re-read it.`,
			},
		],
		details: { ...(job.result?.details ?? emptyDetails(job.mode)), job: summarizeJob(job), wait },
		isError: job.status === "failed",
	});

	/**
	 * Push the terminal result into the session.
	 *
	 * Returns whether the send call completed without throwing. The caller must not
	 * claim the canonical result unless this returns true: claiming before delivery
	 * lets a failed send leave the job marked as delivered when nothing reached any
	 * session.
	 *
	 * Limitation, bounded by the API rather than by this function. `pi.sendMessage`
	 * is declared `void` and is bound as a fire-and-forget wrapper that routes async
	 * rejections to `emitError` instead of throwing here. So `true` means "the send
	 * call did not fail synchronously", not "the transcript received the result".
	 * For the follow-up send made here, the only confirmation that it landed is the
	 * custom `message_end` that sets `observed` (see the handler below). Do not cite
	 * the exactly-once guarantee as absolute without naming that gap: an async
	 * delivery failure still leaves the job claimed as `queued_callback`.
	 *
	 * Do not generalise that to every route into `observed`. A reserved waiter
	 * confirms delivery a different way: it returns the canonical result itself and
	 * sets `observed` in `finalizeWaitSlice`, and `settleJob` returns before this
	 * function runs, so that job produces no custom `message_end` at all. `observed`
	 * therefore has three writers with three different meanings, and the state alone
	 * does not tell you which one ran:
	 *
	 * 1. `deliverResult` via `message_end` (this function) - pushed into the transcript.
	 * 2. `finalizeWaitSlice` - a reserved waiter returned the canonical result itself.
	 * 3. `subagent_status` - an explicit re-read put the body in the transcript.
	 *
	 * The contract this upholds is that the canonical result is *pushed* at most once.
	 * An explicit `subagent_status` is a re-read the caller asked for and always
	 * re-emits; see the two orders documented at the `subagent_status` handler.
	 */
	const deliverResult = (job: BackgroundJob): boolean => {
		const details = { ...(job.result?.details ?? emptyDetails(job.mode)), job: summarizeJob(job) };
		try {
			pi.sendMessage(
				{ customType: BACKGROUND_RESULT_TYPE, content: finishedText(job), display: true, details },
				{ deliverAs: BACKGROUND_LANE, triggerTurn: true },
			);
			return true;
		} catch (e) {
			// Session may be gone (switched/shut down). Keep the result on the job so subagent_status can still show it.
			console.error(`[subagent] failed to deliver background job ${job.id}: ${e instanceof Error ? e.message : String(e)}`);
			return false;
		}
	};

	const settleJob = (job: BackgroundJob, result: SubagentResult) => {
		job.finishedAt = Date.now();
		job.result = result;
		// A clean exit with no report is `incomplete`, not `completed`. Check it before
		// `isError`: the single-mode runner flags an incomplete result as an error too.
		job.status = job.cancelRequested
			? "cancelled"
			: isIncompleteResult(result.details)
				? "incomplete"
				: result.isError
					? "failed"
					: "completed";
		// Wake every parked waiter before deciding who delivers the terminal result.
		job.completion.notify();
		pruneFinishedJobs();
		// A cancelled job was the model's own decision, so nothing is pushed back.
		if (job.status === "cancelled") return;
		// A reserved job is reported by the waiter that reserved it. Sending the
		// follow-up here too would emit the terminal result twice.
		if (job.terminalOwnership === "reserved") return;
		// Claim the canonical result only once delivery succeeded. A failed send leaves
		// the job unclaimed, so a later waiter can still deliver it. Marking it
		// delivered before the send would make a failed delivery report
		// "already delivered to this session" for a result no session ever received.
		if (deliverResult(job)) {
			job.terminalOwnership = "queued_callback";
		} else {
			job.terminalOwnership = "unclaimed";
			job.terminalOwner = undefined;
		}
	};

	const startBackgroundJob = (
		mode: JobMode,
		agentNames: string[],
		label: string | undefined,
		runJob: JobRunner,
		runContext: RunContext,
	) => {
		const id = `job-${randomBytes(3).toString("hex")}`;
		// Every child of this background job writes the job's own JSONL log.
		runContext.logId = id;
		const controller = new AbortController();
		const job: BackgroundJob = {
			id,
			status: "running",
			mode,
			agents: agentNames,
			label,
			startedAt: Date.now(),
			controller,
			promise: undefined as unknown as Promise<SubagentResult>,
			terminalOwnership: "unclaimed",
			cancelRequested: false,
			completion: createCompletionFanOut(),
		};
		job.promise = runJob(controller.signal, (partial) => {
			job.lastUpdate = partial;
		})
			.then(
				(result) => result,
				(err): SubagentResult => ({
					content: [{ type: "text", text: `Subagent job failed: ${err instanceof Error ? err.message : String(err)}` }],
					details: emptyDetails(mode),
					isError: true,
				}),
			)
			.then((result) => {
				settleJob(job, result);
				return result;
			});
		jobs.set(id, job);
		return job;
	};

	// Kill every running child before the session goes away; otherwise orphaned
	// `pi -p` processes keep burning model time with nobody to deliver to.
	pi.on("session_shutdown", async () => {
		for (const job of runningJobs()) {
			job.cancelRequested = true;
			job.controller.abort();
		}
	});

	/** Tool calls from recent assistant messages, keyed by owning call id. Feeds the batch guard. */
	const batchLedger = createBatchLedger();

	// Read the batch off the assistant message, and confirm delivery through message
	// events. `sendMessage` returns without acknowledging asynchronous delivery, so
	// its return value cannot establish that the result reached the transcript.
	//
	// Ordering invariant, verified against the runtime rather than assumed: the
	// runtime awaits the whole `message_end` handler chain before it dispatches
	// `tool_call`. `ExtensionRunner.emitMessageEnd` awaits handlers sequentially
	// (runner.js:610), the session awaits that call (agent-session.js:486), and the
	// agent loop awaits `message_end` before it reaches `executeToolCalls`. That is
	// what makes batch attribution sound: by the time a wait's `beforeToolCall`
	// runs, `recordAssistantMessage` has already recorded the batch that contains
	// it.
	//
	// The invariant is about the runtime's awaited emit chain, not about this
	// handler being synchronous. An `await` added inside this handler delays the
	// emit; it does not decouple it, so it does not break attribution. Do not add a
	// test for that non-threat. A real lag does break it, and the suite catches that:
	// scheduling `recordAssistantMessage` outside the awaited promise fails the
	// mixed-batch, sole-wait, and later-`message_end` scenarios at once.
	//
	// That reassurance covers attribution only. Because the whole chain is awaited,
	// a slow or unbounded `await` inside this handler serialises its latency into
	// every message in the session and can stall the turn. "Safe for attribution"
	// is not "safe to await anything here".
	pi.on("message_end", (event) => {
		const message = event.message as { role?: string; customType?: string; content?: unknown; details?: unknown } | undefined;
		if (!message || typeof message !== "object") return;
		if (message.role === "assistant") {
			batchLedger.recordAssistantMessage(message);
			return;
		}
		if (message.role === "custom" && message.customType === BACKGROUND_RESULT_TYPE) {
			const jobId = (message.details as { job?: { id?: string } } | undefined)?.job?.id;
			const job = jobId ? jobs.get(jobId) : undefined;
			// Observed: the terminal result is in the transcript. A reservation belongs
			// to a live waiter, so that case is left alone.
			if (job && job.terminalOwnership !== "reserved") job.terminalOwnership = "observed";
		}
	});

	// A wait that shares a batch cannot end that batch with its own yield, so the
	// yield would be dropped and queued traffic would starve. Block the whole
	// batch before any of it runs: blocking only the wait leaves the siblings' side
	// effects behind, and their non-terminating results keep the batch running.
	//
	// `terminate: true` on the block decision is honoured by the runtime core
	// pi-agent-core 0.84.2, which copies it onto the blocked error result at
	// agent-loop.js:421-423 (`if (beforeResult.terminate === true) { result.terminate = true; }`),
	// so a blocked batch ends the turn. The stale core 0.81.1 never reads the field:
	// its block branch (agent-loop.js:419-425) builds and returns the error result
	// without consulting `beforeResult.terminate`, so the turn continues for one more
	// model call. The contrast is a missing statement, not a changed one. Non-termination
	// belongs to the stale core only. See scenarios `mixed_batch_terminates_turn` and
	// `runtime_core_version`.
	pi.on("tool_call", (event) => {
		const rawInput = event.input as { job?: unknown } | undefined;
		const rawJob = rawInput?.job;
		const decision = decideToolCallGuard({
			batch: batchLedger.batchOf(event.toolCallId),
			toolCallId: event.toolCallId,
			toolName: event.toolName,
			jobLabel: typeof rawJob === "string" ? rawJob : undefined,
		});
		if (decision.action === "allow") return undefined;
		return { block: true, terminate: true, reason: decision.reason };
	});

	// Finished background jobs arrive as this custom message; render them like a tool result.
	pi.registerMessageRenderer(BACKGROUND_RESULT_TYPE, (message, { expanded }, theme) => {
		const text =
			typeof message.content === "string" ? message.content : contentText(message.content as SubagentResult["content"]);
		return renderSubagentResult({ content: [{ type: "text", text }], details: message.details }, expanded, theme);
	});

	pi.registerTool({
		name: "subagent",
		label: "Subagent",
		description: [
			"Delegate tasks to specialized subagents with isolated context.",
			"Modes: single (agent + task), parallel (tasks array), chain (sequential with {previous} placeholder).",
			"Set background: true to get a job id back immediately and keep working; the result arrives later as a follow-up message.",
			"A role may declare a report_marker (default STATUS: / HEAD_SHA:). A child that exits without it is resumed, then reported as incomplete, never as a success.",
			`Default agent scope is "user" (from ${path.join(getAgentDir(), "agents")}).`,
			`To enable project-local agents in ${CONFIG_DIR_NAME}/agents, set agentScope: "both" (or "project").`,
		].join(" "),
		promptGuidelines: [
			"Use subagent with background: true for long delegations so the session stays responsive; the result arrives as a follow-up message tagged [subagent job ...].",
			"Call subagent_wait only when the next step needs a background job's output; otherwise keep working and react to the follow-up.",
		],
		parameters: SubagentParams,

		async execute(_toolCallId, params, signal, onUpdate, ctx) {
			const agentScope: AgentScope = params.agentScope ?? "user";
			const dispatchDefaults: DispatchDefaults = {
				model: ctx.model ? `${ctx.model.provider}/${ctx.model.id}` : undefined,
				thinkingLevel: ctx.thinkingLevel,
			};
			const discovery = discoverAgents(ctx.cwd, agentScope);
			const agents = discovery.agents;
			const confirmProjectAgents = params.confirmProjectAgents ?? true;

			const hasChain = (params.chain?.length ?? 0) > 0;
			const hasTasks = (params.tasks?.length ?? 0) > 0;
			const hasSingle = Boolean(params.agent && params.task);
			const modeCount = Number(hasChain) + Number(hasTasks) + Number(hasSingle);
			const mode: JobMode = hasChain ? "chain" : hasTasks ? "parallel" : "single";

			const makeDetails =
				(mode: JobMode) =>
				(results: SingleResult[]): SubagentDetails => ({
					mode,
					agentScope,
					projectAgentsDir: discovery.projectAgentsDir,
					results,
				});

			if (modeCount !== 1) {
				const available = agents.map((a) => `${a.name} (${a.source})`).join(", ") || "none";
				return {
					content: [
						{
							type: "text",
							text: `Invalid parameters. Provide exactly one mode.\nAvailable agents: ${available}`,
						},
					],
					details: makeDetails("single")([]),
				};
			}

			if (hasTasks && params.tasks!.length > MAX_PARALLEL_TASKS) {
				return {
					content: [
						{ type: "text", text: `Too many parallel tasks (${params.tasks!.length}). Max is ${MAX_PARALLEL_TASKS}.` },
					],
					details: makeDetails("parallel")([]),
				};
			}

			const requestedAgentNames: string[] = [];
			if (params.chain) for (const step of params.chain) requestedAgentNames.push(step.agent);
			if (params.tasks) for (const t of params.tasks) requestedAgentNames.push(t.agent);
			if (params.agent) requestedAgentNames.push(params.agent);

			if ((agentScope === "project" || agentScope === "both") && confirmProjectAgents && ctx.hasUI) {
				const projectAgentsRequested = Array.from(new Set(requestedAgentNames))
					.map((name) => agents.find((a) => a.name === name))
					.filter((a): a is AgentConfig => a?.source === "project");

				if (projectAgentsRequested.length > 0) {
					const names = projectAgentsRequested.map((a) => a.name).join(", ");
					const dir = discovery.projectAgentsDir ?? "(unknown)";
					const ok = await ctx.ui.confirm(
						"Run project-local agents?",
						`Agents: ${names}\nSource: ${dir}\n\nProject agents are repo-controlled. Only continue for trusted repositories.`,
					);
					if (!ok)
						return {
							content: [{ type: "text", text: "Canceled: project-local agents not approved." }],
							details: makeDetails(mode)([]),
						};
				}
			}

			// One log id for every child of this invocation: the background job id when
			// there is one, else a per-call `run-xxxxxx` id.
			const runContext: RunContext = {};
			const runJob = createJobRunner(
				{
					mode,
					agent: params.agent,
					task: params.task,
					cwd: params.cwd,
					tasks: params.tasks,
					chain: params.chain,
				},
				ctx.cwd,
				dispatchDefaults,
				agents,
				makeDetails,
				runContext,
			);

			if (!params.background) {
				runContext.logId = `run-${randomBytes(3).toString("hex")}`;
				return runJob(signal, onUpdate);
			}

			// Print/JSON mode exits as soon as the prompt is answered, which would
			// orphan a detached job. Run inline and say so.
			if (!ctx.hasUI) {
				runContext.logId = `run-${randomBytes(3).toString("hex")}`;
				const result = await runJob(signal, onUpdate);
				return {
					...result,
					content: [
						{ type: "text", text: "(background ignored: this session is not long-lived, ran inline)\n\n" + resultText(result) },
					],
				};
			}

			const running = runningJobs();
			if (running.length >= MAX_BACKGROUND_JOBS) {
				return errorResult(
					`Too many background jobs running (${running.length}/${MAX_BACKGROUND_JOBS}): ${running.map((j) => j.id).join(", ")}. Wait for or cancel one first.`,
					makeDetails(mode)([]),
				);
			}

			const job = startBackgroundJob(mode, requestedAgentNames, params.label, runJob, runContext);
			return {
				content: [
					{
						type: "text",
						text: [
							`Started background subagent job ${job.id} (${describeJob(job)}). It runs while you continue working.`,
							`The final output will arrive as a follow-up message tagged [subagent job ${job.id} ...] when it finishes.`,
							jobHelp(job.id),
						].join("\n"),
					},
				],
				details: { ...makeDetails(mode)([]), job: summarizeJob(job) },
			};
		},

		renderCall(args, theme, _context) {
			const scope: AgentScope = args.agentScope ?? "user";
			const bg = args.background ? theme.fg("warning", " [background]") : "";
			if (args.chain && args.chain.length > 0) {
				let text =
					theme.fg("toolTitle", theme.bold("subagent ")) +
					theme.fg("accent", `chain (${args.chain.length} steps)`) +
					theme.fg("muted", ` [${scope}]`) +
					bg;
				for (let i = 0; i < Math.min(args.chain.length, 3); i++) {
					const step = args.chain[i];
					// Clean up {previous} placeholder for display
					const cleanTask = step.task.replace(/\{previous\}/g, "").trim();
					const preview = cleanTask.length > 40 ? `${cleanTask.slice(0, 40)}...` : cleanTask;
					text +=
						"\n  " +
						theme.fg("muted", `${i + 1}.`) +
						" " +
						theme.fg("accent", step.agent) +
						theme.fg("dim", ` ${preview}`);
				}
				if (args.chain.length > 3) text += `\n  ${theme.fg("muted", `... +${args.chain.length - 3} more`)}`;
				return new Text(text, 0, 0);
			}
			if (args.tasks && args.tasks.length > 0) {
				let text =
					theme.fg("toolTitle", theme.bold("subagent ")) +
					theme.fg("accent", `parallel (${args.tasks.length} tasks)`) +
					theme.fg("muted", ` [${scope}]`) +
					bg;
				for (const t of args.tasks.slice(0, 3)) {
					const preview = t.task.length > 40 ? `${t.task.slice(0, 40)}...` : t.task;
					text += `\n  ${theme.fg("accent", t.agent)}${theme.fg("dim", ` ${preview}`)}`;
				}
				if (args.tasks.length > 3) text += `\n  ${theme.fg("muted", `... +${args.tasks.length - 3} more`)}`;
				return new Text(text, 0, 0);
			}
			const agentName = args.agent || "...";
			const preview = args.task ? (args.task.length > 60 ? `${args.task.slice(0, 60)}...` : args.task) : "...";
			let text =
				theme.fg("toolTitle", theme.bold("subagent ")) +
				theme.fg("accent", agentName) +
				theme.fg("muted", ` [${scope}]`) +
				bg;
			text += `\n  ${theme.fg("dim", preview)}`;
			return new Text(text, 0, 0);
		},

		renderResult(result, { expanded }, theme, _context) {
			return renderSubagentResult(result, expanded, theme);
		},
	});

	pi.registerTool({
		name: "subagent_status",
		label: "Subagent status",
		description:
			"List background subagent jobs (started with subagent background: true) or show one job's progress and, once finished, its result. " +
			"Status 'incomplete' means the child stopped before emitting the role's report marker; it is not a success and the work is unfinished.",
		parameters: StatusParams,

		async execute(_toolCallId, params) {
			if (params.job) {
				const job = jobs.get(params.job);
				if (!job) {
					return {
						content: [{ type: "text", text: `Unknown job "${params.job}". Known jobs: ${Array.from(jobs.keys()).join(", ") || "none"}.` }],
						details: emptyDetails("single"),
						isError: true,
					};
				}
				if (job.status !== "running") {
					// Observed: this re-read puts the terminal result in the transcript, so
					// a later `subagent_wait` must not push a second copy.
					//
					// Claim only from `unclaimed`. This is deliberately stricter than the
					// `message_end` handler, which may write `observed` from anything but
					// `reserved` because `message_end` IS the delivery confirmation. A status
					// read is not a confirmation, so it must not promote `queued_callback`,
					// which means "the follow-up push was made and its confirmation is still
					// outstanding". Nothing branches on `queued_callback` today, so the two
					// guards are equivalent for every reachable state right now; the tighter
					// one is kept so a later branch on that state is not contradicted by a
					// status read. Never touch `reserved` either - that belongs to a live
					// waiter, and overwriting it makes `finalizeWaitSlice` take the reference
					// path so the waiter never emits.
					//
					// Two orders, and only one is constrained:
					//   status -> wait : the claim makes the wait take the reference branch,
					//                  so the body is pushed once.
					//   wait -> status : the body appears twice. That copy is the re-read the
					//                  caller explicitly asked for and is inherent. Do not
					//                  assert count == 1 across this order.
					if (job.terminalOwnership === "unclaimed") job.terminalOwnership = "observed";
					return finishedResult(job);
				}
				const partial = job.lastUpdate;
				const progress = partial ? resultText(partial) : "(no output yet)";
				return {
					content: [
						{
							type: "text",
							text: `[subagent job ${job.id} running] ${describeJob(job)}\n\nProgress so far:\n${progress}\n\n${jobHelp(job.id)}`,
						},
					],
					details: { ...(partial?.details ?? emptyDetails(job.mode)), job: summarizeJob(job) },
				};
			}

			if (jobs.size === 0) {
				return {
					content: [{ type: "text", text: "No background subagent jobs in this session." }],
					details: emptyDetails("single"),
				};
			}
			const lines = Array.from(jobs.values())
				.reverse()
				.map((j) => `${j.id}  ${j.status.padEnd(9)}  ${describeJob(j)}`);
			const running = runningJobs().length;
			return {
				content: [
					{
						type: "text",
						text: `${jobs.size} background job(s), ${running} running:\n${lines.join("\n")}\n\nUse subagent_status(job=<id>) for details.`,
					},
				],
				details: emptyDetails("single"),
			};
		},

		renderCall(args, theme) {
			return new Text(
				theme.fg("toolTitle", theme.bold("subagent_status ")) + theme.fg("accent", args.job ?? "all jobs"),
				0,
				0,
			);
		},

		renderResult(result, { expanded }, theme) {
			return renderSubagentResult(result, expanded, theme);
		},
	});

	/**
	 * One synchronous finalizer for every wait exit. It rechecks terminal state,
	 * claims or releases result ownership, and leaves no timer or listener behind.
	 * Completion recorded before this point wins over arrival, timeout, or abort,
	 * because the settle path already ran and left the reservation intact.
	 */
	const finalizeWaitSlice = (
		job: BackgroundJob,
		invocationId: string,
		race: WaitRace,
		plan: WaitSlicePlan,
		startedAt: number,
		timeoutSeconds: number | undefined,
	): SubagentResult => {
		const base = {
			jobId: job.id,
			jobStatus: job.status,
			timeoutSeconds,
			blockedMs: Date.now() - startedAt,
			childAborted: job.controller.signal.aborted,
			activeWaiters: job.completion.listenerCount(),
		};
		if (job.status !== "running") {
			if (job.terminalOwnership === "reserved" && job.terminalOwner === invocationId) {
				job.terminalOwnership = "observed";
				job.terminalOwner = undefined;
				const result = finishedResult(job);
				return {
					...result,
					details: { ...result.details, wait: { ...base, outcome: waitOutcomeForStatus(job.status) } },
				};
			}
			return alreadyDeliveredResult(job, {
				...base,
				outcome: waitOutcomeForStatus(job.status),
				alreadyDelivered: true,
			});
		}
		// Still running: hand the reservation back so the job can still be delivered later.
		releaseTerminalReservation(job, invocationId);
		if (race === "aborted") {
			return {
				content: [{ type: "text", text: abortedWaitText(job) }],
				details: { ...emptyDetails(job.mode, job), wait: { ...base, outcome: "aborted" } },
				terminate: true,
			};
		}
		if (race === "pending") {
			return {
				content: [{ type: "text", text: yieldedText(job, "pending_messages") }],
				details: { ...emptyDetails(job.mode, job), wait: { ...base, outcome: "yielded", yieldReason: "pending_messages" } },
				terminate: true,
			};
		}
		if (plan.expiryKind === "timed_out") {
			return {
				content: [{ type: "text", text: timedOutText(job, timeoutSeconds ?? 0) }],
				details: { ...emptyDetails(job.mode, job), wait: { ...base, outcome: "timed_out" } },
				terminate: true,
			};
		}
		return {
			content: [{ type: "text", text: yieldedText(job, "slice_expired") }],
			details: { ...emptyDetails(job.mode, job), wait: { ...base, outcome: "yielded", yieldReason: "slice_expired" } },
			terminate: true,
		};
	};

	pi.registerTool({
		name: "subagent_wait",
		label: "Subagent wait",
		description: [
			`Wait for a background subagent job. Cooperative and bounded: one call never blocks the turn for more than ${MAX_WAIT_SLICE_SECONDS} seconds.`,
			`Returns a NONTERMINAL yielded result when queued session traffic arrives or the ${MAX_WAIT_SLICE_SECONDS} second slice expires, so that traffic runs.`,
			"The child keeps running untouched. Call subagent_wait(job=...) again after handling traffic to resume coordination.",
			"An 'incomplete' outcome means the job finished without the role's report marker: unfinished work, not a success.",
			"timeout is SECONDS, not milliseconds. Zero inspects the job once. This tool must be the only tool call in its batch.",
		].join(" "),
		parameters: WaitParams,

		async execute(_toolCallId, params, signal, _onUpdate, ctx) {
			const job = jobs.get(params.job);
			if (!job) {
				return unknownJob(params.job);
			}
			const timeout = normalizeWaitTimeoutSeconds(params.timeout);
			if (!timeout.ok) {
				return errorResult(timeout.message, emptyDetails("single"));
			}
			if (job.status !== "running") {
				// Every branch carries `wait`. The contract on SubagentDetails says the
				// field is present on subagent_wait results, and callers read
				// `result.details.wait.outcome` without a guard.
				const wait: WaitDetails = {
					jobId: job.id,
					jobStatus: job.status,
					outcome: waitOutcomeForStatus(job.status),
					childAborted: job.controller.signal.aborted,
					blockedMs: 0,
				};
				// Only an unclaimed job may have its canonical text emitted here. This
				// call has not registered its own reservation yet, so a `reserved` job
				// belongs to another waiter that emits the canonical text. Emitting it
				// again would deliver the terminal result twice. Mirrors the ownership
				// check in finalizeWaitSlice.
				// Emitting the canonical terminal body here consumes it. Mark the job
				// observed in the same step: if we returned while ownership stayed
				// `unclaimed`, the next wait on the same finished job would take this
				// branch again and re-emit the whole body, breaking the contract that
				// the canonical text is emitted exactly once. Mirrors the ownership
				// transition in finalizeWaitSlice.
				if (job.terminalOwnership === "unclaimed") {
					job.terminalOwnership = "observed";
					return finishedResult(job, wait);
				}
				return alreadyDeliveredResult(job, { ...wait, alreadyDelivered: true });
			}

			const invocationId = `wait-${randomBytes(4).toString("hex")}`;
			// Only one waiter can own the canonical terminal result.
			reserveTerminalResult(job, invocationId);
			const plan = planWaitSlice(timeout.seconds);
			const startedAt = Date.now();
			const race = await raceWaitSlice(job, plan, signal, ctx);
			return finalizeWaitSlice(job, invocationId, race, plan, startedAt, timeout.seconds);
		},

		renderCall(args, theme) {
			const timeout = args.timeout ? theme.fg("muted", ` (timeout ${args.timeout}s)`) : "";
			return new Text(theme.fg("toolTitle", theme.bold("subagent_wait ")) + theme.fg("accent", args.job) + timeout, 0, 0);
		},

		renderResult(result, { expanded }, theme) {
			return renderSubagentResult(result, expanded, theme);
		},
	});

	pi.registerTool({
		name: "subagent_cancel",
		label: "Subagent cancel",
		description: "Cancel a running background subagent job. Its child pi process is terminated.",
		parameters: JobIdParams,

		async execute(_toolCallId, params) {
			const job = jobs.get(params.job);
			if (!job) {
				return unknownJob(params.job);
			}
			if (job.status !== "running") {
				return {
					content: [{ type: "text", text: `Job ${job.id} is already ${job.status}; nothing to cancel.` }],
					details: emptyDetails(job.mode, job),
				};
			}
			job.cancelRequested = true;
			job.controller.abort();
			await job.promise;
			return {
				content: [{ type: "text", text: `Cancelled job ${job.id} (${describeJob(job)}).` }],
				details: emptyDetails(job.mode, job),
			};
		},

		renderCall(args, theme) {
			return new Text(theme.fg("toolTitle", theme.bold("subagent_cancel ")) + theme.fg("accent", args.job), 0, 0);
		},

		renderResult(result, { expanded }, theme) {
			return renderSubagentResult(result, expanded, theme);
		},
	});
}
