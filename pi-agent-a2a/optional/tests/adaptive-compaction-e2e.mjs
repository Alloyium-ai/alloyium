import { EventEmitter } from "node:events";
import { mkdtempSync, readFileSync, readdirSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const root = mkdtempSync(join(tmpdir(), "pi-handoff-e2e-"));
process.env.PI_HANDOFF_DIR = root;

const m = await import("../adaptive-compaction.ts");

let fails = 0;
const ok = (n, c, extra = "") => { if (c) console.log(`PASS ${n}`); else { fails++; console.log(`FAIL ${n} ${extra}`); } };

const handlers = new Map();
const entries = [];
const sent = [];
let compactCalls = 0;
const bus = new EventEmitter();
const busEvents = [];
const pi = {
	events: {
		on: (channel, handler) => { bus.on(channel, handler); return () => bus.off(channel, handler); },
		emit: (channel, payload) => { busEvents.push({ channel, payload }); bus.emit(channel, payload); },
	},
	on: (e, h) => handlers.set(e, h),
	appendEntry: (t, d) => entries.push({ t, d }),
	sendUserMessage: (text, opts) => sent.push({ text, opts }),
	registerCommand: (name, opts) => handlers.set(`cmd:${name}`, opts.handler),
};
(m.default ?? m)(pi);

const model = { id: "mdl", provider: "prov", baseUrl: "http://h/v1", contextWindow: 100_000, maxTokens: 4096 };
let tokens = 1000;
const notices = [];
const ctx = {
	cwd: "/nonexistent-cwd",
	mode: "rpc",
	hasUI: false,
	model,
	sessionManager: { getSessionId: () => "sess-1", getBranch: () => [] },
	getContextUsage: () => ({ tokens, contextWindow: 100_000, percent: (tokens / 100_000) * 100 }),
	compact: () => { compactCalls++; },
	ui: { notify: (msg, lvl) => notices.push([lvl, msg]), setStatus: () => {}, theme: { fg: (_c, t) => t } },
};
const fire = async (event, ev = {}) => handlers.get(event)?.(ev, ctx);

// trigger = min(70000, 100000-16384=83616) = 70000 ; warn = 60000
await fire("session_start");
const dir = join(root, "sess-1");

tokens = 50_000; await fire("agent_end");
ok("no nudge below warn", sent.length === 0);

tokens = 61_000; await fire("agent_end");
ok("nudge fires at 61%", sent.length === 1, JSON.stringify(sent));
ok("nudge names NOTES.md", sent[0]?.text.includes(join(dir, "NOTES.md")), sent[0]?.text);
ok("nudge delivered as followUp", sent[0]?.opts?.deliverAs === "followUp");

tokens = 65_000; await fire("agent_end");
ok("nudge does not repeat while armed-off", sent.length === 1);

tokens = 30_000; await fire("agent_end");
tokens = 62_000; await fire("agent_end");
ok("nudge re-arms after falling below warn", sent.length === 2);

tokens = 71_000; await fire("agent_end");
ok("compaction triggered above trigger", compactCalls === 1, String(compactCalls));
ok("no nudge burned at trigger", sent.length === 2);

// --- compaction docs -------------------------------------------------------
await fire("session_before_compact", {
	preparation: {
		firstKeptEntryId: "e7",
		messagesToSummarize: [{ role: "user", content: [{ type: "text", text: "the discarded ask" }] }],
		turnPrefixMessages: [{ role: "assistant", content: [{ type: "text", text: "prefix reply" }] }],
		isSplitTurn: true,
		tokensBefore: 71_000,
		previousSummary: "an earlier summary",
		fileOps: { read: new Set(["r.ts"]), written: new Set(["w.ts"]), edited: new Set() },
		settings: {},
	},
	branchEntries: [],
	reason: "threshold",
	willRetry: false,
	customInstructions: "focus on the migration",
	signal: new AbortController().signal,
});
let files = readdirSync(dir).sort();
ok("compaction doc written", files.includes("001-compaction.md"), files.join(","));
let doc = readFileSync(join(dir, "001-compaction.md"), "utf8");
ok("doc has reason", doc.includes("- reason: threshold"));
ok("doc has custom instructions", doc.includes("focus on the migration"));
ok("doc has previous summary", doc.includes("an earlier summary"));
ok("doc has file ops", doc.includes("- r.ts") && doc.includes("- w.ts"));
ok("doc has discarded transcript", doc.includes("the discarded ask"));
ok("doc has split-turn prefix first", doc.indexOf("prefix reply") < doc.indexOf("the discarded ask"));

await fire("session_compact", {
	compactionEntry: { summary: "PI SUMMARY BODY", details: { readFiles: ["r.ts"], modifiedFiles: ["w.ts"] } },
	fromExtension: false,
	reason: "threshold",
	willRetry: false,
});
doc = readFileSync(join(dir, "001-compaction.md"), "utf8");
ok("summary appended to same doc", doc.includes("PI SUMMARY BODY"));
ok("no second compaction doc", readdirSync(dir).filter((f) => f.endsWith("-compaction.md")).length === 1, readdirSync(dir).join(","));
ok("summary lists modified files", doc.includes("**Modified files**"));

// summary with no preceding before_compact (overflow path where prep dump failed)
await fire("session_compact", {
	compactionEntry: { summary: "ORPHAN SUMMARY", details: {} },
	fromExtension: true, reason: "overflow", willRetry: true,
});
files = readdirSync(dir).sort();
ok("orphan summary still persisted", files.includes("002-compaction.md"), files.join(","));
ok("orphan notes retry", readFileSync(join(dir, "002-compaction.md"), "utf8").includes("turn retried"));

// --- tree ------------------------------------------------------------------
await fire("session_before_tree", {
	preparation: {
		targetId: "t9", oldLeafId: "l3", commonAncestorId: "a1", userWantsSummary: true,
		entriesToSummarize: [{ type: "message", message: { role: "user", content: [{ type: "text", text: "branch work" }] } }],
	},
	signal: new AbortController().signal,
});
await fire("session_tree", { newLeafId: "n1", oldLeafId: "l3", summaryEntry: { summary: "BRANCH SUMMARY" } });
const branch = readFileSync(join(dir, "003-branch.md"), "utf8");
ok("branch doc has transcript", branch.includes("branch work"));
ok("branch doc has summary", branch.includes("BRANCH SUMMARY"));

// --- pointer ---------------------------------------------------------------
const res = await handlers.get("before_agent_start")({ systemPrompt: "BASE PROMPT", prompt: "x", systemPromptOptions: {} }, ctx);
ok("system prompt preserved", res?.systemPrompt.startsWith("BASE PROMPT"));
ok("pointer names notes", res?.systemPrompt.includes(join(dir, "NOTES.md")));
const res2 = await handlers.get("before_agent_start")({ systemPrompt: "BASE PROMPT", prompt: "y", systemPromptOptions: {} }, ctx);
ok("pointer stable across turns (cache-safe)", res.systemPrompt === res2.systemPrompt);

// --- command ---------------------------------------------------------------
ctx.hasUI = true; // notify() is a no-op without UI; exercise the command output path
await handlers.get("cmd:adaptive-compaction")("handoff off", ctx);
const before = readdirSync(dir).length;
await fire("session_before_compact", {
	preparation: { firstKeptEntryId: "e1", messagesToSummarize: [], turnPrefixMessages: [], isSplitTurn: false, tokensBefore: 1, fileOps: { read: new Set(), written: new Set(), edited: new Set() }, settings: {} },
	branchEntries: [], reason: "manual", willRetry: false, signal: new AbortController().signal,
});
ok("handoff off suppresses writes", readdirSync(dir).length === before, readdirSync(dir).join(","));
const off = await handlers.get("before_agent_start")({ systemPrompt: "BASE", prompt: "z", systemPromptOptions: {} }, ctx);
ok("handoff off suppresses pointer", off === undefined);
await handlers.get("cmd:adaptive-compaction")("handoff on", ctx);
await handlers.get("cmd:adaptive-compaction")("handoff show", ctx);
ok("handoff show lists dir", notices.at(-1)[1].includes("001-compaction.md"), notices.at(-1)[1].slice(0, 120));
await handlers.get("cmd:adaptive-compaction")("status", ctx);
ok("status reports nudge point", notices.at(-1)[1].includes("handoff nudge: 60,000"), notices.at(-1)[1]);
await handlers.get("cmd:adaptive-compaction")("", ctx);
ok("bare command still = status", notices.at(-1)[1].includes("Adaptive compaction:"), notices.at(-1)[1].slice(0, 80));

ok("audit rows recorded", entries.some((e) => e.d.event === "handoff-write") && entries.some((e) => e.d.event === "handoff-nudge"));
// --- threshold coordination ------------------------------------------------
await fire("session_shutdown");
const realNow = Date.now;
const realSetTimeout = globalThis.setTimeout;
const realClearTimeout = globalThis.clearTimeout;
let clockNow = 1_000_000;
const timers = new Map();
Date.now = () => clockNow;
globalThis.setTimeout = (fn, ms) => {
	const timer = { at: clockNow + ms, fn, unreferenced: false, unref() { this.unreferenced = true; } };
	timers.set(timer, timer);
	return timer;
};
globalThis.clearTimeout = (timer) => timers.delete(timer);
const advance = (ms) => {
	clockNow += ms;
	for (const timer of [...timers.values()]) {
		if (timer.at <= clockNow) { timers.delete(timer); timer.fn(); }
	}
};

const usage = (tokens) => ({ input: tokens - 100, output: 40, cacheRead: 50, cacheWrite: 10, totalTokens: tokens });

function cycle(name, mode = "tui") {
	const hooks = new Map(), events = [], audit = [], messages = [], calls = [], notices = [], statuses = [];
	const bus = new EventEmitter();
	const api = {
		on: (event, handler) => hooks.set(event, handler),
		registerCommand: (name, command) => hooks.set(`cmd:${name}`, command.handler),
		appendEntry: (type, data) => audit.push(data),
		sendUserMessage: (text, options) => messages.push({ text, options }),
		events: {
			on: (event, handler) => { bus.on(event, handler); return () => bus.off(event, handler); },
			emit: (event, payload) => { events.push({ event, payload }); bus.emit(event, payload); },
		},
	};
	const cwd = join(root, `project-${name}`);
	mkdirSync(join(cwd, ".pi"), { recursive: true });
	writeFileSync(join(cwd, ".pi/settings.json"), JSON.stringify({ compaction: { reserveTokens: 16384 } }));
	let usageTokens = 1000;
	let assistantUsage = usage(1000);
	let sessionId = name;
	const ctx = {
		cwd, mode, hasUI: true,
		model: { ...model, contextWindow: 262144, maxTokens: 65536 },
		sessionManager: {
			getSessionId: () => sessionId,
			getBranch: () => [
				{ type: "compaction", id: "c1", parentId: null, timestamp: "2026-09-09T00:00:00Z", summary: "The task continues.", firstKeptEntryId: "c1", tokensBefore: 249037 },
				...(assistantUsage ? [
					{ type: "message", id: "a1", parentId: "c1", timestamp: "2026-09-09T00:00:01Z", message: {
						role: "assistant", content: [{ type: "text", text: "Continue the task." }],
						usage: assistantUsage, stopReason: "toolUse", timestamp: 1788912001000,
					} },
					{ type: "message", id: "t1", parentId: "a1", timestamp: "2026-09-09T00:00:02Z", message: {
						role: "toolResult", toolName: "read", toolCallId: "call1", isError: true,
						content: [{ type: "text", text: "This step did not run because compaction is pending." }],
					} },
				] : []),
			],
		},
		getContextUsage: () => ({ tokens: usageTokens, contextWindow: 262144, percent: usageTokens == null ? null : usageTokens / 262144 * 100 }),
		compact: (options) => calls.push(options),
		ui: { notify: (text) => notices.push(text), setStatus: (_key, text) => statuses.push(text), theme: { fg: (_color, text) => text } },
	};
	(m.default ?? m)(api);
	return {
		ctx, audit, events, messages, calls, notices, statuses,
		fire: (name, event = {}) => hooks.get(name)?.(event, ctx),
		percent: (value) => { usageTokens = value == null ? null : Math.ceil(262144 * value / 100); },
		setTokens: (value) => { usageTokens = value; },
		setAssistantUsage: (value) => { assistantUsage = typeof value === "number" ? usage(value) : value; },
		setSessionId: (value) => { sessionId = value; },
		status: async () => { await hooks.get("cmd:adaptive-compaction")("status", ctx); return notices.at(-1); },
		holds: () => events.filter((e) => e.event === "adaptive-compaction:hold"),
		releases: () => events.filter((e) => e.event === "adaptive-compaction:release"),
	};
}
const nativeEvent = (reason = "threshold") => ({ fromExtension: false, reason, willRetry: false, compactionEntry: { summary: "native summary", tokensBefore: 249037 } });
try {
	const h = cycle("threshold");
	await h.fire("session_start");
	ok("tool call below threshold runs", await h.fire("tool_call", { toolName: "read" }) === undefined);
	h.percent(72);
	await h.fire("turn_end");
	await h.fire("turn_end");
	ok("72% turn_end emits one hold and no compaction", h.holds().length === 1 && h.calls.length === 0);
	ok("hold carries the session and threshold", h.holds()[0].payload.sessionId === "threshold" && h.holds()[0].payload.reason === "threshold" && h.holds()[0].payload.triggerTokens === 183500 && h.holds()[0].payload.contextWindow === 262144);
	ok("status reports version 3 and stop state", (await h.status()).includes("version: 3") && h.notices.at(-1).includes("stopRequested: true; holdActive: true; blockedCalls: 0") && h.notices.at(-1).includes("nativeThreshold: 245760"));
	ok("footer shows stop", h.statuses.at(-1) === "adaptive 72.0%/70% stop");
	ok("hold watchdog is unreferenced", [...timers.values()].every((t) => t.unreferenced));
	const blocked = await h.fire("tool_call", { toolName: "bash" });
	ok("pending tool call blocks and terminates", blocked?.block === true && blocked?.terminate === true);
	ok("blocked call uses the required reason", blocked?.reason === "Context compaction is pending. This step did not run. It will be re-run after compaction.");
	ok("tool-blocked audit names the tool", h.audit.some((e) => e.event === "tool-blocked" && e.toolName === "bash" && e.blockedCalls === 1));
	await h.fire("agent_end");
	await h.fire("agent_end");
	ok("72% agent_end compacts once", h.calls.length === 1 && h.statuses.at(-1) === "adaptive compacting");
	const during = await h.fire("tool_call", { toolName: "read" });
	ok("compacting tool call also blocks", during?.block && during?.terminate && (await h.status()).includes("blockedCalls: 2"));
	h.percent(22);
	// Pi-generated manual summaries also use fromExtension:false. Only the callback releases this hold.
	await h.fire("session_compact", { ...nativeEvent("manual") });
	ok("manual summary waits for onComplete", h.releases().length === 0);
	h.calls[0].onComplete({ tokensBefore: 188744, estimatedTokensAfter: 57672 });
	ok("own compaction sends one resume followUp", h.messages.length === 1 && h.messages[0].options.deliverAs === "followUp");
	ok("resume reports percentages, window, and notes", h.messages[0].text === `Context was compacted (72.0% -> ~22.0% of 262144 tokens). Your last tool call did not run because compaction was pending. Re-run that step now and continue your task. If you are missing detail, read your handoff notes at ${join(root, "threshold", "NOTES.md")} first.`);
	ok("completion releases once and clears state", h.releases().length === 1 && h.releases()[0].payload.outcome === "complete" && (await h.status()).includes("stopRequested: false; holdActive: false; blockedCalls: 0"));
	ok("resume audit exists", h.audit.filter((e) => e.event === "resume-sent").length === 1);
	ok("completion clears the watchdog", timers.size === 0);
	await h.fire("session_shutdown");
	ok("shutdown emits no unpaired release", h.releases().length === 1);

	for (const reason of ["threshold", "overflow"]) {
		const n = cycle(`native-${reason}`);
		await n.fire("session_start"); n.percent(95); n.setAssistantUsage(249037);
		await n.fire("turn_end"); await n.fire("tool_call", { toolName: "write" }); await n.fire("agent_end");
		ok(`${reason}: 95% defers to native`, n.calls.length === 0 && n.audit.filter((e) => e.event === "defer-native").length === 1);
		ok(`${reason}: defer retains the hold and flag`, n.holds().length === 1 && n.releases().length === 0 && (await n.status()).includes("nativeDeferred: true"));
		n.percent(null); n.setAssistantUsage(undefined);
		await n.fire("session_compact", nativeEvent(reason));
		await n.fire("session_compact", nativeEvent(reason));
		ok(`${reason}: native completion releases once and resumes once`, n.releases().length === 1 && n.releases()[0].payload.outcome === "native" && n.messages.length === 1);
		ok(`${reason}: native resume estimates unknown usage`, !n.messages[0].text.includes("unknown"));
		ok(`${reason}: native completion clears the defer flag`, (await n.status()).includes("nativeDeferred: false"));
		await n.fire("session_shutdown");
		ok(`${reason}: native cycle has one hold and one release`, n.holds().length === 1 && n.releases().length === 1);
	}

	for (const [name, estimate, assistant] of [
		["estimate-equal", 245760, 245759],
		["assistant-equal", 245761, 245760],
		["estimate-above", 249037, 245759],
		["no-assistant", 249037, undefined],
		["component-equal", 249037, { ...usage(245760), totalTokens: 0 }],
	]) {
		const boundary = cycle(`boundary-${name}`);
		await boundary.fire("session_start"); boundary.setTokens(estimate); boundary.setAssistantUsage(assistant);
		await boundary.fire("turn_end"); await boundary.fire("tool_call", { toolName: "read" }); await boundary.fire("agent_end");
		ok(`${name}: boundary usage compacts without native deferral`, boundary.calls.length === 1 && !boundary.audit.some((e) => e.event === "defer-native"));
		boundary.percent(20); boundary.calls[0]?.onComplete({ tokensBefore: estimate, estimatedTokensAfter: 52429 });
		await boundary.fire("session_shutdown");
		ok(`${name}: boundary cycle has one hold and one complete release`, boundary.holds().length === 1 && boundary.releases().length === 1 && boundary.releases()[0].payload.outcome === "complete");
	}

	const fallback = cycle("native-fallback");
	await fallback.fire("session_start"); fallback.percent(95);
	// A zero totalTokens value makes pi sum all four usage components.
	fallback.setAssistantUsage({ ...usage(245761), totalTokens: 0 });
	await fallback.fire("turn_end"); await fallback.fire("tool_call", { toolName: "read" }); await fallback.fire("agent_end");
	ok("fallback first agent_end defers once", fallback.calls.length === 0 && fallback.audit.filter((e) => e.event === "defer-native").length === 1);
	await fallback.fire("agent_end"); await fallback.fire("agent_end");
	ok("fallback next agent_end compacts exactly once", fallback.calls.length === 1 && fallback.audit.filter((e) => e.event === "defer-native").length === 1);
	fallback.percent(20); fallback.calls[0]?.onComplete({ tokensBefore: 249037, estimatedTokensAfter: 52429 });
	ok("fallback completion clears the defer flag and resumes once", (await fallback.status()).includes("nativeDeferred: false") && fallback.messages.length === 1);
	await fallback.fire("session_shutdown");
	ok("fallback cycle has one hold and one complete release", fallback.holds().length === 1 && fallback.releases().length === 1 && fallback.releases()[0].payload.outcome === "complete");

	const retained = cycle("native-started");
	await retained.fire("session_start"); retained.percent(95); retained.setAssistantUsage(249037);
	await retained.fire("agent_end"); await retained.fire("cmd:adaptive-compaction", "handoff off");
	await retained.fire("session_before_compact"); await retained.fire("agent_end");
	advance(45 * 60 * 1000);
	ok("native start prevents a fallback and watchdog release", retained.calls.length === 0 && retained.releases().length === 0 && retained.audit.filter((e) => e.event === "defer-native").length === 1);
	retained.percent(20); await retained.fire("session_compact", nativeEvent()); await retained.fire("session_shutdown");
	ok("started native cycle has one hold and one native release", retained.holds().length === 1 && retained.releases().length === 1 && retained.releases()[0].payload.outcome === "native");

	const restored = cycle("pending-restored");
	await restored.fire("session_start"); restored.percent(95); restored.setAssistantUsage(249037); await restored.fire("agent_end");
	// A separate manual summary clears pending and disarms the model but leaves this hold active.
	await restored.fire("session_compact", nativeEvent("manual"));
	restored.setTokens(183500); restored.setAssistantUsage(183400); await restored.fire("agent_end");
	ok("active hold restores pending at the trigger while disarmed", restored.calls.length === 1 && restored.holds().length === 1);
	restored.percent(20); restored.calls[0]?.onComplete({ tokensBefore: 183500, estimatedTokensAfter: 52429 });
	await restored.fire("session_shutdown");
	ok("restored pending keeps one release per hold", restored.releases().length === 1 && restored.releases()[0].payload.outcome === "complete");

	for (const hook of ["model_select", "session_start", "session_shutdown"]) {
		const reset = cycle(`defer-reset-${hook}`);
		await reset.fire("session_start"); reset.percent(95); reset.setAssistantUsage(249037); await reset.fire("agent_end");
		await reset.fire(hook);
		ok(`${hook}: reset clears native deferral and releases once`, (await reset.status()).includes("nativeDeferred: false") && reset.holds().length === 1 && reset.releases().length === 1 && reset.releases()[0].payload.outcome === "cancelled");
		await reset.fire("session_shutdown");
	}

	const natural = cycle("natural");
	await natural.fire("session_start"); natural.percent(72); await natural.fire("agent_end"); natural.percent(20);
	natural.calls[0].onComplete({ tokensBefore: 188744, estimatedTokensAfter: 52429 });
	ok("natural agent_end holds but sends no resume", natural.holds().length === 1 && natural.releases()[0].payload.outcome === "complete" && natural.messages.length === 0);
	await natural.fire("session_shutdown");

	for (const hook of ["turn_end", "agent_end"]) {
		const cancelled = cycle(`cancel-${hook}`);
		await cancelled.fire("session_start"); cancelled.percent(72); await cancelled.fire("turn_end");
		await cancelled.fire("tool_call", { toolName: "bash" }); cancelled.percent(hook === "turn_end" ? 0 : 30); await cancelled.fire(hook);
		ok(`${hook}: lower usage cancels without compaction`, cancelled.calls.length === 0 && cancelled.releases().length === 1 && cancelled.releases()[0].payload.outcome === "cancelled" && (await cancelled.status()).includes("blockedCalls: 0"));
		await cancelled.fire("session_shutdown");
	}

	const err = cycle("error");
	await err.fire("session_start"); err.percent(72); await err.fire("turn_end"); await err.fire("agent_end");
	err.calls[0].onError(new Error("test failure"));
	ok("error releases and reports the error", err.releases()[0].payload.outcome === "error" && err.notices.some((n) => n.includes("test failure")));
	await err.fire("turn_end"); await err.fire("agent_end");
	ok("error re-arms compaction", err.calls.length === 2 && err.holds().length === 2);
	await err.fire("session_shutdown");

	for (const hook of ["model_select", "session_start", "session_shutdown"]) {
		const reset = cycle(`reset-${hook}`);
		await reset.fire("session_start"); reset.percent(72); await reset.fire("turn_end");
		await reset.fire("tool_call", { toolName: "read" }); await reset.fire("agent_end");
		reset.setSessionId("new-session"); await reset.fire(hook);
		reset.calls[0].onComplete({ tokensBefore: 188744, estimatedTokensAfter: 30000 });
		ok(`${hook}: cancels the old session hold and ignores stale callbacks`, reset.releases().length === 1 && reset.releases()[0].payload.sessionId === `reset-${hook}` && reset.releases()[0].payload.outcome === "cancelled" && reset.messages.length === 0 && (await reset.status()).includes("stopRequested: false; holdActive: false; blockedCalls: 0"));
		await reset.fire("session_shutdown");
	}

	const watch = cycle("watchdog");
	await watch.fire("session_start"); watch.percent(72); await watch.fire("turn_end");
	advance(45 * 60 * 1000 - 1);
	ok("watchdog waits 45 minutes", watch.releases().length === 0);
	advance(1);
	ok("watchdog releases and records the failure", watch.releases()[0]?.payload.outcome === "watchdog" && watch.audit.some((e) => e.event === "watchdog") && (await watch.status()).includes("stopRequested: false"));
	ok("watchdog re-arms the active model", (await watch.status()).includes("\nstate: armed\n"));
	// The on command clears pending outside a hold. Recovery must also work from armed alone.
	await watch.fire("cmd:adaptive-compaction", "on"); await watch.fire("agent_end");
	ok("watchdog recovery starts a new hold and compacts", watch.holds().length === 2 && watch.calls.length === 1);
	watch.percent(20); watch.calls[0]?.onComplete({ tokensBefore: 188744, estimatedTokensAfter: 52429 });
	await watch.fire("session_shutdown");
	ok("watchdog recovery releases each hold once", watch.releases().map((e) => e.payload.outcome).join(",") === "watchdog,complete");

	const deferWatch = cycle("defer-watchdog");
	await deferWatch.fire("session_start"); deferWatch.percent(95); deferWatch.setAssistantUsage(249037); await deferWatch.fire("agent_end");
	advance(45 * 60 * 1000);
	ok("deferred watchdog releases and re-arms", deferWatch.releases()[0]?.payload.outcome === "watchdog" && (await deferWatch.status()).includes("\nstate: armed\n"));
	await deferWatch.fire("agent_end"); await deferWatch.fire("agent_end");
	ok("deferred watchdog recovery compacts without a second defer", deferWatch.holds().length === 2 && deferWatch.calls.length === 1 && deferWatch.audit.filter((e) => e.event === "defer-native").length === 1);
	deferWatch.percent(20); deferWatch.calls[0]?.onComplete({ tokensBefore: 249037, estimatedTokensAfter: 52429 });
	await deferWatch.fire("session_shutdown");
	ok("deferred watchdog recovery releases each hold once", deferWatch.releases().map((e) => e.payload.outcome).join(",") === "watchdog,complete");

	const queuedWatch = cycle("queued-watchdog");
	await queuedWatch.fire("session_start"); queuedWatch.percent(72); await queuedWatch.fire("turn_end");
	await queuedWatch.fire("tool_call", { toolName: "bash" }); await queuedWatch.fire("agent_end");
	advance(45 * 60 * 1000);
	ok("watchdog leaves queued compaction and blocked count intact", (await queuedWatch.status()).includes("state: compacting") && queuedWatch.notices.at(-1).includes("blockedCalls: 1") && queuedWatch.releases()[0].payload.outcome === "watchdog");
	queuedWatch.percent(20); queuedWatch.calls[0].onComplete({ tokensBefore: 188744, estimatedTokensAfter: 52429 });
	ok("late completion resumes without an unpaired release", queuedWatch.messages.length === 1 && queuedWatch.releases().length === 1);
	await queuedWatch.fire("session_shutdown");

	const controls = cycle("controls");
	await controls.fire("session_start"); controls.percent(72); await controls.fire("turn_end");
	await controls.fire("cmd:adaptive-compaction", "on"); await controls.fire("agent_end");
	ok("on preserves a pending cycle", controls.calls.length === 1);
	await controls.fire("cmd:adaptive-compaction", "off");
	ok("off preserves a running compaction hold", controls.releases().length === 0);
	controls.percent(20); controls.calls[0].onComplete({ tokensBefore: 188744, estimatedTokensAfter: 52429 });
	await controls.fire("session_shutdown");
	const offCycle = cycle("off-cycle");
	await offCycle.fire("session_start"); offCycle.percent(72); await offCycle.fire("turn_end");
	await offCycle.fire("cmd:adaptive-compaction", "off");
	ok("off cancels a hold before compaction starts", offCycle.releases()[0].payload.outcome === "cancelled" && (await offCycle.status()).includes("stopRequested: false"));
	await offCycle.fire("session_shutdown");

	const seen = cycle("before-seen");
	await seen.fire("session_start"); seen.percent(72); await seen.fire("turn_end"); await seen.fire("agent_end");
	await seen.fire("cmd:adaptive-compaction", "handoff off");
	await seen.fire("session_before_compact");
	advance(45 * 60 * 1000);
	ok("watchdog preserves a compaction that started with handoff off", seen.releases().length === 0 && (await seen.status()).includes("state: compacting"));
	await seen.fire("session_shutdown");

	const print = cycle("print", "print");
	await print.fire("session_start"); print.percent(72); await print.fire("turn_end"); await print.fire("tool_call", { toolName: "bash" }); await print.fire("agent_end");
	print.percent(20); print.calls[0].onComplete({ tokensBefore: 188744, estimatedTokensAfter: 52429 });
	ok("print mode never sends a resume", print.messages.length === 0 && print.releases()[0].payload.outcome === "complete");
	await print.fire("session_shutdown");

	const reserve = cycle("reserve");
	writeFileSync(join(reserve.ctx.cwd, ".pi/settings.json"), '{"compaction":{"reserveTokens":65536}}');
	await reserve.fire("session_start");
	ok("session_start reads the project native reserve", (await reserve.status()).includes("nativeThreshold: 196608"));
	writeFileSync(join(reserve.ctx.cwd, ".pi/settings.json"), '{"compaction":{"reserveTokens":1}}');
	ok("reserve is read only once per session", (await reserve.status()).includes("nativeThreshold: 196608"));
	reserve.percent(80); reserve.setAssistantUsage(209716); await reserve.fire("agent_end");
	ok("project reserve changes native deferral", reserve.calls.length === 0 && reserve.audit.some((e) => e.event === "defer-native"));
	await reserve.fire("session_shutdown");
} finally {
	Date.now = realNow;
	globalThis.setTimeout = realSetTimeout;
	globalThis.clearTimeout = realClearTimeout;
}

console.log(`\n${root}`);
console.log(fails === 0 ? "ALL PASS" : `${fails} FAILURES`);
process.exit(fails === 0 ? 0 : 1);
