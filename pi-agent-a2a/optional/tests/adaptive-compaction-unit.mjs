import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { EventEmitter } from "node:events";

const m = await import("../adaptive-compaction.ts");

let fails = 0;
const ok = (name, cond, extra = "") => {
	if (cond) console.log(`PASS ${name}`);
	else { fails++; console.log(`FAIL ${name} ${extra}`); }
};

// ---- warn math: soft-limit binds -----------------------------------------
const big = { id: "m1", provider: "p", baseUrl: "http://x/v1", contextWindow: 200_000, maxTokens: 8192 };
const d1 = m.computeAdaptiveDecision(big, { tokens: 10, contextWindow: 200_000, percent: 0 });
ok("trigger=140000 (70%)", d1.triggerTokens === 140_000, `got ${d1.triggerTokens}`);
ok("warn=120000 (60%)", d1.warnTokens === 120_000, `got ${d1.warnTokens}`);
ok("warn < trigger", d1.warnTokens < d1.triggerTokens);
ok("limiter soft-limit", d1.limiter === "soft-limit", d1.limiter);

// ---- warn math: output headroom binds, warn must clamp under trigger -----
const tight = { id: "m2", provider: "p", baseUrl: "http://x/v1", contextWindow: 32_768, maxTokens: 16_384 };
const d2 = m.computeAdaptiveDecision(tight, { tokens: 10, contextWindow: 32_768, percent: 0 });
ok("tight trigger=16384", d2.triggerTokens === 16_384, `got ${d2.triggerTokens}`);
ok("tight warn clamped to trigger-1", d2.warnTokens === 16_383, `got ${d2.warnTokens}`);
ok("tight limiter output-headroom", d2.limiter === "output-headroom", d2.limiter);

// ---- handoff paths --------------------------------------------------------
ok("default root", m.resolveHandoffRoot("/repo", {}) === "/repo/.pi/handoff", m.resolveHandoffRoot("/repo", {}));
ok("relative env root", m.resolveHandoffRoot("/repo", { PI_HANDOFF_DIR: "docs/ho" }) === "/repo/docs/ho");
ok("absolute env root", m.resolveHandoffRoot("/repo", { PI_HANDOFF_DIR: "/var/ho" }) === "/var/ho");
ok("tilde env root", m.resolveHandoffRoot("/repo", { PI_HANDOFF_DIR: "~/ho" }).endsWith("/ho"));
const paths = m.handoffPaths("/scratch", "abc/../def 123");
ok("no .. component", !paths.dir.split("/").includes(".."), paths.dir);
ok("sanitized session dir", paths.dir === "/scratch/abc-def-123", paths.dir);
ok("empty id falls back", m.handoffPaths("/scratch", "../..").dir === "/scratch/session", m.handoffPaths("/scratch", "../..").dir);
ok("notes file", paths.notes.endsWith("/NOTES.md"), paths.notes);
const sp = m.handoffSystemPrompt(paths);
ok("prompt names notes", sp.includes(paths.notes));
ok("prompt names dir", sp.includes(paths.dir));

// ---- serializer -----------------------------------------------------------
const msgs = [
	{ role: "user", content: [{ type: "text", text: "do the thing" }] },
	{ role: "user", content: "plain string form" },
	{
		role: "assistant",
		content: [
			{ type: "thinking", thinking: "hmm" },
			{ type: "text", text: "on it" },
			{ type: "toolCall", id: "t1", name: "bash", arguments: { command: "ls" } },
		],
	},
	{ role: "toolResult", toolName: "bash", content: [{ type: "text", text: "x".repeat(5000) }] },
	{ role: "compactionSummary", summary: "earlier work" },
];
const ser = m.serializeForHandoff(msgs);
ok("serializes user", ser.includes("do the thing"));
ok("serializes plain string content", ser.includes("plain string form"));
ok("serializes thinking", ser.includes("[thinking] hmm"));
ok("serializes toolCall args", ser.includes('[toolCall bash] {"command":"ls"}'));
ok("tool result NOT truncated at 2000", ser.includes("x".repeat(5000)));
ok("prior summary kept", ser.includes("earlier work"));
ok("empty list guard", m.serializeForHandoff([]) === "(nothing to record)");

// ---- entries --------------------------------------------------------------
const conv = m.entriesToMessages([
	{ type: "message", message: { role: "user", content: [{ type: "text", text: "hi" }] } },
	{ type: "compaction", summary: "older summary" },
	{ type: "custom", customType: "audit" },
]);
ok("entriesToMessages drops custom entries", conv.length === 2, JSON.stringify(conv));
ok("entriesToMessages keeps summary", m.serializeForHandoff(conv).includes("older summary"));

// ---- file ops -------------------------------------------------------------
const fo = m.renderFileOps({ read: new Set(["a.ts"]), written: new Set(), edited: new Set(["b.ts"]) });
ok("fileOps read", fo.includes("- a.ts"));
ok("fileOps edited", fo.includes("- b.ts"));
ok("fileOps skips empty section", !fo.includes("**Written**"), fo);
ok("fileOps empty -> ''", m.renderFileOps(undefined) === "");

// ---- factory registers every hook ----------------------------------------
const registered = [];
const commands = [];
const bus = new EventEmitter();
const busEvents = [];
const pi = {
	events: {
		on: (channel, handler) => { bus.on(channel, handler); return () => bus.off(channel, handler); },
		emit: (channel, payload) => { busEvents.push({ channel, payload }); bus.emit(channel, payload); },
	},
	on: (event) => registered.push(event),
	appendEntry: () => {},
	sendUserMessage: () => {},
	registerCommand: (name) => commands.push(name),
};
(m.default ?? m)(pi);
for (const ev of [
	"session_start", "model_select", "turn_end", "agent_end", "tool_call",
	"session_before_compact", "session_compact",
	"session_before_tree", "session_tree",
	"before_agent_start", "session_shutdown",
]) ok(`hook ${ev}`, registered.includes(ev), registered.join(","));
ok("command registered", commands.includes("adaptive-compaction"), commands.join(","));

const root = mkdtempSync(join(tmpdir(), "adaptive-unit-"));
const project = join(root, "project"), userHome = join(root, "user");
mkdirSync(join(project, ".pi"), { recursive: true });
mkdirSync(join(userHome, ".pi/agent"), { recursive: true });
const projectFile = join(project, ".pi/settings.json"), userFile = join(userHome, ".pi/agent/settings.json");
ok("missing reserve defaults to 16384", m.readNativeReserveTokens(project, userHome) === 16384);
writeFileSync(userFile, '{"compaction":{"reserveTokens":32000}}');
ok("user reserve applies", m.readNativeReserveTokens(project, userHome) === 32000);
writeFileSync(projectFile, '{"compaction":{"reserveTokens":64000}}');
ok("project reserve overrides user reserve", m.readNativeReserveTokens(project, userHome) === 64000);
for (const invalid of ['{', 'null', '{}', '{"compaction":{"reserveTokens":-1}}', '{"compaction":{"reserveTokens":"64000"}}']) {
	writeFileSync(projectFile, invalid);
	ok(`invalid project reserve falls back: ${invalid}`, m.readNativeReserveTokens(project, userHome) === 32000);
}
writeFileSync(userFile, '{');
ok("malformed settings default to 16384", m.readNativeReserveTokens(project, userHome) === 16384);
const source = readFileSync(new URL("../adaptive-compaction.ts", import.meta.url), "utf8");
ok("source never calls abort", !source.includes("ctx.abort(") && !/\.abort\s*\(/.test(source));

console.log(fails === 0 ? "\nALL PASS" : `\n${fails} FAILURES`);
process.exit(fails === 0 ? 0 : 1);
