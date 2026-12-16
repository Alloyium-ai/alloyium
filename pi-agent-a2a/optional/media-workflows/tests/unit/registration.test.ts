import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import registerMediaWorkflows from "../../index.ts";
import { CapabilityRegistry } from "../../capability-registry.ts";
import type { CapabilityRecord, ToolEnvelope } from "../../types.ts";
import { alwaysAvailableProbe, FakeLemonadeApi } from "../../testing/fakes.ts";

const temporary: string[] = [];
afterEach(async () => { await Promise.all(temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true }))); });

describe("extension registration", () => {
	test("registers only the six Phase 0/1 public tools in explicit DEV mode", async () => {
		const workspace = await mkdtemp(path.join(os.tmpdir(), "media-registration-")); temporary.push(workspace);
		const previous = { mode: process.env.PI_ASSISTANT_MODE, root: process.env.MEDIA_WORKSPACE_ROOT, ledger: process.env.MEDIA_LEDGER_PATH };
		process.env.PI_ASSISTANT_MODE = "dev";
		process.env.MEDIA_WORKSPACE_ROOT = workspace;
		process.env.MEDIA_LEDGER_PATH = path.join(workspace, "ledger", "events.jsonl");
		const names: string[] = [];
		try {
			registerMediaWorkflows({ registerTool(tool: { name: string }) { names.push(tool.name); } } as never);
		} finally {
			restore("PI_ASSISTANT_MODE", previous.mode); restore("MEDIA_WORKSPACE_ROOT", previous.root); restore("MEDIA_LEDGER_PATH", previous.ledger);
		}
		expect(names).toEqual(["media_capabilities", "media_presentation_build", "media_asset_generate", "media_workflow_status", "media_workflow_resume", "media_workflow_cancel"]);
	});

	test("executes natural-language capability aliases and exact filters without network or lifecycle mutation", async () => {
		const workspace = await mkdtemp(path.join(os.tmpdir(), "media-registration-capabilities-")); temporary.push(workspace);
		const previous = { mode: process.env.PI_ASSISTANT_MODE, root: process.env.MEDIA_WORKSPACE_ROOT, ledger: process.env.MEDIA_LEDGER_PATH };
		process.env.PI_ASSISTANT_MODE = "dev";
		process.env.MEDIA_WORKSPACE_ROOT = workspace;
		process.env.MEDIA_LEDGER_PATH = path.join(workspace, "ledger", "events.jsonl");
		const fake = new FakeLemonadeApi();
		const tools = new Map<string, RegisteredTool>();
		try {
			registerMediaWorkflows({ registerTool(tool: RegisteredTool) { tools.set(tool.name, tool); } } as never, {
				clientFactory: () => fake,
				registryFactory: (config, client) => new CapabilityRegistry(config, client, undefined, alwaysAvailableProbe),
			});
			const tool = tools.get("media_capabilities");
			if (!tool) throw new Error("media_capabilities was not registered");
			expect(tool.description).toContain("Omit kinds to return everything");
			expect(tool.description).toContain("do not fall back to web search");

			const all = await executeCapabilities(tool, {});
			const workflow = await executeCapabilities(tool, { kinds: ["workflow"] });
			expect(all.ok).toBeTrue();
			expect(workflow.ok).toBeTrue();
			expect(all.value!.records.length).toBeGreaterThan(0);
			expect(workflow.value!.records.map((record) => record.id)).toEqual(all.value!.records.map((record) => record.id));
			expect(workflow.value!.summary.total).toBe(workflow.value!.records.length);
			expect(Object.values(workflow.value!.groupedRecords).flat()).toHaveLength(workflow.value!.records.length);

			const exact = await executeCapabilities(tool, { kinds: ["presentation.pptx"] });
			expect(exact.ok).toBeTrue();
			expect(exact.value!.records.map((record) => record.kind)).toEqual(["presentation.pptx"]);
			const aggregate = await executeCapabilities(tool, { kinds: ["presentation"] });
			expect(aggregate.ok).toBeTrue();
			expect(new Set(aggregate.value!.records.map((record) => record.kind))).toEqual(new Set(["presentation.pptx", "presentation.pdf"]));

			const unknown = await executeCapabilities(tool, { kinds: ["totally-unknown"] });
			expect(unknown.ok).toBeFalse();
			expect(unknown.errors[0]).toMatchObject({ code: "INVALID_INPUT", stage: "capabilities" });
			expect(unknown.errors[0]?.message).toContain("Omit kinds to list everything");
			expect(unknown.errors[0]?.message).toContain("Allowed aliases");
			expect(fake.loadCalls).toEqual([]);
			expect(fake.unloadCalls).toEqual([]);
			expect(fake.pullCalls).toEqual([]);
		} finally {
			restore("PI_ASSISTANT_MODE", previous.mode); restore("MEDIA_WORKSPACE_ROOT", previous.root); restore("MEDIA_LEDGER_PATH", previous.ledger);
		}
	});
});

interface RegisteredTool {
	name: string;
	description: string;
	execute: (id: string, params: { refresh?: boolean; kinds?: string[] }) => Promise<{ details: ToolEnvelope<CapabilityView> }>;
}

interface CapabilityView {
	records: CapabilityRecord[];
	summary: { total: number; available: number; downloaded: number; loaded: number; missing: number; unhealthy: number };
	groupedRecords: Record<string, CapabilityRecord[]>;
}

async function executeCapabilities(tool: RegisteredTool, params: { refresh?: boolean; kinds?: string[] }): Promise<ToolEnvelope<CapabilityView>> {
	return (await tool.execute("test", params)).details;
}

function restore(key: string, value: string | undefined): void { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
