import * as path from "node:path";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import type { ToolEnvelope } from "./types.ts";
import { toMediaError } from "./types.ts";
import { ImageAssetProvider } from "./asset-provider.ts";
import { capabilityDiscoveryView, CAPABILITY_AGGREGATE_ALIASES, CAPABILITY_EXACT_KINDS } from "./capability-filters.ts";
import { CapabilityRegistry } from "./capability-registry.ts";
import { loadMediaConfig, type MediaConfig } from "./config.ts";
import { MediaCoordinator } from "./coordinator.ts";
import { writePrivateJson } from "./files.ts";
import { PiPresentationAuthor } from "./pi-author.ts";
import { MediaLedger } from "./ledger.ts";
import { LemonadeClient, type LemonadeApi } from "./lemonade-client.ts";
import { ModelLeaseManager } from "./model-leases.ts";
import { MediaScheduler } from "./scheduler.ts";
import { DevMediaPolicy, EnforcedMediaPolicy } from "./policy.ts";
import { DocumentRenderer } from "./presentation/document-renderer.ts";
import { NativePptxRenderer } from "./presentation/pptx-renderer.ts";
import {
	MediaAssetGenerateParams,
	MediaCapabilitiesParams,
	MediaPresentationBuildParams,
	MediaWorkflowCancelParams,
	MediaWorkflowResumeParams,
	MediaWorkflowStatusParams,
} from "./schemas.ts";

export interface MediaWorkflowRegistrationOptions {
	clientFactory?: (config: MediaConfig) => LemonadeApi;
	registryFactory?: (config: MediaConfig, client: LemonadeApi) => CapabilityRegistry;
}

export default function registerMediaWorkflows(pi: ExtensionAPI, options: MediaWorkflowRegistrationOptions = {}): void {
	const config = loadMediaConfig();
	const client = options.clientFactory?.(config) ?? new LemonadeClient(config);
	const registry = options.registryFactory?.(config, client) ?? new CapabilityRegistry(config, client);
	const policy = config.mode === "dev" ? new DevMediaPolicy() : new EnforcedMediaPolicy();
	const ledger = new MediaLedger(config.ledgerPath);
	const leases = new ModelLeaseManager(config, client, policy);
	const scheduler = new MediaScheduler(config);
	const coordinator = new MediaCoordinator({
		config,
		registry,
		policy,
		ledger,
		leases,
		author: new PiPresentationAuthor(config, undefined, scheduler),
		pptx: new NativePptxRenderer(),
		documents: new DocumentRenderer(config),
		assets: new ImageAssetProvider(config, client, registry, leases),
		scheduler,
	});

	pi.registerTool({
		name: "media_capabilities",
		label: "Media Capabilities",
		description: `Discover local media workflows, models, executables, resources, and missing capabilities without loading or pulling models. Omit kinds to return everything. Aggregate aliases: ${CAPABILITY_AGGREGATE_ALIASES.join(", ")}. Exact filters: ${CAPABILITY_EXACT_KINDS.join(", ")}. This is local discovery: after any parameter error, retry once without kinds; do not fall back to web search.`,
		parameters: MediaCapabilitiesParams,
		async execute(_id, params) {
			let envelope: ToolEnvelope<unknown>;
			try {
				const snapshot = await registry.discover(params.refresh ?? false);
				const filtered = capabilityDiscoveryView(snapshot, params.kinds);
				await writePrivateJson(path.join(config.workspaceRoot, "registry", "cache.json"), snapshot);
				envelope = { ok: true, mode: config.mode, value: filtered, errors: [] };
			} catch (error) {
				envelope = { ok: false, mode: config.mode, errors: [toMediaError(error, "capabilities")] };
			}
			return toolResult(envelope);
		},
	});

	pi.registerTool({
		name: "media_presentation_build",
		label: "Build Professional Presentation",
		description: "Build an evidence-linked editable PPTX, PDF, slide rasters, contact sheet, claims manifest, and QA/review package.",
		parameters: MediaPresentationBuildParams,
		async execute(_id, params, signal, _update, ctx) {
			return toolResult(await coordinator.presentationBuild({ ...params, cwd: path.resolve(params.cwd ?? ctx.cwd), aspectRatio: params.aspectRatio ?? "16:9", forceModel: params.forceModel ?? "auto" }, signal));
		},
	});

	pi.registerTool({
		name: "media_asset_generate",
		label: "Generate Media Asset",
		description: "Generate or upscale an image through the same capability, lease, provenance, idempotency, and validation path used by workflows.",
		parameters: MediaAssetGenerateParams,
		async execute(_id, params, signal, _update, ctx) {
			return toolResult(await coordinator.assetGenerate({ ...params, cwd: path.resolve(params.cwd ?? ctx.cwd), qualityTier: params.qualityTier ?? "standard" }, signal));
		},
	});

	pi.registerTool({
		name: "media_workflow_status",
		label: "Media Workflow Status",
		description: "Read a media workflow's state, progress, artifacts, QA, leases, workflow errors, first-class lastFailure diagnostics, and optional recent events without changing it. A successful status lookup has envelope errors=[] even when value.errors records a failed workflow.",
		parameters: MediaWorkflowStatusParams,
		async execute(_id, params) { return toolResult(await coordinator.status(params.runId, params.includeEvents ?? false, params.eventLimit ?? 50)); },
	});

	pi.registerTool({
		name: "media_workflow_resume",
		label: "Resume Media Workflow",
		description: "Resume validated stages or explicitly create a new repair revision while preserving prior artifacts.",
		parameters: MediaWorkflowResumeParams,
		async execute(_id, params, signal) { return toolResult(await coordinator.resume(params.runId, params.newRevision ?? false, params.repairInstructions, params.fromStage, signal)); },
	});

	pi.registerTool({
		name: "media_workflow_cancel",
		label: "Cancel Media Workflow",
		description: "Cancel an active media workflow, terminate owned work, retain artifacts, and leave the run resumable.",
		parameters: MediaWorkflowCancelParams,
		async execute(_id, params) { return toolResult(await coordinator.cancel(params.runId, params.reason)); },
	});
}

function toolResult<T>(envelope: ToolEnvelope<T>) {
	return {
		content: [{ type: "text" as const, text: JSON.stringify(envelope, null, 2) }],
		details: envelope,
		isError: !envelope.ok,
	};
}
