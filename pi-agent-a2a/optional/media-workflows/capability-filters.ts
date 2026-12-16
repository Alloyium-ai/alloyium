import type { CapabilityKind, CapabilityRecord, CapabilitySnapshot } from "./types.ts";
import { MediaFailure } from "./types.ts";

export const CAPABILITY_EXACT_KINDS = [
	"llm.fast", "llm.deep",
	"image.generate", "image.edit", "image.upscale",
	"audio.tts", "audio.voice_clone", "audio.voice_design", "audio.transcribe", "audio.music", "audio.sfx",
	"presentation.pptx", "presentation.pdf",
	"video.compose", "avatar.render", "video.generate",
	"publish.local", "publish.youtube",
] as const satisfies readonly CapabilityKind[];

export const CAPABILITY_AGGREGATE_ALIASES = [
	"all", "workflow", "workflows", "media", "presentation", "image", "audio", "video", "publishing", "llm",
] as const;

export const CAPABILITY_FILTER_VALUES = [...CAPABILITY_AGGREGATE_ALIASES, ...CAPABILITY_EXACT_KINDS] as const;
export type CapabilityFilter = (typeof CAPABILITY_FILTER_VALUES)[number];

const EXACT = new Set<string>(CAPABILITY_EXACT_KINDS);
const ALIASES = new Set<string>(CAPABILITY_AGGREGATE_ALIASES);
const FULL_SNAPSHOT = new Set<string>(["all", "workflow", "workflows", "media"]);
const AGGREGATES: Readonly<Record<string, readonly CapabilityKind[]>> = Object.freeze({
	presentation: CAPABILITY_EXACT_KINDS.filter((kind) => kind.startsWith("presentation.")),
	image: CAPABILITY_EXACT_KINDS.filter((kind) => kind.startsWith("image.")),
	audio: CAPABILITY_EXACT_KINDS.filter((kind) => kind.startsWith("audio.")),
	video: CAPABILITY_EXACT_KINDS.filter((kind) => kind.startsWith("video.") || kind === "avatar.render"),
	publishing: CAPABILITY_EXACT_KINDS.filter((kind) => kind.startsWith("publish.")),
	llm: CAPABILITY_EXACT_KINDS.filter((kind) => kind.startsWith("llm.")),
});

export interface CapabilityDiscoveryView extends CapabilitySnapshot {
	summary: {
		total: number;
		available: number;
		downloaded: number;
		loaded: number;
		missing: number;
		unhealthy: number;
	};
	groupedRecords: Record<"llm" | "image" | "audio" | "presentation" | "video" | "publishing", CapabilityRecord[]>;
}

/** Undefined means no filter: return the complete local capability snapshot. */
export function normalizeCapabilityFilters(filters?: readonly string[]): readonly CapabilityKind[] | undefined {
	if (!filters?.length) return undefined;
	const unknown = filters.filter((filter) => !EXACT.has(filter) && !ALIASES.has(filter));
	if (unknown.length) {
		throw new MediaFailure(
			"INVALID_INPUT",
			"capabilities",
			`Unknown capability filter(s): ${unknown.join(", ")}. Omit kinds to list everything. Allowed aliases: ${CAPABILITY_AGGREGATE_ALIASES.join(", ")}. Exact values: ${CAPABILITY_EXACT_KINDS.join(", ")}.`,
		);
	}
	if (filters.some((filter) => FULL_SNAPSHOT.has(filter))) return undefined;
	const selected = new Set<CapabilityKind>();
	for (const filter of filters) {
		if (EXACT.has(filter)) selected.add(filter as CapabilityKind);
		else for (const kind of AGGREGATES[filter] ?? []) selected.add(kind);
	}
	return CAPABILITY_EXACT_KINDS.filter((kind) => selected.has(kind));
}

export function capabilityDiscoveryView(snapshot: CapabilitySnapshot, filters?: readonly string[]): CapabilityDiscoveryView {
	const normalized = normalizeCapabilityFilters(filters);
	const records = normalized ? snapshot.records.filter((record) => normalized.includes(record.kind)) : snapshot.records;
	if (!records.length) throw new MediaFailure("CAPABILITY_UNAVAILABLE", "capabilities", "The requested local capability filter matched no records. Omit kinds to list everything.");
	const count = (lifecycle: CapabilityRecord["lifecycle"]) => records.filter((record) => record.lifecycle === lifecycle).length;
	const groupedRecords: CapabilityDiscoveryView["groupedRecords"] = { llm: [], image: [], audio: [], presentation: [], video: [], publishing: [] };
	for (const record of records) groupedRecords[groupFor(record.kind)].push(record);
	return {
		...snapshot,
		records,
		summary: { total: records.length, available: count("available"), downloaded: count("downloaded"), loaded: count("loaded"), missing: count("missing"), unhealthy: count("unhealthy") },
		groupedRecords,
	};
}

function groupFor(kind: CapabilityKind): keyof CapabilityDiscoveryView["groupedRecords"] {
	if (kind.startsWith("llm.")) return "llm";
	if (kind.startsWith("image.")) return "image";
	if (kind.startsWith("audio.")) return "audio";
	if (kind.startsWith("presentation.")) return "presentation";
	if (kind.startsWith("publish.")) return "publishing";
	return "video";
}
