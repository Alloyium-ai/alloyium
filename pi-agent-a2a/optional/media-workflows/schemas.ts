import { Type } from "typebox";
import { CAPABILITY_FILTER_VALUES } from "./capability-filters.ts";

const uuid = Type.String({ format: "uuid" });
const mode = <T extends readonly string[]>(values: T) => Type.Union(values.map((value) => Type.Literal(value)));

export const MediaCapabilitiesParams = Type.Object(
	{
		refresh: Type.Optional(Type.Boolean({ default: false })),
		kinds: Type.Optional(Type.Array(mode(CAPABILITY_FILTER_VALUES), {
			maxItems: 32,
			uniqueItems: true,
			description: "Omit this field to list every local capability. Use only a listed aggregate alias or exact capability kind.",
		})),
	},
	{ additionalProperties: false },
);

const Theme = Type.Object(
	{
		name: Type.Optional(Type.String({ maxLength: 80 })),
		brandAssetPaths: Type.Optional(Type.Array(Type.String({ minLength: 1 }), { maxItems: 16 })),
		primaryColor: Type.Optional(Type.String({ pattern: "^#[0-9A-Fa-f]{6}$" })),
		accentColor: Type.Optional(Type.String({ pattern: "^#[0-9A-Fa-f]{6}$" })),
		fontFamily: Type.Optional(Type.String({ maxLength: 100 })),
	},
	{ additionalProperties: false },
);

const VisualRequirement = Type.Object(
	{
		kind: Type.Literal("image"),
		exactCount: Type.Literal(1),
		style: Type.Literal("abstract"),
		qualityTier: mode(["draft", "standard", "premium"] as const),
		textPolicy: Type.Literal("prohibit-letters-logos-watermarks-ui"),
		placementLayout: Type.Literal("image-focus"),
		dimensions: Type.Object({
			width: Type.Integer({ minimum: 256, maximum: 4096 }),
			height: Type.Integer({ minimum: 256, maximum: 4096 }),
		}, { additionalProperties: false }),
	},
	{ additionalProperties: false },
);

export const MediaPresentationBuildParams = Type.Object(
	{
		brief: Type.String({ minLength: 1, maxLength: 30_000 }),
		cwd: Type.Optional(Type.String({ minLength: 1 })),
		projectSlug: Type.Optional(Type.String({ pattern: "^[a-z0-9][a-z0-9-]{0,62}$" })),
		sourcePaths: Type.Optional(Type.Array(Type.String({ minLength: 1 }), { maxItems: 64 })),
		audience: Type.Optional(Type.String({ maxLength: 1_000 })),
		slideCount: Type.Optional(Type.Integer({ minimum: 3, maximum: 60 })),
		aspectRatio: Type.Optional(mode(["16:9", "4:3"] as const)),
		theme: Type.Optional(Theme),
		visualRequirement: Type.Optional(VisualRequirement),
		forceModel: Type.Optional(mode(["auto", "fast", "deep"] as const)),
		idempotencyKey: Type.Optional(Type.String({ minLength: 8, maxLength: 128 })),
		dryRun: Type.Optional(Type.Boolean({ default: false })),
	},
	{ additionalProperties: false },
);

const AssetCommon = {
	model: Type.Optional(Type.String({ minLength: 1, maxLength: 200 })),
	qualityTier: Type.Optional(mode(["draft", "standard", "premium"] as const)),
	idempotencyKey: Type.Optional(Type.String({ minLength: 8, maxLength: 128 })),
	cwd: Type.Optional(Type.String({ minLength: 1 })),
};

export const MediaAssetGenerateParams = Type.Union([
	Type.Object({
		kind: Type.Literal("image"),
		prompt: Type.String({ minLength: 1, maxLength: 10_000 }),
		width: Type.Optional(Type.Integer({ minimum: 256, maximum: 4096 })),
		height: Type.Optional(Type.Integer({ minimum: 256, maximum: 4096 })),
		seed: Type.Optional(Type.Integer({ minimum: 0, maximum: 4_294_967_295 })),
		...AssetCommon,
	}, { additionalProperties: false }),
	Type.Object({
		kind: Type.Literal("upscale"),
		inputPaths: Type.Array(Type.String({ minLength: 1 }), { minItems: 1, maxItems: 1 }),
		...AssetCommon,
	}, { additionalProperties: false }),
]);

export const MediaWorkflowStatusParams = Type.Object(
	{
		runId: uuid,
		includeEvents: Type.Optional(Type.Boolean({ default: false })),
		eventLimit: Type.Optional(Type.Integer({ minimum: 1, maximum: 500, default: 50 })),
	},
	{ additionalProperties: false },
);

export const MediaWorkflowResumeParams = Type.Object(
	{
		runId: uuid,
		newRevision: Type.Optional(Type.Boolean({ default: false })),
		repairInstructions: Type.Optional(Type.String({ maxLength: 10_000 })),
		fromStage: Type.Optional(Type.String({ maxLength: 80 })),
	},
	{ additionalProperties: false },
);

export const MediaWorkflowCancelParams = Type.Object(
	{
		runId: uuid,
		reason: Type.Optional(Type.String({ maxLength: 1_000 })),
	},
	{ additionalProperties: false },
);
