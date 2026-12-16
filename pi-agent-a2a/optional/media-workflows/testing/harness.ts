import * as path from "node:path";
import { ImageAssetProvider } from "../asset-provider.ts";
import { CapabilityRegistry } from "../capability-registry.ts";
import { MediaCoordinator } from "../coordinator.ts";
import { PiPresentationAuthor } from "../pi-author.ts";
import { MediaLedger } from "../ledger.ts";
import { ModelLeaseManager } from "../model-leases.ts";
import { DevMediaPolicy } from "../policy.ts";
import { MediaScheduler } from "../scheduler.ts";
import { DocumentRenderer } from "../presentation/document-renderer.ts";
import { NativePptxRenderer } from "../presentation/pptx-renderer.ts";
import { alwaysAvailableProbe, FakeLemonadeApi, fixtureConfig } from "./fakes.ts";

export function createFixtureHarness(workspaceRoot: string, interruptAfter?: string, overrides: NodeJS.ProcessEnv = {}) {
	const config = fixtureConfig(workspaceRoot, overrides);
	const client = new FakeLemonadeApi();
	const registry = new CapabilityRegistry(config, client, undefined, alwaysAvailableProbe);
	const policy = new DevMediaPolicy();
	const ledger = new MediaLedger(config.ledgerPath);
	const leases = new ModelLeaseManager(config, client, policy);
	const scheduler = new MediaScheduler(config);
	const coordinator = new MediaCoordinator({
		config, registry, policy, ledger, leases,
		author: new PiPresentationAuthor(config, undefined, scheduler),
		pptx: new NativePptxRenderer(),
		documents: new DocumentRenderer(config),
		assets: new ImageAssetProvider(config, client, registry, leases),
		scheduler,
		...(interruptAfter ? { interruptAfter } : {}),
	});
	return { coordinator, config, client, registry, leases, workspaceRoot: path.resolve(workspaceRoot) };
}
