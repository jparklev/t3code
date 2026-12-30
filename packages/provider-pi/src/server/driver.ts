// User-wide ~/.pi/agent state makes continuation identity use default instance grouping.
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { PiSettings } from "../settings.ts";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  makeLazyProviderAdapter,
  makeLazyProviderTextGeneration,
} from "@t3tools/provider-core/server/lazyAdapter";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import { piUsageReader, type PiUsageReaderEnv } from "./usage.ts";
import { PiMaintenanceResolver } from "./maintenance.ts";
import type { PiAdapterDriverEnv, PiExtensionFreeModels } from "./adapter.ts";
import { makePiAuthFlow, OPENROUTER_API_KEY_VAR } from "./auth.ts";
import { PiProviderCapabilities } from "./capabilities.ts";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import {
  buildInitialPiProviderSnapshot,
  checkPiProviderStatus,
  discoverPiCommandsForCwd,
  enrichPiSnapshot,
} from "./status.ts";
import { makeManagedServerProvider } from "@t3tools/provider-core/server/managedProvider";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "@t3tools/provider-core/server/driver";
import type { ServerProviderDraft } from "@t3tools/provider-core/server/snapshotProbe";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  makeCachedProviderMaintenanceResolution,
  makeManualOnlyProviderMaintenanceCapabilities,
  resolveProviderMaintenanceCapabilitiesEffect,
} from "@t3tools/provider-core/server/maintenanceResolver";
import { resolvePiCommand } from "./command.ts";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "@t3tools/provider-core/server/snapshotSettings";

const decodePiSettings = Schema.decodeSync(PiSettings);

const DRIVER_KIND = ProviderDriverKind.make("pi");

export type PiDriverEnv =
  | PiAdapterDriverEnv
  | ProviderHost.ProviderHost
  | ChildProcessSpawner.ChildProcessSpawner
  | Digest.Digest
  | FileSystem.FileSystem
  | HttpClient.HttpClient
  | ProviderLatestVersions.ProviderLatestVersions
  | Path.Path
  | SecureRandom.SecureRandom;

const withInstanceIdentity =
  (input: {
    readonly instanceId: ProviderInstance["instanceId"];
    readonly displayName: string | undefined;
    readonly accentColor: string | undefined;
    readonly continuationGroupKey: string;
    readonly hasOpenRouterKey: boolean;
  }) =>
  (snapshot: ServerProviderDraft): ServerProvider => ({
    ...snapshot,
    instanceId: input.instanceId,
    driver: DRIVER_KIND,
    ...(input.displayName ? { displayName: input.displayName } : {}),
    ...(input.accentColor ? { accentColor: input.accentColor } : {}),
    continuation: { groupKey: input.continuationGroupKey },
    setup: {
      canAuthenticate: input.hasOpenRouterKey || snapshot.auth.status !== "authenticated",
      canInstall: false,
    },
    auth: {
      ...snapshot.auth,
      canLogout: input.hasOpenRouterKey,
    },
  });

export const PiDriver: ProviderDriver<PiSettings, PiDriverEnv, PiUsageReaderEnv> = {
  driverKind: DRIVER_KIND,
  metadata: {
    displayName: "Pi",
    supportsMultipleInstances: true,
  },
  usage: piUsageReader,
  configSchema: PiSettings,
  defaultConfig: (): PiSettings => decodePiSettings({}),
  create: Effect.fn("PiDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    environment,
    enabled,
    config,
  }) {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const fileSystem = yield* FileSystem.FileSystem;
    const pathService = yield* Path.Path;
    const httpClient = yield* HttpClient.HttpClient;
    const latestVersions = yield* ProviderLatestVersions.ProviderLatestVersions;
    const host = yield* ProviderHost.ProviderHost;
    const random = yield* SecureRandom.SecureRandom;
    const digest = yield* Digest.Digest;
    // Pi runs extensions' session_start in its cwd; the server's cwd is $HOME on packaged desktop.
    const probeCwd = pathService.join(host.paths.providerStatusCacheDir, "pi-status-probe");
    const rawProcessEnv = yield* mergeProviderInstanceEnvironment(environment);
    const processEnv: NodeJS.ProcessEnv = { ...rawProcessEnv };
    delete processEnv.T3_TEMPO_URL;
    delete processEnv.T3_TEMPO_PAYER_KEY;
    delete processEnv.T3_TEMPO_MAX_DEPOSIT;
    delete processEnv.T3_TEMPO_RPC_URL;
    const hasOpenRouterKey = environment.some(
      (entry) => entry.name === OPENROUTER_API_KEY_VAR && entry.value.trim().length > 0,
    );
    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: DRIVER_KIND,
      instanceId,
    });
    const stampIdentity = withInstanceIdentity({
      instanceId,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
      hasOpenRouterKey,
    });
    const auth = yield* makePiAuthFlow({
      instanceId,
      displayName,
      host,
      httpClient,
      random,
      digest,
    });
    const effectiveConfig = {
      ...config,
      enabled,
      binaryPath: expandHomePath(config.binaryPath, yield* HostProcess.HomeDirectory),
    } satisfies PiSettings;
    const resolveMaintenance = yield* makeCachedProviderMaintenanceResolution(
      resolvePiCommand(effectiveConfig.binaryPath, processEnv, host.bundledPiCommand).pipe(
        Effect.flatMap((resolved) =>
          resolved.bundled
            ? Effect.succeed(
                makeManualOnlyProviderMaintenanceCapabilities({
                  provider: DRIVER_KIND,
                  packageName: null,
                }),
              )
            : resolveProviderMaintenanceCapabilitiesEffect(PiMaintenanceResolver, {
                binaryPath: effectiveConfig.binaryPath,
                env: processEnv,
                npmCacheDir: pathService.join(host.paths.providerStatusCacheDir, "npm"),
              }),
        ),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, pathService),
      ),
    );

    const extensionFreeModels = yield* Ref.make<PiExtensionFreeModels>({
      listed: undefined,
      rejected: new Set(),
    });
    const orchestrationAdapter = yield* makeLazyProviderAdapter({
      instanceId,
      driver: DRIVER_KIND,
      getCapabilities: () => Effect.succeed(PiProviderCapabilities),
      planSelectionTransition: () => Effect.succeed(turnScopedSelectionTransition()),
      loadModule: () => import("./adapter.ts"),
      create: ({ createPiAdapter }) =>
        createPiAdapter({
          instanceId,
          displayName,
          accentColor,
          environment,
          enabled,
          config: effectiveConfig,
          extensionFreeModels,
        }),
    });
    const textGeneration = yield* makeLazyProviderTextGeneration({
      driver: DRIVER_KIND,
      load: Effect.promise(() => import("./textGeneration.ts")).pipe(
        Effect.flatMap(({ makePiTextGeneration }) =>
          makePiTextGeneration(
            effectiveConfig,
            processEnv,
            host.compatibility,
            host.bundledPiCommand,
          ),
        ),
      ),
    });

    const checkProvider = fileSystem.makeDirectory(probeCwd, { recursive: true }).pipe(
      Effect.ignore,
      Effect.andThen(
        Effect.all({
          walletFunded:
            host.hasInferenceFunding !== undefined
              ? host.hasInferenceFunding().pipe(Effect.orElseSucceed(() => false))
              : Effect.succeed(false),
          boundlessModels:
            host.listBoundlessModels !== undefined
              ? host.listBoundlessModels().pipe(Effect.orElseSucceed(() => []))
              : Effect.succeed([]),
        }),
      ),
      Effect.flatMap(({ walletFunded, boundlessModels }) => {
        // Tempo mainnet uses Boundless metered streaming; only inject the OpenRouter probe key
        // when non-Boundless funding (e.g. testnet/custom gateway) is active without an API key.
        const currentProbeEnv =
          walletFunded &&
          boundlessModels.length === 0 &&
          !processEnv[OPENROUTER_API_KEY_VAR]?.trim()
            ? { ...processEnv, [OPENROUTER_API_KEY_VAR]: "t3-wallet-gateway-probe" }
            : processEnv;
        return checkPiProviderStatus(
          effectiveConfig,
          currentProbeEnv,
          probeCwd,
          host.compatibility,
          (listed) => Ref.set(extensionFreeModels, { listed, rejected: new Set<string>() }),
          host.bundledPiCommand,
          boundlessModels,
        );
      }),
      Effect.map(stampIdentity),
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    );

    const snapshotSettings = yield* makeProviderSnapshotSettingsSource(effectiveConfig);
    const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<PiSettings>>({
      resolveMaintenance,
      getSettings: snapshotSettings.getSettings,
      streamSettings: snapshotSettings.streamSettings,
      haveSettingsChanged: haveProviderSnapshotSettingsChanged,
      initialSnapshot: (settings) =>
        buildInitialPiProviderSnapshot(settings.provider).pipe(Effect.map(stampIdentity)),
      checkProvider,
      awaitEnrichmentOnRefresh: true,
      enrichSnapshot: ({ settings, snapshot: currentSnapshot, publishSnapshot }) =>
        resolveMaintenance().pipe(
          Effect.flatMap((maintenanceCapabilities) =>
            enrichPiSnapshot({
              snapshot: currentSnapshot,
              maintenanceCapabilities,
              enableProviderUpdateChecks: settings.enableProviderUpdateChecks,
              publishSnapshot,
            }),
          ),
          Effect.provideService(HttpClient.HttpClient, httpClient),
          Effect.provideService(ProviderLatestVersions.ProviderLatestVersions, latestVersions),
        ),
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER_KIND,
            instanceId,
            detail: "Failed to build Pi snapshot.",
            cause,
          }),
      ),
    );

    return {
      instanceId,
      driverKind: DRIVER_KIND,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot,
      snapshotForCwd: (workspaceCwd) =>
        !effectiveConfig.enabled
          ? snapshot.getSnapshot
          : Effect.all([
              snapshot.getSnapshot,
              discoverPiCommandsForCwd(
                effectiveConfig,
                processEnv,
                workspaceCwd,
                host.bundledPiCommand,
              ).pipe(
                Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
                Effect.mapError(
                  (cause) =>
                    new ProviderDriverError({
                      driver: DRIVER_KIND,
                      instanceId,
                      detail: "Failed to discover Pi workspace commands.",
                      cause,
                    }),
                ),
              ),
            ]).pipe(
              Effect.map(([machineSnapshot, commands]) => ({
                ...machineSnapshot,
                ...commands,
                slashCommandsPending: false,
              })),
            ),
      orchestrationAdapter,
      textGeneration,
      auth,
    } satisfies ProviderInstance;
  }),
};
