// User-wide ~/.pi/agent state makes continuation identity use default instance grouping.
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { PiSettings } from "../settings.ts";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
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
import type { PiAdapterDriverEnv } from "./adapter.ts";
import {
  makeTempoAuth,
  readTempoWallet,
  tempoDepositHistory,
  type TempoWallet,
} from "./tempoAuth.ts";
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
import { makeUnavailableUsageLimits } from "@t3tools/provider-core/server/usageLimits";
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
  resolveProviderMaintenanceCapabilitiesEffect,
} from "@t3tools/provider-core/server/maintenanceResolver";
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
      canAuthenticate:
        snapshot.auth.type === "Tempo" ||
        input.hasOpenRouterKey ||
        snapshot.auth.status !== "authenticated",
      canInstall: false,
    },
    auth: {
      ...snapshot.auth,
      canLogout: snapshot.auth.canLogout ?? input.hasOpenRouterKey,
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
    const processEnv = yield* mergeProviderInstanceEnvironment(environment);
    const hasOpenRouterKey =
      !config.tempo &&
      environment.some(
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
    const wallet = config.tempo ? yield* host.credentials("pi-tempo", instanceId) : undefined;
    const effectiveConfig = {
      ...config,
      enabled,
      binaryPath: expandHomePath(config.binaryPath, yield* HostProcess.HomeDirectory),
    } satisfies PiSettings;
    const resolveMaintenance = yield* makeCachedProviderMaintenanceResolution(
      resolveProviderMaintenanceCapabilitiesEffect(PiMaintenanceResolver, {
        binaryPath: effectiveConfig.binaryPath,
        env: processEnv,
        npmCacheDir: pathService.join(host.paths.providerStatusCacheDir, "npm"),
      }).pipe(
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, pathService),
      ),
    );

    const deposits = tempoDepositHistory();
    const orchestrationAdapter: ProviderInstance["orchestrationAdapter"] =
      yield* makeLazyProviderAdapter({
        instanceId,
        driver: DRIVER_KIND,
        getCapabilities: () => Effect.succeed(PiProviderCapabilities),
        planSelectionTransition: () => Effect.succeed(turnScopedSelectionTransition()),
        loadModule: () => import("./adapter.ts"),
        create: ({ PiAdapterDriver }) =>
          PiAdapterDriver.create({
            onUsageLimits: Effect.fn("PiAdapter.onUsageLimits")(function* (window, deposit) {
              yield* snapshot.applyUsageLimits({
                windows: [deposits(window, deposit)],
                checkedAt: DateTime.formatIso(yield* DateTime.now),
                complete: true,
              });
            }),
            instanceId,
            displayName,
            accentColor,
            environment,
            enabled,
            config: effectiveConfig,
          }),
      });
    const textGeneration = yield* makeLazyProviderTextGeneration({
      driver: DRIVER_KIND,
      load: Effect.promise(() => import("./textGeneration.ts")).pipe(
        Effect.flatMap(({ makePiTextGeneration }) =>
          makePiTextGeneration(effectiveConfig, processEnv, host.compatibility),
        ),
      ),
    });

    const tempoUsage = Effect.fnUntraced(function* (stored: TempoWallet | undefined) {
      if (!stored?.daily) return;
      const checkedAt = DateTime.formatIso(yield* DateTime.now);
      return yield* Effect.tryPromise({
        try: async () => {
          const { readDailyWindow } = await import("./tempoWallet.ts");
          const window = await readDailyWindow(stored);
          return { checkedAt, windows: window ? [deposits(window)] : [] };
        },
        catch: () => makeUnavailableUsageLimits({ checkedAt, reason: "probeFailed" }),
      }).pipe(Effect.catch(Effect.succeed));
    });

    const checkUsageLimits = wallet && readTempoWallet(wallet).pipe(Effect.flatMap(tempoUsage));
    const checkProvider = fileSystem.makeDirectory(probeCwd, { recursive: true }).pipe(
      Effect.ignore,
      Effect.andThen(
        checkPiProviderStatus(effectiveConfig, processEnv, probeCwd, host.compatibility),
      ),
      Effect.flatMap((snapshot) =>
        Effect.gen(function* () {
          if (!wallet || snapshot.auth.type !== "Tempo") return stampIdentity(snapshot);
          const stored = yield* readTempoWallet(wallet);
          if (!stored)
            return stampIdentity({
              ...snapshot,
              message:
                "Sign in with Tempo to use DeepSeek. Choose a daily deposit limit for 30 days.",
            });
          return stampIdentity({
            ...snapshot,
            status: "ready",
            usageLimits: yield* tempoUsage(stored),
            auth: {
              type: "Tempo",
              status: "authenticated",
              canLogout: true,
              label: [
                "Tempo",
                stored.daily && `${stored.daily / 1e6} MACH/day`,
                `expires ${DateTime.formatIso(DateTime.makeUnsafe(stored.expires)).slice(0, 16).replace("T", " ")} UTC`,
                stored.fee !== undefined && `${(stored.fee / 1e6).toFixed(6)} pathUSD registration`,
              ]
                .filter(Boolean)
                .join(" · "),
            },
          });
        }),
      ),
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
      ...(checkUsageLimits && {
        checkUsageLimits,
        refreshUsageOnInterval: checkUsageLimits,
        recoverUsageOnInterval: true,
      }),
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

    const auth = wallet
      ? yield* makeTempoAuth(instanceId, wallet, snapshot.refresh.pipe(Effect.ignore))
      : yield* makePiAuthFlow({
          instanceId,
          displayName,
          host,
          httpClient,
          random,
          digest,
        });

    return {
      instanceId,
      driverKind: DRIVER_KIND,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot,
      snapshotForCwd: (workspaceCwd) =>
        !effectiveConfig.enabled || effectiveConfig.tempo
          ? snapshot.getSnapshot
          : Effect.all([
              snapshot.getSnapshot,
              discoverPiCommandsForCwd(effectiveConfig, processEnv, workspaceCwd).pipe(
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
