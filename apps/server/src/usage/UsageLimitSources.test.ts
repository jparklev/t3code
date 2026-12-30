import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { McpServerName, type ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import { AuthSessionId, EnvironmentId, RpcClientId } from "@t3tools/contracts/baseSchemas";
import type { ManagedPolicySummary } from "@t3tools/contracts/managedPolicy";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  ServerProviderUsageWindow,
  UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import { SecretProviderId } from "@t3tools/contracts/secretReference";
import {
  ServerConfigStreamEvent,
  applyUsageLimitSourceCheckStamps,
  usageLimitSourceCheckStamps,
  type ServerProvider,
} from "@t3tools/contracts/server";
import {
  DEFAULT_SERVER_SETTINGS,
  SecretProviderKind,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts/settings";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import { collectLimitAccounts } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as HostPowerMonitor from "../background/HostPowerMonitor.ts";
import * as ServerConfig from "../config.ts";
import * as McpClientOAuth from "../mcp/McpClientOAuth.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import {
  MERCATOR_MCP_URL,
  MERCATOR_STATUS_URL,
  mapMercatorStatusResponse,
  mapOpenRouterResponses,
} from "./walletBalances.ts";

const encodeConfigEvent = Schema.encodeSync(ServerConfigStreamEvent);

const layerEmptySecretResolver = Layer.succeed(
  SecretResolver.SecretResolver,
  SecretResolver.SecretResolver.of({
    label: (provider) => Effect.succeed(provider),
    read: (references) => Effect.succeed(references.map(() => undefined)),
    invalidate: () => Effect.void,
  }),
);

const layerBackgroundPolicy = BackgroundPolicy.layer.pipe(
  Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
);

const layerUsageTestEnv = (
  overrides: Parameters<typeof ServerSettings.layerTest>[0],
  httpClient: HttpClient.HttpClient,
  secretResolver: Layer.Layer<SecretResolver.SecretResolver> = layerEmptySecretResolver,
  options?: {
    readonly managedPolicy?: ManagedPolicySummary;
  },
) => {
  const layerHttp = Layer.succeed(HttpClient.HttpClient, httpClient);
  const layerOAuth = McpClientOAuth.layer.pipe(
    Layer.provide(ServerSecretStore.layer),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-usage-oauth-test-" })),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, layerHttp)),
  );
  return Layer.mergeAll(
    layerBackgroundPolicy,
    secretResolver,
    layerOAuth,
    layerHttp,
    NodeCrypto.layer,
  ).pipe(Layer.provideMerge(ServerSettings.layerTest(overrides, options?.managedPolicy)));
};

it.effect("keeps malformed source URLs encodable for config subscribers", () =>
  Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.refresh;
    const snapshots = yield* sources.current;
    expect(snapshots.map((source) => source.label)).toEqual([
      "local-hub",
      "opaque-hub",
      "Named hub",
      "hub.test:8317",
      "Usage limit source",
    ]);
    // Only an http(s) hub URL names an endpoint an agent can be sent to.
    expect(snapshots.map((source) => source.origin)).toEqual([
      undefined,
      undefined,
      undefined,
      "https://hub.test:8317",
      undefined,
    ]);
    expect(snapshots[3]?.endpoint).toBe("https://hub.test:8317/team-a");
    expect(() =>
      encodeConfigEvent({
        version: 1,
        type: "usageLimitSourcesUpdated",
        payload: { sources: snapshots },
      }),
    ).not.toThrow();
    expect(snapshots.every((source) => source.error === "No management key configured.")).toBe(
      true,
    );
  }).pipe(
    Effect.provide(
      layerUsageTestEnv(
        {
          usageLimitSources: {
            [UsageLimitSourceId.make("local-hub")]: {
              kind: "cliproxy",
              url: "localhost:8317",
              managementKey: "",
              enabled: true,
            },
            [UsageLimitSourceId.make("opaque-hub")]: {
              kind: "cliproxy",
              url: "file:///tmp/hub",
              managementKey: "",
              enabled: true,
            },
            [UsageLimitSourceId.make("named-hub")]: {
              kind: "cliproxy",
              url: "localhost:8317",
              label: "Named hub",
              managementKey: "",
              enabled: true,
            },
            [UsageLimitSourceId.make("valid-hub")]: {
              kind: "cliproxy",
              url: "https://hub.test:8317/team-a/management.html",
              managementKey: "",
              enabled: true,
            },
            [UsageLimitSourceId.make(" ")]: {
              kind: "cliproxy",
              url: "localhost:8317",
              managementKey: "",
              enabled: true,
            },
          },
        },
        HttpClient.make(() => Effect.die("Unexpected network request")),
      ),
    ),
  ),
);

it.effect("publishes validated HTTP quotas as display-only accounts", () => {
  const window = { id: "monthly", kind: "monthly", label: "Monthly", usedPercent: 35 };
  const accounts = [
    { id: "account", label: "External plan", providerInstanceId: "work-codex", windows: [window] },
  ];
  let usedPercent = 35;
  let oversized = false;
  const client = HttpClient.make((request, url) =>
    Effect.sync(() => {
      expect(url.href).toBe("https://quota.test/v1");
      expect(request.headers.authorization).toBe("Bearer test-token");
      return HttpClientResponse.fromWeb(
        request,
        new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(
                new TextEncoder().encode(
                  JSON.stringify({
                    version: 1,
                    accounts: [{ ...accounts[0], windows: [{ ...window, usedPercent }] }],
                  }),
                ),
              );
              if (oversized) controller.enqueue(new Uint8Array(1024 * 1024).fill(32));
              controller.close();
            },
          }),
        ),
      );
    }),
  );
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.refresh;
    const [snapshot] = yield* sources.current;
    expect(snapshot).toMatchObject({ kind: "http", accounts: [], quotaAccounts: accounts });
    expect(snapshot?.origin).toBeUndefined();
    // The token may scope the dataset, so this source is never shared across environments.
    expect(snapshot?.endpoint).toBeUndefined();
    usedPercent = 101;
    yield* sources.refresh;
    const [failed] = yield* sources.current;
    expect(failed).toMatchObject({ accounts: [], error: "Could not read the HTTP quota source." });
    expect(failed?.quotaAccounts).toBeUndefined();
    usedPercent = 35;
    oversized = true;
    yield* sources.refresh;
    expect((yield* sources.current)[0]).toMatchObject({
      accounts: [],
      error: "Could not read the HTTP quota source.",
    });
  }).pipe(
    Effect.provide(
      layerUsageTestEnv(
        {
          usageLimitSources: {
            [UsageLimitSourceId.make("quota")]: {
              kind: "http",
              url: "https://quota.test/v1",
              managementKey: "test-token",
              enabled: true,
            },
          },
        },
        client,
      ),
    ),
  );
});

const countHttpQuotaReadsAfterProfileSwitch = (
  from: "performance" | "battery-saver",
  to: "performance" | "battery-saver",
) => {
  let requests = 0;
  const client = HttpClient.make((request) =>
    Effect.sync(() => {
      requests += 1;
      return HttpClientResponse.fromWeb(
        request,
        Response.json({
          version: 1,
          accounts: [
            {
              id: "account",
              label: "External plan",
              windows: [{ id: "monthly", kind: "monthly", label: "Monthly", usedPercent: 35 }],
            },
          ],
        }),
      );
    }),
  );
  return Effect.gen(function* () {
    const settings = yield* ServerSettings.ServerSettingsService;
    const backgroundPolicy = yield* BackgroundPolicy.BackgroundPolicy;
    yield* backgroundPolicy.reportClientActivity(
      AuthSessionId.make("session-1"),
      RpcClientId.make(1),
      {
        clientId: "test-client",
        clientKind: "web",
        visible: true,
        focused: true,
        recentlyInteracted: true,
        scopes: [{ type: "provider-status" }],
        ttlMs: 120_000,
        observedAt: yield* DateTime.now,
      },
    );
    const updates = yield* Queue.unbounded<ServerSettingsValue>();
    const seen = yield* Queue.unbounded<void>();
    const select = (profile: "performance" | "battery-saver") =>
      settings.updateSettings({ backgroundActivity: { profile, schemaVersion: 1, overrides: {} } });
    yield* select(from);
    const sources = yield* UsageLimitSources.make.pipe(
      Effect.provideService(
        ServerSettings.ServerSettingsService,
        ServerSettings.ServerSettingsService.of({
          ...settings,
          subscribeChanges: Effect.succeed(
            Stream.fromQueue(updates).pipe(Stream.tap(() => Queue.offer(seen, undefined))),
          ),
        }),
      ),
    );
    yield* sources.streamChanges.pipe(
      Stream.filter((rows) => rows.length > 0),
      Stream.runHead,
    );
    yield* TestClock.adjust("10 seconds");
    yield* Queue.offer(updates, yield* select(to));
    yield* Queue.take(seen);
    yield* TestClock.adjust("65 seconds");
    return requests;
  }).pipe(
    Effect.provide(
      layerUsageTestEnv(
        {
          usageLimitSources: {
            [UsageLimitSourceId.make("quota")]: {
              kind: "http",
              url: "https://quota.test/v1",
              managementKey: "test-token",
              enabled: true,
            },
          },
        },
        client,
      ),
    ),
  );
};

it.effect.each([
  {
    name: "moves to the shorter interval when the profile speeds up",
    // Battery Saver (15 min) to Performance (1 min) at 10s: the next read lands by 75s.
    from: "battery-saver" as const,
    to: "performance" as const,
    expected: 2,
  },
  {
    name: "drops the old shorter timer when the profile slows down",
    // Performance to Battery Saver at 10s: the old one-minute timer must not read at 60s.
    from: "performance" as const,
    to: "battery-saver" as const,
    expected: 1,
  },
])("an HTTP quota refresh $name", ({ from, to, expected }) =>
  Effect.gen(function* () {
    expect(yield* countHttpQuotaReadsAfterProfileSwitch(from, to)).toBe(expected);
  }),
);

it.effect("reads a management key from its secret provider", () => {
  const authorizations: Array<string | undefined> = [];
  const keySource = (reference: string) => ({
    provider: SecretProviderId.make("homelab"),
    reference,
  });
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    const snapshots = yield* sources.streamChanges.pipe(
      Stream.filter((next) => next.length > 0),
      Stream.runHead,
      Effect.flatMap(Effect.fromOption),
    );
    expect(snapshots.map(({ id, error }) => ({ id, error }))).toEqual([
      { id: "resolved-hub", error: undefined },
      {
        id: "unresolved-hub",
        error: "Could not read the management key from its secret provider.",
      },
    ]);
    expect(authorizations).toEqual(["Bearer resolved-key"]);
  }).pipe(
    Effect.provide(
      layerUsageTestEnv(
        {
          usageLimitSources: {
            [UsageLimitSourceId.make("resolved-hub")]: {
              kind: "cliproxy",
              url: "https://resolved.test",
              managementKey: keySource("cliproxy#key"),
              enabled: true,
            },
            [UsageLimitSourceId.make("unresolved-hub")]: {
              kind: "cliproxy",
              url: "https://unresolved.test",
              managementKey: keySource("missing#key"),
              enabled: true,
            },
          },
        },
        HttpClient.make((request) =>
          Effect.sync(() => {
            authorizations.push(request.headers.authorization);
            return HttpClientResponse.fromWeb(request, Response.json({ files: [] }));
          }),
        ),
        Layer.succeed(
          SecretResolver.SecretResolver,
          SecretResolver.SecretResolver.of({
            label: (provider) => Effect.succeed(provider),
            read: (references) =>
              Effect.succeed(
                references.map((reference) =>
                  reference.reference === "cliproxy#key" ? "resolved-key" : undefined,
                ),
              ),
            invalidate: () => Effect.void,
          }),
        ),
      ),
    ),
  );
});

const NOW = Date.parse("2026-11-13T12:00:00.000Z");
const at = (hours: number) => DateTime.formatIso(DateTime.makeUnsafe(NOW + hours * 3_600_000));
const spent = (id: string, hours: number): ServerProviderUsageWindow => ({
  id,
  kind: "weekly",
  label: id,
  usedPercent: 100,
  resetsAt: at(hours),
});
const hub = (
  accounts: ReadonlyArray<{
    driver?: string;
    models?: ReadonlyArray<string>;
    windows?: ReadonlyArray<ServerProviderUsageWindow>;
    unavailable?: true;
  }>,
): UsageLimitSourceSnapshot => ({
  id: UsageLimitSourceId.make("hub"),
  kind: "cliproxy",
  label: "hub",
  checkedAt: at(0),
  accounts: accounts.map((account, index) => ({
    id: `account-${index}`,
    driver: ProviderDriverKind.make(account.driver ?? "claudeAgent"),
    ...(account.models ? { models: account.models } : {}),
    usageLimits: {
      checkedAt: at(0),
      windows: account.windows ?? [],
      ...(account.unavailable ? { unavailable: { reason: "probeFailed" as const } } : {}),
    },
  })),
});

it.each([
  {
    name: "earliest refill when every account is spent, each at its latest spent window",
    accounts: [
      { windows: [spent("five_hour", 1), spent("seven_day", 3)] },
      { windows: [spent("five_hour", 2)] },
      { driver: "codex", windows: [] },
    ],
    model: "claude-haiku-5-5",
    expected: at(2),
  },
  {
    name: "unknown while an account still has room",
    accounts: [{ windows: [spent("five_hour", 1)] }, { windows: [] }],
    model: "claude-haiku-5-5",
    expected: null,
  },
  {
    name: "unknown while an account could not be read",
    accounts: [{ windows: [spent("five_hour", 1)] }, { unavailable: true as const }],
    model: "claude-haiku-5-5",
    expected: null,
  },
  {
    name: "unknown when a spent window has no reset",
    accounts: [{ windows: [{ ...spent("five_hour", 1), resetsAt: undefined }] }],
    model: "claude-haiku-5-5",
    expected: null,
  },
  {
    name: "a model-scoped weekly window does not block another model",
    accounts: [{ windows: [spent("seven_day_fable", 5)] }],
    model: "claude-haiku-5-5",
    expected: null,
  },
  {
    name: "a model-scoped weekly window blocks its own model",
    accounts: [{ windows: [spent("seven_day_fable", 5)] }],
    model: "claude-fable-5-2",
    expected: at(5),
  },
  // regression: #30778 only the accounts the hub routes the model to can refill it
  {
    name: "an account of another driver the hub routes the model to counts",
    accounts: [
      { driver: "codex", models: ["gpt-5.6-sol"], windows: [spent("five_hour", 3)] },
      { models: ["claude-sonnet-4-6"], windows: [] },
    ],
    model: "gpt-5.6-sol",
    expected: at(3),
  },
])("hub pool reset: $name", ({ accounts, model, expected }) => {
  expect(
    UsageLimitSources.hubPoolResetAt(
      [hub(accounts)],
      ProviderDriverKind.make("claudeAgent"),
      model,
      NOW,
    ),
  ).toBe(expected);
});

it.effect("the reset fallback refreshes its hub, and a stalled hub cannot hold the failure", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const roomLeft = { ...hub([{ windows: [spent("five_hour", 2)] }]), origin: "http://hub.test" };
    const cached = {
      ...roomLeft,
      accounts: roomLeft.accounts.map((account) => ({
        ...account,
        usageLimits: {
          ...account.usageLimits,
          windows: account.usageLimits.windows.map((window) => ({ ...window, usedPercent: 99 })),
        },
      })),
    };
    let current: ReadonlyArray<UsageLimitSourceSnapshot> = [cached];
    let refresh: Effect.Effect<void> = Effect.sync(() => {
      current = [roomLeft];
    });
    const lookup = UsageLimitSources.UsageLimitResetFallback.pipe(
      Effect.flatMap((fallback) =>
        fallback.resetAt(ProviderDriverKind.make("claudeAgent"), "http://hub.test", null),
      ),
      Effect.provide(
        UsageLimitSources.layerResetFallback.pipe(
          Layer.provide(
            Layer.succeed(
              UsageLimitSources.UsageLimitSources,
              UsageLimitSources.UsageLimitSources.of({
                current: Effect.sync(() => current),
                refresh: Effect.suspend(() => refresh),
                streamChanges: Stream.empty,
                consumeResetCredit: () => Effect.die("unused"),
              }),
            ),
          ),
        ),
      ),
    );
    // The last poll saw room; the account was spent after it.
    expect(yield* lookup).toBe(at(2));
    current = [cached];
    refresh = Effect.never;
    const stalled = yield* Effect.forkChild(lookup);
    yield* TestClock.adjust("5 seconds");
    expect(yield* Fiber.join(stalled)).toBeNull();
  }),
);

it.effect(
  "keeps checkedAt fresh for pooled multi-environment limits on unchanged polls while ignoring unrelated settings edits",
  () => {
    let usedPercent = 35;
    let pollCount = 0;
    const client = HttpClient.make((request) =>
      Effect.sync(() => {
        if (new URL(request.url).pathname.endsWith("/auth-files")) {
          pollCount += 1;
          return HttpClientResponse.fromWeb(
            request,
            Response.json({
              files: [
                {
                  id: "first.json",
                  auth_index: "a",
                  provider: "codex",
                  email: "first@example.com",
                  id_token: { chatgpt_account_id: "account-a" },
                },
              ],
            }),
          );
        }
        return HttpClientResponse.fromWeb(
          request,
          Response.json({
            status_code: 200,
            body: JSON.stringify({
              plan_type: "pro",
              rate_limit: {
                secondary_window: {
                  used_percent: usedPercent,
                  reset_at: 4070908800,
                  limit_window_seconds: 604800,
                },
              },
            }),
          }),
        );
      }),
    );
    const usageLimitSources = {
      [UsageLimitSourceId.make("hub")]: {
        kind: "cliproxy" as const,
        url: "http://hub.test:8317",
        managementKey: "management-secret",
        enabled: true,
      },
    };
    const otherEnvironmentProvider = (checkedAt: string): ServerProvider => ({
      instanceId: ProviderInstanceId.make("codex"),
      driver: ProviderDriverKind.make("codex"),
      enabled: true,
      installed: true,
      version: "1.0.0",
      status: "ready",
      auth: { status: "authenticated", email: "first@example.com", label: "Pro" },
      checkedAt,
      models: [],
      slashCommands: [],
      skills: [],
      usageLimits: {
        checkedAt,
        windows: [{ id: "weekly", kind: "weekly", label: "Weekly", usedPercent: 60 }],
      },
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      yield* Effect.gen(function* () {
        const settings = yield* ServerSettings.ServerSettingsService;
        const hubSettings = yield* settings.getSettings;
        const settingsChanges = yield* Queue.unbounded<ServerSettingsValue>();
        const settingsPulled = yield* Queue.unbounded<void>();
        const sources = yield* UsageLimitSources.make.pipe(
          Effect.provideService(
            ServerSettings.ServerSettingsService,
            ServerSettings.ServerSettingsService.of({
              ...settings,
              subscribeChanges: Effect.succeed(
                Stream.fromQueue(settingsChanges).pipe(
                  Stream.tap(() => Queue.offer(settingsPulled, undefined)),
                ),
              ),
            }),
          ),
        );

        const emissions = yield* Queue.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>();
        yield* sources.streamChanges.pipe(
          Stream.filter((snapshot) => snapshot.length > 0),
          Stream.runForEach((snapshot) => Queue.offer(emissions, snapshot)),
          Effect.forkScoped,
        );
        // Wait for the startup refresh to settle before exercising subsequent refreshes and settings edits.
        const initial = yield* Queue.take(emissions);
        expect(initial[0]?.accounts[0]?.usageLimits.windows[0]?.usedPercent).toBe(35);
        const initialCheckedAt = initial[0]!.checkedAt;
        const peerCheckedAt = DateTime.formatIso(DateTime.makeUnsafe(NOW + 60_000));
        const expectedRefreshedAt = DateTime.formatIso(DateTime.makeUnsafe(NOW + 120_000));

        const hubEnv = EnvironmentId.make("env-hub");
        const peerEnv = EnvironmentId.make("env-peer");
        const pooledFor = (hubSources: ReadonlyArray<UsageLimitSourceSnapshot>) =>
          collectLimitAccounts(
            new Map([
              [
                hubEnv,
                {
                  entry: { target: { label: "Hub" } },
                  serverConfig: { providers: [], usageLimitSources: hubSources },
                },
              ],
              [
                peerEnv,
                {
                  entry: { target: { label: "Peer" } },
                  serverConfig: { providers: [otherEnvironmentProvider(peerCheckedAt)] },
                },
              ],
            ]),
          );

        // Before the hub re-polls, the peer's newer reading wins.
        expect(pooledFor(initial)[0]?.limits.windows[0]?.usedPercent).toBe(60);

        // A successful hub poll with unchanged quota advances checkedAt so the hub wins again.
        yield* TestClock.adjust("2 minutes");
        yield* sources.refresh;
        const refreshed = yield* Queue.take(emissions);
        const refreshedCheckedAt = refreshed[0]!.checkedAt;
        expect(refreshedCheckedAt).toBe(expectedRefreshedAt);
        expect(refreshedCheckedAt > initialCheckedAt).toBe(true);
        expect((yield* sources.current)[0]?.checkedAt).toBe(refreshedCheckedAt);

        // Applying only the compact check-stamp delta keeps the pooled hub reading freshest.
        const stamps = usageLimitSourceCheckStamps(initial, refreshed);
        const clientSources = applyUsageLimitSourceCheckStamps(initial, stamps);
        expect(pooledFor(clientSources)[0]?.limits.checkedAt).toBe(expectedRefreshedAt);
        expect(pooledFor(clientSources)[0]?.limits.windows[0]?.usedPercent).toBe(35);

        // Unrelated settings edits with structurally identical usageLimitSources do not trigger a poll.
        const pollsBeforeSettingsEdit = pollCount;
        const toggled = yield* settings.updateSettings({
          defaultAutoPull: !hubSettings.defaultAutoPull,
        });
        yield* Queue.offer(settingsChanges, {
          ...toggled,
          usageLimitSources: structuredClone(toggled.usageLimitSources),
        });
        yield* Queue.take(settingsPulled);
        const restored = yield* settings.updateSettings({
          defaultAutoPull: hubSettings.defaultAutoPull,
        });
        yield* Queue.offer(settingsChanges, {
          ...restored,
          usageLimitSources: structuredClone(restored.usageLimitSources),
        });
        yield* Queue.take(settingsPulled);
        yield* Effect.yieldNow;
        expect(pollCount).toBe(pollsBeforeSettingsEdit);

        // A real quota change publishes immediately as the very next stream item.
        usedPercent = 52;
        yield* TestClock.adjust("1 minute");
        yield* sources.refresh;
        const updated = yield* Queue.take(emissions);
        expect(updated[0]?.accounts[0]?.usageLimits.windows[0]?.usedPercent).toBe(52);
      }).pipe(Effect.provide(layerUsageTestEnv({ usageLimitSources }, client)));
    });
  },
);

it.effect(
  "subscribes to settings changes before the initial getSettings read so edits in flight are not missed",
  () => {
    const addedSettings: ServerSettingsValue = {
      ...DEFAULT_SERVER_SETTINGS,
      usageLimitSources: {
        [UsageLimitSourceId.make("late-hub")]: {
          kind: "cliproxy",
          url: "http://late-hub.test:8317",
          managementKey: "management-secret",
          enabled: true,
        },
      },
    };
    const client = HttpClient.make((request) =>
      Effect.sync(() => {
        if (new URL(request.url).pathname.endsWith("/auth-files")) {
          return HttpClientResponse.fromWeb(request, Response.json({ files: [] }));
        }
        return HttpClientResponse.fromWeb(request, Response.json({ status_code: 200, body: "{}" }));
      }),
    );
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      yield* Effect.gen(function* () {
        const settings = yield* ServerSettings.ServerSettingsService;
        const changesPubSub = yield* PubSub.unbounded<ServerSettingsValue>();
        const releaseInitialReads = yield* Deferred.make<void>();
        const allInitialReadsStarted = yield* Deferred.make<void>();
        let initialPhase = true;
        let waitingInitialReads = 0;
        let currentSettings: ServerSettingsValue = DEFAULT_SERVER_SETTINGS;

        const sources = yield* UsageLimitSources.make.pipe(
          Effect.provideService(
            ServerSettings.ServerSettingsService,
            ServerSettings.ServerSettingsService.of({
              ...settings,
              getSettings: Effect.suspend(() => {
                // Hold startup getSettings reads (watcher, interval, initial refresh) while an edit lands.
                if (initialPhase) {
                  waitingInitialReads += 1;
                  const notify =
                    waitingInitialReads === 3
                      ? Deferred.succeed(allInitialReadsStarted, undefined)
                      : Effect.void;
                  return notify.pipe(
                    Effect.andThen(Deferred.await(releaseInitialReads)),
                    Effect.as(DEFAULT_SERVER_SETTINGS),
                  );
                }
                return Effect.sync(() => currentSettings);
              }),
              subscribeChanges: PubSub.subscribe(changesPubSub).pipe(
                Effect.map((subscription) => Stream.fromSubscription(subscription)),
              ),
            }),
          ),
        );
        const emissions = yield* Queue.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>();
        yield* sources.streamChanges.pipe(
          Stream.filter((snapshot) => snapshot.length > 0),
          Stream.runForEach((snapshot) => Queue.offer(emissions, snapshot)),
          Effect.forkScoped,
        );

        yield* Deferred.await(allInitialReadsStarted);
        // Publish the new source while the watcher's initial getSettings is still in flight.
        initialPhase = false;
        currentSettings = addedSettings;
        yield* PubSub.publish(changesPubSub, addedSettings);
        yield* Deferred.succeed(releaseInitialReads, undefined);

        const snapshots = yield* Queue.take(emissions);
        expect(snapshots.map((source) => source.id)).toEqual(["late-hub"]);
      }).pipe(Effect.provide(layerUsageTestEnv({}, client)));
    });
  },
);

it.effect(
  "re-polls secret-backed usage limit sources when secretProviders changes without polling on unrelated settings",
  () => {
    let secretReady = false;
    let pollCount = 0;
    const providerId = SecretProviderId.make("homelab");
    const usageLimitSources = {
      [UsageLimitSourceId.make("hub")]: {
        kind: "cliproxy" as const,
        url: "http://hub.test:8317",
        managementKey: { provider: providerId, reference: "hub-key" },
        enabled: true,
      },
    };
    const client = HttpClient.make((request) =>
      Effect.sync(() => {
        if (new URL(request.url).pathname.endsWith("/auth-files")) {
          pollCount += 1;
          return HttpClientResponse.fromWeb(request, Response.json({ files: [] }));
        }
        return HttpClientResponse.fromWeb(request, Response.json({ status_code: 200, body: "{}" }));
      }),
    );
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      yield* Effect.gen(function* () {
        const settings = yield* ServerSettings.ServerSettingsService;
        const settingsChanges = yield* Queue.unbounded<ServerSettingsValue>();
        const settingsPulled = yield* Queue.unbounded<void>();
        const sources = yield* UsageLimitSources.make.pipe(
          Effect.provideService(
            ServerSettings.ServerSettingsService,
            ServerSettings.ServerSettingsService.of({
              ...settings,
              subscribeChanges: Effect.succeed(
                Stream.fromQueue(settingsChanges).pipe(
                  Stream.tap(() => Queue.offer(settingsPulled, undefined)),
                ),
              ),
            }),
          ),
        );

        const emissions = yield* Queue.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>();
        yield* sources.streamChanges.pipe(
          Stream.filter((snapshot) => snapshot.length > 0),
          Stream.runForEach((snapshot) => Queue.offer(emissions, snapshot)),
          Effect.forkScoped,
        );
        const initial = yield* Queue.take(emissions);
        expect(initial[0]?.error).toBe(
          "Could not read the management key from its secret provider.",
        );
        expect(pollCount).toBe(0);

        const currentSettings = yield* settings.getSettings;
        const unrelated = yield* settings.updateSettings({
          defaultAutoPull: !currentSettings.defaultAutoPull,
        });
        yield* Queue.offer(settingsChanges, {
          ...unrelated,
          usageLimitSources: structuredClone(unrelated.usageLimitSources),
          secretProviders: structuredClone(unrelated.secretProviders),
        });
        yield* Queue.take(settingsPulled);
        yield* Effect.yieldNow;
        expect(pollCount).toBe(0);

        secretReady = true;
        const withProvider = yield* settings.updateSettings({
          secretProviders: {
            [providerId]: {
              kind: SecretProviderKind.make("vault"),
              label: "Homelab",
              config: { url: "https://vault.test" },
            },
          },
        });
        yield* Queue.offer(settingsChanges, withProvider);
        yield* Queue.take(settingsPulled);
        const recovered = yield* Queue.take(emissions);
        expect(recovered[0]?.error).toBeUndefined();
        expect(pollCount).toBe(1);
      }).pipe(
        Effect.provide(
          layerUsageTestEnv(
            { usageLimitSources },
            client,
            Layer.succeed(
              SecretResolver.SecretResolver,
              SecretResolver.SecretResolver.of({
                label: (provider) => Effect.succeed(provider),
                read: (references) =>
                  Effect.succeed(
                    references.map(() => (secretReady ? "resolved-secret" : undefined)),
                  ),
                invalidate: () => Effect.void,
              }),
            ),
          ),
        ),
      );
    });
  },
);

const mercatorServer: ResolvedMcpServer = {
  name: McpServerName.make("mercator"),
  transport: { type: "http", url: MERCATOR_MCP_URL, headers: [] },
};

const mercatorOAuthResponse = (
  request: Parameters<Parameters<typeof HttpClient.make>[0]>[0],
  url: URL,
  accessToken: string,
): HttpClientResponse.HttpClientResponse | null => {
  if (url.href === "https://mercator.sh/.well-known/oauth-protected-resource/mcp/auth") {
    return HttpClientResponse.fromWeb(
      request,
      Response.json({
        resource: MERCATOR_MCP_URL,
        authorization_servers: ["https://mercator.sh"],
      }),
    );
  }
  if (url.href === "https://mercator.sh/.well-known/oauth-authorization-server") {
    return HttpClientResponse.fromWeb(
      request,
      Response.json({
        issuer: "https://mercator.sh",
        authorization_endpoint: "https://mercator.sh/oauth/authorize",
        token_endpoint: "https://mercator.sh/oauth/token",
        registration_endpoint: "https://mercator.sh/oauth/register",
      }),
    );
  }
  if (url.href === "https://mercator.sh/oauth/register") {
    return HttpClientResponse.fromWeb(
      request,
      Response.json({ client_id: "mercator-test-client" }, { status: 201 }),
    );
  }
  if (url.href === "https://mercator.sh/oauth/token") {
    return HttpClientResponse.fromWeb(
      request,
      Response.json({
        access_token: accessToken,
        token_type: "Bearer",
        expires_in: 3600,
      }),
    );
  }
  return null;
};

const signInMercator = Effect.gen(function* () {
  const oauth = yield* McpClientOAuth.McpClientOAuth;
  const { authorizationUrl } = yield* oauth.start(mercatorServer);
  const auth = new URL(authorizationUrl);
  const callback = new URL(auth.searchParams.get("redirect_uri")!);
  callback.searchParams.set("code", "test-code");
  callback.searchParams.set("state", auth.searchParams.get("state")!);
  yield* oauth.complete(mercatorServer, callback.href);
});

it.effect(
  "discovers signed-in Mercator wallet, protects token/addresses, and drops it on sign-out",
  () => {
    const secretToken = "mercator-secret-bearer-token";
    const fullWallet = "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f";
    const fullAccessKey = "0x9cad8ea6ce1acfae674898ed05b1c795b714a72c";
    const statusUrls: Array<string> = [];

    const client = HttpClient.make((request, url) =>
      Effect.sync(() => {
        const oauthRes = mercatorOAuthResponse(request, url, secretToken);
        if (oauthRes !== null) return oauthRes;
        statusUrls.push(url.href);
        expect(url.href).toBe(MERCATOR_STATUS_URL);
        expect(request.headers.authorization).toBe(`Bearer ${secretToken}`);
        return HttpClientResponse.fromWeb(
          request,
          Response.json({
            account: {
              walletAddress: fullWallet,
              accessKey: {
                address: fullAccessKey,
                status: "active",
                spendPolicy: "limited",
                expiresAt: "2027-01-25T03:38:48Z",
              },
              tokens: [
                {
                  symbol: "MACH",
                  balance: { status: "available", amount: "4.997" },
                  authorization: {
                    status: "available",
                    grantLimit: "50",
                    remainingLimit: "49.5",
                    periodEndsAt: "2027-01-25T03:38:48Z",
                  },
                },
                {
                  symbol: "USDC.e",
                  balance: { status: "available", amount: "0" },
                  authorization: { status: "not_authorized" },
                },
              ],
            },
          }),
        );
      }),
    );

    return Effect.gen(function* () {
      const oauth = yield* McpClientOAuth.McpClientOAuth;
      const sources = yield* UsageLimitSources.make;
      expect(yield* sources.current).toEqual([]);

      const emissions = yield* Queue.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>();
      yield* sources.streamChanges.pipe(
        Stream.runForEach((rows) => Queue.offer(emissions, rows)),
        Effect.forkScoped,
      );
      expect(yield* Queue.take(emissions)).toEqual([]);

      yield* signInMercator;
      const snapshots = yield* Queue.take(emissions);
      expect(snapshots).toHaveLength(1);
      expect(statusUrls).toEqual([MERCATOR_STATUS_URL]);
      const encoded = JSON.stringify(
        encodeConfigEvent({
          version: 1,
          type: "usageLimitSourcesUpdated",
          payload: { sources: snapshots },
        }),
      );
      expect(encoded).not.toContain(secretToken);
      expect(encoded).not.toContain(fullWallet);
      expect(encoded).not.toContain(fullAccessKey);
      expect(snapshots[0]).toMatchObject({
        id: "mcp:mercator",
        kind: "http",
        label: "Mercator",
        quotaAccounts: [
          {
            id: "wallet",
            label: "0x3b09…d33f",
            manageUrl: "https://mercator.sh/account",
            expiresAt: "2027-01-25T03:38:48.000Z",
            balances: [{ unit: "MACH", amount: 4.997 }],
            windows: [
              {
                id: "mercator:mach",
                kind: "other",
                label: "50 MACH limit",
                usedPercent: 1,
                resetsAt: "2027-01-25T03:38:48.000Z",
              },
            ],
          },
        ],
      });

      yield* oauth.signOut(mercatorServer);
      expect(yield* Queue.take(emissions)).toEqual([]);
    }).pipe(
      Effect.provide(
        layerUsageTestEnv(
          {
            mcpServers: {
              [McpServerName.make("mercator")]: {
                enabled: true,
                transport: { type: "http", url: MERCATOR_MCP_URL },
              },
              [McpServerName.make("evil")]: {
                enabled: true,
                transport: { type: "http", url: "https://mercator.sh.evil.test/mcp/auth" },
              },
            },
          },
          client,
        ),
      ),
    );
  },
);

it.effect.each([
  {
    name: "disabled server",
    enabled: false,
    signIn: true,
    denied: false,
  },
  {
    name: "no OAuth grant",
    enabled: true,
    signIn: false,
    denied: false,
  },
  {
    name: "mcpGateway denied by policy",
    enabled: true,
    signIn: true,
    denied: true,
  },
])("skips Mercator requests when $name", ({ enabled, signIn, denied }) => {
  const client = HttpClient.make((request, url) => {
    const oauthRes = mercatorOAuthResponse(request, url, "token");
    if (oauthRes !== null) return Effect.succeed(oauthRes);
    return Effect.die(`Unexpected Mercator status request: ${url.href}`);
  });
  return Effect.gen(function* () {
    if (signIn) yield* signInMercator;
    const sources = yield* UsageLimitSources.make;
    yield* sources.refresh;
    expect(yield* sources.current).toEqual([]);
  }).pipe(
    Effect.provide(
      layerUsageTestEnv(
        {
          mcpServers: {
            [McpServerName.make("mercator")]: {
              enabled,
              transport: { type: "http", url: MERCATOR_MCP_URL },
            },
          },
        },
        client,
        layerEmptySecretResolver,
        denied
          ? {
              managedPolicy: {
                organization: "Acme",
                lockedSettings: [],
                limits: { mcpGateway: false },
              },
            }
          : undefined,
      ),
    ),
  );
});

it.each([
  {
    name: "ready key with zero remaining treats full grant as unused",
    body: {
      account: {
        walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
        accessKey: { status: "ready", spendPolicy: "limited" },
        tokens: [
          {
            symbol: "MACH",
            balance: { status: "available", amount: "5" },
            authorization: { status: "available", grantLimit: "50", remainingLimit: "0" },
          },
        ],
      },
    },
    expectedBalances: [{ unit: "MACH", amount: 5 }],
    expectedWindows: [
      { id: "mercator:mach", kind: "other", label: "50 MACH limit", usedPercent: 0 },
    ],
    expectedError: undefined,
  },
  {
    name: "zero grant limit reports 100% used without NaN",
    body: {
      account: {
        walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
        accessKey: { status: "active", spendPolicy: "limited" },
        tokens: [
          {
            symbol: "OUSD",
            balance: { status: "available", amount: "10" },
            authorization: { status: "available", grantLimit: "0", remainingLimit: "0" },
          },
        ],
      },
    },
    expectedBalances: [{ unit: "OUSD", amount: 10 }],
    expectedWindows: [
      { id: "mercator:ousd", kind: "other", label: "0 OUSD limit", usedPercent: 100 },
    ],
    expectedError: undefined,
  },
  {
    name: "unavailable balance maps to null instead of zero",
    body: {
      account: {
        walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
        accessKey: { status: "active", spendPolicy: "unlimited" },
        tokens: [
          {
            symbol: "USDC.e",
            balance: { status: "unavailable" },
            authorization: { status: "available" },
          },
        ],
      },
    },
    expectedBalances: [{ unit: "USDC.e", amount: null }],
    expectedWindows: [],
    expectedError: undefined,
  },
  {
    name: "expired access key clears windows and reports error",
    body: {
      account: {
        walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
        accessKey: { status: "expired", spendPolicy: "limited" },
        tokens: [
          {
            symbol: "MACH",
            balance: { status: "available", amount: "4.2" },
            authorization: { status: "available", grantLimit: "50", remainingLimit: "40" },
          },
        ],
      },
    },
    expectedBalances: [{ unit: "MACH", amount: 4.2 }],
    expectedWindows: [],
    expectedError: "Mercator access ended. Sign in again.",
    expectedExpiresAt: undefined,
  },
  {
    name: "revoked access key clears windows, omits future expiry, and reports error",
    body: {
      account: {
        walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
        accessKey: {
          status: "revoked",
          spendPolicy: "limited",
          expiresAt: "2027-01-25T03:38:48Z",
        },
        tokens: [
          {
            symbol: "MACH",
            balance: { status: "available", amount: "4.2" },
            authorization: { status: "available", grantLimit: "50", remainingLimit: "40" },
          },
        ],
      },
    },
    expectedBalances: [{ unit: "MACH", amount: 4.2 }],
    expectedWindows: [],
    expectedError: "Mercator access ended. Sign in again.",
    expectedExpiresAt: undefined,
  },
  {
    name: "small caps keep significant digits and repeated symbols get unique window ids",
    body: {
      account: {
        walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
        accessKey: { status: "active", spendPolicy: "limited" },
        tokens: [
          {
            symbol: "WBTC",
            balance: { status: "available", amount: "0.01" },
            authorization: { status: "available", grantLimit: "0.004", remainingLimit: "0.002" },
          },
          {
            symbol: "WBTC",
            balance: { status: "available", amount: "0.02" },
            authorization: { status: "available", grantLimit: "0.008", remainingLimit: "0.008" },
          },
        ],
      },
    },
    expectedBalances: [
      { unit: "WBTC", amount: 0.01 },
      { unit: "WBTC", amount: 0.02 },
    ],
    expectedWindows: [
      { id: "mercator:wbtc", kind: "other", label: "0.004 WBTC limit", usedPercent: 50 },
      { id: "mercator:wbtc:2", kind: "other", label: "0.008 WBTC limit", usedPercent: 0 },
    ],
    expectedError: undefined,
    expectedExpiresAt: undefined,
  },
])(
  "maps Mercator status edge case: $name",
  ({ body, expectedBalances, expectedWindows, expectedError, expectedExpiresAt }) => {
    const mapped = mapMercatorStatusResponse(JSON.stringify(body));
    expect(mapped.account?.balances).toEqual(expectedBalances);
    expect(mapped.account?.windows).toEqual(expectedWindows);
    expect(mapped.error).toBe(expectedError);
    if ("expectedExpiresAt" in { expectedExpiresAt }) {
      expect(mapped.account?.expiresAt).toBe(expectedExpiresAt);
    }
  },
);

it.effect(
  "retries Mercator 401 once after refresh, keeps balances on 503, and keeps lapsed error",
  () => {
    let tokenCounter = 0;
    let refreshRejected = false;
    let statusMode: "ok" | "401-once" | "503" | "401-always" = "401-once";
    let statusCalls = 0;

    const client = HttpClient.make((request, url) =>
      Effect.sync(() => {
        if (url.href === "https://mercator.sh/oauth/token") {
          if (refreshRejected) {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ error: "invalid_grant" }, { status: 400 }),
            );
          }
          tokenCounter += 1;
          return HttpClientResponse.fromWeb(
            request,
            Response.json({
              access_token: `mercator-token-${tokenCounter}`,
              refresh_token: `mercator-refresh-${tokenCounter}`,
              token_type: "Bearer",
              expires_in: 3600,
            }),
          );
        }
        const oauthRes = mercatorOAuthResponse(request, url, "unused");
        if (oauthRes !== null) return oauthRes;
        expect(url.href).toBe(MERCATOR_STATUS_URL);
        statusCalls += 1;
        if (statusMode === "401-once") {
          statusMode = "ok";
          return HttpClientResponse.fromWeb(request, new Response("unauthorized", { status: 401 }));
        }
        if (statusMode === "401-always") {
          return HttpClientResponse.fromWeb(request, new Response("unauthorized", { status: 401 }));
        }
        if (statusMode === "503") {
          return HttpClientResponse.fromWeb(request, new Response("unavailable", { status: 503 }));
        }
        expect(request.headers.authorization).toBe(`Bearer mercator-token-${tokenCounter}`);
        return HttpClientResponse.fromWeb(
          request,
          Response.json({
            account: {
              walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
              accessKey: { status: "active", spendPolicy: "limited" },
              tokens: [
                {
                  symbol: "MACH",
                  balance: { status: "available", amount: "4.5" },
                  authorization: { status: "available", grantLimit: "50", remainingLimit: "45" },
                },
              ],
            },
          }),
        );
      }),
    );

    return Effect.gen(function* () {
      yield* signInMercator;
      const sources = yield* UsageLimitSources.make;
      yield* sources.refresh;
      expect(statusCalls).toBe(2);
      const [afterRetry] = yield* sources.current;
      expect(afterRetry?.error).toBeUndefined();
      expect(afterRetry).toMatchObject({
        quotaAccounts: [{ balances: [{ unit: "MACH", amount: 4.5 }] }],
      });

      // Transient 503 keeps the last good balances alongside the error.
      statusMode = "503";
      yield* sources.refresh;
      expect((yield* sources.current)[0]).toMatchObject({
        error: "Could not read Mercator wallet status.",
        quotaAccounts: [{ balances: [{ unit: "MACH", amount: 4.5 }] }],
      });

      // Lapsed grant (401 + rejected refresh) clears windows and stays visible across later polls.
      statusMode = "401-always";
      refreshRejected = true;
      yield* sources.refresh;
      expect((yield* sources.current)[0]).toMatchObject({
        error: "Mercator access ended. Sign in again.",
        quotaAccounts: [{ balances: [{ unit: "MACH", amount: 4.5 }], windows: [] }],
      });

      yield* sources.refresh;
      expect((yield* sources.current)[0]).toMatchObject({
        error: "Mercator access ended. Sign in again.",
        quotaAccounts: [{ balances: [{ unit: "MACH", amount: 4.5 }], windows: [] }],
      });
    }).pipe(
      Effect.provide(
        layerUsageTestEnv(
          {
            mcpServers: {
              [McpServerName.make("mercator")]: {
                enabled: true,
                transport: { type: "http", url: MERCATOR_MCP_URL },
              },
            },
          },
          client,
        ),
      ),
    );
  },
);

it.each([
  {
    name: "prefers effective_budget limit_usd/remaining_usd/resets_at over key limit",
    key: {
      data: {
        limit: 100,
        limit_remaining: 74.5,
        limit_reset: "monthly",
        effective_budget: {
          limit_usd: 50,
          remaining_usd: 0,
          resets_at: "2027-02-01T00:00:00Z",
        },
      },
    },
    credits: { data: { total_credits: 10, total_usage: 11.25 } },
    expectedBalance: -1.25,
    expectedWindow: {
      id: "openrouter:limit",
      kind: "other",
      label: "$50 limit",
      usedPercent: 100,
      resetsAt: "2027-02-01T00:00:00.000Z",
    },
  },
  {
    name: "clamps negative effective_budget remaining_usd to 100% used",
    key: {
      data: {
        limit: null,
        limit_remaining: null,
        effective_budget: {
          limit_usd: 25,
          remaining_usd: -3.5,
          resets_at: null,
        },
      },
    },
    credits: { data: { total_credits: 25, total_usage: 17.58 } },
    expectedBalance: 7.42,
    expectedWindow: {
      id: "openrouter:limit",
      kind: "other",
      label: "$25 limit",
      usedPercent: 100,
    },
  },
  {
    name: "falls back to key limit when effective_budget is null without parsing cadence words",
    key: {
      data: {
        limit: 20,
        limit_remaining: 12.5,
        limit_reset: "monthly",
        effective_budget: null,
      },
    },
    credits: { data: { total_credits: 25, total_usage: 17.58 } },
    expectedBalance: 7.42,
    expectedWindow: {
      id: "openrouter:limit",
      kind: "other",
      label: "$20 limit",
      usedPercent: 37.5,
    },
  },
])(
  "maps OpenRouter budget edge case: $name",
  ({ key, credits, expectedBalance, expectedWindow }) => {
    const mapped = mapOpenRouterResponses({
      keyBody: JSON.stringify(key),
      creditsBody: JSON.stringify(credits),
      creditsForbidden: false,
    });
    expect(mapped.error).toBeUndefined();
    expect(mapped.account?.balances).toEqual([{ unit: "USD", amount: expectedBalance }]);
    expect(mapped.account?.windows).toEqual([expectedWindow]);
  },
);

it.effect("reads OpenRouter credits, handles 403/500/401, and never leaks the key", () => {
  const apiKey = "sk-or-v1-secret-openrouter-key";
  let keyStatus = 200;
  let creditsStatus = 200;
  const client = HttpClient.make((request, url) =>
    Effect.sync(() => {
      expect(request.headers.authorization).toBe(`Bearer ${apiKey}`);
      if (url.href === "https://openrouter.ai/api/v1/credits") {
        return HttpClientResponse.fromWeb(
          request,
          creditsStatus === 200
            ? Response.json({ data: { total_credits: 25, total_usage: 17.58 } })
            : new Response("error", { status: creditsStatus }),
        );
      }
      if (url.href === "https://openrouter.ai/api/v1/key") {
        return HttpClientResponse.fromWeb(
          request,
          keyStatus === 200
            ? Response.json({
                data: {
                  limit: 100,
                  limit_remaining: 74.5,
                  limit_reset: "monthly",
                  effective_budget: {
                    limit_usd: 20,
                    remaining_usd: 12.5,
                    resets_at: "2027-02-01T00:00:00Z",
                  },
                },
              })
            : new Response("unauthorized", { status: keyStatus }),
        );
      }
      throw new Error(`Unexpected URL: ${url.href}`);
    }),
  );

  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.refresh;
    const [full] = yield* sources.current;
    const encoded = JSON.stringify(
      encodeConfigEvent({
        version: 1,
        type: "usageLimitSourcesUpdated",
        payload: { sources: [full!] },
      }),
    );
    expect(encoded).not.toContain(apiKey);
    expect(full).toMatchObject({
      kind: "http",
      label: "OpenRouter",
      quotaAccounts: [
        {
          id: "openrouter",
          label: "Credits",
          manageUrl: "https://openrouter.ai/settings/credits",
          balances: [{ unit: "USD", amount: 7.42 }],
          windows: [
            {
              id: "openrouter:limit",
              kind: "other",
              label: "$20 limit",
              usedPercent: 37.5,
              resetsAt: "2027-02-01T00:00:00.000Z",
            },
          ],
        },
      ],
    });

    creditsStatus = 403;
    yield* sources.refresh;
    const [capOnly] = yield* sources.current;
    expect(capOnly?.error).toBeUndefined();
    expect(capOnly?.quotaAccounts?.[0]?.balances).toBeUndefined();
    expect(capOnly?.quotaAccounts?.[0]?.windows).toHaveLength(1);

    creditsStatus = 500;
    yield* sources.refresh;
    const [partialFailure] = yield* sources.current;
    expect(partialFailure?.error).toBe("Could not read OpenRouter credits.");
    expect(partialFailure?.quotaAccounts?.[0]?.windows).toHaveLength(1);

    keyStatus = 401;
    yield* sources.refresh;
    const [refused] = yield* sources.current;
    expect(refused?.error).toBe("OpenRouter refused the key.");
  }).pipe(
    Effect.provide(
      layerUsageTestEnv(
        {
          usageLimitSources: {
            [UsageLimitSourceId.make("openrouter")]: {
              kind: "http",
              label: "OpenRouter",
              url: "https://openrouter.ai/api/v1/credits",
              managementKey: apiKey,
              enabled: true,
            },
          },
        },
        client,
      ),
    ),
  );
});
