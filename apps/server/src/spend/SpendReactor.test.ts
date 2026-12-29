import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  IsoDateTime,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import {
  ProviderDriverKind,
  defaultInstanceIdForDriver,
} from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as SpendApprovalCard from "../mcp/SpendApprovalCard.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as SpendLedger from "./SpendLedger.ts";
import * as SpendReactor from "./SpendReactor.ts";
import * as TempoChannel from "./TempoChannel.ts";
import { TempoWallet } from "./TempoWallet.ts";

interface FakeThreadMeta {
  readonly id: ThreadId;
  readonly parentThreadId: ThreadId | null;
  readonly relationshipToParent: "root" | "subagent" | "fork";
}

function makeReactorTestLayer(
  threads: ReadonlyArray<FakeThreadMeta>,
  options?: {
    readonly monthlySpendAllowanceUsd?: number;
    readonly spendApprovalMode?: "included_first" | "boost_only" | "ask";
    readonly activeRunByThread?: ReadonlyMap<ThreadId, RunId>;
    readonly lifecycleQueue?: Queue.Queue<OrchestrationV2DomainEvent>;
    readonly getWalletConnected?: () => boolean;
    readonly onPiRefresh?: () => void;
    readonly piModels?: string[];
    readonly initialProviderInstances?: Record<string, unknown>;
  },
) {
  const stoppedThreads: Array<ThreadId> = [];
  const byId = new Map(threads.map((t) => [t.id, t]));

  const projections = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
    getThread: (id: ThreadId) =>
      Effect.succeed(
        byId.has(id)
          ? {
              id,
              title: `Thread ${id}`,
              lineage: {
                parentThreadId: byId.get(id)!.parentThreadId,
                relationshipToParent: byId.get(id)!.relationshipToParent,
              },
            }
          : undefined,
      ),
    getThreadRecords: () =>
      Effect.succeed({
        messages: [
          { id: "request", createdBy: "user", role: "user", text: "Run a parallel sweep" },
          { role: "assistant", text: "I couldn't run those models." },
        ],
        subagents: [],
        turnItems: [],
      }),
    getRunningTurnContext: (id: ThreadId) => {
      const runId = options?.activeRunByThread?.get(id);
      return Effect.succeed({
        run: runId ? { id: runId } : undefined,
        providerThread: undefined,
        providerTurn: undefined,
      });
    },
  } as unknown as ProjectionStore.ProjectionStoreV2Shape);

  const orchestrator = Layer.succeed(Orchestrator.OrchestratorV2, {
    dispatch: (cmd: { readonly type: string; readonly threadId?: ThreadId }) =>
      Effect.sync(() => {
        if (cmd.type === "thread.stop" && cmd.threadId) {
          stoppedThreads.push(cmd.threadId);
        }
      }),
    streamReactorEvents: () =>
      options?.lifecycleQueue ? Stream.fromQueue(options.lifecycleQueue) : Stream.empty,
  } as unknown as Orchestrator.OrchestratorV2Shape);

  const wallet = Layer.succeed(TempoWallet, {
    isConnected: () => Effect.sync(() => options?.getWalletConnected?.() ?? false),
    getPendingConnect: () => Effect.undefined,
    getLastConnectError: () => Effect.undefined,
    getSigningConfig: () => Effect.undefined,
    getSigningConfigBySigner: () => Effect.undefined,
    getOpenRouterApiKey: () => Effect.undefined,
    readBalance: () => Effect.succeed(null),
    startConnect: () => Effect.fail({ _tag: "TempoWalletError", message: "noop" } as never),
    cancelConnect: () => Effect.void,
    disconnect: () => Effect.void,
    clearThreadKey: () => Effect.void,
    authorizeThreadBudgetPasskey: () => Effect.succeed(false),
  });

  const spendCard = Layer.succeed(
    SpendApprovalCard.SpendApprovalCard,
    SpendApprovalCard.SpendApprovalCard.of({
      request: () => Effect.succeed({ kind: "declined" as const }),
    }),
  );

  const base = SpendLedger.layer.pipe(
    Layer.provideMerge(
      ServerSettingsService.layerTest({
        ...(options?.monthlySpendAllowanceUsd !== undefined
          ? { monthlySpendAllowanceUsd: options.monthlySpendAllowanceUsd }
          : {}),
        ...(options?.spendApprovalMode !== undefined
          ? { spendApprovalMode: options.spendApprovalMode }
          : {}),
        ...(options?.initialProviderInstances !== undefined
          ? { providerInstances: options.initialProviderInstances as never }
          : {}),
      }),
    ),
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provideMerge(NodeCrypto.layer),
  );

  const registryLayer = Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
    getInstance: () =>
      Effect.succeed(
        options?.piModels
          ? ({
              snapshot: {
                getSnapshot: Effect.sync(() => ({
                  enabled: true,
                  status: "ready",
                  auth: { status: "authenticated" },
                  models: options.piModels?.map((slug) => ({ slug })),
                })),
              },
            } as never)
          : undefined,
      ),
    listInstances: Effect.succeed(
      options?.onPiRefresh
        ? [
            {
              instanceId: defaultInstanceIdForDriver(ProviderDriverKind.make("pi")),
              driverKind: ProviderDriverKind.make("pi"),
              snapshot: {
                refresh: Effect.sync(() => {
                  options.onPiRefresh?.();
                  return {} as never;
                }),
              },
            } as never,
          ]
        : [],
    ),
    listUnavailable: Effect.succeed([]),
    streamChanges: Stream.empty,
    subscribeChanges: Effect.die("unused"),
  });

  const layer = SpendReactor.layer.pipe(
    Layer.provideMerge(base),
    Layer.provideMerge(projections),
    Layer.provideMerge(orchestrator),
    Layer.provide(registryLayer),
    Layer.provide(spendCard),
    Layer.provide(TempoChannel.layerNoop),
    Layer.provide(wallet),
  );

  return { layer, stoppedThreads };
}

describe("SpendReactor", () => {
  it.effect(
    "publishes advice for the completed run and withdraws it when the model disappears",
    () => {
      const threadId = ThreadId.make("thread:advisor");
      const piModels = ["openrouter/deepseek/deepseek-chat-v3.1"];
      const { layer } = makeReactorTestLayer(
        [{ id: threadId, parentThreadId: null, relationshipToParent: "root" }],
        { piModels, getWalletConnected: () => true },
      );
      return Effect.gen(function* () {
        const reactor = yield* SpendReactor.SpendReactor;
        const ledger = yield* SpendLedger.SpendLedger;
        const changed = yield* Effect.forkChild(Stream.runHead(ledger.changes));
        yield* Effect.yieldNow;
        yield* reactor.handleEvent({
          type: "run.updated",
          threadId,
          payload: { threadId, id: "run:advisor", userMessageId: "request", status: "completed" },
        } as never);
        yield* Fiber.join(changed);
        const read = reactor.snapshot({ activeThreadId: threadId });
        expect((yield* read).boostSuggestion).toMatchObject({
          runId: "run:advisor",
          capabilityId: piModels[0],
        });
        expect((yield* reactor.snapshot()).boostSuggestion).toBeUndefined();
        piModels.pop();
        expect((yield* read).boostSuggestion).toBeUndefined();
      }).pipe(Effect.provide(layer));
    },
  );
  it.effect(
    "walks subagent lineage to root, but gives forked threads an independent budget",
    () => {
      const root = ThreadId.make("thread:root");
      const subagent = ThreadId.make("thread:subagent");
      const nested = ThreadId.make("thread:nested-subagent");
      const fork = ThreadId.make("thread:fork");
      const forkChild = ThreadId.make("thread:fork-subagent");

      const { layer } = makeReactorTestLayer([
        { id: root, parentThreadId: null, relationshipToParent: "root" },
        { id: subagent, parentThreadId: root, relationshipToParent: "subagent" },
        { id: nested, parentThreadId: subagent, relationshipToParent: "subagent" },
        { id: fork, parentThreadId: root, relationshipToParent: "fork" },
        { id: forkChild, parentThreadId: fork, relationshipToParent: "subagent" },
      ]);

      return Effect.gen(function* () {
        const reactor = yield* SpendReactor.SpendReactor;
        expect(yield* reactor.resolveBudgetOwner(root)).toBe(root);
        expect(yield* reactor.resolveBudgetOwner(subagent)).toBe(root);
        expect(yield* reactor.resolveBudgetOwner(nested)).toBe(root);
        expect(yield* reactor.resolveBudgetOwner(fork)).toBe(fork);
        expect(yield* reactor.resolveBudgetOwner(forkChild)).toBe(fork);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "subscribes to lifecycle events in start(): preserves Boost while waiting, clears on completed, and records/stops direct subagents",
    () =>
      Effect.gen(function* () {
        const root = ThreadId.make("thread:live-root");
        const subagent = ThreadId.make("thread:live-sub");
        const lifecycleQueue = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const { layer, stoppedThreads } = makeReactorTestLayer(
          [
            { id: root, parentThreadId: null, relationshipToParent: "root" },
            { id: subagent, parentThreadId: root, relationshipToParent: "subagent" },
          ],
          { monthlySpendAllowanceUsd: 2, lifecycleQueue },
        );

        yield* Effect.gen(function* () {
          const reactor = yield* SpendReactor.SpendReactor;
          const ledger = yield* SpendLedger.SpendLedger;
          const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");

          yield* reactor.start();
          yield* ledger.activateRunBoost(root, "run:boost-1");
          expect(yield* ledger.isRunBoosted(root, "run:boost-1")).toBe(true);

          const yieldTurns = Effect.forEach([1, 2, 3, 4, 5], () => Effect.yieldNow, {
            discard: true,
          });

          // Archiving a sub-agent MUST NOT clear the parent root thread's active Boost!
          yield* Queue.offer(lifecycleQueue, {
            type: "thread.archived",
            threadId: subagent,
            payload: {},
          } as never);
          yield* yieldTurns;
          expect(yield* ledger.isRunBoosted(root, "run:boost-1")).toBe(true);

          // Non-terminal `waiting` status MUST NOT clear Boost!
          yield* Queue.offer(lifecycleQueue, {
            type: "run.updated",
            threadId: root,
            payload: { id: RunId.make("run:boost-1"), status: "waiting" },
          } as never);
          yield* yieldTurns;
          expect(yield* ledger.isRunBoosted(root, "run:boost-1")).toBe(true);

          // Terminal `completed` status MUST clear Boost via the real stream subscription!
          yield* Queue.offer(lifecycleQueue, {
            type: "run.updated",
            threadId: root,
            payload: { id: RunId.make("run:boost-1"), status: "completed" },
          } as never);
          yield* yieldTurns;
          expect(yield* ledger.isRunBoosted(root, "run:boost-1")).toBe(false);

          // Direct sub-agent OpenRouter spend via the real lifecycle stream MUST record AND stop!
          const changeWaiter = yield* Effect.forkChild(Stream.runHead(ledger.changes));
          yield* Effect.yieldNow;
          yield* Queue.offer(lifecycleQueue, {
            type: "provider-turn.updated",
            threadId: subagent,
            payload: {
              id: ProviderTurnId.make("turn:sub-stream"),
              threadId: subagent,
              runId: RunId.make("run:sub-1"),
              providerThreadId: ProviderThreadId.make("pt:sub"),
              nodeId: "node:sub" as never,
              ordinal: 1,
              status: "running",
              model: "openrouter/anthropic/claude-sonnet-4.5",
              turnTokenUsage: {
                usageScope: "main_agent",
                usageStatus: "partial",
                inputTokens: 4000,
                outputTokens: 2000,
                hasSubagents: false,
                cost: { usd: 3.0, source: "billed" },
              },
              createdAt: now,
              updatedAt: now,
            },
          } as never);
          yield* Fiber.join(changeWaiter);
          yield* yieldTurns;

          expect(stoppedThreads).toEqual([subagent]);
          const snap = yield* ledger.snapshot({ rootThreadId: root });
          expect(snap.budgets[0]?.spentUsd).toBeCloseTo(3.0, 5);
          expect(snap.charges[0]?.inputTokens).toBe(4000);
          expect(snap.charges[0]?.outputTokens).toBe(2000);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "does NOT stop a user's own root OpenRouter thread even when Included only is set on that thread",
    () => {
      const root = ThreadId.make("thread:user-own-key");
      const { layer, stoppedThreads } = makeReactorTestLayer(
        [{ id: root, parentThreadId: null, relationshipToParent: "root" }],
        { monthlySpendAllowanceUsd: 2 },
      );

      return Effect.gen(function* () {
        const reactor = yield* SpendReactor.SpendReactor;
        const ledger = yield* SpendLedger.SpendLedger;
        const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");

        yield* ledger.setThreadIncludedOnly(root, true);

        yield* reactor.handleEvent({
          type: "provider-turn.updated",
          threadId: root,
          payload: {
            id: ProviderTurnId.make("turn:own-1"),
            threadId: root,
            runId: RunId.make("run:1"),
            providerThreadId: ProviderThreadId.make("pt:1"),
            nodeId: "node:1" as never,
            ordinal: 1,
            status: "running",
            model: "openrouter/deepseek/deepseek-chat-v3.1",
            turnTokenUsage: {
              usageScope: "main_agent",
              usageStatus: "partial",
              inputTokens: 1000,
              outputTokens: 500,
              hasSubagents: false,
              cost: { usd: 2.1, source: "billed" },
            },
            createdAt: now,
            updatedAt: now,
          },
        } as never);

        expect(stoppedThreads).toHaveLength(0);
        const snap = yield* ledger.snapshot({ rootThreadId: root });
        expect(snap.charges).toHaveLength(0);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect("does NOT double-count subagent turns already recorded by the gateway", () => {
    const root = ThreadId.make("thread:budgeted");
    const subagent = ThreadId.make("thread:budgeted-sub");
    const { layer } = makeReactorTestLayer(
      [
        { id: root, parentThreadId: null, relationshipToParent: "root" },
        { id: subagent, parentThreadId: root, relationshipToParent: "subagent" },
      ],
      { monthlySpendAllowanceUsd: 20 },
    );

    return Effect.gen(function* () {
      const reactor = yield* SpendReactor.SpendReactor;
      const ledger = yield* SpendLedger.SpendLedger;
      const turnId = ProviderTurnId.make("turn:gw-1");
      const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");

      yield* ledger.reserve({
        rootThreadId: root,
        threadId: subagent,
        providerTurnId: turnId,
        chargeId: `model:${turnId}:abcd1234`,
        source: "tempo",
        label: "DeepSeek",
        amountMicro: 100_000,
      });
      yield* ledger.settle({
        chargeId: `model:${turnId}:abcd1234`,
        heldMicro: 100_000,
        actualMicro: 50_000,
        confirmed: true,
      });

      yield* reactor.handleEvent({
        type: "provider-turn.updated",
        threadId: subagent,
        payload: {
          id: turnId,
          threadId: subagent,
          runId: RunId.make("run:1"),
          providerThreadId: ProviderThreadId.make("pt:1"),
          nodeId: "node:1" as never,
          ordinal: 1,
          status: "completed",
          model: "openrouter/deepseek/deepseek-chat-v3.1",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            inputTokens: 1000,
            outputTokens: 500,
            hasSubagents: false,
            cost: { usd: 0.05, source: "billed" },
          },
          createdAt: now,
          updatedAt: now,
        },
      } as never);

      const snap = yield* ledger.snapshot({ rootThreadId: root });
      expect(snap.charges).toHaveLength(1);
      expect(snap.budgets[0]?.spentUsd).toBeCloseTo(0.05, 6);
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "allows boosted root thread paid sub-agent delegation in boost_only mode using the active run ID",
    () => {
      const root = ThreadId.make("thread:boost-root-gate");
      const activeRun = RunId.make("run:boost-root-1");
      const { layer } = makeReactorTestLayer(
        [{ id: root, parentThreadId: null, relationshipToParent: "root" }],
        {
          monthlySpendAllowanceUsd: 20,
          spendApprovalMode: "boost_only",
          activeRunByThread: new Map([[root, activeRun]]),
        },
      );

      return Effect.gen(function* () {
        const reactor = yield* SpendReactor.SpendReactor;
        const ledger = yield* SpendLedger.SpendLedger;

        // Without Boost, denied in boost_only mode!
        const denied = yield* Effect.flip(
          reactor.gatePaidSubagent({
            callerThreadId: root,
            target: { driver: "pi", model: "openrouter/deepseek/deepseek-chat-v3.1" },
            title: "DeepSeek check",
          }),
        );
        expect(denied).toContain("Boost");

        // With Boost active on the root run, gatePaidSubagent succeeds!
        yield* ledger.activateRunBoost(root, activeRun);
        yield* reactor.gatePaidSubagent({
          callerThreadId: root,
          target: { driver: "pi", model: "openrouter/deepseek/deepseek-chat-v3.1" },
          title: "DeepSeek check",
        });
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "auto-enables Paid models (pi) on Tempo wallet connect, refreshes Pi on connect/disconnect, and respects explicit user disable",
    () =>
      Effect.gen(function* () {
        let connected = false;
        const refreshQueue = yield* Queue.unbounded<number>();
        let refreshes = 0;
        const { layer } = makeReactorTestLayer([], {
          getWalletConnected: () => connected,
          onPiRefresh: () => {
            refreshes += 1;
            Queue.offerUnsafe(refreshQueue, refreshes);
          },
        });
        yield* Effect.gen(function* () {
          const reactor = yield* SpendReactor.SpendReactor;
          const ledger = yield* SpendLedger.SpendLedger;
          const settings = yield* ServerSettingsService;

          yield* reactor.start();
          const piId = defaultInstanceIdForDriver(ProviderDriverKind.make("pi"));
          expect((yield* settings.getSettings).providerInstances[piId]).toBeUndefined();

          // Connect wallet -> auto-enables Pi as "Paid models" and refreshes Pi snapshots.
          connected = true;
          yield* ledger.notifyChanged();
          expect(yield* Queue.take(refreshQueue)).toBe(1);
          const afterConnect = (yield* settings.getSettings).providerInstances[piId];
          expect(afterConnect?.enabled).toBe(true);
          expect(afterConnect?.displayName).toBe("Paid models");

          // Disconnect wallet -> refreshes Pi snapshots without removing user config.
          connected = false;
          yield* ledger.notifyChanged();
          expect(yield* Queue.take(refreshQueue)).toBe(2);

          // Resetting "Paid models" (removing the provider instance) MUST stick across reconnects!
          yield* settings.updateProviderInstance({ operation: "remove", instanceId: piId });
          expect((yield* settings.getSettings).providerInstances[piId]).toBeUndefined();
          connected = true;
          yield* ledger.notifyChanged();
          expect(yield* Queue.take(refreshQueue)).toBe(3);
          expect((yield* settings.getSettings).providerInstances[piId]).toBeUndefined();
        }).pipe(Effect.provide(layer));

        // Explicit user disable MUST NOT be overwritten when Tempo connects.
        let connectedDisabled = false;
        const disabledRefreshQueue = yield* Queue.unbounded<void>();
        const piId = defaultInstanceIdForDriver(ProviderDriverKind.make("pi"));
        const { layer: disabledLayer } = makeReactorTestLayer([], {
          getWalletConnected: () => connectedDisabled,
          onPiRefresh: () => {
            Queue.offerUnsafe(disabledRefreshQueue, undefined);
          },
          initialProviderInstances: {
            [piId]: {
              driver: ProviderDriverKind.make("pi"),
              enabled: false,
              config: { enabled: false },
            },
          },
        });
        yield* Effect.gen(function* () {
          const reactor = yield* SpendReactor.SpendReactor;
          const ledger = yield* SpendLedger.SpendLedger;
          const settings = yield* ServerSettingsService;
          yield* reactor.start();

          connectedDisabled = true;
          yield* ledger.notifyChanged();
          yield* Queue.take(disabledRefreshQueue);
          expect((yield* settings.getSettings).providerInstances[piId]?.enabled).toBe(false);

          // Even after resetting a pre-disabled Pi instance to defaults, reconnecting MUST NOT re-enable it.
          yield* settings.updateProviderInstance({ operation: "remove", instanceId: piId });
          connectedDisabled = false;
          yield* ledger.notifyChanged();
          yield* Queue.take(disabledRefreshQueue);
          connectedDisabled = true;
          yield* ledger.notifyChanged();
          yield* Queue.take(disabledRefreshQueue);
          expect((yield* settings.getSettings).providerInstances[piId]).toBeUndefined();
        }).pipe(Effect.provide(disabledLayer));
      }),
  );
});
