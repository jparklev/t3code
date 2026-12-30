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
import * as BoostAdvisor from "./BoostAdvisor.ts";
import * as SpendLedger from "./SpendLedger.ts";
import * as SpendReactor from "./SpendReactor.ts";
import * as TempoChannel from "./TempoChannel.ts";
import { TempoWallet } from "./TempoWallet.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";

interface FakeThreadMeta {
  readonly id: ThreadId;
  readonly parentThreadId: ThreadId | null;
  readonly relationshipToParent: "root" | "subagent" | "fork";
}

interface TestRun {
  id: RunId;
  ordinal: number;
  threadId: ThreadId;
  userMessageId: string;
  status: string;
  modelSelection: { model: string };
  boost?: boolean;
  createdBy?: string;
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
    readonly runs?: TestRun[];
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
    getThreadRecords: (
      threadId: ThreadId,
      fields: readonly string[],
      filter: ProjectionStore.ProjectionRecordFilter = {},
    ) => {
      const runs = (options?.runs ?? []).filter((r) => r.threadId === threadId);
      const messages = runs.flatMap((r) => {
        if (filter.messageRunIds && !filter.messageRunIds.includes(r.id)) return [];
        return [
          {
            id: r.userMessageId,
            createdBy: r.createdBy ?? "user",
            role: "user",
            text: r.userMessageId,
          },
          { role: "assistant", text: "Reply to " + r.id },
        ];
      });
      const turnItems = runs
        .flatMap((r) =>
          ["completed", "failed"].map((status) => ({
            type: "dynamic_tool" as const,
            runId: r.id,
            status,
            output: r.id,
          })),
        )
        .filter(
          (item) =>
            (!filter.turnItemRunIds || filter.turnItemRunIds.includes(item.runId)) &&
            (!filter.turnItemStatuses || filter.turnItemStatuses.some((s) => s === item.status)) &&
            (!filter.turnItemTypes || filter.turnItemTypes.includes(item.type)),
        );
      const records = {
        runs: runs.slice(-(filter.latestRunLimit ?? runs.length)),
        messages,
        turnItems,
        providerSessions: [{ cwd: "/repo" }],
        subagents: [],
      };
      return Effect.succeed(
        Object.fromEntries(Object.entries(records).filter(([field]) => fields.includes(field))),
      );
    },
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
                  models: options.piModels?.map((slug) => ({ slug, name: slug })),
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
    "only evaluates fresh, unpaid user completions and scopes advice to the latest run",
    () => {
      const a = ThreadId.make("a");
      const b = ThreadId.make("b");
      const child = ThreadId.make("child");
      const runs: TestRun[] = [];
      const calls: string[] = [];
      const piModels = ["openrouter/deepseek/deepseek-chat-v3.1"];
      let funded = true;
      const { layer } = makeReactorTestLayer(
        [
          { id: a, parentThreadId: null, relationshipToParent: "root" },
          { id: b, parentThreadId: null, relationshipToParent: "root" },
          { id: child, parentThreadId: a, relationshipToParent: "subagent" },
        ],
        { piModels, runs, getWalletConnected: () => funded },
      );
      const decider: BoostAdvisor.BoostAdvisorDecider = {
        decide: ({ userPrompt, assistantReply, tools, availableCapabilities }) => {
          calls.push(userPrompt);
          expect(assistantReply).toBe("Reply to " + userPrompt);
          expect(tools).toEqual(["tool ok", "tool failed"]);
          return Effect.succeed({
            suggest: true,
            capabilityId: availableCapabilities[0]!.capabilityId,
          });
        },
      };
      return Effect.gen(function* () {
        const reactor = yield* SpendReactor.SpendReactor;
        const ledger = yield* SpendLedger.SpendLedger;
        const settings = yield* ServerSettingsService;
        yield* reactor.start();
        const offer = (activeThreadId = a) =>
          reactor.snapshot({ activeThreadId }).pipe(Effect.map((s) => s.boostSuggestion?.runId));
        const add = (threadId = a, patch: Partial<TestRun> = {}) => {
          const id = RunId.make("run-" + runs.length);
          const run = {
            id,
            threadId,
            ordinal: runs.length + 1,
            userMessageId: id,
            status: "completed",
            modelSelection: { model: "gpt-6.3-astra" },
            ...patch,
          };
          runs.push(run);
          return run;
        };
        const send = (payload: TestRun, type = "run.updated") =>
          reactor.handleEvent({ type, threadId: payload.threadId, payload } as never);
        const old = add();
        const current = add();
        yield* send(old);
        expect(calls).toEqual([]);
        yield* send(current);
        yield* send(current);
        yield* send(old);
        expect(calls).toEqual([current.id]);
        expect(yield* offer()).toBe(current.id);
        const published = (yield* reactor.snapshot({ activeThreadId: a })).boostSuggestion;
        expect(published?.prompt).toBeDefined();
        expect(published?.prompt).not.toMatch(/x402-|t3_run_model|\/v1\//);
        expect(yield* ledger.consumePendingBoostHint(a, published!.prompt)).toBeDefined();
        expect(yield* ledger.consumePendingBoostHint(a, published!.prompt)).toBeUndefined();
        expect((yield* reactor.snapshot()).boostSuggestion).toBeUndefined();
        const other = add(b);
        yield* send(other);
        expect(yield* offer(b)).toBe(other.id);
        expect(yield* offer()).toBe(current.id);
        for (const reason of [
          "interrupted",
          "rolled_back",
          "failed",
          "cancelled",
          "boosted",
          "new",
          "deleted",
          "archived",
          "disconnected",
        ]) {
          const run = add();
          yield* send(run);
          expect(yield* offer(), reason).toBe(run.id);
          if (reason === "new") yield* send(add(a, { status: "running" }), "run.created");
          else if (reason === "deleted" || reason === "archived")
            yield* send(run, "thread." + reason);
          else if (reason === "disconnected") piModels.pop();
          else
            yield* send(
              reason === "boosted" ? { ...run, boost: true } : { ...run, status: reason },
            );
          expect(yield* offer(), reason).toBeUndefined();
        }
        piModels.push("openrouter/deepseek/deepseek-chat-v3.1");
        expect(yield* offer(b)).toBe(other.id);
        const disabled = yield* Effect.forkChild(Stream.runHead(ledger.changes));
        yield* Effect.yieldNow;
        yield* settings.updateSettings({ boostSuggestionsEnabled: false });
        yield* Fiber.join(disabled);
        expect(yield* offer(b)).toBeUndefined();
        calls.length = 0;
        for (const reason of [
          "disabled",
          "paused",
          "default",
          "agent",
          "boosted",
          "child",
          "unfunded",
          "armed",
          "projected-failed",
          "projected-boosted",
          "blocked",
          "mercator",
          "tempo",
        ]) {
          yield* settings.updateSettings({
            boostSuggestionsEnabled: reason !== "disabled",
            spendingPaused: reason === "paused",
            spendApprovalMode: reason === "blocked" ? "boost_only" : "included_first",
          });
          yield* ledger.setThreadIncludedOnly(a, reason === "default");
          funded = reason !== "unfunded";
          const run = add(reason === "child" ? child : a, {
            boost: reason === "boosted",
            createdBy: reason === "agent" ? "agent" : "user",
          });
          if (reason === "armed") yield* ledger.activateRunBoost(a, run.id);
          if (reason === "blocked" || reason === "mercator" || reason === "tempo") {
            const outcome = yield* ledger
              .reserve({
                threadId: a,
                rootThreadId: a,
                runId: run.id,
                chargeId: run.id,
                source: reason === "tempo" ? "tempo" : "mercator",
                label: reason,
                amountMicro: 1000,
                ...(reason === "tempo" ? {} : { isToolCall: true }),
              })
              .pipe(Effect.result);
            expect(outcome._tag).toBe(reason === "blocked" ? "Failure" : "Success");
          }
          const event = { ...run };
          if (reason === "projected-failed") run.status = "failed";
          if (reason === "projected-boosted") run.boost = true;
          yield* send(event);
          yield* send(event);
          expect(calls, reason).toEqual([]);
          expect(yield* offer(), reason).toBeUndefined();
        }
        expect(yield* offer(b)).toBeUndefined();
        const last = add();
        yield* send(last);
        expect(calls).toEqual([last.id]);
      }).pipe(
        Effect.provide(
          layer.pipe(Layer.provide(Layer.succeed(BoostAdvisor.BoostAdvisor, decider))),
        ),
      );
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

  it.effect(
    "prefers the highest positive Mercator token balance over a zero-balance first token",
    () => {
      const { layer } = makeReactorTestLayer([]);
      const usageLimits = Layer.succeed(UsageLimitSources.UsageLimitSources, {
        current: Effect.succeed([
          {
            id: "mcp:mercator",
            quotaAccounts: [
              {
                id: "wallet",
                label: "0x3B09…d33F",
                manageUrl: "https://mercator.sh/account",
                windows: [],
                balances: [
                  { unit: "MACH", amount: 0 },
                  { unit: "USDC.e", amount: 3.45 },
                ],
              },
            ],
          },
        ]),
      } as never);
      return Effect.gen(function* () {
        const reactor = yield* SpendReactor.SpendReactor;
        const snap = yield* reactor.snapshot();
        const mercator = snap.balances.find((b) => b.source === "mercator");
        expect(mercator?.availableUsd).toBe(3.45);
        expect(mercator?.unit).toBe("USDC.e");
      }).pipe(Effect.provide(layer.pipe(Layer.provide(usageLimits))));
    },
  );
});
