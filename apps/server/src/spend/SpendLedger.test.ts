import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as SpendLedger from "./SpendLedger.ts";

const makeTestLayer = (overrides?: {
  readonly monthlySpendAllowanceUsd?: number;
  readonly spendApprovalMode?: "included_first" | "boost_only" | "ask";
  readonly spendingPaused?: boolean;
}) =>
  SpendLedger.layer.pipe(
    Layer.provideMerge(ServerSettingsService.layerTest(overrides)),
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provideMerge(NodeCrypto.layer),
  );

describe("SpendLedger", () => {
  it.effect(
    "enforces atomic monthly allowance across threads, wakes cross-thread waiters on settle, and persists reason & tokens",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const threadA = ThreadId.make("thread:monthly-a");
        const threadB = ThreadId.make("thread:monthly-b");
        yield* ledger.allowThread(threadA, "unusual");
        yield* ledger.allowThread(threadB, "unusual");

        const r1 = yield* ledger.reserve({
          rootThreadId: threadA,
          threadId: threadA,
          chargeId: "charge:1",
          source: "tempo",
          label: "DeepSeek worker 1",
          reason: "Parallel research on TIP-1034",
          amountMicro: 1_500_000,
          isToolCall: false,
        });
        expect(r1.remainingAfterMicro).toBe(500_000);

        // Concurrent direct-model call on threadB exceeds remaining monthly allowance -> emits shortfall.
        const shortfallWaiter = yield* Effect.forkChild(Stream.runHead(ledger.shortfalls));
        yield* Effect.yieldNow;
        const f2 = yield* Effect.forkChild(
          ledger.reserve({
            rootThreadId: threadB,
            threadId: threadB,
            chargeId: "charge:2",
            source: "tempo",
            label: "DeepSeek worker 2",
            reason: "Follow-up synthesis",
            amountMicro: 1_500_000,
            isToolCall: false,
          }),
        );
        const sf = yield* Fiber.join(shortfallWaiter);
        expect(sf._tag).toBe("Some");
        if (sf._tag === "Some") {
          expect(sf.value.kind).toBe("monthly_allowance_reached");
        }

        // Settling charge:1 on threadA down to $0.20 frees $1.30 -> MUST wake threadB automatically!
        yield* ledger.settle({
          chargeId: "charge:1",
          heldMicro: 1_500_000,
          actualMicro: 200_000,
          inputTokens: 1200,
          outputTokens: 450,
          confirmed: false,
          externalId: "0xchan1",
        });
        const r2 = yield* Fiber.join(f2);
        expect(r2.remainingAfterMicro).toBe(300_000);

        // Shortfall card cancellation signal MUST have fired when threadB woke!
        if (sf._tag === "Some") {
          yield* sf.value.cancelled;
        }

        yield* ledger.settle({
          chargeId: "charge:2",
          heldMicro: 1_500_000,
          actualMicro: 100_000,
          confirmed: false,
          externalId: "0xchan1",
        });

        yield* ledger.attachChannelTxUrl("0xchan1", "https://explore.testnet.tempo.xyz/tx/0xabc");

        const snap = yield* ledger.snapshot({ rootThreadId: threadA });
        expect(snap.monthlyAllowanceUsd).toBe(2);
        expect(snap.monthlyUsedUsd).toBeCloseTo(0.3, 6);
        expect(snap.charges).toHaveLength(1);
        expect(snap.charges[0]?.reason).toBe("Parallel research on TIP-1034");
        expect(snap.charges[0]?.inputTokens).toBe(1200);
        expect(snap.charges[0]?.outputTokens).toBe(450);
        expect(snap.charges[0]?.confirmed).toBe(true);
        expect(snap.charges[0]?.url?.endsWith("/0xabc")).toBe(true);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 2 }))),
  );

  it.effect(
    "checks monthly ceiling before Ask prompt so exhausted tool calls fail non-blockingly",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const threadId = ThreadId.make("thread:tool-ask-over");

        const toolErr = yield* Effect.flip(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "charge:tool-over",
            source: "mercator",
            label: "exa · POST /search",
            reason: "Check fresh docs",
            amountMicro: 1_500_000,
            isToolCall: true,
          }),
        );
        expect(toolErr._tag).toBe("SpendDeniedError");
        expect(toolErr.message).toContain("Monthly paid allowance");
        expect(toolErr.message).toContain("Do not retry through REST");
      }).pipe(
        Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 1, spendApprovalMode: "ask" })),
      ),
  );

  it.effect(
    "keeps Ask consent, exact 25% unusual-thread guard, and Boost-only strictly independent",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const settings = yield* ServerSettingsService;
        const threadId = ThreadId.make("thread:separate-consents");

        // On $1 allowance, 25% threshold is strictly $0.25 (no $1 floor!).
        expect(SpendLedger.unusualThreadThresholdMicro(1_000_000)).toBe(250_000);

        // Grant Ask consent only -> $0.40 still triggers unusual_thread (> $0.25)!
        yield* ledger.allowThread(threadId, "ask");
        const sfWaiter = yield* Effect.forkChild(Stream.runHead(ledger.shortfalls));
        yield* Effect.yieldNow;
        const f1 = yield* Effect.forkChild(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "charge:over-quarter",
            source: "mercator",
            label: "exa",
            reason: "Deep sweep",
            amountMicro: 400_000,
            isToolCall: true,
          }),
        );
        const sf = yield* Fiber.join(sfWaiter);
        expect(sf._tag).toBe("Some");
        if (sf._tag === "Some") {
          expect(sf.value.kind).toBe("unusual_thread");
        }
        yield* ledger.allowThread(threadId, "unusual");
        const res = yield* Fiber.join(f1);
        expect(res.remainingAfterMicro).toBe(600_000);

        // Switching to boost_only MUST still deny unboosted tool calls even with BOTH Ask & Unusual consents!
        yield* settings.updateSettings({ spendApprovalMode: "boost_only" });
        const denied = yield* Effect.flip(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "charge:boost-only-denied",
            source: "mercator",
            label: "exa",
            reason: "Should require Boost",
            amountMicro: 50_000,
            isToolCall: true,
          }),
        );
        expect(denied._tag).toBe("SpendDeniedError");
        expect(denied.message).toContain("Boost-only");
      }).pipe(
        Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 1, spendApprovalMode: "ask" })),
      ),
  );

  it.effect(
    "enforces run-bound Boost without clearing Included only, and counts prior-month holds on rollover",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const sql = yield* SqlClient.SqlClient;
        const threadId = ThreadId.make("thread:boost-and-rollover");

        // Included only MUST NOT be cleared by activateRunBoost.
        yield* ledger.setThreadIncludedOnly(threadId, true);
        expect(yield* ledger.activateRunBoost(threadId, "run:1")).toBe(false);
        expect(yield* ledger.isThreadIncludedOnly(threadId)).toBe(true);
        expect(yield* ledger.isRunBoosted(threadId, "run:1")).toBe(false);

        yield* ledger.setThreadIncludedOnly(threadId, false);
        expect(yield* ledger.activateRunBoost(threadId, "run:1")).toBe(true);
        expect(yield* ledger.isRunBoosted(threadId, "run:1")).toBe(true);
        // Run-scoped Boost MUST NOT grant paid calls to a different run (e.g. older concurrent child)!
        expect(yield* ledger.isRunBoosted(threadId, "run:older")).toBe(false);
        const unboostedRunErr = yield* Effect.flip(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            runId: "run:older",
            chargeId: "charge:older-run",
            source: "mercator",
            label: "exa",
            amountMicro: 50_000,
            isToolCall: true,
          }),
        );
        expect(unboostedRunErr._tag).toBe("SpendDeniedError");

        // Boosted run itself succeeds in boost_only mode!
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          runId: "run:1",
          chargeId: "charge:boosted-run",
          source: "mercator",
          label: "exa",
          amountMicro: 50_000,
          isToolCall: true,
        });
        yield* ledger.settle({
          chargeId: "charge:boosted-run",
          heldMicro: 50_000,
          actualMicro: 0,
          confirmed: true,
        });

        yield* ledger.clearRunBoost(threadId, "run:1");
        expect(yield* ledger.isRunBoosted(threadId, "run:1")).toBe(false);

        // Prior-month active hold increased & settled in current month MUST count against current month's allowance!
        yield* ledger.allowThread(threadId, "unusual");
        yield* sql`
          INSERT INTO spend_ledger (
            id, root_thread_id, thread_id, source, label, held_micro, spent_micro,
            confirmed, accounting_month, created_at, updated_at
          ) VALUES (
            'charge:last-month', ${threadId}, ${threadId}, 'tempo', 'Old stream',
            800000, 0, 0, '2020-01', '2020-01-15T00:00:00.000Z', '2020-01-15T00:00:00.000Z'
          )
        `;
        expect(yield* ledger.remainingMicro(threadId)).toBe(200_000);
        expect(yield* ledger.increaseHold("charge:last-month", 300_000)).toBe(false);
        expect(yield* ledger.increaseHold("charge:last-month", 200_000)).toBe(true);
        expect(yield* ledger.remainingMicro(threadId)).toBe(0);

        // Settling that prior-month hold in the current month MUST keep remaining at 0 (no rollover bypass)!
        yield* ledger.settle({
          chargeId: "charge:last-month",
          heldMicro: 1_000_000,
          actualMicro: 1_000_000,
          confirmed: true,
        });
        expect(yield* ledger.remainingMicro(threadId)).toBe(0);
      }).pipe(
        Effect.provide(
          makeTestLayer({ monthlySpendAllowanceUsd: 1, spendApprovalMode: "boost_only" }),
        ),
      ),
  );

  it.effect(
    "does NOT wake refresh_key waiters on unrelated settle or allowance change, only on completeKeyReauthorization",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const threadId = ThreadId.make("thread:refresh-key-waiter");

        const sfWaiter = yield* Effect.forkChild(Stream.runHead(ledger.shortfalls));
        yield* Effect.yieldNow;
        const keyWaitFiber = yield* Effect.forkChild(
          ledger.awaitKeyReauthorization({
            rootThreadId: threadId,
            threadId,
            label: "DeepSeek",
            neededMicro: 500_000,
          }),
        );
        const sf = yield* Fiber.join(sfWaiter);
        expect(sf._tag).toBe("Some");
        if (sf._tag === "Some") {
          expect(sf.value.kind).toBe("refresh_key");
        }

        // Unrelated settle and allowance changes MUST NOT wake a refresh_key waiter!
        yield* ledger.notifyAllowanceChanged();
        yield* ledger.settle({
          chargeId: "charge:unrelated",
          heldMicro: 0,
          actualMicro: 0,
          confirmed: true,
        });
        yield* Effect.yieldNow;
        expect(keyWaitFiber.pollUnsafe()).toBeUndefined();

        // Only completeKeyReauthorization wakes it!
        yield* ledger.completeKeyReauthorization(threadId);
        yield* Fiber.join(keyWaitFiber);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 20 }))),
  );

  it.effect(
    "fires shortfall cancelled signal and cleans up activeShortfalls when waiting reserve is interrupted",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const rootThreadId = ThreadId.make("thread:interrupt-shortfall");

        const firstWaiter = yield* Effect.forkChild(Stream.runHead(ledger.shortfalls));
        yield* Effect.yieldNow;
        const f1 = yield* Effect.forkChild(
          ledger.reserve({
            rootThreadId,
            threadId: rootThreadId,
            chargeId: "charge:int-1",
            source: "tempo",
            label: "First call",
            amountMicro: 100_000,
          }),
        );
        const firstSf = yield* Fiber.join(firstWaiter);
        expect(firstSf._tag).toBe("Some");
        yield* Fiber.interrupt(f1);

        // Stale card cancellation signal MUST complete on interrupt!
        if (firstSf._tag === "Some") {
          yield* firstSf.value.cancelled;
        }

        const secondWaiter = yield* Effect.forkChild(Stream.runHead(ledger.shortfalls));
        yield* Effect.yieldNow;
        const f2 = yield* Effect.forkChild(
          ledger.reserve({
            rootThreadId,
            threadId: rootThreadId,
            chargeId: "charge:int-2",
            source: "tempo",
            label: "Second call",
            amountMicro: 100_000,
          }),
        );
        const secondShortfall = yield* Fiber.join(secondWaiter);
        expect(secondShortfall._tag).toBe("Some");
        yield* ledger.deny(rootThreadId, "Declined");
        const err = yield* Effect.flip(Fiber.join(f2));
        expect(err._tag).toBe("SpendDeniedError");
      }).pipe(
        Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 20, spendApprovalMode: "ask" })),
      ),
  );

  it.effect(
    "reconciles channel spend in both directions (including zero) and excludes model:tool: from gateway check",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const rootThreadId = ThreadId.make("thread:reconcile");
        yield* ledger.allowThread(rootThreadId, "unusual");

        yield* ledger.reserve({
          rootThreadId,
          threadId: rootThreadId,
          providerTurnId: "turn:t1",
          chargeId: "model:tool:turn:t1:aaa",
          source: "tempo",
          label: "Free model",
          amountMicro: 10_000,
        });
        yield* ledger.settle({
          chargeId: "model:tool:turn:t1:aaa",
          heldMicro: 10_000,
          actualMicro: 1_000,
          confirmed: false,
          externalId: "0xfreechan",
        });

        expect(yield* ledger.hasGatewayChargeForTurn("turn:t1")).toBe(false);

        yield* ledger.attachChannelTxUrl(
          "0xfreechan",
          "https://explore.testnet.tempo.xyz/tx/0x0",
          0,
        );
        expect(yield* ledger.remainingMicro(rootThreadId)).toBe(1_000_000);

        yield* ledger.attachChannelTxUrl(
          "0xfreechan",
          "https://explore.testnet.tempo.xyz/tx/0x1",
          50_000,
        );
        expect(yield* ledger.remainingMicro(rootThreadId)).toBe(950_000);

        // Receiptless unverified close (confirmed=false) MUST NOT mark confirmed=true.
        yield* ledger.reserve({
          rootThreadId,
          threadId: rootThreadId,
          chargeId: "model:unverified-close",
          source: "tempo",
          label: "DeepSeek",
          amountMicro: 50_000,
        });
        yield* ledger.settle({
          chargeId: "model:unverified-close",
          heldMicro: 50_000,
          actualMicro: 50_000,
          confirmed: false,
          externalId: "0xunverified",
        });
        yield* ledger.attachChannelTxUrl("0xunverified", undefined, undefined, false);
        const afterUnverified = yield* ledger.snapshot({ rootThreadId });
        const unverifiedRow = afterUnverified.charges.find(
          (c) => c.id === "model:unverified-close",
        );
        expect(unverifiedRow?.confirmed).toBe(false);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 1 }))),
  );

  it.effect(
    "blocks reserves when paused and handles idempotent retries, reconcileByExternalId, and atomic increaseHold",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const settings = yield* ServerSettingsService;
        const rootThreadId = ThreadId.make("thread:idempotent-gen");
        yield* ledger.allowThread(rootThreadId, "unusual");

        yield* settings.updateSettings({ spendingPaused: true });
        yield* ledger.notifyPauseChanged(true);
        const pausedErr = yield* Effect.flip(
          ledger.reserve({
            rootThreadId,
            threadId: rootThreadId,
            chargeId: "charge:paused",
            source: "mercator",
            label: "Mercator search",
            amountMicro: 100_000,
          }),
        );
        expect(pausedErr._tag).toBe("SpendPausedError");

        yield* settings.updateSettings({ spendingPaused: false });
        yield* ledger.notifyPauseChanged(false);

        yield* ledger.reserve({
          rootThreadId,
          threadId: rootThreadId,
          chargeId: "mercator:zero-retry",
          source: "mercator",
          label: "Mercator search",
          amountMicro: 500_000,
          idempotent: true,
        });
        yield* ledger.settle({
          chargeId: "mercator:zero-retry",
          heldMicro: 500_000,
          actualMicro: 0,
          confirmed: true,
        });

        const retried = yield* ledger.reserve({
          rootThreadId,
          threadId: rootThreadId,
          chargeId: "mercator:zero-retry",
          source: "mercator",
          label: "Mercator search",
          amountMicro: 500_000,
          idempotent: true,
        });
        expect(retried.alreadyCharged).toBeUndefined();
        expect(retried.remainingAfterMicro).toBe(500_000);
        yield* ledger.settle({
          chargeId: "mercator:zero-retry",
          heldMicro: 500_000,
          actualMicro: 500_000,
          confirmed: true,
          externalId: "mercator-job:abc",
        });
        expect(yield* ledger.remainingMicro(rootThreadId)).toBe(500_000);

        const dup = yield* ledger.reserve({
          rootThreadId,
          threadId: rootThreadId,
          chargeId: "mercator:zero-retry",
          source: "mercator",
          label: "Mercator search",
          amountMicro: 500_000,
          idempotent: true,
        });
        expect(dup.alreadyCharged).toBe(true);

        const reconciled = yield* ledger.reconcileByExternalId({
          externalId: "mercator-job:abc",
          actualMicro: 6_000,
          confirmed: true,
          url: "https://mercator.sh/jobs/shared/0000000000000000000000000000000000000000000000000000000000000001",
        });
        expect(reconciled).toBe(true);
        expect(yield* ledger.remainingMicro(rootThreadId)).toBe(994_000);

        yield* ledger.reserve({
          rootThreadId,
          threadId: rootThreadId,
          chargeId: "tempo:stream-1",
          source: "tempo",
          label: "DeepSeek",
          amountMicro: 100_000,
        });
        expect(yield* ledger.increaseHold("tempo:stream-1", 500_000)).toBe(true);
        expect(yield* ledger.increaseHold("tempo:stream-1", 500_000)).toBe(false);
        expect(yield* ledger.remainingMicro(rootThreadId)).toBe(394_000);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 1 }))),
  );

  it.effect("persists Tempo channel state in spend_channels table", () =>
    Effect.gen(function* () {
      const ledger = yield* SpendLedger.SpendLedger;
      const sql = yield* SqlClient.SqlClient;
      yield* ledger.channelStore.set("chan:1", '{"channelId":"0x1"}');
      expect(yield* ledger.channelStore.get("chan:1")).toBe('{"channelId":"0x1"}');
      const rows = yield* sql<{
        readonly count: number;
      }>`SELECT COUNT(*) AS count FROM spend_channels`;
      expect(rows[0]?.count).toBe(1);
      yield* ledger.channelStore.delete("chan:1");
      expect(yield* ledger.channelStore.get("chan:1")).toBeNull();
    }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "publishes independent cards when unusual_thread and refresh_key wait concurrently on the same thread, and enforces boost_only before idempotent duplicate bypass",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const settings = yield* ServerSettingsService;
        const threadId = ThreadId.make("thread:concurrent-kinds");

        // Publish unusual_thread AND refresh_key concurrently on the same root thread -> BOTH cards MUST appear!
        const twoCards = yield* Effect.forkChild(
          Stream.runCollect(Stream.take(ledger.shortfalls, 2)),
        );
        yield* Effect.yieldNow;
        const fUnusual = yield* Effect.forkChild(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "charge:unusual-concurrent",
            source: "mercator",
            label: "exa",
            amountMicro: 600_000,
            isToolCall: true,
          }),
        );
        yield* Effect.yieldNow;
        const fKey = yield* Effect.forkChild(
          ledger.awaitKeyReauthorization({
            rootThreadId: threadId,
            threadId,
            label: "DeepSeek",
            neededMicro: 500_000,
          }),
        );

        const cards = yield* Fiber.join(twoCards);
        expect([...cards].map((c) => c.kind).toSorted()).toEqual(["refresh_key", "unusual_thread"]);

        // Answering each independently wakes BOTH without hanging either!
        yield* ledger.allowThread(threadId, "unusual");
        yield* Fiber.join(fUnusual);
        yield* ledger.completeKeyReauthorization(threadId);
        yield* Fiber.join(fKey);

        // Idempotent duplicate MUST still respect boost_only when unboosted!
        yield* ledger.settle({
          chargeId: "charge:unusual-concurrent",
          heldMicro: 600_000,
          actualMicro: 100_000,
          confirmed: true,
        });
        yield* settings.updateSettings({ spendApprovalMode: "boost_only" });
        const dupErr = yield* Effect.flip(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "charge:unusual-concurrent",
            source: "mercator",
            label: "exa",
            amountMicro: 600_000,
            isToolCall: true,
            idempotent: true,
          }),
        );
        expect(dupErr._tag).toBe("SpendDeniedError");
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 2 }))),
  );

  it.effect(
    "prevents late settlement double-counting, rejects invalid externalId attachment, and marks ID-less unconfirmed rows estimated",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const threadId = ThreadId.make("thread:reconcile-idempotency");

        // Overlapping retry reconciliation BEFORE original settle MUST NOT double-count when original settles late.
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "mercator:overlap-1",
          source: "mercator",
          label: "exa",
          amountMicro: 250_000,
          idempotent: true,
        });
        const didReconcile = yield* ledger.reconcileByExternalId({
          chargeId: "mercator:overlap-1",
          actualMicro: 10_000,
          confirmed: true,
        });
        expect(didReconcile).toBe(true);
        yield* ledger.settle({
          chargeId: "mercator:overlap-1",
          heldMicro: 250_000,
          actualMicro: 250_000,
          confirmed: false,
        });
        const afterOverlap = yield* ledger.snapshot({ rootThreadId: threadId });
        const overlapRow = afterOverlap.charges.find((c) => c.id === "mercator:overlap-1");
        expect(overlapRow?.spentUsd).toBeCloseTo(0.01, 6);
        expect(overlapRow?.confirmed).toBe(true);

        // attachChargeExternalId MUST fail on non-existent or conflicting charges.
        const missingAttach = yield* Effect.flip(
          ledger.attachChargeExternalId("charge:does-not-exist", "0xdeadbeef"),
        );
        expect(missingAttach._tag).toBe("SpendLedgerError");

        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:conflict-1",
          source: "tempo",
          label: "DeepSeek",
          amountMicro: 1_000,
        });
        yield* ledger.attachChargeExternalId("tempo:conflict-1", "0xchanA");
        const conflictErr = yield* Effect.flip(
          ledger.attachChargeExternalId("tempo:conflict-1", "0xchanB"),
        );
        expect(conflictErr._tag).toBe("SpendLedgerError");

        // Unconfirmed settle with no externalId automatically becomes estimated (never endless Settling).
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "mercator:no-id-502",
          source: "mercator",
          label: "exa",
          amountMicro: 100_000,
          idempotent: true,
        });
        yield* ledger.settle({
          chargeId: "mercator:no-id-502",
          heldMicro: 100_000,
          actualMicro: 100_000,
          confirmed: false,
        });
        const snapEst = yield* ledger.snapshot({ rootThreadId: threadId });
        const estRow = snapEst.charges.find((c) => c.id === "mercator:no-id-502");
        expect(estRow?.confirmed).toBe(false);
        expect(estRow?.estimated).toBe(true);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 2 }))),
  );

  it.effect(
    "clears linked holds on authoritative close, ignores late settle, and wakes monthly waiters on zero-cost close",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const threadId = ThreadId.make("thread:close-and-wake");
        yield* ledger.allowThread(threadId, "unusual");

        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:close-1",
          source: "tempo",
          label: "DeepSeek",
          amountMicro: 1_000,
        });
        yield* ledger.attachChargeExternalId("tempo:close-1", "0xchanA");
        yield* ledger.attachChannelTxUrl(
          "0xchanA",
          "https://explore.testnet.tempo.xyz/tx/0xabc",
          1_000,
          true,
        );
        yield* ledger.settle({
          chargeId: "tempo:close-1",
          heldMicro: 1_000,
          actualMicro: 1_000,
          confirmed: false,
          externalId: "0xchanA",
        });
        const afterLateSettle = yield* ledger.snapshot({ rootThreadId: threadId });
        const closedRow = afterLateSettle.charges.find((c) => c.id === "tempo:close-1");
        expect(closedRow?.heldUsd).toBe(0);
        expect(closedRow?.spentUsd).toBeCloseTo(0.001, 6);
        expect(closedRow?.confirmed).toBe(true);

        // Zero-cost channel close freeing a stranded hold MUST wake waiting monthly allowance reservations.
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:big-hold",
          source: "tempo",
          label: "DeepSeek hold",
          amountMicro: 1_500_000,
        });
        yield* ledger.attachChargeExternalId("tempo:big-hold", "0xzeroWake");
        const waitingFiber = yield* Effect.forkChild(
          ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "tempo:waiter-after-zero",
            source: "tempo",
            label: "DeepSeek waiter",
            amountMicro: 1_000_000,
            isToolCall: false,
          }),
        );
        yield* Effect.yieldNow;
        yield* ledger.attachChannelTxUrl(
          "0xzeroWake",
          "https://explore.testnet.tempo.xyz/tx/0xzero",
          0,
          true,
        );
        const waiterRes = yield* Fiber.join(waitingFiber);
        expect(waiterRes.remainingAfterMicro).toBeGreaterThanOrEqual(0);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 2 }))),
  );

  it.effect(
    "preserves observed sibling costs and keeps all multi-unresolved splits estimated across positive, negative, zero-delta, and replayed closes",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const threadId = ThreadId.make("thread:unified-reconciliation");

        // 1. Single unresolved hold + single observed sibling (positive residual -> unresolved hold absorbs it).
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:attr-A",
          source: "tempo",
          label: "DeepSeek A",
          amountMicro: 1_000,
        });
        yield* ledger.attachChargeExternalId("tempo:attr-A", "0xattrChan");
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:attr-B",
          source: "tempo",
          label: "DeepSeek B",
          amountMicro: 2_000,
        });
        yield* ledger.settle({
          chargeId: "tempo:attr-B",
          heldMicro: 2_000,
          actualMicro: 2_000,
          confirmed: false,
          externalId: "0xattrChan",
        });
        yield* ledger.attachChannelTxUrl(
          "0xattrChan",
          "https://explore.testnet.tempo.xyz/tx/0xattr",
          3_000,
          true,
        );
        const attrSnap = yield* ledger.snapshot({ rootThreadId: threadId });
        expect(attrSnap.charges.find((c) => c.id === "tempo:attr-A")?.spentUsd).toBeCloseTo(
          0.001,
          6,
        );
        expect(attrSnap.charges.find((c) => c.id === "tempo:attr-A")?.confirmed).toBe(true);
        expect(attrSnap.charges.find((c) => c.id === "tempo:attr-B")?.spentUsd).toBeCloseTo(
          0.002,
          6,
        );
        expect(attrSnap.charges.find((c) => c.id === "tempo:attr-B")?.confirmed).toBe(true);

        // 2. Single uncertain cancelled row + single observed sibling (negative delta -> cancelled absorbs it).
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:neg-cancelled",
          source: "tempo",
          label: "DeepSeek cancelled",
          amountMicro: 9_760,
        });
        yield* ledger.settle({
          chargeId: "tempo:neg-cancelled",
          heldMicro: 9_760,
          actualMicro: 9_760,
          confirmed: false,
          uncertain: true,
          externalId: "0xnegChan",
        });
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:neg-completed",
          source: "tempo",
          label: "DeepSeek completed",
          amountMicro: 42_000,
        });
        yield* ledger.settle({
          chargeId: "tempo:neg-completed",
          heldMicro: 42_000,
          actualMicro: 42_000,
          confirmed: false,
          externalId: "0xnegChan",
        });
        yield* ledger.attachChannelTxUrl(
          "0xnegChan",
          "https://explore.testnet.tempo.xyz/tx/0xneg",
          42_000,
          true,
        );
        const negSnap = yield* ledger.snapshot({ rootThreadId: threadId });
        expect(negSnap.charges.find((c) => c.id === "tempo:neg-completed")?.spentUsd).toBeCloseTo(
          0.042,
          6,
        );
        expect(negSnap.charges.find((c) => c.id === "tempo:neg-completed")?.confirmed).toBe(true);
        expect(negSnap.charges.find((c) => c.id === "tempo:neg-cancelled")).toBeUndefined();

        // 3. Positive delta with 1 observed + 1 uncertain row (no holds) -> uncertain row absorbs delta, observed untouched.
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:pos-uncertain",
          source: "tempo",
          label: "uncertain",
          amountMicro: 2_000,
        });
        yield* ledger.settle({
          chargeId: "tempo:pos-uncertain",
          heldMicro: 2_000,
          actualMicro: 2_000,
          confirmed: false,
          uncertain: true,
          externalId: "0xposChan",
        });
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:pos-observed",
          source: "tempo",
          label: "observed",
          amountMicro: 5_000,
        });
        yield* ledger.settle({
          chargeId: "tempo:pos-observed",
          heldMicro: 5_000,
          actualMicro: 5_000,
          confirmed: false,
          externalId: "0xposChan",
        });
        yield* ledger.attachChannelTxUrl(
          "0xposChan",
          "https://explore.testnet.tempo.xyz/tx/0xpos",
          8_000,
          true,
        );
        const posSnap = yield* ledger.snapshot({ rootThreadId: threadId });
        expect(posSnap.charges.find((c) => c.id === "tempo:pos-observed")?.spentUsd).toBeCloseTo(
          0.005,
          6,
        );
        expect(posSnap.charges.find((c) => c.id === "tempo:pos-uncertain")?.spentUsd).toBeCloseTo(
          0.003,
          6,
        );

        // 4. Mixed 80k uncertain ceiling + 50k unresolved hold reconciled to 90k -> BOTH stay estimated across replays.
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:mix-uncertain",
          source: "tempo",
          label: "mix-uncertain",
          amountMicro: 80_000,
        });
        yield* ledger.settle({
          chargeId: "tempo:mix-uncertain",
          heldMicro: 80_000,
          actualMicro: 80_000,
          confirmed: false,
          uncertain: true,
          externalId: "0xmixChan",
        });
        yield* ledger.reserve({
          rootThreadId: threadId,
          threadId,
          chargeId: "tempo:mix-held",
          source: "tempo",
          label: "mix-held",
          amountMicro: 50_000,
        });
        yield* ledger.attachChargeExternalId("tempo:mix-held", "0xmixChan");
        yield* ledger.attachChannelTxUrl(
          "0xmixChan",
          "https://explore.testnet.tempo.xyz/tx/0xmix",
          90_000,
          true,
        );
        // Replay identical close -> MUST stay estimated!
        yield* ledger.attachChannelTxUrl(
          "0xmixChan",
          "https://explore.testnet.tempo.xyz/tx/0xmix",
          90_000,
          true,
        );
        const mixSnap = yield* ledger.snapshot({ rootThreadId: threadId });
        const mixUncertain = mixSnap.charges.find((c) => c.id === "tempo:mix-uncertain");
        const mixHeld = mixSnap.charges.find((c) => c.id === "tempo:mix-held");
        expect(mixUncertain?.confirmed).toBe(false);
        expect(mixUncertain?.estimated).toBe(true);
        expect(mixHeld?.confirmed).toBe(false);
        expect(mixHeld?.estimated).toBe(true);

        // 5. Two unresolved holds reconciled to 3k + replayed close -> stay estimated.
        for (const id of ["tempo:ambig-1", "tempo:ambig-2"]) {
          yield* ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: id,
            source: "tempo",
            label: id,
            amountMicro: 10_000,
          });
          yield* ledger.attachChargeExternalId(id, "0xambigChan");
        }
        yield* ledger.attachChannelTxUrl(
          "0xambigChan",
          "https://explore.testnet.tempo.xyz/tx/0xambig",
          3_000,
          true,
        );
        yield* ledger.attachChannelTxUrl(
          "0xambigChan",
          "https://explore.testnet.tempo.xyz/tx/0xambig",
          3_000,
          true,
        );
        const ambigSnap = yield* ledger.snapshot({ rootThreadId: threadId });
        const ambigRows = ambigSnap.charges.filter((c) => c.id.startsWith("tempo:ambig-"));
        expect(ambigRows.length).toBeGreaterThanOrEqual(1);
        expect(ambigRows.every((r) => !r.confirmed && r.estimated === true)).toBe(true);
      }).pipe(Effect.provide(makeTestLayer({ monthlySpendAllowanceUsd: 2 }))),
  );

  it.effect(
    "tracks boostBlockedRunId on boost_only denials and clears it on activateRunBoost or Included only",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const rootThreadId = ThreadId.make("thread:boost-blocked");
        const err = yield* Effect.flip(
          ledger.reserve({
            rootThreadId,
            threadId: rootThreadId,
            runId: "run-blocked-1",
            chargeId: "mercator:blocked-1",
            source: "mercator",
            label: "Exa search",
            amountMicro: 10_000,
            isToolCall: true,
          }),
        );
        expect(err._tag).toBe("SpendDeniedError");
        const blockedSnap = yield* ledger.snapshot({ rootThreadId });
        expect(blockedSnap.boostBlockedRunId).toBe("run-blocked-1");

        // Activating Boost on a retry clears boostBlockedRunId immediately.
        expect(yield* ledger.activateRunBoost(rootThreadId, "run-retry-2")).toBe(true);
        const clearedSnap = yield* ledger.snapshot({ rootThreadId });
        expect(clearedSnap.boostBlockedRunId).toBeUndefined();

        // Toggling Included only also clears any pending boostBlockedRunId.
        yield* Effect.flip(
          ledger.reserve({
            rootThreadId,
            threadId: rootThreadId,
            runId: "run-blocked-3",
            chargeId: "mercator:blocked-3",
            source: "mercator",
            label: "Exa search",
            amountMicro: 10_000,
            isToolCall: true,
          }),
        );
        expect((yield* ledger.snapshot({ rootThreadId })).boostBlockedRunId).toBe("run-blocked-3");
        yield* ledger.setThreadIncludedOnly(rootThreadId, true);
        expect((yield* ledger.snapshot({ rootThreadId })).boostBlockedRunId).toBeUndefined();
      }).pipe(
        Effect.provide(
          makeTestLayer({ monthlySpendAllowanceUsd: 20, spendApprovalMode: "boost_only" }),
        ),
      ),
  );
});
