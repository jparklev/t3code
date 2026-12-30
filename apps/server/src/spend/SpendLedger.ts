import { IsoDateTime, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  SpendApprovalMode,
  SpendCharge,
  SpendSnapshot,
  SpendSource,
  SpendTempoPendingConnect,
  SpendThreadBudget,
  SpendWalletBalance,
} from "@t3tools/contracts/spend";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import { ServerSettingsService } from "../serverSettings.ts";

const MICRO_USD = 1_000_000;
const INCLUDED_ONLY_PREFIX = "thread-included-only:";
const THREAD_ASK_ALLOWED_PREFIX = "thread-ask-allowed:";
const THREAD_UNUSUAL_ALLOWED_PREFIX = "thread-unusual-allowed:";
const ANTI_BYPASS_SUFFIX = " Do not retry through REST, a CLI, or a local wallet.";

export function usdToMicro(usd: number): number {
  if (!Number.isFinite(usd) || usd <= 0) return 0;
  return Math.round(usd * MICRO_USD);
}

export function microToUsd(micro: number): number {
  return Math.round(micro) / MICRO_USD;
}

export function unusualThreadThresholdMicro(monthlyAllowanceMicro: number): number {
  if (monthlyAllowanceMicro <= 0) return 0;
  return Math.floor(monthlyAllowanceMicro / 4);
}

function monthWindow(now: DateTime.Utc): {
  readonly monthKey: string;
  readonly monthResetsAt: IsoDateTime;
} {
  const parts = DateTime.toPartsUtc(now);
  const yyyy = String(parts.year).padStart(4, "0");
  const mm = String(parts.month).padStart(2, "0");
  const nextYear = parts.month === 12 ? parts.year + 1 : parts.year;
  const nextMonth = parts.month === 12 ? 1 : parts.month + 1;
  const nextYyyy = String(nextYear).padStart(4, "0");
  const nextMm = String(nextMonth).padStart(2, "0");
  return {
    monthKey: `${yyyy}-${mm}`,
    monthResetsAt: IsoDateTime.make(`${nextYyyy}-${nextMm}-01T00:00:00.000Z`),
  };
}

class SpendDeniedError extends Schema.TaggedError<SpendDeniedError>()("SpendDeniedError", {
  message: Schema.String,
}) {}

class SpendPausedError extends Schema.TaggedError<SpendPausedError>()("SpendPausedError", {
  message: Schema.String,
}) {}

export class SpendLedgerError extends Schema.TaggedError<SpendLedgerError>()("SpendLedgerError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

const isSpendLedgerError = Schema.is(SpendLedgerError);

export type SpendShortfallKind =
  | "ask_thread"
  | "unusual_thread"
  | "monthly_allowance_reached"
  | "refresh_key";

export type ThreadConsentKind = "ask" | "unusual";

export interface SpendShortfall {
  readonly kind: SpendShortfallKind;
  readonly rootThreadId: ThreadId;
  readonly threadId: ThreadId;
  readonly providerTurnId?: string;
  readonly source: SpendSource;
  readonly label: string;
  readonly reason?: string;
  readonly neededMicro: number;
  readonly threadSpentMicro: number;
  readonly monthlyUsedMicro: number;
  readonly monthlyAllowanceMicro: number;
  /** Completes when the waiting call is interrupted, paused, or resolved elsewhere. */
  readonly cancelled: Effect.Effect<void>;
}

export interface SpendReserveInput {
  readonly rootThreadId: ThreadId;
  readonly threadId: ThreadId;
  /** Origin root run ID for exact run-scoped Boost checks (never thread-wide). */
  readonly runId?: string;
  readonly providerTurnId?: string;
  readonly chargeId: string;
  readonly source: SpendSource;
  readonly label: string;
  readonly reason?: string;
  readonly amountMicro: number;
  /** True for paid tool calls (Mercator, t3_run_model); false for direct paid-model inference. */
  readonly isToolCall?: boolean;
  /** When true, retrying an already-charged chargeId skips double reservation. */
  readonly idempotent?: boolean;
}

export interface SpendReserveResult {
  readonly rootThreadId: ThreadId;
  readonly remainingAfterMicro: number;
  readonly alreadyCharged?: boolean;
}

export interface SpendSettleInput {
  readonly chargeId: string;
  readonly heldMicro: number;
  readonly actualMicro: number;
  readonly confirmed: boolean;
  /** Marks an unconfirmable ceiling estimate (e.g. interrupted without generation ID) so it never stays "Settling" forever. */
  readonly estimated?: boolean;
  /** Marks a settling charge whose amount is a conservative ceiling (e.g. cancelled stream) rather than observed usage. */
  readonly uncertain?: boolean;
  readonly url?: string;
  readonly externalId?: string;
  readonly inputTokens?: number;
  readonly outputTokens?: number;
  /** Optional channel-store recovery metadata written atomically in the same transaction. */
  readonly pendingRecovery?: { readonly key: string; readonly value: string };
}

export interface SpendObservedInput {
  readonly rootThreadId: ThreadId;
  readonly threadId: ThreadId;
  readonly providerTurnId?: string;
  readonly chargeId: string;
  readonly source: SpendSource;
  readonly label: string;
  readonly reason?: string;
  readonly spentMicro: number;
  readonly inputTokens?: number;
  readonly outputTokens?: number;
  readonly confirmed: boolean;
  readonly url?: string;
  readonly externalId?: string;
}

export interface SpendChannelStore {
  readonly get: (key: string) => Effect.Effect<string | null, SpendLedgerError>;
  readonly set: (key: string, value: string) => Effect.Effect<void, SpendLedgerError>;
  readonly delete: (key: string) => Effect.Effect<void, SpendLedgerError>;
  readonly list: () => Effect.Effect<
    ReadonlyArray<{ readonly key: string; readonly value: string }>,
    SpendLedgerError
  >;
}

export interface SpendLedgerSnapshotEnricher {
  readonly threadTitles?: ReadonlyMap<ThreadId, string>;
  readonly extraBalances?: ReadonlyArray<SpendWalletBalance>;
  readonly tempoWalletConnected?: boolean;
  readonly pendingTempoConnect?: SpendTempoPendingConnect;
  readonly lastConnectError?: string;
  readonly unsettledChannelCount?: number;
  readonly currentRootThreadId?: ThreadId;
}

export interface SpendLedgerShape {
  readonly reserve: (
    input: SpendReserveInput,
  ) => Effect.Effect<SpendReserveResult, SpendDeniedError | SpendPausedError | SpendLedgerError>;
  readonly increaseHold: (chargeId: string, deltaMicro: number) => Effect.Effect<boolean>;
  readonly settle: (input: SpendSettleInput) => Effect.Effect<void>;
  readonly attachChargeExternalId: (
    chargeId: string,
    externalId: string,
  ) => Effect.Effect<void, SpendLedgerError>;
  readonly reconcileByExternalId: (input: {
    readonly externalId?: string;
    readonly chargeId?: string;
    readonly actualMicro: number;
    readonly confirmed: boolean;
    readonly url?: string;
  }) => Effect.Effect<boolean, SpendLedgerError>;
  readonly recordObserved: (input: SpendObservedInput) => Effect.Effect<void>;
  readonly attachChannelTxUrl: (
    externalId: string,
    url: string | undefined,
    reconciledSpentMicro?: number,
    confirmed?: boolean,
    estimated?: boolean,
  ) => Effect.Effect<void, SpendLedgerError>;
  readonly allowThread: (
    rootThreadId: ThreadId,
    consent?: ThreadConsentKind,
  ) => Effect.Effect<void, SpendLedgerError>;
  readonly setThreadIncludedOnly: (
    rootThreadId: ThreadId,
    includedOnly: boolean,
  ) => Effect.Effect<void, SpendLedgerError>;
  readonly isThreadIncludedOnly: (rootThreadId: ThreadId) => Effect.Effect<boolean>;
  readonly activateRunBoost: (rootThreadId: ThreadId, runId: string) => Effect.Effect<boolean>;
  readonly canSuggestBoost: (rootThreadId: ThreadId, runId: string) => Effect.Effect<boolean>;
  readonly clearRunBoost: (rootThreadId: ThreadId, runId?: string) => Effect.Effect<void>;
  readonly isRunBoosted: (
    rootThreadId: ThreadId,
    runId: string | undefined,
  ) => Effect.Effect<boolean>;
  readonly canDispatchPaidCall: (input: {
    readonly rootThreadId: ThreadId;
    readonly runId?: string;
    readonly isToolCall?: boolean;
  }) => Effect.Effect<boolean>;
  readonly planToolDenial: (input: {
    readonly rootThreadId: ThreadId;
    readonly runId?: string;
  }) => Effect.Effect<string | null>;
  readonly setPendingBoostHint: (
    rootThreadId: ThreadId,
    hint: { readonly prompt: string; readonly guidance: string } | null,
  ) => Effect.Effect<void>;
  readonly consumePendingBoostHint: (
    rootThreadId: ThreadId,
    userText: string,
  ) => Effect.Effect<string | undefined>;
  readonly awaitKeyReauthorization: (input: {
    readonly rootThreadId: ThreadId;
    readonly threadId: ThreadId;
    readonly providerTurnId?: string;
    readonly label: string;
    readonly neededMicro: number;
  }) => Effect.Effect<void, SpendDeniedError | SpendPausedError>;
  readonly completeKeyReauthorization: (rootThreadId: ThreadId) => Effect.Effect<void>;
  readonly deny: (rootThreadId: ThreadId, reason?: string) => Effect.Effect<void>;
  readonly remainingMicro: (rootThreadId: ThreadId) => Effect.Effect<number>;
  readonly hasGatewayChargeForTurn: (providerTurnId: string) => Effect.Effect<boolean>;
  readonly activeHeldThreads: () => Effect.Effect<ReadonlyArray<ThreadId>>;
  readonly isPaused: () => Effect.Effect<boolean>;
  readonly notifyPauseChanged: (paused: boolean) => Effect.Effect<void>;
  readonly notifyAllowanceChanged: () => Effect.Effect<void>;
  readonly notifyThreadStopped: (rootThreadId: ThreadId) => Effect.Effect<void>;
  readonly notifyWalletDisconnected: () => Effect.Effect<void>;
  readonly notifyChanged: () => Effect.Effect<void>;
  readonly snapshot: (input?: {
    readonly rootThreadId?: ThreadId;
    readonly enricher?: SpendLedgerSnapshotEnricher;
  }) => Effect.Effect<SpendSnapshot>;
  readonly changes: Stream.Stream<void>;
  readonly shortfalls: Stream.Stream<SpendShortfall>;
  readonly channelStore: SpendChannelStore;
  readonly onPauseOrRevoke: (
    handler: (target: ThreadId | "all") => Effect.Effect<void, SpendLedgerError>,
  ) => Effect.Effect<() => void>;
}

export class SpendLedger extends Context.Service<SpendLedger, SpendLedgerShape>()(
  "t3/spend/SpendLedger",
) {}

interface ThreadUsageRow {
  readonly root_thread_id: string;
  readonly held_micro: number;
  readonly spent_micro: number;
  readonly active_holds: number;
}

interface ChargeRow {
  readonly id: string;
  readonly root_thread_id: string;
  readonly thread_id: string;
  readonly provider_turn_id: string | null;
  readonly source: string;
  readonly label: string;
  readonly reason: string | null;
  readonly held_micro: number;
  readonly spent_micro: number;
  readonly input_tokens: number | null;
  readonly output_tokens: number | null;
  readonly confirmed: number;
  readonly url: string | null;
  readonly created_at: string;
  readonly updated_at: string;
}

type WaitSignal =
  | { readonly kind: "retry" }
  | { readonly kind: "denied"; readonly reason: string }
  | { readonly kind: "paused" };

interface WaiterEntry {
  readonly deferred: Deferred.Deferred<WaitSignal>;
  readonly kind: SpendShortfallKind;
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const settingsService = yield* ServerSettingsService;
  const changesPubSub = yield* PubSub.unbounded<void>();
  const shortfallsPubSub = yield* PubSub.unbounded<SpendShortfall>();

  const waiters = new Map<ThreadId, Set<WaiterEntry>>();
  const shortfallCancelKey = (rootThreadId: ThreadId, kind: SpendShortfallKind) =>
    `${rootThreadId}:${kind}`;
  const activeShortfallCancels = new Map<
    string,
    {
      readonly rootThreadId: ThreadId;
      readonly kind: SpendShortfallKind;
      readonly cancel: Deferred.Deferred<void>;
    }
  >();
  const pauseRevokeHandlers = new Set<
    (target: ThreadId | "all") => Effect.Effect<void, SpendLedgerError>
  >();
  const activeBoostRuns = new Map<ThreadId, Set<string>>();
  const paidToolRuns = new Set<string>();
  const boostBlockedRuns = new Map<ThreadId, string>();
  const pendingBoostHints = new Map<
    ThreadId,
    { readonly prompt: string; readonly guidance: string }
  >();

  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
  const currentMonth = Effect.map(DateTime.now, monthWindow);

  // Convert interrupted pre-crash holds into spend (settling if external_id exists, else estimated)
  // and normalize any terminal ID-less unconfirmed rows so nothing is left in "Settling" forever.
  yield* Effect.gen(function* () {
    const now = yield* nowIso;
    const month = yield* currentMonth;
    yield* sql`
      UPDATE spend_ledger
      SET spent_micro = spent_micro + held_micro,
          held_micro = 0,
          accounting_month = ${month.monthKey},
          confirmed = CASE WHEN external_id IS NULL THEN 2 ELSE 3 END,
          updated_at = ${now}
      WHERE held_micro > 0
    `;
    yield* sql`
      UPDATE spend_ledger
      SET confirmed = 2,
          updated_at = ${now}
      WHERE held_micro = 0
        AND confirmed IN (0, 3)
        AND (external_id IS NULL OR source = 'mercator')
    `;
  }).pipe(Effect.ignore);

  const cancelShortfallCard = Effect.fnUntraced(function* (
    rootThreadId: ThreadId,
    filter?: (kind: SpendShortfallKind) => boolean,
  ) {
    for (const [key, entry] of activeShortfallCancels.entries()) {
      if (entry.rootThreadId !== rootThreadId) continue;
      if (!filter || filter(entry.kind)) {
        activeShortfallCancels.delete(key);
        yield* Deferred.succeed(entry.cancel, undefined);
      }
    }
  });

  const cancelAllShortfallCards = Effect.fnUntraced(function* (
    filter?: (kind: SpendShortfallKind) => boolean,
  ) {
    for (const [key, entry] of activeShortfallCancels.entries()) {
      if (!filter || filter(entry.kind)) {
        activeShortfallCancels.delete(key);
        yield* Deferred.succeed(entry.cancel, undefined);
      }
    }
  });

  const wakeWaiters = Effect.fnUntraced(function* (
    rootThreadId: ThreadId,
    signal: WaitSignal,
    filter?: (kind: SpendShortfallKind) => boolean,
  ) {
    yield* cancelShortfallCard(rootThreadId, filter);
    const set = waiters.get(rootThreadId);
    if (!set || set.size === 0) return;
    const matched: Array<WaiterEntry> = [];
    for (const entry of set) {
      if (!filter || filter(entry.kind)) {
        matched.push(entry);
      }
    }
    for (const entry of matched) {
      set.delete(entry);
      yield* Deferred.succeed(entry.deferred, signal);
    }
    if (set.size === 0) {
      waiters.delete(rootThreadId);
    }
  });

  const wakeMonthlyAllowanceWaiters = Effect.fnUntraced(function* () {
    const toWake: Array<ThreadId> = [];
    for (const [rootThreadId, set] of waiters.entries()) {
      for (const entry of set) {
        if (entry.kind === "monthly_allowance_reached") {
          toWake.push(rootThreadId);
          break;
        }
      }
    }
    for (const rootThreadId of toWake) {
      yield* wakeWaiters(rootThreadId, { kind: "retry" }, (k) => k === "monthly_allowance_reached");
    }
  });

  const wakeAllWaiters = Effect.fnUntraced(function* (
    signal: WaitSignal,
    filter?: (kind: SpendShortfallKind) => boolean,
  ) {
    yield* cancelAllShortfallCards(filter);
    const threadIds = [...waiters.keys()];
    for (const rootThreadId of threadIds) {
      yield* wakeWaiters(rootThreadId, signal, filter);
    }
  });

  const emitChange = PubSub.publish(changesPubSub, undefined).pipe(Effect.asVoid);

  // Runs every handler so cancellation/abort callbacks always execute, then surfaces the first durability error.
  const runPauseRevokeHandlers = Effect.fnUntraced(function* (target: ThreadId | "all") {
    let firstError: SpendLedgerError | undefined;
    for (const handler of Array.from(pauseRevokeHandlers)) {
      const result = yield* Effect.result(handler(target));
      if (result._tag === "Failure" && firstError === undefined) {
        firstError = result.failure;
      }
    }
    if (firstError !== undefined) {
      return yield* firstError;
    }
  });

  const channelStore: SpendChannelStore = {
    get: Effect.fn("SpendLedger.channelStore.get")(function* (key: string) {
      const rows = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM spend_channels WHERE channel_key = ${key}
      `.pipe(
        Effect.mapError(
          (cause) => new SpendLedgerError({ message: "Failed to read spend policy state.", cause }),
        ),
      );
      return rows[0]?.payload_json ?? null;
    }),
    set: Effect.fn("SpendLedger.channelStore.set")(function* (key: string, value: string) {
      const now = yield* nowIso;
      yield* sql`
        INSERT INTO spend_channels (channel_key, payload_json, updated_at)
        VALUES (${key}, ${value}, ${now})
        ON CONFLICT(channel_key) DO UPDATE SET
          payload_json = excluded.payload_json,
          updated_at = excluded.updated_at
      `.pipe(
        Effect.mapError(
          (cause) => new SpendLedgerError({ message: "Failed to persist spend state.", cause }),
        ),
      );
    }),
    delete: Effect.fn("SpendLedger.channelStore.delete")(function* (key: string) {
      yield* sql`DELETE FROM spend_channels WHERE channel_key = ${key}`.pipe(
        Effect.mapError(
          (cause) => new SpendLedgerError({ message: "Failed to delete spend state.", cause }),
        ),
      );
    }),
    list: Effect.fn("SpendLedger.channelStore.list")(function* () {
      const rows = yield* sql<{ readonly channel_key: string; readonly payload_json: string }>`
        SELECT channel_key, payload_json FROM spend_channels
      `.pipe(
        Effect.mapError(
          (cause) =>
            new SpendLedgerError({ message: "Failed to list persisted spend state.", cause }),
        ),
      );
      return rows.map((row) => ({ key: row.channel_key, value: row.payload_json }));
    }),
  };

  // Fail CLOSED if settings cannot be read so policy failures never bypass limits.
  const readSettings = settingsService.getSettings.pipe(
    Effect.map((settings) => ({
      paused: settings.spendingPaused === true,
      monthlyAllowanceMicro: usdToMicro(settings.monthlySpendAllowanceUsd),
      monthlyAllowanceUsd: settings.monthlySpendAllowanceUsd,
      approvalMode: settings.spendApprovalMode,
    })),
    Effect.orElseSucceed(() => ({
      paused: true,
      monthlyAllowanceMicro: 0,
      monthlyAllowanceUsd: 0,
      approvalMode: "boost_only" as SpendApprovalMode,
    })),
  );

  const isPaused: SpendLedgerShape["isPaused"] = () =>
    readSettings.pipe(Effect.map((s) => s.paused));

  // Fail CLOSED if the policy table cannot be read.
  const isThreadIncludedOnly: SpendLedgerShape["isThreadIncludedOnly"] = (rootThreadId) =>
    channelStore.get(`${INCLUDED_ONLY_PREFIX}${rootThreadId}`).pipe(
      Effect.map((v) => v === "1"),
      Effect.orElseSucceed(() => true),
    );

  const hasThreadConsent = (rootThreadId: ThreadId, kind: ThreadConsentKind, monthKey: string) =>
    channelStore
      .get(
        `${kind === "ask" ? THREAD_ASK_ALLOWED_PREFIX : THREAD_UNUSUAL_ALLOWED_PREFIX}${rootThreadId}:${monthKey}`,
      )
      .pipe(
        Effect.map((v) => v === "1"),
        Effect.orElseSucceed(() => false),
      );

  // Count ALL active holds across ANY month boundary + settled spend attributed to this accounting month.
  const readMonthlyUsage = (monthKey: string) =>
    sql<{ readonly held_micro: number | null; readonly spent_micro: number | null }>`
      SELECT
        COALESCE(SUM(CASE WHEN held_micro > 0 THEN held_micro ELSE 0 END), 0) AS held_micro,
        COALESCE(SUM(CASE WHEN accounting_month = ${monthKey} THEN spent_micro ELSE 0 END), 0) AS spent_micro
      FROM spend_ledger
    `.pipe(
      Effect.map((rows) => ({
        heldMicro: Number(rows[0]?.held_micro ?? 0),
        spentMicro: Number(rows[0]?.spent_micro ?? 0),
      })),
    );

  const readThreadMonthlyUsage = (rootThreadId: ThreadId, monthKey: string) =>
    sql<{ readonly held_micro: number | null; readonly spent_micro: number | null }>`
      SELECT
        COALESCE(SUM(CASE WHEN held_micro > 0 THEN held_micro ELSE 0 END), 0) AS held_micro,
        COALESCE(SUM(CASE WHEN accounting_month = ${monthKey} THEN spent_micro ELSE 0 END), 0) AS spent_micro
      FROM spend_ledger
      WHERE root_thread_id = ${rootThreadId}
    `.pipe(
      Effect.map((rows) => ({
        heldMicro: Number(rows[0]?.held_micro ?? 0),
        spentMicro: Number(rows[0]?.spent_micro ?? 0),
      })),
    );

  const awaitShortfallDecision = Effect.fnUntraced(function* (
    shortfall: Omit<SpendShortfall, "cancelled">,
  ) {
    const deferred = yield* Deferred.make<WaitSignal>();
    const entry: WaiterEntry = { deferred, kind: shortfall.kind };
    const signal = yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        let set = waiters.get(shortfall.rootThreadId);
        if (!set) {
          set = new Set();
          waiters.set(shortfall.rootThreadId, set);
        }
        set.add(entry);
        const cardKey = shortfallCancelKey(shortfall.rootThreadId, shortfall.kind);
        if (!activeShortfallCancels.has(cardKey)) {
          const cancel = yield* Deferred.make<void>();
          activeShortfallCancels.set(cardKey, {
            rootThreadId: shortfall.rootThreadId,
            kind: shortfall.kind,
            cancel,
          });
          yield* PubSub.publish(shortfallsPubSub, {
            ...shortfall,
            cancelled: Deferred.await(cancel),
          });
        }
        return yield* restore(Deferred.await(deferred)).pipe(
          Effect.onInterrupt(() =>
            Effect.gen(function* () {
              const current = waiters.get(shortfall.rootThreadId);
              current?.delete(entry);
              let hasSameKind = false;
              if (current) {
                for (const other of current) {
                  if (other.kind === shortfall.kind) {
                    hasSameKind = true;
                    break;
                  }
                }
              }
              if (!hasSameKind) {
                yield* cancelShortfallCard(
                  shortfall.rootThreadId,
                  (kind) => kind === shortfall.kind,
                );
              }
              if (!current || current.size === 0) {
                waiters.delete(shortfall.rootThreadId);
              }
            }),
          ),
        );
      }),
    );
    if (signal.kind === "paused") {
      return yield* new SpendPausedError({
        message: "Spending is paused. Resume spending in the Wallet to continue.",
      });
    }
    if (signal.kind === "denied") {
      return yield* new SpendDeniedError({ message: signal.reason });
    }
  });

  const isRunBoostedSync = (rootThreadId: ThreadId, runId: string | undefined): boolean => {
    if (!runId) return false;
    return activeBoostRuns.get(rootThreadId)?.has(runId) === true;
  };

  /** Single authoritative policy decision shared across reservation, initial dispatch, and 401 retry. */
  const decideSpendPolicy = Effect.fnUntraced(function* (input: {
    readonly rootThreadId: ThreadId;
    readonly runId?: string;
    readonly isToolCall?: boolean;
  }) {
    const cfg = yield* readSettings;
    const month = yield* currentMonth;
    const includedOnly = yield* isThreadIncludedOnly(input.rootThreadId);
    const askAllowed = yield* hasThreadConsent(input.rootThreadId, "ask", month.monthKey);
    const unusualAllowed = yield* hasThreadConsent(input.rootThreadId, "unusual", month.monthKey);
    const boosted = isRunBoostedSync(input.rootThreadId, input.runId);
    const isToolCall = input.isToolCall !== false;

    if (cfg.paused) {
      return { decision: "paused" as const, cfg, month, unusualAllowed, isToolCall };
    }
    if (includedOnly) {
      return {
        decision: "deny" as const,
        reason: `Paid tools are off for this thread. Continue with default tools.${ANTI_BYPASS_SUFFIX}`,
        cfg,
        month,
        unusualAllowed,
        isToolCall,
      };
    }
    if (cfg.approvalMode === "boost_only" && isToolCall && !boosted) {
      return {
        decision: "deny" as const,
        boostBlocked: true as const,
        reason: `Paid tools require Boost for this message (Boost-only mode). Answer as well as you can with default tools, then close with one short sentence naming what paid API access would add if the user enables Boost.${ANTI_BYPASS_SUFFIX}`,
        cfg,
        month,
        unusualAllowed,
        isToolCall,
      };
    }
    if (cfg.approvalMode === "ask" && !askAllowed && !boosted) {
      return { decision: "ask" as const, cfg, month, unusualAllowed, isToolCall };
    }
    return { decision: "allow" as const, cfg, month, unusualAllowed, isToolCall };
  });

  const canDispatchPaidCall: SpendLedgerShape["canDispatchPaidCall"] = Effect.fn(
    "SpendLedger.canDispatchPaidCall",
  )(function* (input) {
    const outcome = yield* decideSpendPolicy(input);
    return outcome.decision === "allow";
  });

  const planToolDenial: SpendLedgerShape["planToolDenial"] = Effect.fn(
    "SpendLedger.planToolDenial",
  )(function* (input) {
    const outcome = yield* decideSpendPolicy({ ...input, isToolCall: true });
    if (outcome.decision === "paused") {
      return `Spending is paused in T3 Wallet. Answer with default tools only; do not search, quote, or ask to pay.${ANTI_BYPASS_SUFFIX}`;
    }
    if (outcome.decision === "deny") {
      return outcome.reason;
    }
    if (outcome.cfg.monthlyAllowanceMicro <= 0) {
      return `Monthly spend allowance is $0 in T3 Wallet. Answer with default tools only.${ANTI_BYPASS_SUFFIX}`;
    }
    return null;
  });

  const tryAtomicReserve = Effect.fn("SpendLedger.tryAtomicReserve")(function* (
    input: SpendReserveInput,
    amountMicro: number,
  ) {
    const policy = yield* decideSpendPolicy({
      rootThreadId: input.rootThreadId,
      ...(input.runId ? { runId: input.runId } : {}),
      isToolCall: input.isToolCall !== false,
    });
    const { cfg, month, unusualAllowed, isToolCall } = policy;

    if (policy.decision === "paused") {
      return { kind: "paused" as const };
    }
    if (policy.decision === "deny") {
      return {
        kind: "denied" as const,
        reason: policy.reason,
        ...("boostBlocked" in policy && policy.boostBlocked ? { boostBlocked: true as const } : {}),
      };
    }

    return yield* sql.withTransaction(
      Effect.gen(function* () {
        const existing = yield* sql<{
          readonly held_micro: number;
          readonly spent_micro: number;
        }>`
          SELECT held_micro, spent_micro FROM spend_ledger WHERE id = ${input.chargeId}
        `;
        const row = existing[0];
        const monthly = yield* readMonthlyUsage(month.monthKey);
        const monthlyRemaining = Math.max(
          0,
          cfg.monthlyAllowanceMicro - monthly.spentMicro - monthly.heldMicro,
        );
        if (row !== undefined) {
          const hasAmount = Number(row.held_micro) > 0 || Number(row.spent_micro) > 0;
          if (input.idempotent && hasAmount) {
            return {
              kind: "ok" as const,
              remainingAfterMicro: monthlyRemaining,
              alreadyCharged: true as const,
            };
          }
          if (!hasAmount) {
            yield* sql`DELETE FROM spend_ledger WHERE id = ${input.chargeId}`;
          }
        }

        const thread = yield* readThreadMonthlyUsage(input.rootThreadId, month.monthKey);

        // Check monthly allowance BEFORE interactive prompts so exhausted tool calls fail cleanly without blocking.
        if (monthlyRemaining < amountMicro) {
          if (isToolCall) {
            return {
              kind: "denied" as const,
              reason: `Monthly paid allowance ($${cfg.monthlyAllowanceUsd}) reached. Continue with default tools and let the user know.${ANTI_BYPASS_SUFFIX}`,
            };
          }
          return {
            kind: "shortfall" as const,
            shortfallKind: "monthly_allowance_reached" as const,
            monthlyUsedMicro: monthly.spentMicro + monthly.heldMicro,
            monthlyAllowanceMicro: cfg.monthlyAllowanceMicro,
            threadSpentMicro: thread.spentMicro + thread.heldMicro,
          };
        }

        if (policy.decision === "ask") {
          return {
            kind: "shortfall" as const,
            shortfallKind: "ask_thread" as const,
            monthlyUsedMicro: monthly.spentMicro + monthly.heldMicro,
            monthlyAllowanceMicro: cfg.monthlyAllowanceMicro,
            threadSpentMicro: thread.spentMicro + thread.heldMicro,
          };
        }

        const unusualThreshold = unusualThreadThresholdMicro(cfg.monthlyAllowanceMicro);
        const threadTotalAfter = thread.spentMicro + thread.heldMicro + amountMicro;
        if (!unusualAllowed && unusualThreshold > 0 && threadTotalAfter > unusualThreshold) {
          return {
            kind: "shortfall" as const,
            shortfallKind: "unusual_thread" as const,
            monthlyUsedMicro: monthly.spentMicro + monthly.heldMicro,
            monthlyAllowanceMicro: cfg.monthlyAllowanceMicro,
            threadSpentMicro: thread.spentMicro + thread.heldMicro,
          };
        }

        const now = yield* nowIso;
        yield* sql`
          INSERT INTO spend_ledger (
            id, root_thread_id, thread_id, provider_turn_id, source, label, reason,
            accounting_month, held_micro, spent_micro, confirmed, created_at, updated_at
          ) VALUES (
            ${input.chargeId}, ${input.rootThreadId}, ${input.threadId},
            ${input.providerTurnId ?? null}, ${input.source}, ${input.label},
            ${input.reason ?? null}, ${month.monthKey}, ${amountMicro}, 0, 0, ${now}, ${now}
          )
          ON CONFLICT(id) DO UPDATE SET
            held_micro = held_micro + excluded.held_micro,
            accounting_month = excluded.accounting_month,
            label = excluded.label,
            reason = COALESCE(excluded.reason, reason),
            updated_at = excluded.updated_at
        `;

        const monthlyAfter = monthlyRemaining - amountMicro;
        const threadGuardRemaining =
          !unusualAllowed && unusualThreshold > 0
            ? Math.max(0, unusualThreshold - threadTotalAfter)
            : monthlyAfter;

        return {
          kind: "ok" as const,
          remainingAfterMicro: Math.min(monthlyAfter, threadGuardRemaining),
          alreadyCharged: false as const,
        };
      }),
    );
  });

  const reserve: SpendLedgerShape["reserve"] = Effect.fn("SpendLedger.reserve")(function* (input) {
    const amountMicro = Math.max(0, Math.round(input.amountMicro));
    if (amountMicro === 0) {
      const remainingAfterMicro = yield* remainingMicro(input.rootThreadId);
      return { rootThreadId: input.rootThreadId, remainingAfterMicro };
    }

    while (true) {
      const attempt = yield* tryAtomicReserve(input, amountMicro).pipe(
        Effect.tapError((cause) => Effect.logError("SpendLedger.reserve failed", { cause })),
        Effect.mapError(
          (cause) => new SpendLedgerError({ message: "Failed to reserve paid allowance.", cause }),
        ),
      );
      if (attempt.kind === "paused") {
        return yield* new SpendPausedError({
          message: "Spending is paused. Resume spending in the Wallet to continue.",
        });
      }
      if (attempt.kind === "denied") {
        if ("boostBlocked" in attempt && attempt.boostBlocked && input.runId) {
          boostBlockedRuns.set(input.rootThreadId, input.runId);
          yield* emitChange;
        }
        return yield* new SpendDeniedError({ message: attempt.reason });
      }
      if (attempt.kind === "ok") {
        if (input.isToolCall !== false && input.runId) paidToolRuns.add(input.runId);
        if (!attempt.alreadyCharged) yield* emitChange;
        return {
          rootThreadId: input.rootThreadId,
          remainingAfterMicro: attempt.remainingAfterMicro,
          ...(attempt.alreadyCharged ? { alreadyCharged: true } : {}),
        };
      }

      yield* awaitShortfallDecision({
        kind: attempt.shortfallKind,
        rootThreadId: input.rootThreadId,
        threadId: input.threadId,
        ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
        source: input.source,
        label: input.label,
        ...(input.reason ? { reason: input.reason } : {}),
        neededMicro: amountMicro,
        threadSpentMicro: attempt.threadSpentMicro,
        monthlyUsedMicro: attempt.monthlyUsedMicro,
        monthlyAllowanceMicro: attempt.monthlyAllowanceMicro,
      });
    }
  });

  const increaseHold: SpendLedgerShape["increaseHold"] = Effect.fn("SpendLedger.increaseHold")(
    function* (chargeId, rawDeltaMicro) {
      const deltaMicro = Math.max(0, Math.round(rawDeltaMicro));
      if (deltaMicro === 0) return true;
      const cfg = yield* readSettings;
      if (cfg.paused) return false;
      const month = yield* currentMonth;
      const increased = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const rows = yield* sql<{ readonly root_thread_id: string }>`
              SELECT root_thread_id FROM spend_ledger WHERE id = ${chargeId}
            `;
            const rootRaw = rows[0]?.root_thread_id;
            if (!rootRaw) return false;
            const rootThreadId = ThreadId.make(rootRaw);
            if (yield* isThreadIncludedOnly(rootThreadId)) return false;

            const monthly = yield* readMonthlyUsage(month.monthKey);
            if (monthly.spentMicro + monthly.heldMicro + deltaMicro > cfg.monthlyAllowanceMicro) {
              return false;
            }
            const unusualAllowed = yield* hasThreadConsent(rootThreadId, "unusual", month.monthKey);
            const unusualThreshold = unusualThreadThresholdMicro(cfg.monthlyAllowanceMicro);
            if (!unusualAllowed && unusualThreshold > 0) {
              const thread = yield* readThreadMonthlyUsage(rootThreadId, month.monthKey);
              if (thread.spentMicro + thread.heldMicro + deltaMicro > unusualThreshold) {
                return false;
              }
            }

            const now = yield* nowIso;
            yield* sql`
              UPDATE spend_ledger
              SET held_micro = held_micro + ${deltaMicro},
                  accounting_month = ${month.monthKey},
                  updated_at = ${now}
              WHERE id = ${chargeId}
            `;
            return true;
          }),
        )
        .pipe(Effect.orElseSucceed(() => false));
      if (increased) yield* emitChange;
      return increased;
    },
  );

  const settle: SpendLedgerShape["settle"] = Effect.fn("SpendLedger.settle")(function* (input) {
    const heldMicro = Math.max(0, Math.round(input.heldMicro));
    const actualMicro = Math.max(0, Math.round(input.actualMicro));
    const now = yield* nowIso;
    const month = yield* currentMonth;
    const isConfirmed = input.confirmed ? 1 : 0;
    const isExplicitEstimated = !input.confirmed && input.estimated ? 1 : 0;
    const isUncertainSettling = !input.confirmed && !input.estimated && input.uncertain ? 1 : 0;
    const hasPendingRecovery = input.pendingRecovery !== undefined ? 1 : 0;
    const rows = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          // Single structural accounting invariant:
          // 0 = settling (observed usage), 1 = confirmed, 2 = estimated, 3 = settling (conservative ceiling).
          const updated = yield* sql<{ readonly root_thread_id: string }>`
            UPDATE spend_ledger
            SET held_micro = MAX(0, held_micro - ${heldMicro}),
                spent_micro = spent_micro + ${actualMicro},
                accounting_month = ${month.monthKey},
                input_tokens = COALESCE(${input.inputTokens ?? null}, input_tokens),
                output_tokens = COALESCE(${input.outputTokens ?? null}, output_tokens),
                confirmed = CASE
                  WHEN ${isConfirmed} = 1 THEN 1
                  WHEN ${isExplicitEstimated} = 1 THEN 2
                  WHEN COALESCE(${input.externalId ?? null}, external_id) IS NULL
                    AND ${hasPendingRecovery} = 0 THEN 2
                  WHEN ${isUncertainSettling} = 1 THEN 3
                  ELSE confirmed
                END,
                url = COALESCE(${input.url ?? null}, url),
                external_id = COALESCE(${input.externalId ?? null}, external_id),
                updated_at = ${now}
            WHERE id = ${input.chargeId}
              AND (held_micro > 0 OR confirmed IN (0, 3))
            RETURNING root_thread_id
          `;
          if (updated.length > 0 && input.pendingRecovery !== undefined) {
            yield* sql`
              INSERT INTO spend_channels (channel_key, payload_json, updated_at)
              VALUES (${input.pendingRecovery.key}, ${input.pendingRecovery.value}, ${now})
              ON CONFLICT(channel_key) DO UPDATE SET
                payload_json = excluded.payload_json,
                updated_at = excluded.updated_at
            `;
          }
          return updated;
        }),
      )
      .pipe(
        Effect.catch((cause) =>
          Effect.logWarning("spend ledger settle failed", { chargeId: input.chargeId, cause }).pipe(
            Effect.as([] as ReadonlyArray<{ readonly root_thread_id: string }>),
          ),
        ),
      );
    const rootRaw = rows[0]?.root_thread_id;
    if (rootRaw && heldMicro > actualMicro) {
      // Never wake a refresh_key waiter from an unrelated settle!
      yield* wakeWaiters(
        ThreadId.make(rootRaw),
        { kind: "retry" },
        (kind) => kind !== "refresh_key",
      );
      yield* wakeMonthlyAllowanceWaiters();
    }
    yield* emitChange;
  });

  const attachChargeExternalId: SpendLedgerShape["attachChargeExternalId"] = Effect.fn(
    "SpendLedger.attachChargeExternalId",
  )(function* (chargeId, externalId) {
    const now = yield* nowIso;
    const rows = yield* sql<{ readonly id: string }>`
      UPDATE spend_ledger
      SET external_id = COALESCE(external_id, ${externalId}),
          updated_at = ${now}
      WHERE id = ${chargeId}
        AND (external_id IS NULL OR external_id = ${externalId})
      RETURNING id
    `.pipe(
      Effect.mapError(
        (cause) =>
          new SpendLedgerError({
            message: "Failed to link spend charge to payment channel.",
            cause,
          }),
      ),
    );
    if (rows.length === 0) {
      return yield* new SpendLedgerError({
        message: `Spend charge ${chargeId} was not found or already linked to a different channel.`,
      });
    }
  });

  const reconcileByExternalId: SpendLedgerShape["reconcileByExternalId"] = Effect.fn(
    "SpendLedger.reconcileByExternalId",
  )(function* (input) {
    if (!input.externalId && !input.chargeId) return false;
    const actualMicro = Math.max(0, Math.round(input.actualMicro));
    const now = yield* nowIso;
    const result = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          let rows: ReadonlyArray<{
            readonly id: string;
            readonly root_thread_id: string;
            readonly held_micro: number;
            readonly spent_micro: number;
          }> = [];
          if (input.externalId) {
            rows = yield* sql<{
              readonly id: string;
              readonly root_thread_id: string;
              readonly held_micro: number;
              readonly spent_micro: number;
            }>`
              SELECT id, root_thread_id, held_micro, spent_micro
              FROM spend_ledger
              WHERE external_id = ${input.externalId}
              ORDER BY updated_at DESC, rowid DESC
              LIMIT 1
            `;
          }
          if (rows.length === 0 && input.chargeId) {
            rows = yield* sql<{
              readonly id: string;
              readonly root_thread_id: string;
              readonly held_micro: number;
              readonly spent_micro: number;
            }>`
              SELECT id, root_thread_id, held_micro, spent_micro
              FROM spend_ledger
              WHERE id = ${input.chargeId}
              LIMIT 1
            `;
          }
          const row = rows[0];
          if (!row) return { updated: false as const };
          const priorTotal = Number(row.held_micro ?? 0) + Number(row.spent_micro ?? 0);
          yield* sql`
            UPDATE spend_ledger
            SET held_micro = 0,
                spent_micro = ${actualMicro},
                confirmed = CASE WHEN ${input.confirmed ? 1 : 0} = 1 THEN 1 ELSE confirmed END,
                url = COALESCE(${input.url ?? null}, url),
                external_id = COALESCE(${input.externalId ?? null}, external_id),
                updated_at = ${now}
            WHERE id = ${row.id}
          `;
          return {
            updated: true as const,
            rootThreadId: ThreadId.make(row.root_thread_id),
            freed: priorTotal > actualMicro,
          };
        }),
      )
      .pipe(
        Effect.mapError(
          (cause) =>
            new SpendLedgerError({ message: "Failed to reconcile charge by external ID.", cause }),
        ),
      );
    if (!result.updated) return false;
    if (result.freed) {
      yield* wakeWaiters(result.rootThreadId, { kind: "retry" }, (kind) => kind !== "refresh_key");
      yield* wakeMonthlyAllowanceWaiters();
    }
    yield* emitChange;
    return true;
  });

  const recordObserved: SpendLedgerShape["recordObserved"] = Effect.fn(
    "SpendLedger.recordObserved",
  )(function* (input) {
    const spentMicro = Math.max(0, Math.round(input.spentMicro));
    if (spentMicro === 0) return;
    const now = yield* nowIso;
    const month = yield* currentMonth;
    const statusVal = input.confirmed ? 1 : input.externalId ? 0 : 2;
    yield* sql`
      INSERT INTO spend_ledger (
        id, root_thread_id, thread_id, provider_turn_id, source, label, reason,
        accounting_month, held_micro, spent_micro, input_tokens, output_tokens,
        confirmed, external_id, url, created_at, updated_at
      ) VALUES (
        ${input.chargeId}, ${input.rootThreadId}, ${input.threadId},
        ${input.providerTurnId ?? null}, ${input.source}, ${input.label},
        ${input.reason ?? null}, ${month.monthKey}, 0, ${spentMicro},
        ${input.inputTokens ?? null}, ${input.outputTokens ?? null},
        ${statusVal}, ${input.externalId ?? null}, ${input.url ?? null},
        ${now}, ${now}
      )
      ON CONFLICT(id) DO UPDATE SET
        spent_micro = MAX(spent_micro, excluded.spent_micro),
        accounting_month = excluded.accounting_month,
        input_tokens = COALESCE(excluded.input_tokens, input_tokens),
        output_tokens = COALESCE(excluded.output_tokens, output_tokens),
        confirmed = CASE WHEN excluded.confirmed = 1 THEN 1 ELSE confirmed END,
        url = COALESCE(excluded.url, url),
        external_id = COALESCE(excluded.external_id, external_id),
        reason = COALESCE(excluded.reason, reason),
        updated_at = excluded.updated_at
    `.pipe(
      Effect.catch((cause) =>
        Effect.logWarning("spend ledger recordObserved failed", {
          chargeId: input.chargeId,
          cause,
        }),
      ),
    );
    yield* emitChange;
  });

  const attachChannelTxUrl: SpendLedgerShape["attachChannelTxUrl"] = Effect.fn(
    "SpendLedger.attachChannelTxUrl",
  )(function* (externalId, url, reconciledSpentMicro, confirmed = true, estimated = false) {
    const now = yield* nowIso;
    const targetStatus = confirmed ? 1 : estimated ? 2 : 0;
    const clearHolds = reconciledSpentMicro !== undefined && reconciledSpentMicro >= 0;
    const txOutcome = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          // Read linked rows BEFORE clearing holds so we preserve per-call provenance and exact exposure release.
          const rows = yield* sql<{
            readonly id: string;
            readonly root_thread_id: string;
            readonly held_micro: number;
            readonly spent_micro: number;
            readonly confirmed: number;
          }>`
            SELECT id, root_thread_id, held_micro, spent_micro, confirmed
            FROM spend_ledger
            WHERE external_id = ${externalId}
            ORDER BY updated_at DESC, rowid DESC
          `;
          if (clearHolds && reconciledSpentMicro > 0 && rows.length === 0) {
            return yield* new SpendLedgerError({
              message: `No linked spend charges found for channel ${externalId}.`,
            });
          }

          const priorExposure = rows.reduce(
            (sum, row) =>
              sum +
              Math.max(0, Number(row.held_micro ?? 0)) +
              Math.max(0, Number(row.spent_micro ?? 0)),
            0,
          );
          const recordedSpent = rows.reduce(
            (sum, row) => sum + Math.max(0, Number(row.spent_micro ?? 0)),
            0,
          );
          const rootThreadIds = Array.from(
            new Set(rows.map((row) => ThreadId.make(row.root_thread_id))),
          );

          if (!clearHolds) {
            yield* sql`
              UPDATE spend_ledger
              SET confirmed = CASE
                    WHEN confirmed = 2 THEN 2
                    WHEN ${targetStatus} > 0 THEN ${targetStatus}
                    ELSE confirmed
                  END,
                  url = COALESCE(${url ?? null}, url),
                  updated_at = ${now}
              WHERE external_id = ${externalId}
            `;
            return { freed: false, rootThreadIds };
          }

          // Single unified unresolved classification across positive, negative, and zero-delta closes:
          // any held, estimated (2), or uncertain-ceiling (3) row lacks an observed per-call amount.
          const isUnresolved = (row: (typeof rows)[number]) =>
            Number(row.held_micro ?? 0) > 0 || row.confirmed === 2 || row.confirmed === 3;
          const unresolvedRows = rows.filter(isUnresolved);
          const observedRows = rows.filter((row) => !isUnresolved(row));
          const ambiguousUnresolved = unresolvedRows.length > 1;

          const nextSpent = new Map<string, number>(
            rows.map((row) => [row.id, Math.max(0, Number(row.spent_micro ?? 0))]),
          );
          const targetSpent = Math.round(reconciledSpentMicro);
          const delta = targetSpent - recordedSpent;

          if (delta > 0 && rows.length > 0) {
            // Allocate positive residual to unresolved rows first (held rows up to their hold capacity,
            // then uncertain rows), preserving observed sibling costs.
            let remaining = delta;
            if (unresolvedRows.length === 1) {
              const only = unresolvedRows[0]!;
              nextSpent.set(only.id, (nextSpent.get(only.id) ?? 0) + remaining);
              remaining = 0;
            } else if (unresolvedRows.length > 1) {
              for (const row of unresolvedRows) {
                if (remaining <= 0) break;
                const cap = Math.max(0, Number(row.held_micro ?? 0));
                if (cap <= 0) continue;
                const share = Math.min(cap, remaining);
                remaining -= share;
                nextSpent.set(row.id, (nextSpent.get(row.id) ?? 0) + share);
              }
            }
            if (remaining > 0) {
              const target = unresolvedRows[0] ?? rows[0]!;
              nextSpent.set(target.id, (nextSpent.get(target.id) ?? 0) + remaining);
            }
          } else if (delta < 0) {
            // Reduce unresolved rows FIRST (largest spent first), preserving observed sibling costs.
            const orderedForReduction = [
              ...unresolvedRows.toSorted(
                (a, b) => Number(b.spent_micro ?? 0) - Number(a.spent_micro ?? 0),
              ),
              ...observedRows.toSorted(
                (a, b) => Number(b.spent_micro ?? 0) - Number(a.spent_micro ?? 0),
              ),
            ];
            let toSubtract = -delta;
            for (const row of orderedForReduction) {
              if (toSubtract <= 0) break;
              const current = nextSpent.get(row.id) ?? 0;
              if (current <= 0) continue;
              const reduction = Math.min(current, toSubtract);
              toSubtract -= reduction;
              nextSpent.set(row.id, current - reduction);
            }
          }

          for (const row of rows) {
            const finalSpent = nextSpent.get(row.id) ?? 0;
            // Preserve prior Est. (2) across replays, and keep ALL unresolved rows Est. (2) whenever
            // multiple unresolved rows share a channel (even on delta === 0 or positive delta).
            const finalConfirmed =
              row.confirmed === 2
                ? 2
                : targetStatus === 1 && ambiguousUnresolved && isUnresolved(row)
                  ? 2
                  : targetStatus > 0
                    ? targetStatus
                    : row.confirmed;
            yield* sql`
              UPDATE spend_ledger
              SET held_micro = 0,
                  spent_micro = ${finalSpent},
                  confirmed = ${finalConfirmed},
                  url = COALESCE(${url ?? null}, url),
                  updated_at = ${now}
              WHERE id = ${row.id}
            `;
          }

          return { freed: priorExposure > targetSpent, rootThreadIds };
        }),
      )
      .pipe(
        Effect.mapError((cause) =>
          isSpendLedgerError(cause)
            ? cause
            : new SpendLedgerError({
                message: "Failed to persist channel settlement receipt.",
                cause,
              }),
        ),
      );
    if (txOutcome.freed) {
      for (const rootThreadId of txOutcome.rootThreadIds) {
        yield* wakeWaiters(rootThreadId, { kind: "retry" }, (kind) => kind !== "refresh_key");
      }
      yield* wakeMonthlyAllowanceWaiters();
    }
    yield* emitChange;
  });

  const allowThread: SpendLedgerShape["allowThread"] = Effect.fn("SpendLedger.allowThread")(
    function* (rootThreadId, consent = "unusual") {
      const month = yield* currentMonth;
      const prefix = consent === "ask" ? THREAD_ASK_ALLOWED_PREFIX : THREAD_UNUSUAL_ALLOWED_PREFIX;
      yield* channelStore.set(`${prefix}${rootThreadId}:${month.monthKey}`, "1");
      yield* wakeWaiters(rootThreadId, { kind: "retry" }, (kind) => kind !== "refresh_key");
      yield* emitChange;
    },
  );

  const setThreadIncludedOnly: SpendLedgerShape["setThreadIncludedOnly"] = Effect.fn(
    "SpendLedger.setThreadIncludedOnly",
  )(function* (rootThreadId, includedOnly) {
    yield* Effect.gen(function* () {
      if (includedOnly) {
        activeBoostRuns.delete(rootThreadId);
        boostBlockedRuns.delete(rootThreadId);
        yield* channelStore.set(`${INCLUDED_ONLY_PREFIX}${rootThreadId}`, "1");
        yield* wakeWaiters(rootThreadId, {
          kind: "denied",
          reason: `Paid tools are off for this thread. Continue with default tools.${ANTI_BYPASS_SUFFIX}`,
        });
        yield* runPauseRevokeHandlers(rootThreadId);
      } else {
        yield* channelStore.delete(`${INCLUDED_ONLY_PREFIX}${rootThreadId}`);
      }
    }).pipe(Effect.ensuring(emitChange));
  });

  const activateRunBoost: SpendLedgerShape["activateRunBoost"] = Effect.fn(
    "SpendLedger.activateRunBoost",
  )(function* (rootThreadId, runId) {
    if (yield* isThreadIncludedOnly(rootThreadId)) return false;
    let runs = activeBoostRuns.get(rootThreadId);
    if (!runs) {
      runs = new Set();
      activeBoostRuns.set(rootThreadId, runs);
    }
    runs.add(runId);
    if (boostBlockedRuns.delete(rootThreadId)) {
      yield* emitChange;
    }
    return true;
  });

  const clearRunBoost: SpendLedgerShape["clearRunBoost"] = (rootThreadId, runId) =>
    Effect.sync(() => {
      if (runId === undefined) {
        activeBoostRuns.delete(rootThreadId);
        return;
      }
      paidToolRuns.delete(runId);
      const runs = activeBoostRuns.get(rootThreadId);
      if (!runs) return;
      runs.delete(runId);
      if (runs.size === 0) activeBoostRuns.delete(rootThreadId);
    });

  const isRunBoosted: SpendLedgerShape["isRunBoosted"] = (rootThreadId, runId) =>
    Effect.sync(() => isRunBoostedSync(rootThreadId, runId));

  const awaitKeyReauthorization: SpendLedgerShape["awaitKeyReauthorization"] = Effect.fn(
    "SpendLedger.awaitKeyReauthorization",
  )(function* (input) {
    const cfg = yield* readSettings;
    if (cfg.paused) {
      return yield* new SpendPausedError({
        message: "Spending is paused. Resume spending in the Wallet to continue.",
      });
    }
    const month = yield* currentMonth;
    const monthly = yield* readMonthlyUsage(month.monthKey).pipe(
      Effect.orElseSucceed(() => ({ heldMicro: 0, spentMicro: 0 })),
    );
    const thread = yield* readThreadMonthlyUsage(input.rootThreadId, month.monthKey).pipe(
      Effect.orElseSucceed(() => ({ heldMicro: 0, spentMicro: 0 })),
    );
    yield* awaitShortfallDecision({
      kind: "refresh_key",
      rootThreadId: input.rootThreadId,
      threadId: input.threadId,
      ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
      source: "tempo",
      label: input.label,
      neededMicro: input.neededMicro,
      threadSpentMicro: thread.spentMicro + thread.heldMicro,
      monthlyUsedMicro: monthly.spentMicro + monthly.heldMicro,
      monthlyAllowanceMicro: cfg.monthlyAllowanceMicro,
    });
  });

  const completeKeyReauthorization: SpendLedgerShape["completeKeyReauthorization"] = Effect.fn(
    "SpendLedger.completeKeyReauthorization",
  )(function* (rootThreadId) {
    yield* wakeWaiters(rootThreadId, { kind: "retry" }, (kind) => kind === "refresh_key");
    yield* emitChange;
  });

  const deny: SpendLedgerShape["deny"] = Effect.fn("SpendLedger.deny")(function* (
    rootThreadId,
    reason = `Paid tool request declined.${ANTI_BYPASS_SUFFIX}`,
  ) {
    yield* wakeWaiters(rootThreadId, { kind: "denied", reason });
    yield* emitChange;
  });

  const remainingMicro: SpendLedgerShape["remainingMicro"] = Effect.fn(
    "SpendLedger.remainingMicro",
  )(
    function* (rootThreadId: ThreadId) {
      if (yield* isThreadIncludedOnly(rootThreadId)) return 0;
      const cfg = yield* readSettings;
      if (cfg.paused) return 0;
      const month = yield* currentMonth;
      const monthly = yield* readMonthlyUsage(month.monthKey);
      const monthlyRemaining = Math.max(
        0,
        cfg.monthlyAllowanceMicro - monthly.spentMicro - monthly.heldMicro,
      );
      const unusualAllowed = yield* hasThreadConsent(rootThreadId, "unusual", month.monthKey);
      const unusualThreshold = unusualThreadThresholdMicro(cfg.monthlyAllowanceMicro);
      if (unusualAllowed || unusualThreshold === 0) return monthlyRemaining;
      const thread = yield* readThreadMonthlyUsage(rootThreadId, month.monthKey);
      const threadRemaining = Math.max(0, unusualThreshold - thread.spentMicro - thread.heldMicro);
      return Math.min(monthlyRemaining, threadRemaining);
    },
    Effect.orElseSucceed(() => 0),
  );

  const hasGatewayChargeForTurn: SpendLedgerShape["hasGatewayChargeForTurn"] = (providerTurnId) =>
    sql<{ readonly cnt: number }>`
      SELECT COUNT(*) AS cnt
      FROM spend_ledger
      WHERE provider_turn_id = ${providerTurnId}
        AND id LIKE 'model:%'
        AND id NOT LIKE 'model:tool:%'
        AND id != ${`model:${providerTurnId}`}
    `.pipe(
      Effect.map((rows) => Number(rows[0]?.cnt ?? 0) > 0),
      Effect.orElseSucceed(() => false),
    );

  const activeHeldThreads: SpendLedgerShape["activeHeldThreads"] = () =>
    sql<{ readonly thread_id: string }>`
      SELECT DISTINCT thread_id
      FROM spend_ledger
      WHERE held_micro > 0
    `.pipe(
      Effect.map((rows) => rows.map((row) => ThreadId.make(row.thread_id))),
      Effect.orElseSucceed(() => []),
    );

  const notifyPauseChanged: SpendLedgerShape["notifyPauseChanged"] = Effect.fn(
    "SpendLedger.notifyPauseChanged",
  )(function* (paused) {
    if (paused) {
      yield* wakeAllWaiters({ kind: "paused" });
      yield* runPauseRevokeHandlers("all").pipe(
        Effect.catch((error) => Effect.logWarning("spend ledger pause handler failed", { error })),
      );
    }
    yield* emitChange;
  });

  const notifyAllowanceChanged: SpendLedgerShape["notifyAllowanceChanged"] = Effect.fn(
    "SpendLedger.notifyAllowanceChanged",
  )(function* () {
    yield* wakeAllWaiters({ kind: "retry" }, (kind) => kind !== "refresh_key");
    yield* emitChange;
  });

  const notifyThreadStopped: SpendLedgerShape["notifyThreadStopped"] = Effect.fn(
    "SpendLedger.notifyThreadStopped",
  )(function* (rootThreadId) {
    activeBoostRuns.delete(rootThreadId);
    yield* wakeWaiters(rootThreadId, {
      kind: "denied",
      reason: "Thread stopped before paid request completed.",
    });
    yield* runPauseRevokeHandlers(rootThreadId).pipe(
      Effect.catch((error) =>
        Effect.logWarning("spend ledger thread-stop handler failed", { rootThreadId, error }),
      ),
    );
    yield* emitChange;
  });

  const notifyWalletDisconnected: SpendLedgerShape["notifyWalletDisconnected"] = Effect.fn(
    "SpendLedger.notifyWalletDisconnected",
  )(function* () {
    yield* runPauseRevokeHandlers("all").pipe(
      Effect.catch((error) =>
        Effect.logWarning("spend ledger disconnect handler failed", { error }),
      ),
    );
    yield* emitChange;
  });

  const notifyChanged: SpendLedgerShape["notifyChanged"] = () => emitChange;

  const snapshot: SpendLedgerShape["snapshot"] = Effect.fn("SpendLedger.snapshot")(
    function* (input) {
      const cfg = yield* readSettings;
      const month = yield* currentMonth;
      const balances = [...(input?.enricher?.extraBalances ?? [])];

      const [monthly, threadRows, storedMeta] = yield* Effect.all([
        readMonthlyUsage(month.monthKey).pipe(
          Effect.orElseSucceed(() => ({ heldMicro: 0, spentMicro: 0 })),
        ),
        (input?.rootThreadId
          ? sql<ThreadUsageRow>`
              SELECT
                root_thread_id,
                COALESCE(SUM(CASE WHEN held_micro > 0 THEN held_micro ELSE 0 END), 0) AS held_micro,
                COALESCE(SUM(CASE WHEN accounting_month = ${month.monthKey} THEN spent_micro ELSE 0 END), 0) AS spent_micro,
                SUM(CASE WHEN held_micro > 0 THEN 1 ELSE 0 END) AS active_holds
              FROM spend_ledger
              WHERE root_thread_id = ${input.rootThreadId}
              GROUP BY root_thread_id
            `
          : sql<ThreadUsageRow>`
              SELECT
                root_thread_id,
                COALESCE(SUM(CASE WHEN held_micro > 0 THEN held_micro ELSE 0 END), 0) AS held_micro,
                COALESCE(SUM(CASE WHEN accounting_month = ${month.monthKey} THEN spent_micro ELSE 0 END), 0) AS spent_micro,
                SUM(CASE WHEN held_micro > 0 THEN 1 ELSE 0 END) AS active_holds
              FROM spend_ledger
              GROUP BY root_thread_id
              HAVING held_micro > 0 OR spent_micro > 0
              ORDER BY MAX(updated_at) DESC
              LIMIT 50
            `
        ).pipe(Effect.orElseSucceed(() => [])),
        channelStore.list().pipe(Effect.orElseSucceed(() => [])),
      ]);

      const includedOnlyThreads = new Set<string>();
      for (const row of storedMeta) {
        if (row.key.startsWith(INCLUDED_ONLY_PREFIX) && row.value === "1") {
          includedOnlyThreads.add(row.key.slice(INCLUDED_ONLY_PREFIX.length));
        }
      }

      const budgets: Array<SpendThreadBudget> = threadRows.map((row) => {
        const rootThreadId = ThreadId.make(row.root_thread_id);
        const title = input?.enricher?.threadTitles?.get(rootThreadId);
        const includedOnly = includedOnlyThreads.has(rootThreadId);
        return {
          rootThreadId,
          ...(title ? { title } : {}),
          spentUsd: microToUsd(Number(row.spent_micro ?? 0)),
          heldUsd: microToUsd(Number(row.held_micro ?? 0)),
          activePaidRuns: Number(row.active_holds ?? 0),
          ...(includedOnly ? { includedOnly: true } : {}),
        };
      });

      const currentRoot = input?.enricher?.currentRootThreadId ?? input?.rootThreadId;
      const currentThreadIncludedOnly = currentRoot ? includedOnlyThreads.has(currentRoot) : false;
      const boostBlockedRunId = currentRoot ? boostBlockedRuns.get(currentRoot) : undefined;
      const currentThreadBudget = currentRoot
        ? budgets.find((b) => b.rootThreadId === currentRoot)
        : undefined;

      // Single-thread queries return ALL charges for that thread so historical receipts never vanish.
      const chargeRows = yield* (
        input?.rootThreadId
          ? sql<ChargeRow>`
              SELECT id, root_thread_id, thread_id, provider_turn_id, source, label, reason,
                     held_micro, spent_micro, input_tokens, output_tokens, confirmed, url, created_at, updated_at
              FROM spend_ledger
              WHERE root_thread_id = ${input.rootThreadId}
                AND (spent_micro > 0 OR held_micro > 0)
              ORDER BY updated_at DESC
            `
          : sql<ChargeRow>`
              SELECT id, root_thread_id, thread_id, provider_turn_id, source, label, reason,
                     held_micro, spent_micro, input_tokens, output_tokens, confirmed, url, created_at, updated_at
              FROM spend_ledger
              WHERE spent_micro > 0 OR held_micro > 0
              ORDER BY updated_at DESC
              LIMIT 100
            `
      ).pipe(Effect.orElseSucceed(() => []));

      const charges: Array<SpendCharge> = chargeRows.map((row) => {
        const rootThreadId = ThreadId.make(row.root_thread_id);
        const threadId = ThreadId.make(row.thread_id);
        const threadTitle =
          input?.enricher?.threadTitles?.get(threadId) ??
          input?.enricher?.threadTitles?.get(rootThreadId);
        return {
          id: row.id,
          rootThreadId,
          threadId,
          providerTurnId: row.provider_turn_id,
          ...(threadTitle ? { threadTitle } : {}),
          source: row.source as SpendSource,
          label: row.label,
          ...(row.reason ? { reason: row.reason } : {}),
          heldUsd: microToUsd(Number(row.held_micro ?? 0)),
          spentUsd: microToUsd(Number(row.spent_micro ?? 0)),
          ...(row.input_tokens !== null ? { inputTokens: Number(row.input_tokens) } : {}),
          ...(row.output_tokens !== null ? { outputTokens: Number(row.output_tokens) } : {}),
          confirmed: row.confirmed === 1,
          ...(row.confirmed === 2 ? { estimated: true } : {}),
          ...(row.url ? { url: row.url } : {}),
          createdAt: IsoDateTime.make(row.created_at),
          updatedAt: IsoDateTime.make(row.updated_at),
        };
      });

      const unsettled = input?.enricher?.unsettledChannelCount ?? 0;

      return {
        paused: cfg.paused,
        tempoWalletConnected: input?.enricher?.tempoWalletConnected ?? false,
        ...(input?.enricher?.pendingTempoConnect
          ? { pendingTempoConnect: input.enricher.pendingTempoConnect }
          : {}),
        ...(input?.enricher?.lastConnectError
          ? { lastConnectError: input.enricher.lastConnectError }
          : {}),
        ...(unsettled > 0 ? { unsettledChannelCount: unsettled } : {}),
        monthlyAllowanceUsd: cfg.monthlyAllowanceUsd,
        monthlyUsedUsd: microToUsd(monthly.spentMicro),
        monthlyHeldUsd: microToUsd(monthly.heldMicro),
        monthResetsAt: month.monthResetsAt,
        approvalMode: cfg.approvalMode,
        ...(currentRoot ? { currentThreadIncludedOnly } : {}),
        ...(boostBlockedRunId ? { boostBlockedRunId } : {}),
        ...(currentThreadBudget ? { currentThreadBudget } : {}),
        balances,
        budgets,
        charges,
      };
    },
  );

  const onPauseOrRevoke: SpendLedgerShape["onPauseOrRevoke"] = (handler) =>
    Effect.sync(() => {
      pauseRevokeHandlers.add(handler);
      return () => {
        pauseRevokeHandlers.delete(handler);
      };
    });

  return SpendLedger.of({
    reserve,
    increaseHold,
    settle,
    attachChargeExternalId,
    reconcileByExternalId,
    recordObserved,
    attachChannelTxUrl,
    allowThread,
    setThreadIncludedOnly,
    isThreadIncludedOnly,
    activateRunBoost,
    canSuggestBoost: Effect.fn("SpendLedger.canSuggestBoost")((root, id) =>
      Effect.sync(
        () =>
          !isRunBoostedSync(root, id) && boostBlockedRuns.get(root) !== id && !paidToolRuns.has(id),
      ),
    ),
    clearRunBoost,
    isRunBoosted,
    canDispatchPaidCall,
    planToolDenial,
    setPendingBoostHint: Effect.fn("SpendLedger.setPendingBoostHint")((rootThreadId, hint) =>
      Effect.sync(() => {
        if (hint === null) pendingBoostHints.delete(rootThreadId);
        else pendingBoostHints.set(rootThreadId, hint);
      }),
    ),
    consumePendingBoostHint: Effect.fn("SpendLedger.consumePendingBoostHint")(
      (rootThreadId, userText) =>
        Effect.sync(() => {
          const hint = pendingBoostHints.get(rootThreadId);
          if (!hint || hint.prompt.trim() !== userText.trim()) return undefined;
          pendingBoostHints.delete(rootThreadId);
          return hint.guidance;
        }),
    ),
    awaitKeyReauthorization,
    completeKeyReauthorization,
    deny,
    remainingMicro,
    hasGatewayChargeForTurn,
    activeHeldThreads,
    isPaused,
    notifyPauseChanged,
    notifyAllowanceChanged,
    notifyThreadStopped,
    notifyWalletDisconnected,
    notifyChanged,
    snapshot,
    changes: Stream.fromPubSub(changesPubSub),
    shortfalls: Stream.fromPubSub(shortfallsPubSub),
    channelStore,
    onPauseOrRevoke,
  });
});

export const layer = Layer.effect(SpendLedger, make);

export const layerNoop = Layer.succeed(
  SpendLedger,
  SpendLedger.of({
    reserve: Effect.fn("SpendLedger.noopReserve")((input) =>
      Effect.succeed({ rootThreadId: input.rootThreadId, remainingAfterMicro: 0 }),
    ),
    increaseHold: Effect.fn("SpendLedger.noopIncreaseHold")(() => Effect.succeed(true)),
    settle: Effect.fn("SpendLedger.noopSettle")(() => Effect.void),
    attachChargeExternalId: Effect.fn("SpendLedger.noopAttachExternalId")(() => Effect.void),
    reconcileByExternalId: Effect.fn("SpendLedger.noopReconcileByExternalId")(() =>
      Effect.succeed(false),
    ),
    recordObserved: Effect.fn("SpendLedger.noopRecordObserved")(() => Effect.void),
    attachChannelTxUrl: Effect.fn("SpendLedger.noopAttachTx")(() => Effect.void),
    allowThread: Effect.fn("SpendLedger.noopAllowThread")(() => Effect.void),
    setThreadIncludedOnly: Effect.fn("SpendLedger.noopSetIncludedOnly")(() => Effect.void),
    isThreadIncludedOnly: Effect.fn("SpendLedger.noopIsIncludedOnly")(() => Effect.succeed(false)),
    activateRunBoost: Effect.fn("SpendLedger.noopActivateRunBoost")(() => Effect.succeed(false)),
    canSuggestBoost: Effect.fn("SpendLedger.noopCanSuggestBoost")(() => Effect.succeed(false)),
    clearRunBoost: Effect.fn("SpendLedger.noopClearRunBoost")(() => Effect.void),
    isRunBoosted: Effect.fn("SpendLedger.noopIsRunBoosted")(() => Effect.succeed(false)),
    canDispatchPaidCall: Effect.fn("SpendLedger.noopCanDispatchPaidCall")(() =>
      Effect.succeed(true),
    ),
    planToolDenial: Effect.fn("SpendLedger.noopPlanToolDenial")(() => Effect.succeed(null)),
    setPendingBoostHint: Effect.fn("SpendLedger.noopSetPendingBoostHint")(() => Effect.void),
    consumePendingBoostHint: Effect.fn("SpendLedger.noopConsumePendingBoostHint")(
      () => Effect.undefined,
    ),
    awaitKeyReauthorization: Effect.fn("SpendLedger.noopAwaitKeyReauth")(() => Effect.void),
    completeKeyReauthorization: Effect.fn("SpendLedger.noopCompleteKeyReauth")(() => Effect.void),
    deny: Effect.fn("SpendLedger.noopDeny")(() => Effect.void),
    remainingMicro: Effect.fn("SpendLedger.noopRemaining")(() => Effect.succeed(0)),
    hasGatewayChargeForTurn: Effect.fn("SpendLedger.noopHasGateway")(() => Effect.succeed(false)),
    activeHeldThreads: Effect.fn("SpendLedger.noopActiveHeld")(() => Effect.succeed([])),
    isPaused: Effect.fn("SpendLedger.noopIsPaused")(() => Effect.succeed(false)),
    notifyPauseChanged: Effect.fn("SpendLedger.noopNotifyPause")(() => Effect.void),
    notifyAllowanceChanged: Effect.fn("SpendLedger.noopNotifyAllowance")(() => Effect.void),
    notifyThreadStopped: Effect.fn("SpendLedger.noopNotifyThreadStopped")(() => Effect.void),
    notifyWalletDisconnected: Effect.fn("SpendLedger.noopNotifyWalletDisconnected")(
      () => Effect.void,
    ),
    notifyChanged: Effect.fn("SpendLedger.noopNotifyChanged")(() => Effect.void),
    snapshot: Effect.fn("SpendLedger.noopSnapshot")(() =>
      Effect.succeed({
        paused: false,
        tempoWalletConnected: false,
        monthlyAllowanceUsd: 20,
        monthlyUsedUsd: 0,
        monthlyHeldUsd: 0,
        monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
        approvalMode: "included_first",
        balances: [],
        budgets: [],
        charges: [],
      }),
    ),
    changes: Stream.empty,
    shortfalls: Stream.empty,
    channelStore: {
      get: () => Effect.succeed(null),
      set: () => Effect.void,
      delete: () => Effect.void,
      list: () => Effect.succeed([]),
    },
    onPauseOrRevoke: Effect.fn("SpendLedger.noopOnPauseOrRevoke")(() => Effect.succeed(() => {})),
  }),
);
