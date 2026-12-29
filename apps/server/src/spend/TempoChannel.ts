import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Mppx, tempo } from "mppx/client";
import type { ChannelStore } from "mppx/tempo/client";
import { type Address, type Client, type Hex, createClient, http } from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { Chain, Transaction } from "viem/tempo";

import {
  type BoundlessModelEntry,
  DEFAULT_TEMPO_BOUNDLESS_URL,
  createBoundlessCatalogCache,
  isBoundlessGatewayUrl,
} from "./boundlessCatalog.ts";
import {
  lookupOpenRouterGenerationCostMicro,
  parseJsonSafe,
  readChatCompletionResponse,
} from "./inferenceMeter.ts";
import { createOpenRouterPriceCache, prepareBoundedChatBody } from "./openRouterPricing.ts";
import * as SpendLedger from "./SpendLedger.ts";
import {
  type ChannelSessionLocks,
  type DepositReservation,
  makeTempoChannelCoordinator,
} from "./tempoChannelCoordinator.ts";
import {
  DEFAULT_BATCH_DEPOSIT_MICRO,
  OPEN_WAIT_TIMEOUT_MS,
  OPENROUTER_API_BASE,
  OPENROUTER_GEN_EXTERNAL_PREFIX,
  OPENROUTER_PENDING_PREFIX,
  type ScopedChargeHandle,
  type TempoAttemptEnv,
  VOUCHER_POST_TIMEOUT_MS,
  runOpenRouterChatAttempt,
  runTempoChatAttempt,
} from "./tempoChatAttempt.ts";
import {
  type RecoveryRecord,
  closeTempoChannel,
  explorerTxUrl,
  historicalScanChunks,
  readChannelClosedLog,
  readChannelStateOnChain,
} from "./tempoEscrow.ts";
import {
  DEFAULT_TEMPO_OPENROUTER_URL,
  TEMPO_ESCROW,
  TEMPO_RPC_UNAVAILABLE_MESSAGE,
  TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO,
  TempoWallet,
  beginUncertainScopedKeyDebit,
  connectTempoSigner,
  estimatedScopedKeyRemainingMicro,
  markScopedKeyRegistered,
  readScopedKeyStatus,
  recordScopedKeyDeposit,
  registerScopedKeyOnChain,
  tempoTokenForChain,
  type TempoSigningConfig,
} from "./TempoWallet.ts";

const IDLE_CLOSE_MS = 10 * 60_000;
const DEFAULT_MAX_TOKENS = 8_192;
const MIN_RESERVE_MICRO = 1_000;
const CHALLENGE_EXPIRY_SKEW_MS = 10_000;
const HOURLY_BACKOFF_MS = 60 * 60_000;
const FAST_RETRY_ATTEMPTS = 5;
const MAX_CONCURRENT_LANES = 4;
const LANE_SPILLOVER_WAIT_MS = 350;
const OPENING_KEY_PREFIX = "opening:";
const KEY_AUTH_OPENS_PREFIX = "keyauth:";
const EXPIRING_NONCE_FALLBACK_MS = 270_000;
const EXPIRING_NONCE_SKEW_MS = 5_000;
const SHUTDOWN_ABORT_MS = 4_500;
const SHUTDOWN_HARD_CAP_MS = 4_800;
const KEY_ALREADY_REGISTERED_CODE = "__t3_key_already_registered__";
const REDACT_URL_PATTERN = /(?:https?|wss?):(?:\\?\/){2}(?:[^\s"\\<>]|\\\/|\\u[\da-f]{4})+/gi;
const encodeJsonUnknown = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

function redactUrlsInJsonValue(value: unknown): unknown {
  if (typeof value === "string") {
    return value.replace(REDACT_URL_PATTERN, "[redacted]");
  }
  if (Array.isArray(value)) {
    return value.map(redactUrlsInJsonValue);
  }
  if (value && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      out[k] = redactUrlsInJsonValue(v);
    }
    return out;
  }
  return value;
}

function sanitizeGatewayErrorBody(status: number, bodyText: string): string {
  const trimmed = bodyText.trim();
  if (!trimmed) return `Upstream model call failed with HTTP ${status}.`;
  const parsed = parseJsonSafe(trimmed);
  let candidate = trimmed;
  if (parsed) {
    const nestedErr =
      parsed.error && typeof parsed.error === "object"
        ? (parsed.error as { readonly message?: unknown }).message
        : undefined;
    const extracted =
      (typeof nestedErr === "string" && nestedErr.trim()) ||
      (typeof parsed.detail === "string" && parsed.detail.trim()) ||
      (typeof parsed.title === "string" && parsed.title.trim()) ||
      (typeof parsed.message === "string" && parsed.message.trim());
    if (extracted) {
      candidate = extracted;
    } else {
      return `Upstream model call failed with HTTP ${status}.`;
    }
  }
  if (
    /(?:https?|wss?):(?:\\?\/){2}|\n|Details:|KeyAlreadyExists|SpendingLimitExceeded/i.test(
      candidate,
    )
  ) {
    return `Upstream model call failed with HTTP ${status}.`;
  }
  return candidate.length > 200 ? `Upstream model call failed with HTTP ${status}.` : candidate;
}

/**
 * Authoritative on-chain check for an unconfirmed open: requires positive proof that a
 * different `keyAuthorization` open executed before declaring this open superseded.
 */
async function probeOpenOnChain(
  client: Client,
  channelId: Hex,
  usedKeyAuthorization: boolean,
  otherKeyAuthChannelIds: ReadonlyArray<Hex>,
  maxChunks = 1,
): Promise<
  | { readonly kind: "landed"; readonly deposit: bigint }
  | { readonly kind: "closed_on_chain" }
  | { readonly kind: "proven_superseded" }
  | { readonly kind: "pending" }
> {
  const first = await readChannelStateOnChain(client, channelId);
  if (first && first.deposit > 0n) {
    return { kind: "landed", deposit: first.deposit };
  }
  const ownClosed = await readChannelClosedLog(client, channelId);
  if (ownClosed.status === "found") {
    return { kind: "closed_on_chain" };
  }
  if (!usedKeyAuthorization) {
    return { kind: "pending" };
  }
  for (const otherId of otherKeyAuthChannelIds) {
    const otherState = await readChannelStateOnChain(client, otherId);
    const otherExecuted =
      (otherState !== undefined && otherState.deposit > 0n) ||
      (await readChannelClosedLog(client, otherId, { maxChunks })).status === "found";
    if (otherExecuted) {
      const after = await readChannelStateOnChain(client, channelId);
      if (after && after.deposit > 0n) {
        return { kind: "landed", deposit: after.deposit };
      }
      if (after && after.deposit === 0n && after.settled === 0n) {
        return { kind: "proven_superseded" };
      }
      return { kind: "pending" };
    }
  }
  return { kind: "pending" };
}

async function sanitizeTempoErrorResponse(response: Response): Promise<Response> {
  if (response.ok) return response;
  const rawBody = await response
    .clone()
    .text()
    .catch(() => "");
  // Keep 4xx error details intact (e.g. context-overflow messages and JSON-encoded metadata.raw)
  // while redacting any embedded http(s)/ws(s) URLs without breaking JSON escaping.
  if (response.status < 500) {
    const parsed = parseJsonSafe(rawBody);
    const redacted = parsed
      ? encodeJsonUnknown(redactUrlsInJsonValue(parsed))
      : rawBody.replace(REDACT_URL_PATTERN, "[redacted]");
    if (redacted === rawBody) return response;
    return new Response(redacted, {
      status: response.status,
      headers: { "content-type": response.headers.get("content-type") ?? "application/json" },
    });
  }
  const trimmed = rawBody.trim();
  const sanitized = sanitizeGatewayErrorBody(response.status, rawBody);
  if (trimmed.length > 0 && sanitized === trimmed) {
    return response;
  }
  return new Response(encodeJsonUnknown({ error: { message: sanitized } }), {
    status: response.status,
    headers: { "content-type": "application/json" },
  });
}

function makeAbortController(): AbortController {
  return new AbortController();
}

function encodeChatRequestBody(input: {
  readonly model: string;
  readonly messages: ReadonlyArray<{ readonly role: string; readonly content: string }>;
  readonly maxTokens?: number;
  readonly temperature?: number;
}): string {
  return JSON.stringify({
    model: input.model,
    messages: input.messages,
    stream: true,
    stream_options: { include_usage: true },
    max_tokens: input.maxTokens ?? DEFAULT_MAX_TOKENS,
    ...(input.temperature !== undefined ? { temperature: input.temperature } : {}),
  });
}

class TempoChannelError extends Schema.TaggedError<TempoChannelError>()("TempoChannelError", {
  message: Schema.String,
  status: Schema.optional(Schema.Number),
}) {}
const isTempoChannelError = Schema.is(TempoChannelError);

interface TrackedChannelEntry {
  readonly channelId: Hex;
  readonly descriptor?: unknown;
  readonly cumulativeAmount: bigint;
  readonly deposit: bigint;
  readonly opened: boolean;
}

interface PendingOpenRouterGeneration {
  readonly chargeId?: string;
  readonly generationId: string;
  readonly attempts: number;
  readonly notFoundCount?: number;
  readonly nextRetryAfterMs?: number;
}

interface SharedBudgetChannel {
  readonly baseKey: string;
  readonly poolKey: string;
  readonly storeNamespace: string;
  readonly rootThreadId: ThreadId;
  readonly chatUrl: string;
  readonly signerAddress: Address;
  readonly config: TempoSigningConfig;
  readonly account: Awaited<ReturnType<typeof connectTempoSigner>>["account"];
  readonly client: Client;
  readonly chain: typeof Chain.testnet | typeof Chain.mainnet;
  readonly channelStore: ChannelStore;
  readonly locks: ChannelSessionLocks;
  channel: TrackedChannelEntry | undefined;
  confirmedDeposit: bigint;
  uncertainTopUp: boolean;
  reconcilePromise: Promise<void> | undefined;
  lastAcceptedVoucherAmount: bigint;
  inFlight: number;
  headerInFlight: number;
  pendingCalls: number;
  pendingFundingMicro: number;
  readonly activeStreams: Set<AbortController>;
  drainWaiters: Array<() => void>;
  closingPromise: Promise<string | undefined> | undefined;
  idleFiber: Fiber.Fiber<void, never> | undefined;
  readonly settleNow: (options?: {
    readonly abortActive?: boolean;
    readonly signal?: AbortSignal;
  }) => Promise<string | undefined>;
}

function extractModelLabel(rawBody: string): string {
  const parsed = parseJsonSafe(rawBody);
  const model = parsed?.model;
  return typeof model === "string" && model.trim().length > 0 ? model.trim() : "OpenRouter model";
}

function parseChallengeQuote(challenge: {
  readonly expires?: string | undefined;
  readonly request: unknown;
}): {
  readonly amountMicro: number;
  readonly unitType: string;
  readonly expiresAtMs: number | undefined;
} {
  const req = challenge.request as {
    readonly amount?: unknown;
    readonly unitType?: unknown;
  };
  const rawAmount = typeof req.amount === "string" ? Number(req.amount) : undefined;
  const amountMicro =
    rawAmount !== undefined && Number.isFinite(rawAmount) && rawAmount > 0
      ? Math.max(1, Math.round(rawAmount))
      : MIN_RESERVE_MICRO;
  const unitType = typeof req.unitType === "string" ? req.unitType : "request";
  const parsedExpires =
    typeof challenge.expires === "string" ? Date.parse(challenge.expires) : Number.NaN;
  return {
    amountMicro,
    unitType,
    expiresAtMs: Number.isFinite(parsedExpires) ? parsedExpires : undefined,
  };
}

export interface RunModelCallInput {
  readonly threadId: ThreadId;
  readonly rootThreadId: ThreadId;
  readonly providerTurnId?: string;
  readonly runId?: string;
  readonly model: string;
  readonly prompt: string;
  readonly reason?: string;
  readonly system?: string;
  readonly maxTokens?: number;
  readonly temperature?: number;
  readonly signal?: AbortSignal;
}

export interface RunModelCallResult {
  readonly text: string;
  readonly model: string;
  readonly source: "tempo" | "openrouter";
  readonly inputTokens: number;
  readonly outputTokens: number;
  readonly costUsd: number;
}

export type TempoInferenceBackend = "openrouter" | "boundless";

export interface TempoChannelServiceShape {
  readonly executeChatCompletion: (input: {
    readonly threadId: ThreadId;
    readonly rootThreadId: ThreadId;
    readonly providerTurnId?: string;
    readonly runId?: string;
    readonly isToolCall?: boolean;
    readonly reason?: string;
    readonly backend?: TempoInferenceBackend;
    readonly rawBody: string;
    readonly signal?: AbortSignal;
  }) => Effect.Effect<Response, TempoChannelError>;
  readonly listModels: (signal?: AbortSignal) => Effect.Effect<Response, TempoChannelError>;
  readonly listBoundlessModels: (
    signal?: AbortSignal,
  ) => Effect.Effect<ReadonlyArray<BoundlessModelEntry>>;
  readonly runModelCall: (
    input: RunModelCallInput,
  ) => Effect.Effect<RunModelCallResult, TempoChannelError>;
  readonly recoverOrphanedChannels: () => Effect.Effect<void>;
  readonly getUnsettledChannelCount: () => Effect.Effect<number>;
  readonly settleAll: () => Effect.Effect<void>;
}

export class TempoChannel extends Context.Service<TempoChannel, TempoChannelServiceShape>()(
  "t3/spend/TempoChannel",
) {}

export interface TempoChannelTestOptions {
  readonly baseFetch?: typeof globalThis.fetch;
  readonly idleCloseMs?: number;
  readonly voucherPostTimeoutMs?: number;
  readonly laneSpilloverWaitMs?: number;
}

export const makeTempoChannel = Effect.fn("TempoChannel.make")(function* (
  options: TempoChannelTestOptions = {},
) {
  const channelScope = yield* Effect.scope;
  const ledger = yield* SpendLedger.SpendLedger;
  const wallet = yield* TempoWallet;
  const random = yield* SecureRandom.SecureRandom;
  const run = Effect.runPromiseWith(yield* Effect.context<never>());

  const fetchFn = options.baseFetch ?? globalThis.fetch;
  const idleCloseMs = options.idleCloseMs ?? IDLE_CLOSE_MS;
  const voucherPostTimeoutMs = options.voucherPostTimeoutMs ?? VOUCHER_POST_TIMEOUT_MS;
  const laneSpilloverWaitMs = options.laneSpilloverWaitMs ?? LANE_SPILLOVER_WAIT_MS;
  const priceCache = createOpenRouterPriceCache(fetchFn);
  const boundlessCatalog = createBoundlessCatalogCache(fetchFn);

  const resolveGatewayTempoConfig = (
    config: TempoSigningConfig,
    backend: TempoInferenceBackend | undefined,
  ): TempoSigningConfig =>
    backend === "boundless" &&
    config.chainId === Chain.mainnet.id &&
    config.url === DEFAULT_TEMPO_OPENROUTER_URL
      ? { ...config, url: DEFAULT_TEMPO_BOUNDLESS_URL }
      : config;

  const runEffect = <A, E>(
    effect: Effect.Effect<A, E>,
    runOptions?: { readonly signal?: AbortSignal },
  ): Promise<A> => run(effect, runOptions);
  const coordinator = makeTempoChannelCoordinator({
    channelStore: ledger.channelStore,
    runEffect,
  });

  const pool = new Map<string, SharedBudgetChannel>();
  const poolInitLocks = new Map<string, Promise<SharedBudgetChannel>>();
  const laneGenByPoolKey = new Map<string, number>();
  const evictedUncertainLanes = new Set<SharedBudgetChannel>();
  const drainingUncertainLanes = new Set<Promise<unknown>>();
  const pendingUncertainCheckersBySigner = new Map<string, Set<() => Promise<boolean>>>();
  const activeCalls = new Map<ThreadId, Set<AbortController>>();
  let shutdownReconcilers = makeAbortController();

  const recordKeyAuthOpen = (signerAddress: Address, channelId: Hex): Promise<void> =>
    runEffect(
      ledger.channelStore
        .set(`${KEY_AUTH_OPENS_PREFIX}${signerAddress.toLowerCase()}:${channelId}`, "1")
        .pipe(Effect.ignore),
    );

  const otherKeyAuthOpensFor = async (
    signerAddress: Address,
    channelId: Hex,
  ): Promise<ReadonlyArray<Hex>> => {
    const prefix = `${KEY_AUTH_OPENS_PREFIX}${signerAddress.toLowerCase()}:`;
    const selfLower = channelId.toLowerCase();
    const rows = await runEffect(ledger.channelStore.list().pipe(Effect.orElseSucceed(() => [])));
    return rows
      .filter(
        (row) =>
          row.key.startsWith(prefix) && row.key.slice(prefix.length).toLowerCase() !== selfLower,
      )
      .map((row) => row.key.slice(prefix.length) as Hex);
  };

  const evictStaleLane = (shared: SharedBudgetChannel) => {
    laneGenByPoolKey.set(shared.poolKey, (laneGenByPoolKey.get(shared.poolKey) ?? 0) + 1);
    if (pool.get(shared.poolKey) === shared) {
      pool.delete(shared.poolKey);
    }
    coordinator.notifyLaneAvailable(shared.baseKey);
  };

  const evictUncertainLane = (shared: SharedBudgetChannel) => {
    if (shared.uncertainTopUp) return;
    shared.uncertainTopUp = true;
    evictStaleLane(shared);
    evictedUncertainLanes.add(shared);
  };

  const reconcilePendingForSigner = async (signerAddress: Address): Promise<boolean> => {
    const checkers = pendingUncertainCheckersBySigner.get(signerAddress.toLowerCase());
    if (!checkers || checkers.size === 0) return false;
    let reconciledAny = false;
    for (const check of Array.from(checkers)) {
      if (await check().catch(() => false)) {
        reconciledAny = true;
      }
    }
    return reconciledAny;
  };

  const scheduleUncertainSettle = (shared: SharedBudgetChannel) => {
    if (shared.closingPromise) return;
    const p = shared
      .settleNow()
      .catch(() => undefined)
      .finally(() => {
        evictedUncertainLanes.delete(shared);
        drainingUncertainLanes.delete(p);
      });
    drainingUncertainLanes.add(p);
  };

  /**
   * Single owner for any sent-but-unconfirmed open or top-up interrupted by Stop, drop, or 5xx:
   * atomically hands off the active reservation into `pendingUncertainDebitsByKey` through the
   * signed transaction's `validBefore` window, reconciles on-chain state (and on-demand checks),
   * and closes orphaned opens or clears mppx's `uncertainTopUp` flag through the serialized store.
   */
  const trackUncertainPayment = (opts: {
    readonly kind: "open" | "topup";
    readonly shared: SharedBudgetChannel;
    readonly channelId: Hex;
    readonly beforeDeposit: bigint;
    readonly expectedDeltaMicro: number;
    readonly reservation: DepositReservation | undefined;
    readonly validBeforeMs?: number;
    readonly usedKeyAuthorization?: boolean;
  }) => {
    const finishUncertainDebit = beginUncertainScopedKeyDebit(
      opts.shared.config,
      opts.expectedDeltaMicro,
    );
    // Transfer sole ownership of the conservative debit to TempoWallet before releasing the active reservation.
    opts.reservation?.release();

    const { shared } = opts;
    const signerLower = shared.signerAddress.toLowerCase();
    const shutdownSignal = shutdownReconcilers.signal;
    const wakeController = makeAbortController();
    const stepDelaysMs = [60, 100, 160, 250, 400, 650, 1_000, 1_500, 2_000, 3_000];

    let landedOnChain = false;
    let provablyDead = false;
    let landedDeposit = opts.beforeDeposit;
    let checkInFlight: Promise<boolean> | undefined;

    const checkOnce = (): Promise<boolean> => {
      if (landedOnChain || provablyDead) return Promise.resolve(true);
      if (checkInFlight) return checkInFlight;
      checkInFlight = (async (): Promise<boolean> => {
        if (shutdownSignal.aborted) return false;
        const pollSignal = AbortSignal.any([shutdownSignal, AbortSignal.timeout(5_000)]);
        const pollClient: Client = createClient({
          chain: shared.chain,
          transport: http(shared.config.rpcUrl, {
            retryCount: 0,
            timeout: 5_000,
            fetchOptions: { signal: pollSignal },
          }),
        });
        if (opts.kind === "open") {
          const probed = await probeOpenOnChain(
            pollClient,
            opts.channelId,
            Boolean(opts.usedKeyAuthorization),
            await otherKeyAuthOpensFor(shared.signerAddress, opts.channelId),
          );
          if (probed.kind === "landed" || probed.kind === "closed_on_chain") {
            landedOnChain = true;
            if (probed.kind === "landed") {
              landedDeposit = probed.deposit;
            }
            finishUncertainDebit(true);
            coordinator.markSignerRegistered(shared.signerAddress);
            markScopedKeyRegistered(shared.config);
            wakeController.abort();
            return true;
          }
          if (probed.kind === "proven_superseded") {
            provablyDead = true;
            finishUncertainDebit(false);
            wakeController.abort();
            return true;
          }
          return false;
        }
        const onChain = await readChannelStateOnChain(pollClient, opts.channelId);
        if (onChain && onChain.deposit > opts.beforeDeposit) {
          landedOnChain = true;
          landedDeposit = onChain.deposit;
          finishUncertainDebit(true);
          wakeController.abort();
          return true;
        }
        return false;
      })().finally(() => {
        checkInFlight = undefined;
      });
      return checkInFlight;
    };

    let checkers = pendingUncertainCheckersBySigner.get(signerLower);
    if (!checkers) {
      checkers = new Set();
      pendingUncertainCheckersBySigner.set(signerLower, checkers);
    }
    checkers.add(checkOnce);

    let reconcileWork: Promise<void> | undefined;
    reconcileWork = (async () => {
      let stepIdx = 0;
      try {
        const startMs = await runEffect(Clock.currentTimeMillis);
        const deadlineMs =
          (opts.validBeforeMs ?? startMs + EXPIRING_NONCE_FALLBACK_MS) + EXPIRING_NONCE_SKEW_MS;
        const sleepSignal = AbortSignal.any([shutdownSignal, wakeController.signal]);
        while (!landedOnChain && !provablyDead && !shutdownSignal.aborted) {
          const nowMs = await runEffect(Clock.currentTimeMillis);
          if (nowMs >= deadlineMs) break;
          const delayMs = Math.min(
            stepDelaysMs[Math.min(stepIdx, stepDelaysMs.length - 1)]!,
            Math.max(1, deadlineMs - nowMs),
          );
          stepIdx += 1;
          await runEffect(Effect.sleep(Duration.millis(delayMs)), { signal: sleepSignal }).catch(
            () => undefined,
          );
          if (shutdownSignal.aborted || landedOnChain || provablyDead) break;
          await checkOnce();
        }

        if (
          opts.kind === "topup" &&
          landedOnChain &&
          shared.channel?.channelId.toLowerCase() === opts.channelId.toLowerCase()
        ) {
          shared.confirmedDeposit =
            landedDeposit > shared.confirmedDeposit ? landedDeposit : shared.confirmedDeposit;
          shared.channel = { ...shared.channel, deposit: shared.confirmedDeposit };
          await coordinator.reconcileChannelDeposit(
            shared.storeNamespace,
            opts.channelId,
            shared.confirmedDeposit,
          );
        }
      } finally {
        finishUncertainDebit(landedOnChain);
        const currentSet = pendingUncertainCheckersBySigner.get(signerLower);
        if (currentSet) {
          currentSet.delete(checkOnce);
          if (currentSet.size === 0) pendingUncertainCheckersBySigner.delete(signerLower);
        }
        if (shared.reconcilePromise === reconcileWork) {
          shared.reconcilePromise = undefined;
        }
      }

      if (!shutdownSignal.aborted) {
        const refreshSignal = AbortSignal.any([shutdownSignal, AbortSignal.timeout(5_000)]);
        await readScopedKeyStatus(shared.client, shared.config, refreshSignal).catch(
          () => undefined,
        );
      }
      if (opts.kind === "open" && (landedOnChain || provablyDead) && !shutdownSignal.aborted) {
        await runEffect(recoverOrphanedChannels()).catch(() => undefined);
      }
      // recoverOrphanedChannels remains the sole authoritative finalizer of opening records
      // for both landed and proven-superseded opens.
      if (
        opts.kind === "topup" &&
        shared.inFlight === 0 &&
        shared.uncertainTopUp &&
        !shutdownSignal.aborted
      ) {
        scheduleUncertainSettle(shared);
      }
    })();

    if (opts.kind === "topup") {
      shared.reconcilePromise = reconcileWork;
    }
    const tracked = reconcileWork
      .catch(() => undefined)
      .finally(() => {
        drainingUncertainLanes.delete(tracked);
      });
    drainingUncertainLanes.add(tracked);
  };

  const tempoAttemptEnv: TempoAttemptEnv<TempoChannelError> = {
    fetchFn,
    channelScope,
    voucherPostTimeoutMs,
    runEffect,
    acquireNamespaceLease: coordinator.acquireNamespaceLease,
    unmarkChannelInFlight: coordinator.unmarkChannelInFlight,
    deleteOpeningRecord: (channelId) =>
      runEffect(
        ledger.channelStore.delete(`${OPENING_KEY_PREFIX}${channelId}`).pipe(Effect.ignore),
      ),
    makeError: (status, message) => new TempoChannelError({ status, message }),
    mapError: (cause) => {
      if (isTempoChannelError(cause)) return cause;
      if (cause === "spend_paused_or_revoked") {
        return new TempoChannelError({
          status: 499,
          message: "Spending was paused or disabled while this request was in progress.",
        });
      }
      const msg =
        cause instanceof Error
          ? cause.message
          : typeof cause === "string" && cause.trim().length > 0
            ? cause
            : "Tempo inference request failed.";
      if (
        (cause instanceof DOMException && cause.name === "AbortError") ||
        /All fibers interrupted|Model call was cancelled|Request cancelled|\baborted\b/i.test(msg)
      ) {
        return new TempoChannelError({ status: 499, message: "Request cancelled." });
      }
      if (
        /Could not reach (the )?Tempo network|HTTP request failed|Request body:|URL:\s*https?:/i.test(
          msg,
        )
      ) {
        return new TempoChannelError({ status: 503, message: TEMPO_RPC_UNAVAILABLE_MESSAGE });
      }
      if (
        /SpendingLimitExceeded|Voucher POST failed with status 402|spending allowance|spending key allowance/i.test(
          msg,
        )
      ) {
        return new TempoChannelError({
          status: 402,
          message:
            "Tempo spending key allowance is exhausted. Re-authorize a fresh key in the Wallet.",
        });
      }
      if (/maxDeposit|maxAmount|spending budget/i.test(msg)) {
        return new TempoChannelError({ status: 402, message: "Thread spending budget reached." });
      }
      if (
        /payment outcome( is)? unknown|funding outcome( is)? unknown|management request timed out/i.test(
          msg,
        )
      ) {
        return new TempoChannelError({
          status: 502,
          message: "Tempo payment channel needs a retry. Please try again.",
        });
      }
      if (/Top-up POST failed|Voucher POST failed/i.test(msg)) {
        return new TempoChannelError({
          status: 502,
          message: "Could not update the Tempo payment channel. Try again.",
        });
      }
      // Never leak raw RPC URLs (which may contain API keys) or multiline viem dumps to users.
      if (/https?:\/\/|\n|Details:/i.test(msg) || msg.length > 200) {
        return new TempoChannelError({
          status: 502,
          message: "Tempo payment request failed. Please try again.",
        });
      }
      return new TempoChannelError({ status: 502, message: msg });
    },
  };

  const registerActiveCall = (
    rootThreadId: ThreadId,
    controller: AbortController,
  ): (() => void) => {
    let set = activeCalls.get(rootThreadId);
    if (!set) {
      set = new Set();
      activeCalls.set(rootThreadId, set);
    }
    set.add(controller);
    return () => {
      const current = activeCalls.get(rootThreadId);
      if (!current) return;
      current.delete(controller);
      if (current.size === 0) activeCalls.delete(rootThreadId);
    };
  };

  const persistOpeningRecord = async (record: RecoveryRecord) => {
    await runEffect(
      ledger.channelStore.set(`${OPENING_KEY_PREFIX}${record.channelId}`, JSON.stringify(record)),
    );
  };

  const deleteNamespaceStoreEntries = async (storeNamespace: string, channelId?: Hex) => {
    const entries = await runEffect(
      ledger.channelStore.list().pipe(Effect.orElseSucceed(() => [])),
    );
    const prefix = `${storeNamespace}:`;
    const needle = channelId?.toLowerCase();
    for (const entry of entries) {
      if (entry.key.startsWith(prefix) && (!needle || entry.value.toLowerCase().includes(needle))) {
        await runEffect(ledger.channelStore.delete(entry.key).pipe(Effect.ignore));
      }
    }
  };

  const cleanupClosedChannel = async (storeNamespace: string, channelId: Hex) => {
    await runEffect(
      ledger.channelStore.delete(`${OPENING_KEY_PREFIX}${channelId}`).pipe(Effect.ignore),
    );
    await deleteNamespaceStoreEntries(storeNamespace, channelId);
  };

  const closeChannel = async (input: {
    readonly channelId: Hex;
    readonly descriptor?: unknown;
    readonly cumulativeAmount: bigint;
    readonly chatUrl: string;
    readonly chainId: number;
    readonly storeNamespace: string;
    readonly signerAddress: Address;
    readonly account: Awaited<ReturnType<typeof connectTempoSigner>>["account"];
    readonly client: Client;
    readonly chain: typeof Chain.testnet | typeof Chain.mainnet;
    readonly rpcUrl?: string;
    readonly signal?: AbortSignal;
    readonly channelStore: ChannelStore;
    readonly expectedRecipients?: ReadonlyArray<Address>;
    readonly opened?: boolean;
    readonly usedKeyAuthorization?: boolean;
    readonly provenNeverOpened?: boolean;
    readonly createdAtMs?: number;
    readonly withdrawnAtMs?: number;
    readonly withdrawTxHash?: Hex;
    readonly verifiedSettledMicro?: number;
    readonly verifiedTxUrl?: string;
    readonly failedAttempts?: number;
  }) =>
    coordinator.withNamespaceClose(input.storeNamespace, () =>
      closeTempoChannel({
        ...input,
        fetchFn,
        nowMs: () => runEffect(Clock.currentTimeMillis),
        attachChannelTxUrl: (channelId, url, spentMicro, confirmed, estimated) =>
          runEffect(ledger.attachChannelTxUrl(channelId, url, spentMicro, confirmed, estimated)),
        persistOpeningRecord,
        cleanupClosedChannel,
        notifyChanged: () => runEffect(ledger.notifyChanged()),
      }),
    );

  const buildCallMppx = (input: {
    readonly shared: SharedBudgetChannel;
    readonly maxDepositUsd: number;
    readonly maxAmountUsd: number;
    readonly topUpAmountUsd?: number;
    readonly plannedReservation?: DepositReservation | undefined;
    readonly signal?: AbortSignal;
    readonly customFetch?: typeof fetch;
    readonly onVoucherDelta: (deltaMicro: number) => Promise<void>;
    readonly onChannelOpening?: (
      channelId: Hex,
      meta: { readonly validBeforeMs?: number; readonly usedKeyAuthorization: boolean },
    ) => Promise<void>;
    readonly onChannelOpened?: (channelId: Hex) => void;
    readonly onVoucherSlotAcquired?: (
      release: () => void,
      meta: {
        readonly duplicate: boolean;
        readonly signedCumulative: bigint;
      },
    ) => void;
  }) => {
    const { shared } = input;
    const { address: tokenAddress } = tempoTokenForChain(shared.config.chainId);
    const maxDeposit = Math.max(0.000001, input.maxDepositUsd).toFixed(6);
    const maxAmount = Math.max(0.000001, input.maxAmountUsd).toFixed(6);
    const topUpAmount =
      input.topUpAmountUsd !== undefined && input.topUpAmountUsd > 0
        ? input.topUpAmountUsd.toFixed(6)
        : undefined;

    interface PendingTopUpEntry {
      readonly reservation: DepositReservation;
      readonly beforeDeposit: bigint;
      readonly channelId: Hex | undefined;
      dispatched: boolean;
    }
    const activeTopUpReservations: Array<PendingTopUpEntry> = [];
    let plannedLanded = false;
    let plannedTopUpDispatched = false;
    let plannedTopUpBeforeDeposit = shared.confirmedDeposit;
    let remainingPreReservedTopUp = input.plannedReservation?.amountMicro ?? 0;

    const releaseUnusedPlannedReservation = () => {
      if (plannedLanded || plannedTopUpDispatched) return;
      if (input.plannedReservation && shared.channel?.opened) {
        remainingPreReservedTopUp = 0;
        input.plannedReservation.release();
      }
    };

    const finishTopUpReservations = (preConnectFailure: boolean) => {
      for (const entry of activeTopUpReservations.splice(0)) {
        if (entry.dispatched && !preConnectFailure && entry.channelId) {
          evictUncertainLane(shared);
          trackUncertainPayment({
            kind: "topup",
            shared,
            channelId: entry.channelId,
            beforeDeposit: entry.beforeDeposit,
            expectedDeltaMicro: entry.reservation.amountMicro,
            reservation: entry.reservation,
          });
        } else {
          entry.reservation.release();
        }
      }
      if (plannedTopUpDispatched && !plannedLanded && input.plannedReservation) {
        plannedTopUpDispatched = false;
        if (!preConnectFailure && shared.channel?.channelId) {
          evictUncertainLane(shared);
          trackUncertainPayment({
            kind: "topup",
            shared,
            channelId: shared.channel.channelId,
            beforeDeposit: plannedTopUpBeforeDeposit,
            expectedDeltaMicro: input.plannedReservation.amountMicro,
            reservation: input.plannedReservation,
          });
        } else {
          input.plannedReservation.release();
        }
      }
    };

    const sessionMethod = tempo.session({
      account: shared.account as never,
      getClient: () => shared.client as never,
      channelStore: shared.channelStore,
      currencies: [tokenAddress],
      decimals: 6,
      allowedChainIds: [shared.config.chainId],
      escrow: TEMPO_ESCROW,
      ...(shared.config.expectedRecipients
        ? { expectedRecipients: shared.config.expectedRecipients }
        : {}),
      maxDeposit,
      maxAmount,
      ...(topUpAmount ? { topUpAmount } : {}),
      onChannelOpening: async (opening) => {
        const nowMs = await runEffect(Clock.currentTimeMillis);
        let validBeforeMs: number | undefined;
        let usedKeyAuthorization = false;
        try {
          const tx = Transaction.deserialize(opening.transaction as never) as {
            readonly validBefore?: number | bigint;
            readonly keyAuthorization?: unknown;
          };
          if (
            (typeof tx.validBefore === "number" || typeof tx.validBefore === "bigint") &&
            Number(tx.validBefore) > 0
          ) {
            validBeforeMs = Number(tx.validBefore) * 1000;
          }
          usedKeyAuthorization = Boolean(tx.keyAuthorization);
        } catch {
          // Fall back to Tempo's default expiring-nonce window if transaction cannot be decoded.
        }
        // Protect this channel from concurrent recovery ticks before the opening record hits SQLite.
        coordinator.markChannelInFlight(opening.entry.channelId);
        try {
          await persistOpeningRecord({
            channelId: opening.entry.channelId,
            ...(opening.entry.descriptor ? { descriptor: opening.entry.descriptor } : {}),
            cumulativeAmount: opening.entry.cumulativeAmount.toString(),
            chatUrl: shared.chatUrl,
            chainId: shared.config.chainId,
            ...(shared.config.rpcUrl ? { rpcUrl: shared.config.rpcUrl } : {}),
            storeNamespace: shared.storeNamespace,
            signerAddress: shared.signerAddress,
            opened: false,
            ...(usedKeyAuthorization ? { usedKeyAuthorization: true } : {}),
            createdAtMs: nowMs,
          });
          await input.onChannelOpening?.(opening.entry.channelId, {
            ...(validBeforeMs !== undefined ? { validBeforeMs } : {}),
            usedKeyAuthorization,
          });
          if (usedKeyAuthorization) {
            await recordKeyAuthOpen(shared.signerAddress, opening.entry.channelId);
          }
        } catch (error) {
          coordinator.unmarkChannelInFlight(opening.entry.channelId);
          await runEffect(
            ledger.channelStore
              .delete(`${OPENING_KEY_PREFIX}${opening.entry.channelId}`)
              .pipe(Effect.ignore),
          );
          throw error;
        }
      },
      onChannelUpdate: (next) => {
        const isUncertainTopUp = Boolean(
          (next as { readonly uncertainTopUp?: boolean }).uncertainTopUp,
        );
        const depositDelta =
          next.opened && next.deposit > shared.confirmedDeposit
            ? Number(next.deposit - shared.confirmedDeposit)
            : 0;
        const effectiveDeposit =
          next.deposit > shared.confirmedDeposit ? next.deposit : shared.confirmedDeposit;
        shared.channel = {
          channelId: next.channelId,
          ...(next.descriptor ? { descriptor: next.descriptor } : {}),
          cumulativeAmount: next.cumulativeAmount,
          deposit: effectiveDeposit,
          opened: next.opened,
        };
        if (isUncertainTopUp) {
          // mppx marks uncertainTopUp after a cancelled/dropped top-up POST; bump the lane generation
          // and evict immediately so the next message opens a clean namespace without waiting on close.
          evictUncertainLane(shared);
          if (shared.inFlight === 0) {
            scheduleUncertainSettle(shared);
          }
        }
        if (depositDelta > 0) {
          shared.confirmedDeposit = next.deposit;
          recordScopedKeyDeposit(shared.config, depositDelta);
          plannedLanded = true;
          input.plannedReservation?.markLanded();
          for (const entry of activeTopUpReservations.splice(0)) {
            entry.reservation.markLanded();
          }
          coordinator.notifyLaneAvailable(shared.baseKey);
        }
        if (next.opened) {
          input.onChannelOpened?.(next.channelId);
          void runEffect(Clock.currentTimeMillis)
            .then((nowMs) =>
              persistOpeningRecord({
                channelId: next.channelId,
                ...(next.descriptor ? { descriptor: next.descriptor } : {}),
                cumulativeAmount: next.cumulativeAmount.toString(),
                chatUrl: shared.chatUrl,
                chainId: shared.config.chainId,
                ...(shared.config.rpcUrl ? { rpcUrl: shared.config.rpcUrl } : {}),
                storeNamespace: shared.storeNamespace,
                signerAddress: shared.signerAddress,
                opened: true,
                createdAtMs: nowMs,
              }),
            )
            .catch(() => undefined);
        }
      },
    });

    const originalCreateCredential = sessionMethod.createCredential.bind(sessionMethod);
    const guardedMethod = Object.assign(sessionMethod, {
      createCredential: async (params: Parameters<typeof originalCreateCredential>[0]) => {
        const ctx = (params as { readonly context?: Record<string, unknown> }).context;
        const action = typeof ctx?.action === "string" ? ctx.action : undefined;
        if (action === "close") {
          return await originalCreateCredential(params);
        }
        // topUp is already serialized by mppx's internal channel lock and does not advance vouchers;
        // skipping the voucher slot prevents AB-BA lock inversion while reserving exact gross key
        // limits until the top-up actually lands in onChannelUpdate (or reconciles on-chain).
        if (action === "topUp") {
          const rawAdditional =
            typeof ctx?.additionalDepositRaw === "string" ? Number(ctx.additionalDepositRaw) : 0;
          let createdEntry: PendingTopUpEntry | undefined;
          let usedPlanned = false;
          if (Number.isFinite(rawAdditional) && rawAdditional > 0) {
            const liveRemaining = await runEffect(ledger.remainingMicro(shared.rootThreadId));
            const liveChannelDeposit = Number(shared.channel?.deposit ?? 0n);
            const liveChannelCumulative = Number(shared.channel?.cumulativeAmount ?? 0n);
            const unspentOnChannel = Math.max(0, liveChannelDeposit - liveChannelCumulative);
            if (
              rawAdditional >
              liveRemaining + Math.max(0, Number(input.maxAmountUsd * 1_000_000) - unspentOnChannel)
            ) {
              throw new TempoChannelError({
                status: 402,
                message: "Thread spending budget reached.",
              });
            }
            const unreservedDelta = Math.max(0, rawAdditional - remainingPreReservedTopUp);
            usedPlanned = remainingPreReservedTopUp > 0;
            if (unreservedDelta > 0) {
              const reserved = await coordinator.reserveAdditionalTopUp({
                lane: shared,
                requestedMicro: unreservedDelta,
                feeHeadroomMicro: TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO,
                maxWaitMs: OPEN_WAIT_TIMEOUT_MS,
                ...(input.signal ? { signal: input.signal } : {}),
                readKeyStatus: () =>
                  readScopedKeyStatus(shared.client, shared.config, input.signal),
                reconcilePendingForSigner: () => reconcilePendingForSigner(shared.signerAddress),
              });
              if (!reserved.ok) {
                throw new TempoChannelError({
                  status: reserved.aborted ? 499 : reserved.retryable ? 503 : 402,
                  message: reserved.reason,
                });
              }
              createdEntry = {
                reservation: reserved.reservation,
                beforeDeposit: shared.confirmedDeposit,
                channelId: shared.channel?.channelId,
                dispatched: false,
              };
              activeTopUpReservations.push(createdEntry);
            }
          }
          try {
            const cred = await originalCreateCredential(params);
            input.signal?.throwIfAborted();
            if (createdEntry) {
              createdEntry.dispatched = true;
            }
            if (usedPlanned) {
              plannedTopUpDispatched = true;
              plannedTopUpBeforeDeposit = shared.confirmedDeposit;
            }
            if (Number.isFinite(rawAdditional) && rawAdditional > 0) {
              remainingPreReservedTopUp = Math.max(0, remainingPreReservedTopUp - rawAdditional);
            }
            return cred;
          } catch (error) {
            if (createdEntry) {
              const idx = activeTopUpReservations.indexOf(createdEntry);
              if (idx >= 0) activeTopUpReservations.splice(idx, 1);
              createdEntry.reservation.release();
            }
            throw error;
          }
        }
        // Acquire the Effect Semaphore voucher permit BEFORE reading/signing so every initial call
        // and mid-stream payment-need-voucher POST is signed and delivered monotonically.
        const releaseSlot = await shared.locks.acquireVoucherPermit(input.signal);
        let handedOff = false;
        try {
          if (
            action === "voucher" &&
            typeof ctx?.cumulativeAmountRaw === "string" &&
            /^\d+$/.test(ctx.cumulativeAmountRaw) &&
            BigInt(ctx.cumulativeAmountRaw) <= shared.lastAcceptedVoucherAmount
          ) {
            handedOff = true;
            input.onVoucherSlotAcquired?.(releaseSlot, {
              duplicate: true,
              signedCumulative: shared.lastAcceptedVoucherAmount,
            });
            return "Payment duplicate-satisfied";
          }
          let deltaMicro = 0;
          let signedCumulative = shared.channel?.cumulativeAmount ?? 0n;
          if (
            typeof ctx?.cumulativeAmountRaw === "string" &&
            /^\d+$/.test(ctx.cumulativeAmountRaw)
          ) {
            const target = BigInt(ctx.cumulativeAmountRaw);
            const current = shared.channel?.cumulativeAmount ?? 0n;
            if (target > current) {
              deltaMicro = Number(target - current);
            }
            signedCumulative = target;
          } else {
            const challengeReq = (
              params.challenge as { readonly request?: { readonly amount?: unknown } }
            )?.request;
            const rawAmt =
              typeof challengeReq?.amount === "string" ? Number(challengeReq.amount) : 0;
            if (Number.isFinite(rawAmt) && rawAmt > 0) {
              deltaMicro = Math.round(rawAmt);
            }
            signedCumulative = (shared.channel?.cumulativeAmount ?? 0n) + BigInt(deltaMicro);
          }
          if (deltaMicro > 0) {
            await input.onVoucherDelta(deltaMicro);
          }
          const cred = await originalCreateCredential(params);
          if (shared.channel && shared.channel.cumulativeAmount > signedCumulative) {
            signedCumulative = shared.channel.cumulativeAmount;
          }
          handedOff = true;
          input.onVoucherSlotAcquired?.(releaseSlot, {
            duplicate: false,
            signedCumulative,
          });
          return cred;
        } finally {
          if (!handedOff) {
            releaseSlot();
          }
        }
      },
    });

    const mppx = Mppx.create({
      polyfill: false,
      fetch: input.customFetch ?? fetchFn,
      methods: [guardedMethod],
    });
    return {
      fetch: mppx.fetch,
      releaseUnusedPlannedReservation,
      finishTopUpReservations,
    };
  };

  const cancelIdleFiber = async (entry: SharedBudgetChannel) => {
    const fiber = entry.idleFiber;
    entry.idleFiber = undefined;
    if (fiber) {
      await runEffect(Fiber.interrupt(fiber).pipe(Effect.ignore));
    }
  };

  const scheduleIdleFiber = (entry: SharedBudgetChannel) => {
    void cancelIdleFiber(entry).then(async () => {
      if (entry.inFlight > 0 || !entry.channel?.opened) return;
      const fiber = await runEffect(
        Effect.forkIn(
          Effect.sleep(Duration.millis(idleCloseMs)).pipe(
            Effect.andThen(Effect.promise(() => entry.settleNow().catch(() => undefined))),
            Effect.asVoid,
          ),
          channelScope,
        ),
      );
      entry.idleFiber = fiber;
    });
  };

  const laneKeyFor = (baseKey: string, laneIndex: number): string =>
    laneIndex === 0 ? baseKey : `${baseKey}:lane:${laneIndex}`;

  const getOrCreateLane = async (
    rootThreadId: ThreadId,
    config: TempoSigningConfig,
    laneIndex: number,
    signal?: AbortSignal,
  ): Promise<SharedBudgetChannel> => {
    const signerAddress = privateKeyToAccount(config.payerKey).address;
    const baseKey = `${rootThreadId}:${config.url}:${signerAddress.toLowerCase()}`;
    const poolKey = laneKeyFor(baseKey, laneIndex);
    const existing = pool.get(poolKey);
    if (existing) return existing;

    const pendingInit = poolInitLocks.get(poolKey);
    if (pendingInit) return pendingInit;

    const initPromise = (async (): Promise<SharedBudgetChannel> => {
      const { account, client, chain } = await connectTempoSigner({
        key: config.payerKey,
        ...(config.rootAccount ? { account: config.rootAccount } : {}),
        ...(config.authorization ? { authorization: config.authorization } : {}),
        chainId: config.chainId,
        ...(config.rpcUrl ? { rpcUrl: config.rpcUrl } : {}),
        ...(signal ? { signal } : {}),
      });
      const chatUrl = `${config.url}/v1/chat/completions`;
      const gen = laneGenByPoolKey.get(poolKey) ?? 0;
      const storeNamespace = `chan:${poolKey}:g${gen}`;
      const rawStore = coordinator.makeScopedChannelStore(storeNamespace);
      // Only wait for in-flight reconciliation when the stored entry is actually marked uncertainTopUp,
      // so mppx's own onUncertainFunding read is never delayed behind reconciliation.
      const channelStore: ChannelStore = {
        get: async (key) => {
          const current = await rawStore.get(key);
          if (
            entry.reconcilePromise &&
            !entry.closingPromise &&
            (current as { readonly uncertainTopUp?: boolean } | undefined)?.uncertainTopUp
          ) {
            await entry.reconcilePromise.catch(() => undefined);
            return await rawStore.get(key);
          }
          return current;
        },
        set: (item) => rawStore.set(item),
        delete: (key) => rawStore.delete(key),
      };

      const entry: SharedBudgetChannel = {
        baseKey,
        poolKey,
        storeNamespace,
        rootThreadId,
        chatUrl,
        signerAddress,
        config,
        account,
        client,
        chain,
        channelStore,
        locks: coordinator.makeChannelSessionLocks(),
        channel: undefined,
        confirmedDeposit: 0n,
        uncertainTopUp: false,
        reconcilePromise: undefined,
        lastAcceptedVoucherAmount: 0n,
        inFlight: 0,
        headerInFlight: 0,
        pendingCalls: 0,
        pendingFundingMicro: 0,
        activeStreams: new Set(),
        drainWaiters: [],
        closingPromise: undefined,
        idleFiber: undefined,
        settleNow: async (settleOpts) => {
          if (entry.closingPromise) return await entry.closingPromise;
          const runClose = (async (): Promise<string | undefined> => {
            await cancelIdleFiber(entry);
            if (settleOpts?.abortActive && entry.inFlight > 0) {
              for (const controller of entry.activeStreams) {
                controller.abort();
              }
              await Promise.race([
                new Promise<void>((resolve) => {
                  if (entry.inFlight === 0) resolve();
                  else entry.drainWaiters.push(resolve);
                }),
                new Promise<void>((resolve) => {
                  void runEffect(Effect.sleep(Duration.millis(2_000))).then(resolve);
                }),
              ]);
            }
            const active = entry.channel;
            const wasUncertainTopUp = entry.uncertainTopUp;
            if (!active || !active.opened) {
              if (pool.get(entry.poolKey) === entry) pool.delete(entry.poolKey);
              if (wasUncertainTopUp) {
                await deleteNamespaceStoreEntries(storeNamespace);
              }
              coordinator.notifyLaneAvailable(baseKey);
              return undefined;
            }
            entry.channel = undefined;
            entry.confirmedDeposit = 0n;
            entry.uncertainTopUp = false;
            entry.lastAcceptedVoucherAmount = 0n;
            // Evict closed lanes from the pool so subsequent fast batches share a single fresh Lane 0.
            if (pool.get(entry.poolKey) === entry) pool.delete(entry.poolKey);
            const res = await closeChannel({
              channelId: active.channelId,
              ...(active.descriptor ? { descriptor: active.descriptor } : {}),
              cumulativeAmount: active.cumulativeAmount,
              chatUrl,
              chainId: config.chainId,
              storeNamespace,
              signerAddress,
              account,
              client,
              chain,
              ...(config.rpcUrl ? { rpcUrl: config.rpcUrl } : {}),
              ...(settleOpts?.signal ? { signal: settleOpts.signal } : {}),
              channelStore,
              ...(config.expectedRecipients
                ? { expectedRecipients: config.expectedRecipients }
                : {}),
            });
            // Even if close stays pending for background recovery, clear the poisoned uncertainTopUp
            // session cache entry so the thread's next message opens a fresh channel cleanly.
            if (wasUncertainTopUp) {
              await deleteNamespaceStoreEntries(storeNamespace, active.channelId);
            }
            coordinator.notifyLaneAvailable(baseKey);
            return res.txUrl;
          })();
          entry.closingPromise = runClose;
          try {
            return await runClose;
          } finally {
            if (entry.closingPromise === runClose) {
              entry.closingPromise = undefined;
            }
          }
        },
      };

      pool.set(poolKey, entry);
      return entry;
    })();

    poolInitLocks.set(poolKey, initPromise);
    try {
      return await initPromise;
    } finally {
      poolInitLocks.delete(poolKey);
    }
  };

  yield* ledger.onPauseOrRevoke((target) =>
    Effect.promise(async () => {
      const callSets =
        target === "all" ? [...activeCalls.values()] : [activeCalls.get(target)].filter(Boolean);
      for (const set of callSets) {
        for (const controller of set!) {
          controller.abort("spend_paused_or_revoked");
        }
      }
      const targets =
        target === "all"
          ? [...pool.values()]
          : [...pool.values()].filter((entry) => entry.rootThreadId === target);
      for (const entry of targets) {
        pool.delete(entry.poolKey);
        await entry.settleNow({ abortActive: true }).catch(() => {});
      }
    }).pipe(Effect.ignore),
  );

  const listOrphanedOpeningRows = Effect.gen(function* () {
    const allStored = yield* ledger.channelStore.list().pipe(Effect.orElseSucceed(() => []));
    const liveIds = new Set<string>();
    for (const entry of pool.values()) {
      if (entry.channel?.channelId) {
        liveIds.add(entry.channel.channelId.toLowerCase());
      }
    }
    return allStored.filter((row) => {
      if (!row.key.startsWith(OPENING_KEY_PREFIX)) return false;
      const id = row.key.slice(OPENING_KEY_PREFIX.length).toLowerCase();
      if (liveIds.has(id)) return false;
      const rec = parseJsonSafe(row.value) as RecoveryRecord | undefined;
      return !coordinator.isBusy(rec?.storeNamespace, id);
    });
  });

  const recoverPendingOpenRouterGenerations = Effect.fn(
    "TempoChannel.recoverPendingOpenRouterGenerations",
  )(function* () {
    const allStored = yield* ledger.channelStore.list().pipe(Effect.orElseSucceed(() => []));
    const pendingRows = allStored.filter((row) => row.key.startsWith(OPENROUTER_PENDING_PREFIX));
    if (pendingRows.length === 0) return;
    const apiKey = yield* wallet.getOpenRouterApiKey();
    if (!apiKey) return;

    const nowMs = yield* Clock.currentTimeMillis;
    for (const row of pendingRows) {
      const parsed = parseJsonSafe(row.value) as PendingOpenRouterGeneration | undefined;
      if (!parsed?.generationId) {
        yield* ledger.channelStore.delete(row.key).pipe(Effect.ignore);
        continue;
      }
      if (parsed.nextRetryAfterMs !== undefined && nowMs < parsed.nextRetryAfterMs) {
        continue;
      }
      const lookedUp = yield* Effect.promise(() =>
        lookupOpenRouterGenerationCostMicro(fetchFn, apiKey, parsed.generationId),
      );
      if (lookedUp.status === "found") {
        // Delete pending record ONLY when reconciliation actually updated a ledger row!
        const updated = yield* ledger
          .reconcileByExternalId({
            externalId: `${OPENROUTER_GEN_EXTERNAL_PREFIX}${parsed.generationId}`,
            ...(parsed.chargeId ? { chargeId: parsed.chargeId } : {}),
            actualMicro: lookedUp.costMicro,
            confirmed: true,
          })
          .pipe(Effect.orElseSucceed(() => false));
        if (updated) {
          yield* ledger.channelStore.delete(row.key).pipe(Effect.ignore);
        }
        continue;
      }
      const nextAttempts = (parsed.attempts ?? 0) + 1;
      const nextNotFoundCount =
        (parsed.notFoundCount ?? 0) + (lookedUp.status === "not_found" ? 1 : 0);
      // Release to $0 ONLY after 3 explicit HTTP 404 responses (never from 5xx retries + 1 404).
      if (lookedUp.status === "not_found" && nextNotFoundCount >= 3) {
        const updated = yield* ledger
          .reconcileByExternalId({
            externalId: `${OPENROUTER_GEN_EXTERNAL_PREFIX}${parsed.generationId}`,
            ...(parsed.chargeId ? { chargeId: parsed.chargeId } : {}),
            actualMicro: 0,
            confirmed: true,
          })
          .pipe(Effect.orElseSucceed(() => false));
        if (updated) {
          yield* ledger.channelStore.delete(row.key).pipe(Effect.ignore);
        }
        continue;
      }
      // Retain unresolved pending generations with capped hourly backoff after 5 fast retries (never drop silently).
      const nextRetryAfterMs =
        nextAttempts >= FAST_RETRY_ATTEMPTS ? nowMs + HOURLY_BACKOFF_MS : undefined;
      yield* ledger.channelStore
        .set(
          row.key,
          encodeJsonUnknown({
            ...(parsed.chargeId ? { chargeId: parsed.chargeId } : {}),
            generationId: parsed.generationId,
            attempts: nextAttempts,
            notFoundCount: nextNotFoundCount,
            ...(nextRetryAfterMs !== undefined ? { nextRetryAfterMs } : {}),
          }),
        )
        .pipe(Effect.ignore);
    }
  });

  const recoverOrphanedChannels: TempoChannelServiceShape["recoverOrphanedChannels"] = Effect.fn(
    "TempoChannel.recoverOrphanedChannels",
  )(function* () {
    const openingRows = yield* listOrphanedOpeningRows;
    for (const row of openingRows) {
      const rec = parseJsonSafe(row.value) as RecoveryRecord | undefined;
      if (!rec?.channelId || !rec.chatUrl) {
        yield* ledger.channelStore.delete(row.key).pipe(Effect.ignore);
        continue;
      }
      const storeNamespace = rec.storeNamespace || `recovery:${rec.channelId}`;
      // Claim the namespace synchronously BEFORE any async step so a concurrent live call
      // cannot race into reusing this channel while signer lookup / setup is in flight.
      const releaseClaim = coordinator.tryClaimRecoveryClose(storeNamespace, rec.channelId);
      if (!releaseClaim) continue;

      yield* Effect.gen(function* () {
        // Re-verify live ownership immediately before finalizing or closing.
        const idLower = rec.channelId.toLowerCase();
        const isLive =
          coordinator.isNamespaceActive(storeNamespace) ||
          coordinator.isChannelInFlight(idLower) ||
          Array.from(pool.values()).some((e) => e.channel?.channelId.toLowerCase() === idLower);
        if (isLive) return;

        const finalize = async (settledMicro: number, txUrl?: string) => {
          await runEffect(ledger.attachChannelTxUrl(rec.channelId, txUrl, settledMicro, true));
          await cleanupClosedChannel(storeNamespace, rec.channelId);
          await runEffect(ledger.notifyChanged());
        };

        // If authoritative settlement evidence was already persisted before a ledger failure,
        // finalize directly without requiring a live signer or RPC (works even after revoke/disconnect).
        if (rec.verifiedSettledMicro !== undefined) {
          const { verifiedSettledMicro, verifiedTxUrl } = rec;
          const finalized = yield* Effect.tryPromise({
            try: () => finalize(verifiedSettledMicro, verifiedTxUrl).then(() => true),
            catch: () => undefined,
          }).pipe(Effect.orElseSucceed(() => false));
          if (finalized) return;
        }

        const config =
          (rec.signerAddress
            ? yield* wallet.getSigningConfigBySigner(rec.signerAddress)
            : undefined) ?? (yield* wallet.getSigningConfig());

        yield* Effect.tryPromise({
          try: async () => {
            const chainId = rec.chainId || config?.chainId || Chain.mainnet.id;
            const chain = chainId === Chain.testnet.id ? Chain.testnet : Chain.mainnet;
            const rpcUrl = config?.rpcUrl ?? rec.rpcUrl;
            const readClient: Client = createClient({
              chain,
              transport: http(rpcUrl, { retryCount: 0, timeout: 15_000 }),
            });
            // Recover authoritative on-chain ChannelClosed logs (and proven TIP-1011 supersession)
            // before checking signing config or connecting the signer so key expiry and keychain
            // outages cannot stall settlement once closure evidence is on-chain.
            const maxChunks = historicalScanChunks(
              rec.createdAtMs,
              await runEffect(Clock.currentTimeMillis),
            );
            const closedLog = await readChannelClosedLog(readClient, rec.channelId, { maxChunks });
            if (closedLog.status === "found") {
              const txUrl = closedLog.txHash
                ? explorerTxUrl(chain, closedLog.txHash)
                : rec.withdrawTxHash
                  ? explorerTxUrl(chain, rec.withdrawTxHash)
                  : undefined;
              await coordinator.withNamespaceClose(storeNamespace, async () => {
                await persistOpeningRecord({
                  ...rec,
                  verifiedSettledMicro: closedLog.settledMicro,
                  ...(txUrl ? { verifiedTxUrl: txUrl } : {}),
                });
                await finalize(closedLog.settledMicro, txUrl);
              });
              return;
            }
            let provenNeverOpened = false;
            if (rec.opened === false && rec.usedKeyAuthorization) {
              const probed = await probeOpenOnChain(
                readClient,
                rec.channelId,
                true,
                await otherKeyAuthOpensFor(rec.signerAddress, rec.channelId),
                maxChunks,
              );
              if (probed.kind === "proven_superseded") {
                await coordinator.withNamespaceClose(storeNamespace, () => finalize(0));
                return;
              }
              if (probed.kind === "pending" && config) {
                const keyStatus = await readScopedKeyStatus(readClient, config);
                if (
                  keyStatus.ok &&
                  !keyStatus.registered &&
                  !keyStatus.cached &&
                  privateKeyToAccount(config.payerKey).address.toLowerCase() ===
                    rec.signerAddress.toLowerCase()
                ) {
                  provenNeverOpened = true;
                }
              }
            }
            if (!config) return;
            const { account, client } = await connectTempoSigner({
              key: config.payerKey,
              ...(config.rootAccount ? { account: config.rootAccount } : {}),
              ...(config.authorization ? { authorization: config.authorization } : {}),
              chainId,
              ...(rpcUrl ? { rpcUrl } : {}),
            });
            // Re-read the scoped channel store so retries never use a stale cumulativeAmount.
            let latestCumulative = BigInt(rec.cumulativeAmount || "0");
            const storedRows = await runEffect(
              ledger.channelStore.list().pipe(Effect.orElseSucceed(() => [])),
            );
            const nsPrefix = `${storeNamespace}:`;
            for (const entry of storedRows) {
              if (!entry.key.startsWith(nsPrefix)) continue;
              const parsed = parseJsonSafe(entry.value);
              if (
                typeof parsed?.channelId === "string" &&
                parsed.channelId.toLowerCase() === idLower &&
                typeof parsed.cumulativeAmount === "string" &&
                /^\d+$/.test(parsed.cumulativeAmount)
              ) {
                const storedAmt = BigInt(parsed.cumulativeAmount);
                if (storedAmt > latestCumulative) latestCumulative = storedAmt;
              }
            }
            await closeChannel({
              channelId: rec.channelId,
              ...(rec.descriptor ? { descriptor: rec.descriptor } : {}),
              cumulativeAmount: latestCumulative,
              chatUrl: rec.chatUrl,
              chainId,
              storeNamespace,
              signerAddress: rec.signerAddress,
              account,
              client,
              chain,
              ...(rpcUrl ? { rpcUrl } : {}),
              channelStore: coordinator.makeScopedChannelStore(storeNamespace),
              ...(config.expectedRecipients
                ? { expectedRecipients: config.expectedRecipients }
                : {}),
              ...(rec.opened !== undefined ? { opened: rec.opened } : {}),
              ...(rec.usedKeyAuthorization ? { usedKeyAuthorization: true } : {}),
              ...(provenNeverOpened ? { provenNeverOpened: true } : {}),
              ...(rec.createdAtMs !== undefined ? { createdAtMs: rec.createdAtMs } : {}),
              ...(rec.withdrawnAtMs !== undefined ? { withdrawnAtMs: rec.withdrawnAtMs } : {}),
              ...(rec.withdrawTxHash ? { withdrawTxHash: rec.withdrawTxHash } : {}),
              ...(rec.verifiedSettledMicro !== undefined
                ? { verifiedSettledMicro: rec.verifiedSettledMicro }
                : {}),
              ...(rec.verifiedTxUrl ? { verifiedTxUrl: rec.verifiedTxUrl } : {}),
              ...(rec.failedAttempts !== undefined ? { failedAttempts: rec.failedAttempts } : {}),
            });
          },
          catch: () => undefined,
        }).pipe(Effect.ignore);
      }).pipe(Effect.ensuring(Effect.sync(releaseClaim)));
    }

    yield* recoverPendingOpenRouterGenerations();
  });

  const settleAll: TempoChannelServiceShape["settleAll"] = Effect.fn("TempoChannel.settleAll")(
    function* () {
      const currentController = shutdownReconcilers;
      const shutdownSignal = currentController.signal;
      const entries = [...pool.values(), ...evictedUncertainLanes];
      pool.clear();
      evictedUncertainLanes.clear();

      const runShutdown = Effect.gen(function* () {
        yield* Effect.forEach(
          entries,
          (entry) =>
            Effect.promise(() =>
              entry.settleNow({ abortActive: true, signal: shutdownSignal }).catch(() => {}),
            ),
          { concurrency: 4 },
        );
        if (drainingUncertainLanes.size > 0) {
          yield* Effect.forEach(
            [...drainingUncertainLanes],
            (pending) => Effect.promise(() => pending.catch(() => undefined)),
            { concurrency: "unbounded" },
          );
        }
      });

      const deadlineFiber = yield* Effect.forkChild(
        Effect.sleep(Duration.millis(SHUTDOWN_ABORT_MS)).pipe(
          Effect.andThen(Effect.sync(() => currentController.abort())),
        ),
      );
      const outcome = yield* Effect.raceFirst(
        runShutdown.pipe(Effect.as("done" as const)),
        Effect.sleep(Duration.millis(SHUTDOWN_HARD_CAP_MS)).pipe(Effect.as("timeout" as const)),
      ).pipe(Effect.ensuring(Fiber.interrupt(deadlineFiber)));

      if (shutdownSignal.aborted || outcome === "timeout") {
        currentController.abort();
        shutdownReconcilers = makeAbortController();
      }
    },
    Effect.ignore,
  );

  const getUnsettledChannelCount: TempoChannelServiceShape["getUnsettledChannelCount"] = () =>
    listOrphanedOpeningRows.pipe(Effect.map((rows) => rows.length));

  const assertSpendAllowed = Effect.fnUntraced(function* (
    rootThreadId: ThreadId,
    controller: AbortController,
    opts?: { readonly runId?: string; readonly isToolCall?: boolean },
  ) {
    if (
      controller.signal.aborted ||
      !(yield* ledger.canDispatchPaidCall({
        rootThreadId,
        ...(opts?.runId ? { runId: opts.runId } : {}),
        ...(opts?.isToolCall !== undefined ? { isToolCall: opts.isToolCall } : {}),
      }))
    ) {
      return yield* new TempoChannelError({
        status: 402,
        message: "Spending was paused or disabled for this thread before dispatch.",
      });
    }
  });

  /**
   * Minimal scoped charge wrapper shared by Tempo and OpenRouter.
   * Guarantees zero leaked holds on pre-dispatch errors and safe conservative settlement on exit.
   */
  const withScopedCharge = Effect.fn("TempoChannel.withScopedCharge")(function* <A>(input: {
    readonly rootThreadId: ThreadId;
    readonly threadId: ThreadId;
    readonly providerTurnId?: string;
    readonly runId?: string;
    readonly chargeId: string;
    readonly source: "tempo" | "openrouter";
    readonly label: string;
    readonly reason?: string;
    readonly initialHoldMicro: number;
    readonly isToolCall: boolean;
    readonly signal?: AbortSignal;
    readonly run: (charge: ScopedChargeHandle) => Effect.Effect<A, TempoChannelError>;
  }) {
    const controller = makeAbortController();
    if (input.signal?.aborted) {
      return yield* new TempoChannelError({
        status: 402,
        message: "Request was cancelled before dispatch.",
      });
    }
    const unregister = registerActiveCall(input.rootThreadId, controller);
    const onInputAbort = () => controller.abort();
    input.signal?.addEventListener("abort", onInputAbort, { once: true });
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      input.signal?.removeEventListener("abort", onInputAbort);
      unregister();
    };

    const reservation = yield* ledger
      .reserve({
        rootThreadId: input.rootThreadId,
        threadId: input.threadId,
        ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
        ...(input.runId ? { runId: input.runId } : {}),
        chargeId: input.chargeId,
        source: input.source,
        label: input.label,
        ...(input.reason ? { reason: input.reason } : {}),
        amountMicro: input.initialHoldMicro,
        isToolCall: input.isToolCall,
      })
      .pipe(
        Effect.onError(() => Effect.sync(release)),
        Effect.mapError((err) => new TempoChannelError({ status: 402, message: err.message })),
      );

    let currentHoldMicro = input.initialHoldMicro;
    let settled = false;
    let dispatched = false;
    let streamOwned = false;
    let floorMicro = 0;
    let externalId: string | undefined;

    const settle: ScopedChargeHandle["settle"] = (outcome) => {
      release();
      if (settled) return Effect.void;
      settled = true;
      const resolvedExternalId = outcome.externalId ?? externalId;
      return ledger.settle({
        chargeId: input.chargeId,
        heldMicro: currentHoldMicro,
        actualMicro: outcome.actualMicro,
        confirmed: outcome.confirmed,
        ...(outcome.estimated ? { estimated: true } : {}),
        ...(outcome.uncertain ? { uncertain: true } : {}),
        ...(resolvedExternalId ? { externalId: resolvedExternalId } : {}),
        ...(outcome.inputTokens !== undefined ? { inputTokens: outcome.inputTokens } : {}),
        ...(outcome.outputTokens !== undefined ? { outputTokens: outcome.outputTokens } : {}),
        ...(outcome.pendingRecovery ? { pendingRecovery: outcome.pendingRecovery } : {}),
      });
    };

    return yield* input
      .run({
        budget: () => ({
          holdMicro: currentHoldMicro,
          remainingAfterMicro: reservation.remainingAfterMicro,
        }),
        controller,
        increaseHold: async (extraMicro) => {
          const ok = await runEffect(ledger.increaseHold(input.chargeId, extraMicro));
          if (ok) currentHoldMicro += extraMicro;
          return ok;
        },
        markDispatched: (meta) => {
          dispatched = true;
          if (meta?.floorMicro !== undefined) floorMicro = Math.max(floorMicro, meta.floorMicro);
          if (meta?.externalId !== undefined) externalId = meta.externalId;
          if (meta?.streamOwned) streamOwned = true;
        },
        settle,
      })
      .pipe(
        Effect.onExit(() => {
          if (streamOwned) return Effect.void;
          return settle({
            actualMicro: dispatched ? Math.max(floorMicro, currentHoldMicro) : floorMicro,
            confirmed: !dispatched && floorMicro === 0,
            ...(dispatched ? { uncertain: true } : {}),
          });
        }),
      );
  });

  const executeTempoChatCompletion = Effect.fn("TempoChannel.executeTempoChatCompletion")(
    function* (params: {
      readonly input: Parameters<TempoChannelServiceShape["executeChatCompletion"]>[0];
      readonly initialTempo: TempoSigningConfig;
      readonly chargeId: string;
      readonly label: string;
      readonly bounded: {
        readonly body: string;
        readonly estimatedMaxMicro: number;
        readonly maxTokens: number;
      };
    }) {
      const { input, initialTempo: rawInitialTempo, chargeId, label, bounded } = params;
      const initialTempo = resolveGatewayTempoConfig(rawInitialTempo, input.backend);
      const isBoundless = input.backend === "boundless" || isBoundlessGatewayUrl(initialTempo.url);
      const isStream = parseJsonSafe(bounded.body)?.stream === true;
      const isMeteredStream = isBoundless && isStream;
      const chatUrl = `${initialTempo.url}/v1/chat/completions`;
      const { address: tokenAddress } = tempoTokenForChain(initialTempo.chainId);
      const probeMppx = Mppx.create({
        polyfill: false,
        fetch: fetchFn,
        methods: [
          tempo.session({
            currencies: [tokenAddress],
            decimals: 6,
            allowedChainIds: [initialTempo.chainId],
            escrow: TEMPO_ESCROW,
            ...(initialTempo.expectedRecipients
              ? { expectedRecipients: initialTempo.expectedRecipients }
              : {}),
          }),
        ],
      });
      const initialSignerAddr = privateKeyToAccount(initialTempo.payerKey).address.toLowerCase();
      const existingBoundlessChannelId = isBoundless
        ? [...pool.values()].find(
            (e) =>
              e.baseKey === `${input.rootThreadId}:${initialTempo.url}:${initialSignerAddr}` &&
              !e.closingPromise &&
              !e.uncertainTopUp &&
              e.channel?.opened,
          )?.channel?.channelId
        : undefined;
      const reqInit: RequestInit = {
        method: "POST",
        body: bounded.body,
        headers: {
          "content-type": "application/json",
          accept: "text/event-stream",
          ...(isMeteredStream ? { "x-mpp-metered-stream": "1" } : {}),
          ...(existingBoundlessChannelId ? { "Payment-Session": existingBoundlessChannelId } : {}),
        },
      };

      const prepareChallenge = () =>
        Effect.tryPromise({
          try: (effectSignal) =>
            probeMppx.prepareRequest(chatUrl, {
              ...reqInit,
              signal: input.signal ?? effectSignal,
            }),
          catch: (cause) => tempoAttemptEnv.mapError(cause),
        });

      let prepared = yield* prepareChallenge();
      if (!prepared.payment) {
        return yield* Effect.promise(() => sanitizeTempoErrorResponse(prepared.response));
      }

      let quote = parseChallengeQuote(prepared.payment.challenge);
      const initialHoldMicro =
        quote.unitType === "request"
          ? Math.max(1, quote.amountMicro)
          : Math.max(bounded.estimatedMaxMicro, quote.amountMicro * bounded.maxTokens);

      let retriedKeyAlreadyRegistered = false;
      let retriedKeyRefresh = false;

      for (let attempt = 0; attempt < 3; attempt += 1) {
        const attemptChargeId = attempt === 0 ? chargeId : `${chargeId}:r${attempt}`;
        let retryAfterKeyRefresh: { readonly neededMicro: number } | undefined;
        let retryAfterKeyRegistered:
          | {
              readonly signerAddress: Address;
              readonly config: TempoSigningConfig;
              readonly lane: SharedBudgetChannel;
            }
          | undefined;

        const outcome = yield* withScopedCharge<
          { readonly kind: "response"; readonly response: Response } | { readonly kind: "retry" }
        >({
          rootThreadId: input.rootThreadId,
          threadId: input.threadId,
          ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
          ...(input.runId ? { runId: input.runId } : {}),
          chargeId: attemptChargeId,
          source: "tempo",
          label,
          ...(input.reason ? { reason: input.reason } : {}),
          initialHoldMicro,
          isToolCall: input.isToolCall ?? false,
          ...(input.signal ? { signal: input.signal } : {}),
          run: Effect.fn("TempoChannel.runTempoCharge")(function* (charge) {
            const nowMs = yield* Clock.currentTimeMillis;
            if (
              quote.expiresAtMs !== undefined &&
              nowMs + CHALLENGE_EXPIRY_SKEW_MS >= quote.expiresAtMs
            ) {
              prepared = yield* prepareChallenge();
              if (!prepared.payment) {
                yield* charge.settle({ actualMicro: 0, confirmed: true });
                return { kind: "response" as const, response: prepared.response };
              }
              quote = parseChallengeQuote(prepared.payment.challenge);
            }

            const rawActiveTempo = yield* wallet.getSigningConfig(input.rootThreadId);
            if (!rawActiveTempo) {
              return yield* new TempoChannelError({
                status: 402,
                message: "Re-authorize this thread's Tempo budget with your passkey to continue.",
              });
            }
            const activeTempo = resolveGatewayTempoConfig(rawActiveTempo, input.backend);

            const signerAddress = privateKeyToAccount(activeTempo.payerKey).address;
            const baseKey = `${input.rootThreadId}:${activeTempo.url}:${signerAddress.toLowerCase()}`;
            const { holdMicro, remainingAfterMicro } = charge.budget();

            return yield* Effect.scoped(
              Effect.gen(function* () {
                const acquired = yield* coordinator.acquireChannelLaneScoped<
                  SharedBudgetChannel,
                  TempoChannelError
                >({
                  baseKey,
                  signerAddress,
                  initialHoldMicro,
                  unencumberedMicro: holdMicro + remainingAfterMicro,
                  defaultBatchDepositMicro: DEFAULT_BATCH_DEPOSIT_MICRO,
                  feeHeadroomMicro: TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO,
                  maxLanes: MAX_CONCURRENT_LANES,
                  spilloverWaitMs: laneSpilloverWaitMs,
                  maxWaitMs: OPEN_WAIT_TIMEOUT_MS,
                  allowImmediateShare: quote.unitType === "request" && !isMeteredStream,
                  signal: charge.controller.signal,
                  listLanes: () =>
                    [...pool.values()].filter(
                      (e) => e.baseKey === baseKey && !e.closingPromise && !e.uncertainTopUp,
                    ),
                  hasLane: (laneIndex) => {
                    const key = laneKeyFor(baseKey, laneIndex);
                    return pool.has(key) || poolInitLocks.has(key);
                  },
                  createLane: (laneIndex) =>
                    getOrCreateLane(
                      input.rootThreadId,
                      activeTempo,
                      laneIndex,
                      charge.controller.signal,
                    ),
                  readKeyStatus: (lane) =>
                    readScopedKeyStatus(lane.client, activeTempo, charge.controller.signal),
                  reconcilePendingForSigner: () => reconcilePendingForSigner(signerAddress),
                  onTimeout: () =>
                    new TempoChannelError({
                      status: 504,
                      message: "Timed out waiting for Tempo payment channel lane.",
                    }),
                  onRpcUnavailable: (reason) =>
                    new TempoChannelError({ status: 503, message: reason }),
                  onAborted: () =>
                    new TempoChannelError({ status: 499, message: "Request cancelled." }),
                  mapError: tempoAttemptEnv.mapError,
                });

                const shared = acquired.lane;
                if (shared.closingPromise) {
                  yield* Effect.promise(() => shared.closingPromise!.catch(() => undefined));
                }

                if (acquired.needsKeyRefresh) {
                  if (!retriedKeyRefresh && activeTempo.rootAccount) {
                    retriedKeyRefresh = true;
                    retryAfterKeyRefresh = {
                      neededMicro: initialHoldMicro + remainingAfterMicro,
                    };
                    return { kind: "retry" as const };
                  }
                  return yield* new TempoChannelError({
                    status: 402,
                    message:
                      "Tempo spending key allowance is exhausted. Re-authorize a fresh key in the Wallet.",
                  });
                }

                yield* assertSpendAllowed(input.rootThreadId, charge.controller, {
                  ...(input.runId ? { runId: input.runId } : {}),
                  isToolCall: input.isToolCall ?? false,
                });

                const estRemaining = estimatedScopedKeyRemainingMicro(activeTempo);
                const estAvailable =
                  estRemaining !== undefined
                    ? Math.max(
                        0,
                        estRemaining -
                          TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO -
                          coordinator.getReservedMicro(signerAddress),
                      )
                    : undefined;
                const preferredTopUpBatchMicro =
                  estAvailable === undefined ||
                  estAvailable >= DEFAULT_BATCH_DEPOSIT_MICRO * MAX_CONCURRENT_LANES
                    ? DEFAULT_BATCH_DEPOSIT_MICRO
                    : 1;

                const attemptResult = yield* runTempoChatAttempt({
                  env: tempoAttemptEnv,
                  shared,
                  charge,
                  preparedResponse: prepared.response,
                  reqInit,
                  quoteAmountMicro: quote.amountMicro,
                  initialHoldMicro,
                  preferredTopUpBatchMicro,
                  plannedReservation: acquired.reservation,
                  ...(!retriedKeyAlreadyRegistered
                    ? {
                        resolveRejectedInlineKeyOpen: async (channelId) => {
                          const probeSignal = AbortSignal.timeout(5_000);
                          const probeClient: Client = createClient({
                            chain: shared.chain,
                            transport: http(shared.config.rpcUrl, {
                              retryCount: 0,
                              timeout: 5_000,
                              fetchOptions: { signal: probeSignal },
                            }),
                          });
                          const otherOpens = await otherKeyAuthOpensFor(
                            shared.signerAddress,
                            channelId,
                          );
                          const probed = await probeOpenOnChain(
                            probeClient,
                            channelId,
                            true,
                            otherOpens,
                          );
                          if (probed.kind === "proven_superseded") {
                            return "retry_registered";
                          }
                          if (probed.kind !== "pending") {
                            return "keep_uncertain";
                          }
                          const reg = await registerScopedKeyOnChain({
                            config: activeTempo,
                            signal: charge.controller.signal,
                          });
                          if (reg.kind === "registered") {
                            acquired.finishRegistration(true);
                            await runEffect(
                              Effect.logInfo("tempo.channel.key-self-registered", {
                                backend: isBoundless ? "boundless" : "openrouter",
                                chainId: activeTempo.chainId,
                                txHash: reg.txHash,
                                feeMicro: reg.feeMicro,
                              }),
                            );
                            return "retry_registered";
                          }
                          if (reg.kind === "already_registered") {
                            const recheck = await probeOpenOnChain(
                              probeClient,
                              channelId,
                              true,
                              otherOpens,
                            );
                            return recheck.kind === "proven_superseded"
                              ? "retry_registered"
                              : "keep_uncertain";
                          }
                          if (reg.kind === "missing_transfer_scope" && reg.configurable) {
                            await runEffect(
                              Effect.logWarning("tempo.channel.key-needs-reconnect", {
                                backend: isBoundless ? "boundless" : "openrouter",
                                chainId: activeTempo.chainId,
                              }),
                            );
                            return "missing_transfer_scope";
                          }
                          if (reg.kind === "failed") {
                            await runEffect(
                              Effect.logWarning("tempo.channel.key-self-register-failed", {
                                backend: isBoundless ? "boundless" : "openrouter",
                                reason: reg.reason.replace(REDACT_URL_PATTERN, "[redacted]"),
                              }),
                            );
                          }
                          return "keep_uncertain";
                        },
                        makeKeyAlreadyRegisteredError: () =>
                          new TempoChannelError({
                            status: 409,
                            message: KEY_ALREADY_REGISTERED_CODE,
                          }),
                        makeReconnectRequiredError: () =>
                          new TempoChannelError({
                            status: 402,
                            message:
                              "Reconnect your Tempo wallet once in Wallet to activate your spending key on-chain.",
                          }),
                      }
                    : {}),
                  onChannelOpened: () => {
                    acquired.finishRegistration(true);
                    coordinator.notifyLaneAvailable(shared.baseKey);
                    void reconcilePendingForSigner(shared.signerAddress);
                  },
                  onUncertainOpen: (openingId, meta) => {
                    evictUncertainLane(shared);
                    trackUncertainPayment({
                      kind: "open",
                      shared,
                      channelId: openingId,
                      beforeDeposit: 0n,
                      expectedDeltaMicro: acquired.reservation?.amountMicro ?? 0,
                      reservation: acquired.reservation,
                      ...(meta.validBeforeMs !== undefined
                        ? { validBeforeMs: meta.validBeforeMs }
                        : {}),
                      usedKeyAuthorization: meta.usedKeyAuthorization,
                    });
                  },
                  onHeaderSettled: () => coordinator.notifyLaneAvailable(shared.baseKey),
                  onLaneSettled: () => {
                    if (shared.uncertainTopUp && !shared.reconcilePromise) {
                      scheduleUncertainSettle(shared);
                    }
                    coordinator.notifyLaneAvailable(shared.baseKey);
                  },
                  cancelIdle: () => cancelIdleFiber(shared),
                  scheduleIdle: () => scheduleIdleFiber(shared),
                  assertSpendAllowed: () =>
                    runEffect(
                      assertSpendAllowed(input.rootThreadId, charge.controller, {
                        ...(input.runId ? { runId: input.runId } : {}),
                        isToolCall: input.isToolCall ?? false,
                      }),
                    ),
                  attachChargeExternalId: (channelId) =>
                    runEffect(ledger.attachChargeExternalId(attemptChargeId, channelId)),
                  buildCallMppx: (callParams) =>
                    buildCallMppx({
                      shared,
                      ...callParams,
                    }),
                }).pipe(
                  Effect.map((response) => ({ kind: "response" as const, response })),
                  Effect.catch((err) => {
                    if (err.message === KEY_ALREADY_REGISTERED_CODE) {
                      if (!retriedKeyAlreadyRegistered) {
                        retriedKeyAlreadyRegistered = true;
                        retryAfterKeyRegistered = {
                          signerAddress,
                          config: activeTempo,
                          lane: shared,
                        };
                        return Effect.succeed({ kind: "retry" as const });
                      }
                      return Effect.fail(
                        new TempoChannelError({
                          status: 502,
                          message: "Tempo payment channel needs a retry. Please try again.",
                        }),
                      );
                    }
                    return Effect.fail(err);
                  }),
                );

                return attemptResult;
              }),
            );
          }),
        });

        if (outcome.kind === "response") {
          if (outcome.response.status >= 500) {
            yield* Effect.logWarning("tempo.channel.gateway-error", {
              backend: isBoundless ? "boundless" : "openrouter",
              status: outcome.response.status,
              requestId: outcome.response.headers.get("x-request-id") ?? undefined,
            });
          }
          return yield* Effect.promise(() => sanitizeTempoErrorResponse(outcome.response));
        }
        if (retryAfterKeyRegistered) {
          coordinator.markSignerRegistered(retryAfterKeyRegistered.signerAddress);
          markScopedKeyRegistered(retryAfterKeyRegistered.config);
          evictStaleLane(retryAfterKeyRegistered.lane);
          yield* Effect.promise(() =>
            reconcilePendingForSigner(retryAfterKeyRegistered!.signerAddress),
          );
          prepared = yield* prepareChallenge();
          if (!prepared.payment) {
            return yield* Effect.promise(() => sanitizeTempoErrorResponse(prepared.response));
          }
          quote = parseChallengeQuote(prepared.payment.challenge);
          continue;
        }
        if (retryAfterKeyRefresh) {
          yield* wallet
            .clearThreadKey(input.rootThreadId)
            .pipe(
              Effect.mapError(
                (err) => new TempoChannelError({ status: 402, message: err.message }),
              ),
            );
          yield* ledger
            .awaitKeyReauthorization({
              rootThreadId: input.rootThreadId,
              threadId: input.threadId,
              ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
              label,
              neededMicro: retryAfterKeyRefresh.neededMicro,
            })
            .pipe(
              Effect.mapError(
                (err) => new TempoChannelError({ status: 402, message: err.message }),
              ),
            );
        }
      }

      return yield* new TempoChannelError({
        status: 402,
        message: "Unable to authorize Tempo spending key.",
      });
    },
  );

  const executeChatCompletion: TempoChannelServiceShape["executeChatCompletion"] = Effect.fn(
    "TempoChannel.executeChatCompletion",
  )(function* (input) {
    const rawTempo =
      (yield* wallet.getSigningConfig(input.rootThreadId)) ?? (yield* wallet.getSigningConfig());
    const isMainnetDefaultTempo =
      rawTempo !== undefined &&
      rawTempo.chainId === Chain.mainnet.id &&
      rawTempo.url === DEFAULT_TEMPO_OPENROUTER_URL;
    if (input.backend === "boundless" && !rawTempo) {
      return yield* new TempoChannelError({
        status: 402,
        message: "Connect your Tempo wallet in the T3 Wallet to use Boundless models.",
      });
    }
    // On Tempo mainnet, Tempo wallet routes to Boundless metered streaming; OpenRouter models
    // use the user's direct OPENROUTER_API_KEY (per-token billing) instead of upfront MPP quotes.
    const preferDirectOpenRouter = input.backend !== "boundless" && isMainnetDefaultTempo;
    const openRouterKey =
      !rawTempo || preferDirectOpenRouter ? yield* wallet.getOpenRouterApiKey() : undefined;
    const initialTempo = preferDirectOpenRouter ? undefined : rawTempo;
    if (!initialTempo && !openRouterKey) {
      return yield* new TempoChannelError({
        status: 402,
        message: preferDirectOpenRouter
          ? "Tempo wallet uses Boundless for metered per-token models. Pick a Boundless model or add an OpenRouter API key."
          : "Connect your Tempo wallet (or add an OpenRouter API key) in the T3 Wallet first.",
      });
    }

    const label = extractModelLabel(input.rawBody);
    const callSuffix = Buffer.from(yield* random.randomBytes(8)).toString("hex");
    const prefix = input.isToolCall ? "model:tool" : "model";
    const chargeId = input.providerTurnId
      ? `${prefix}:${input.providerTurnId}:${callSuffix}`
      : `${prefix}:${input.threadId}:${callSuffix}`;

    const bounded = yield* Effect.tryPromise({
      try: (effectSignal) =>
        prepareBoundedChatBody(input.rawBody, {
          attachOpenRouterMaxPrice: !initialTempo,
          priceCache,
          signal: input.signal ?? effectSignal,
        }),
      catch: (cause) => tempoAttemptEnv.mapError(cause),
    });
    if (!bounded.ok) {
      return yield* new TempoChannelError({ status: 400, message: bounded.error });
    }

    if (initialTempo) {
      return yield* executeTempoChatCompletion({
        input,
        initialTempo,
        chargeId,
        label,
        bounded,
      });
    }

    return yield* withScopedCharge<Response>({
      rootThreadId: input.rootThreadId,
      threadId: input.threadId,
      ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
      ...(input.runId ? { runId: input.runId } : {}),
      chargeId,
      source: "openrouter",
      label,
      ...(input.reason ? { reason: input.reason } : {}),
      initialHoldMicro: bounded.estimatedMaxMicro,
      isToolCall: input.isToolCall ?? false,
      ...(input.signal ? { signal: input.signal } : {}),
      run: Effect.fn("TempoChannel.runOpenRouterCharge")(function* (charge) {
        yield* assertSpendAllowed(input.rootThreadId, charge.controller, {
          ...(input.runId ? { runId: input.runId } : {}),
          isToolCall: input.isToolCall ?? false,
        });
        return yield* runOpenRouterChatAttempt({
          chargeId,
          charge,
          body: bounded.body,
          openRouterKey: openRouterKey!,
          fetchFn,
          runEffect,
          assertSpendAllowed: () =>
            runEffect(
              assertSpendAllowed(input.rootThreadId, charge.controller, {
                ...(input.runId ? { runId: input.runId } : {}),
                isToolCall: input.isToolCall ?? false,
              }),
            ),
          mapError: (cause) =>
            isTempoChannelError(cause)
              ? cause
              : new TempoChannelError({
                  status: 502,
                  message:
                    cause instanceof Error ? cause.message : "OpenRouter inference request failed.",
                }),
        });
      }),
    });
  });

  const listModels: TempoChannelServiceShape["listModels"] = Effect.fn("TempoChannel.listModels")(
    function* (signal) {
      const tempoConfig = yield* wallet.getSigningConfig();
      const openRouterModelsUrl = `${OPENROUTER_API_BASE}/models`;
      const baseUrl = tempoConfig ? tempoConfig.url : OPENROUTER_API_BASE;
      const modelsUrl = baseUrl.endsWith("/v1") ? `${baseUrl}/models` : `${baseUrl}/v1/models`;
      const fetchModels = (url: string) =>
        Effect.tryPromise({
          try: (effectSignal) => fetchFn(url, { signal: signal ?? effectSignal }),
          catch: () =>
            new TempoChannelError({ status: 502, message: "Failed to load upstream model list." }),
        });
      if (modelsUrl === openRouterModelsUrl) {
        return yield* fetchModels(openRouterModelsUrl);
      }
      const primary = yield* fetchModels(modelsUrl).pipe(Effect.result);
      if (primary._tag === "Success" && primary.success.ok) {
        return primary.success;
      }
      if (primary._tag === "Success") {
        void primary.success.body?.cancel().catch(() => undefined);
      }
      return yield* fetchModels(openRouterModelsUrl);
    },
  );

  const listBoundlessModels: TempoChannelServiceShape["listBoundlessModels"] = Effect.fn(
    "TempoChannel.listBoundlessModels",
  )(function* (signal) {
    const tempoConfig = yield* wallet.getSigningConfig();
    if (!tempoConfig || tempoConfig.chainId !== Chain.mainnet.id) {
      return [];
    }
    return yield* Effect.tryPromise({
      try: (effectSignal) => boundlessCatalog.getModels(signal ?? effectSignal),
      catch: () => undefined,
    }).pipe(Effect.orElseSucceed(() => []));
  });

  const runModelCall: TempoChannelServiceShape["runModelCall"] = Effect.fn(
    "TempoChannel.runModelCall",
  )(function* (input) {
    const tempoConfig =
      (yield* wallet.getSigningConfig(input.rootThreadId)) ?? (yield* wallet.getSigningConfig());
    const explicitBoundless = input.model.startsWith("boundless:");
    const normalizedModel = explicitBoundless
      ? input.model.slice("boundless:".length)
      : input.model;
    const canRouteBoundless =
      tempoConfig !== undefined &&
      tempoConfig.chainId === Chain.mainnet.id &&
      tempoConfig.url === DEFAULT_TEMPO_OPENROUTER_URL;
    const useBoundless =
      explicitBoundless ||
      (canRouteBoundless &&
        (normalizedModel.startsWith("boundless/") ||
          (yield* Effect.tryPromise({
            try: (effectSignal) =>
              boundlessCatalog.hasModel(normalizedModel, input.signal ?? effectSignal),
            catch: () => false,
          }).pipe(Effect.orElseSucceed(() => false)))));
    const source =
      !useBoundless && canRouteBoundless
        ? ("openrouter" as const)
        : tempoConfig
          ? ("tempo" as const)
          : ("openrouter" as const);
    const messages: Array<{ readonly role: string; readonly content: string }> = [];
    if (input.system?.trim()) {
      messages.push({ role: "system", content: input.system.trim() });
    }
    messages.push({ role: "user", content: input.prompt });
    const rawBody = encodeChatRequestBody({
      model: normalizedModel,
      messages,
      ...(input.maxTokens !== undefined ? { maxTokens: input.maxTokens } : {}),
      ...(input.temperature !== undefined ? { temperature: input.temperature } : {}),
    });

    const response = yield* executeChatCompletion({
      threadId: input.threadId,
      rootThreadId: input.rootThreadId,
      ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
      ...(input.runId ? { runId: input.runId } : {}),
      isToolCall: true,
      ...(input.reason ? { reason: input.reason } : {}),
      ...(useBoundless ? { backend: "boundless" as const } : {}),
      rawBody,
      ...(input.signal ? { signal: input.signal } : {}),
    });

    if (!response.ok) {
      const errorText = yield* Effect.promise(() => response.text().catch(() => ""));
      return yield* new TempoChannelError({
        status: response.status,
        message: sanitizeGatewayErrorBody(response.status, errorText),
      });
    }

    const parsed = yield* Effect.tryPromise({
      try: (effectSignal) =>
        readChatCompletionResponse(
          response,
          input.signal ? AbortSignal.any([input.signal, effectSignal]) : effectSignal,
        ),
      catch: (cause) => tempoAttemptEnv.mapError(cause),
    });

    return {
      ...parsed,
      model: input.model,
      source,
    };
  });

  return TempoChannel.of({
    executeChatCompletion,
    listModels,
    listBoundlessModels,
    runModelCall,
    recoverOrphanedChannels,
    getUnsettledChannelCount,
    settleAll,
  });
});

export const layer = Layer.effect(TempoChannel, makeTempoChannel());

export const layerNoop = Layer.succeed(
  TempoChannel,
  TempoChannel.of({
    executeChatCompletion: Effect.fn("TempoChannel.noopChatCompletion")(() =>
      Effect.fail(
        new TempoChannelError({ status: 503, message: "Inference gateway unavailable." }),
      ),
    ),
    listModels: Effect.fn("TempoChannel.noopListModels")(() =>
      Effect.fail(
        new TempoChannelError({ status: 503, message: "Inference gateway unavailable." }),
      ),
    ),
    listBoundlessModels: Effect.fn("TempoChannel.noopListBoundlessModels")(() =>
      Effect.succeed([]),
    ),
    runModelCall: Effect.fn("TempoChannel.noopRunModelCall")(() =>
      Effect.fail(
        new TempoChannelError({ status: 503, message: "Inference gateway unavailable." }),
      ),
    ),
    recoverOrphanedChannels: Effect.fn("TempoChannel.noopRecover")(() => Effect.void),
    getUnsettledChannelCount: Effect.fn("TempoChannel.noopUnsettledCount")(() => Effect.succeed(0)),
    settleAll: Effect.fn("TempoChannel.noopSettleAll")(() => Effect.void),
  }),
);
