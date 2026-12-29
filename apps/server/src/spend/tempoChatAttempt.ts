import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";
import type { Hex } from "viem";

import {
  type MeterOutcome,
  OPENROUTER_API_BASE,
  lookupOpenRouterGenerationCostMicro,
  meterUpstreamResponse,
} from "./inferenceMeter.ts";
import type { ChannelSessionLocks, DepositReservation } from "./tempoChannelCoordinator.ts";

export { OPENROUTER_API_BASE };
export const DEFAULT_BATCH_DEPOSIT_MICRO = 250_000;
export const VOUCHER_POST_TIMEOUT_MS = 3_000;
const CHAT_HEAD_TIMEOUT_MS = 120_000;
// Outlasts CHAT_HEAD_TIMEOUT_MS so siblings waiting on a slow opener never prematurely 504.
export const OPEN_WAIT_TIMEOUT_MS = CHAT_HEAD_TIMEOUT_MS + 5_000;
export const OPENROUTER_PENDING_PREFIX = "openrouter-pending:";
export const OPENROUTER_GEN_EXTERNAL_PREFIX = "openrouter-gen:";

const PRE_CONNECT_ERROR_CODES = new Set([
  "ENOTFOUND",
  "EAI_AGAIN",
  "ECONNREFUSED",
  "ENETUNREACH",
  "EHOSTUNREACH",
  "UND_ERR_CONNECT_TIMEOUT",
  "CERT_HAS_EXPIRED",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "ERR_TLS_CERT_ALTNAME_INVALID",
  "ERR_TLS_HANDSHAKE_TIMEOUT",
]);

function isPreConnectNetworkError(cause: unknown): boolean {
  let current: unknown = cause;
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth += 1) {
    const code = (current as { readonly code?: unknown }).code;
    if (
      typeof code === "string" &&
      (PRE_CONNECT_ERROR_CODES.has(code) ||
        code.startsWith("ERR_SSL_") ||
        code.startsWith("ERR_TLS_"))
    ) {
      return true;
    }
    current = (current as { readonly cause?: unknown }).cause;
  }
  return false;
}

export interface ScopedChargeHandle {
  readonly budget: () => {
    readonly holdMicro: number;
    readonly remainingAfterMicro: number;
  };
  readonly controller: AbortController;
  readonly increaseHold: (extraMicro: number) => Promise<boolean>;
  readonly markDispatched: (options?: {
    readonly floorMicro?: number;
    readonly externalId?: string;
    readonly streamOwned?: boolean;
  }) => void;
  readonly settle: (outcome: {
    readonly actualMicro: number;
    readonly confirmed: boolean;
    readonly estimated?: boolean;
    readonly uncertain?: boolean;
    readonly externalId?: string;
    readonly inputTokens?: number;
    readonly outputTokens?: number;
    readonly pendingRecovery?: { readonly key: string; readonly value: string };
  }) => Effect.Effect<void>;
}

export interface TempoAttemptSharedChannel {
  readonly storeNamespace: string;
  readonly chatUrl: string;
  readonly locks: ChannelSessionLocks;
  readonly activeStreams: Set<AbortController>;
  channel:
    | {
        readonly channelId: Hex;
        readonly cumulativeAmount: bigint;
        readonly deposit: bigint;
        readonly opened: boolean;
      }
    | undefined;
  lastAcceptedVoucherAmount: bigint;
  inFlight: number;
  headerInFlight: number;
  drainWaiters: Array<() => void>;
  closingPromise: Promise<string | undefined> | undefined;
}

interface PendingVoucherSlot {
  readonly release: () => void;
  readonly duplicate: boolean;
  readonly signedCumulative: bigint;
}

function makeScopedVoucherFetch(input: {
  readonly shared: TempoAttemptSharedChannel;
  readonly preparedResponse: Response;
  readonly charge: ScopedChargeHandle;
  readonly fetchFn: typeof fetch;
  readonly channelScope: Scope.Scope;
  readonly voucherPostTimeoutMs: number;
  readonly chatHeadTimeoutMs: number;
  readonly runEffect: <A, E>(effect: Effect.Effect<A, E>) => Promise<A>;
  readonly ensureChargeLinked: (channelId: Hex) => Promise<void>;
  readonly getOpeningChannelId: () => Hex | undefined;
  readonly isFinalized: () => boolean;
  readonly onHeaderSettled?: () => void;
  readonly makeTimeoutError: () => Error;
  readonly makeBudgetError: () => Error;
  readonly onBudgetError: (err: Error) => void;
}) {
  let usedPrepared = false;
  let pendingSlot: PendingVoucherSlot | undefined;
  let pendingVoucherMicro = 0;
  let voucheredForCall = 0;
  let dispatchedNetwork = false;

  const consumeSlot = (): PendingVoucherSlot | undefined => {
    const slot = pendingSlot;
    pendingSlot = undefined;
    return slot;
  };

  const releasePendingSlot = () => {
    const slot = consumeSlot();
    slot?.release();
  };

  const acquireSlot = (
    release: () => void,
    meta: { readonly duplicate: boolean; readonly signedCumulative: bigint },
  ) => {
    if (input.isFinalized() || input.charge.controller.signal.aborted) {
      release();
      return;
    }
    pendingSlot = { release, ...meta };
  };

  const reserveVoucherDelta = async (deltaMicro: number) => {
    const nextTotal = voucheredForCall + pendingVoucherMicro + deltaMicro;
    const currentHold = input.charge.budget().holdMicro;
    if (nextTotal > currentHold) {
      const ok = await input.charge.increaseHold(nextTotal - currentHold);
      if (!ok) {
        const err = input.makeBudgetError();
        input.onBudgetError(err);
        throw err;
      }
    }
    pendingVoucherMicro += deltaMicro;
  };

  const scopedFetch: typeof fetch = async (url, init) => {
    if (!usedPrepared) {
      usedPrepared = true;
      return input.preparedResponse.clone();
    }
    const slot = consumeSlot();
    if (slot?.duplicate) {
      slot.release();
      return new Response(null, { status: 204 });
    }
    const reqController = new AbortController();
    const onParentAbort = () => reqController.abort(input.charge.controller.signal.reason);
    if (input.charge.controller.signal.aborted) {
      reqController.abort(input.charge.controller.signal.reason);
    } else {
      input.charge.controller.signal.addEventListener("abort", onParentAbort, { once: true });
    }

    // Separate short deadline for bodyless voucher POSTs from inference headers, always aborting
    // the timed-out request before releasing the permit so two vouchers never overlap on the wire.
    const isChatRequest = init?.body !== undefined && init?.body !== null;
    const headTimeoutMs = isChatRequest ? input.chatHeadTimeoutMs : input.voucherPostTimeoutMs;
    let headTimerFiber: Fiber.Fiber<void, never> | undefined;
    if (slot) {
      headTimerFiber = await input.runEffect(
        Effect.forkIn(
          Effect.sleep(Duration.millis(headTimeoutMs)).pipe(
            Effect.andThen(Effect.sync(() => reqController.abort(input.makeTimeoutError()))),
          ),
          input.channelScope,
        ),
      );
    }
    const stopHeadTimer = () => {
      if (headTimerFiber !== undefined) {
        const fiber = headTimerFiber;
        headTimerFiber = undefined;
        void input.runEffect(Fiber.interrupt(fiber).pipe(Effect.ignore));
      }
    };

    const deltaForRequest = pendingVoucherMicro;
    pendingVoucherMicro = 0;
    let keepParentAbortHook = false;
    let sentThisRequest = false;
    if (isChatRequest) {
      input.shared.headerInFlight += 1;
    }
    try {
      reqController.signal.throwIfAborted();
      const activeChannelId = input.shared.channel?.channelId ?? input.getOpeningChannelId();
      if (activeChannelId) {
        await input.ensureChargeLinked(activeChannelId);
      }
      reqController.signal.throwIfAborted();
      dispatchedNetwork = true;
      sentThisRequest = true;
      input.charge.markDispatched({
        floorMicro: voucheredForCall + deltaForRequest,
        ...(activeChannelId ? { externalId: activeChannelId } : {}),
      });
      const res = await input.fetchFn(url, { ...init, signal: reqController.signal });
      stopHeadTimer();
      if (res.ok) {
        voucheredForCall += deltaForRequest;
        if (slot && slot.signedCumulative > input.shared.lastAcceptedVoucherAmount) {
          input.shared.lastAcceptedVoucherAmount = slot.signedCumulative;
        }
        keepParentAbortHook = true;
      } else if (res.status >= 500) {
        voucheredForCall += deltaForRequest;
      }
      return res;
    } catch (err) {
      if (sentThisRequest && !isPreConnectNetworkError(err)) {
        voucheredForCall += deltaForRequest;
      }
      throw err;
    } finally {
      stopHeadTimer();
      if (!keepParentAbortHook) {
        input.charge.controller.signal.removeEventListener("abort", onParentAbort);
      }
      slot?.release();
      if (isChatRequest) {
        input.shared.headerInFlight = Math.max(0, input.shared.headerInFlight - 1);
        input.onHeaderSettled?.();
      }
    }
  };

  return {
    fetch: scopedFetch,
    acquireSlot,
    releasePendingSlot,
    reserveVoucherDelta,
    state: () => ({ voucheredForCall, dispatchedNetwork }),
  };
}

export interface TempoAttemptEnv<E extends Error> {
  readonly fetchFn: typeof fetch;
  readonly channelScope: Scope.Scope;
  readonly voucherPostTimeoutMs: number;
  readonly runEffect: <A, Err>(effect: Effect.Effect<A, Err>) => Promise<A>;
  readonly acquireNamespaceLease: (
    storeNamespace: string,
    signal: AbortSignal,
  ) => Promise<() => void>;
  readonly unmarkChannelInFlight: (channelId: Hex) => void;
  readonly deleteOpeningRecord: (channelId: Hex) => Promise<void>;
  readonly makeError: (status: number, message: string) => E;
  readonly mapError: (cause: unknown) => E;
}

export function runTempoChatAttempt<E extends Error>(input: {
  readonly env: TempoAttemptEnv<E>;
  readonly shared: TempoAttemptSharedChannel;
  readonly charge: ScopedChargeHandle;
  readonly preparedResponse: Response;
  readonly reqInit: RequestInit;
  readonly quoteAmountMicro: number;
  readonly initialHoldMicro: number;
  readonly preferredTopUpBatchMicro: number;
  readonly plannedReservation?: DepositReservation | undefined;
  readonly onChannelOpened?: (channelId: Hex) => void;
  readonly onUncertainOpen?: (
    channelId: Hex,
    meta: { readonly validBeforeMs?: number; readonly usedKeyAuthorization: boolean },
  ) => void;
  readonly resolveRejectedInlineKeyOpen?: (
    channelId: Hex,
  ) => Promise<"retry_registered" | "missing_transfer_scope" | "keep_uncertain">;
  readonly makeKeyAlreadyRegisteredError?: () => E;
  readonly makeReconnectRequiredError?: () => E;
  readonly onHeaderSettled?: () => void;
  readonly onLaneSettled?: () => void;
  readonly cancelIdle: () => Promise<void>;
  readonly scheduleIdle: () => void;
  readonly assertSpendAllowed: () => Promise<void>;
  readonly attachChargeExternalId: (channelId: Hex) => Promise<void>;
  readonly buildCallMppx: (params: {
    readonly maxDepositUsd: number;
    readonly maxAmountUsd: number;
    readonly topUpAmountUsd: number;
    readonly plannedReservation?: DepositReservation | undefined;
    readonly signal: AbortSignal;
    readonly customFetch: typeof fetch;
    readonly onVoucherSlotAcquired: (
      release: () => void,
      meta: { readonly duplicate: boolean; readonly signedCumulative: bigint },
    ) => void;
    readonly onChannelOpening: (
      channelId: Hex,
      meta: { readonly validBeforeMs?: number; readonly usedKeyAuthorization: boolean },
    ) => Promise<void>;
    readonly onChannelOpened: (channelId: Hex) => void;
    readonly onVoucherDelta: (deltaMicro: number) => Promise<void>;
  }) => {
    readonly fetch: (url: string, init?: RequestInit & { context?: never }) => Promise<Response>;
    readonly releaseUnusedPlannedReservation: () => void;
    readonly finishTopUpReservations: (preConnectFailure: boolean) => void;
  };
}): Effect.Effect<Response, E> {
  const { env } = input;
  let openingChannelId: Hex | undefined;
  let openingMeta: { readonly validBeforeMs?: number; readonly usedKeyAuthorization: boolean } = {
    usedKeyAuthorization: false,
  };
  let openingChannelTracked = false;
  let openWasConfirmed = false;
  let uncertainOpenReported = false;
  let attemptFinalized = false;
  let isDispatchedRef = () => false;
  let releaseLease: (() => void) | undefined;
  let releasePendingSlotRef: (() => void) | undefined;
  let releaseUnusedPlannedRef: (() => void) | undefined;
  let finishTopUpReservationsRef: ((preConnectFailure: boolean) => void) | undefined;
  let capturedBudgetError: E | undefined;

  const reportUncertainOpenIfNeeded = () => {
    if (
      attemptFinalized ||
      uncertainOpenReported ||
      openWasConfirmed ||
      !openingChannelId ||
      !isDispatchedRef()
    ) {
      return;
    }
    uncertainOpenReported = true;
    input.onUncertainOpen?.(openingChannelId, openingMeta);
  };

  const releaseAllTracking = (preConnectFailure = false) => {
    releasePendingSlotRef?.();
    releasePendingSlotRef = undefined;
    finishTopUpReservationsRef?.(preConnectFailure);
    finishTopUpReservationsRef = undefined;
    if (openingChannelTracked && openingChannelId) {
      openingChannelTracked = false;
      env.unmarkChannelInFlight(openingChannelId);
    }
    if (releaseLease) {
      const fn = releaseLease;
      releaseLease = undefined;
      fn();
    }
  };

  return Effect.tryPromise({
    try: async (effectSignal) => {
      const onExternalAbort = () => input.charge.controller.abort();
      effectSignal.addEventListener("abort", onExternalAbort, { once: true });

      releaseLease = await env.acquireNamespaceLease(
        input.shared.storeNamespace,
        input.charge.controller.signal,
      );
      await input.cancelIdle();
      input.shared.inFlight += 1;
      input.shared.activeStreams.add(input.charge.controller);

      let finalized = false;
      let voucherFetch: ReturnType<typeof makeScopedVoucherFetch> | undefined;

      const finalizeCall = async (
        meter: MeterOutcome,
        preConnectFailure = false,
        definitivelyUnbilled = false,
      ) => {
        if (finalized) return;
        finalized = true;
        attemptFinalized = true;
        effectSignal.removeEventListener("abort", onExternalAbort);
        input.shared.activeStreams.delete(input.charge.controller);
        input.shared.inFlight = Math.max(0, input.shared.inFlight - 1);
        releaseAllTracking(preConnectFailure);

        const { voucheredForCall, dispatchedNetwork } = voucherFetch?.state() ?? {
          voucheredForCall: 0,
          dispatchedNetwork: false,
        };
        const effectiveVouchered = definitivelyUnbilled ? 0 : voucheredForCall;
        const channelId = input.shared.channel?.channelId ?? openingChannelId;
        const holdNow = input.charge.budget().holdMicro;
        const actualMicro =
          meter.status === "rejected"
            ? effectiveVouchered
            : meter.status === "completed"
              ? Math.max(meter.observedCostMicro ?? holdNow, effectiveVouchered)
              : Math.max(effectiveVouchered, holdNow);
        const confirmed = meter.status === "rejected" && effectiveVouchered === 0;
        // Any non-rejected call without an observed usage.cost (cancelled, errored, or missing usage)
        // is recorded at a conservative ceiling and marked uncertain for channel reconciliation.
        const hasObservedCost =
          meter.status === "completed" && meter.observedCostMicro !== undefined;
        const uncertain = !confirmed && !hasObservedCost;
        const linkChannelId =
          !definitivelyUnbilled && (dispatchedNetwork || effectiveVouchered > 0)
            ? channelId
            : undefined;

        await env.runEffect(
          input.charge.settle({
            actualMicro,
            confirmed,
            ...(uncertain ? { uncertain: true } : {}),
            ...(meter.status !== "rejected" && meter.inputTokens !== undefined
              ? { inputTokens: meter.inputTokens }
              : {}),
            ...(meter.status !== "rejected" && meter.outputTokens !== undefined
              ? { outputTokens: meter.outputTokens }
              : {}),
            ...(linkChannelId ? { externalId: linkChannelId } : {}),
          }),
        );
        if (input.shared.inFlight === 0) {
          const waiters = input.shared.drainWaiters.splice(0);
          for (const resolve of waiters) resolve();
          input.onLaneSettled?.();
          if (input.shared.channel?.opened) {
            input.scheduleIdle();
          }
        }
      };

      try {
        const runFetch = async (): Promise<Response> => {
          if (input.shared.closingPromise) {
            await input.shared.closingPromise.catch(() => undefined);
          }
          await input.assertSpendAllowed();
          let linkedChannelId: Hex | undefined;
          const ensureChargeLinked = async (channelId: Hex) => {
            if (linkedChannelId?.toLowerCase() === channelId.toLowerCase()) return;
            await input.attachChargeExternalId(channelId);
            linkedChannelId = channelId;
          };
          if (input.shared.channel?.channelId) {
            await ensureChargeLinked(input.shared.channel.channelId);
          }

          const plannedFundingMicro = input.plannedReservation?.amountMicro;
          const liveCumulative = Number(input.shared.channel?.cumulativeAmount ?? 0n);
          const liveDeposit = Number(input.shared.channel?.deposit ?? 0n);
          const { holdMicro, remainingAfterMicro } = input.charge.budget();
          const unencumberedMicro = holdMicro + remainingAfterMicro;
          // Bound mppx maxDeposit ONLY by the thread's real budget (not the initial 250k batch
          // or a stale key cap); live key caps are enforced authoritatively per open/top-up.
          const maxDepositMicro = liveCumulative + unencumberedMicro;
          const additionalCapMicro = Math.max(0, maxDepositMicro - liveDeposit);
          const openDepositMicro =
            plannedFundingMicro !== undefined
              ? Math.min(additionalCapMicro, plannedFundingMicro)
              : Math.min(
                  additionalCapMicro,
                  Math.max(input.initialHoldMicro, DEFAULT_BATCH_DEPOSIT_MICRO),
                );
          // Use batched $0.25 top-ups when the key has generous room, and exact 1-micro shortfalls when tight.
          const topUpAmountMicro = Math.min(additionalCapMicro, input.preferredTopUpBatchMicro);

          voucherFetch = makeScopedVoucherFetch({
            shared: input.shared,
            preparedResponse: input.preparedResponse,
            charge: input.charge,
            fetchFn: env.fetchFn,
            channelScope: env.channelScope,
            voucherPostTimeoutMs: env.voucherPostTimeoutMs,
            chatHeadTimeoutMs: CHAT_HEAD_TIMEOUT_MS,
            runEffect: env.runEffect,
            ensureChargeLinked,
            getOpeningChannelId: () => openingChannelId,
            isFinalized: () => finalized,
            ...(input.onHeaderSettled ? { onHeaderSettled: input.onHeaderSettled } : {}),
            makeTimeoutError: () => env.makeError(504, "Payment gateway response timed out."),
            makeBudgetError: () => env.makeError(402, "Monthly spending allowance reached."),
            onBudgetError: (err) => {
              capturedBudgetError = err as E;
            },
          });
          releasePendingSlotRef = voucherFetch.releasePendingSlot;
          isDispatchedRef = () => voucherFetch!.state().dispatchedNetwork;

          const callMppx = input.buildCallMppx({
            maxDepositUsd: maxDepositMicro / 1_000_000,
            maxAmountUsd:
              Math.max(input.quoteAmountMicro, input.charge.budget().holdMicro) / 1_000_000,
            topUpAmountUsd: topUpAmountMicro / 1_000_000,
            ...(input.plannedReservation ? { plannedReservation: input.plannedReservation } : {}),
            signal: input.charge.controller.signal,
            customFetch: voucherFetch.fetch,
            onVoucherSlotAcquired: voucherFetch.acquireSlot,
            onChannelOpening: async (channelId, meta) => {
              openingChannelId = channelId;
              openingMeta = meta;
              openingChannelTracked = true;
              await ensureChargeLinked(channelId);
            },
            onChannelOpened: (channelId) => {
              openingChannelId = channelId;
              openWasConfirmed = true;
              input.charge.markDispatched({ externalId: channelId });
              input.onChannelOpened?.(channelId);
            },
            onVoucherDelta: voucherFetch.reserveVoucherDelta,
          });
          releaseUnusedPlannedRef = callMppx.releaseUnusedPlannedReservation;
          finishTopUpReservationsRef = callMppx.finishTopUpReservations;

          const openContext =
            !input.shared.channel?.opened && openDepositMicro > 0
              ? { depositRaw: String(openDepositMicro) }
              : undefined;

          try {
            const res = await callMppx.fetch(input.shared.chatUrl, {
              ...input.reqInit,
              signal: input.charge.controller.signal,
              ...(openContext ? { context: openContext as never } : {}),
            });
            if (input.shared.channel?.channelId) {
              input.charge.markDispatched({ externalId: input.shared.channel.channelId });
              await ensureChargeLinked(input.shared.channel.channelId);
            }
            return res;
          } finally {
            voucherFetch.releasePendingSlot();
          }
        };

        const res = await input.shared.locks.waitForInitialOpen({
          isOpened: () => Boolean(input.shared.channel?.opened),
          runOpen: runFetch,
          signal: input.charge.controller.signal,
          timeoutMs: OPEN_WAIT_TIMEOUT_MS,
          onTimeout: () =>
            env.makeError(504, "Timed out waiting for Tempo payment channel to open."),
        });
        releaseUnusedPlannedRef?.();
        if (
          !res.ok &&
          !input.shared.channel?.opened &&
          openingChannelId &&
          voucherFetch?.state().dispatchedNetwork &&
          (res.status === 402 || res.status >= 500)
        ) {
          const inlineResolution = openingMeta.usedKeyAuthorization
            ? await input
                .resolveRejectedInlineKeyOpen?.(openingChannelId)
                .catch(() => "keep_uncertain" as const)
            : "keep_uncertain";
          if (inlineResolution === "retry_registered" && input.makeKeyAlreadyRegisteredError) {
            await env.deleteOpeningRecord(openingChannelId);
            await finalizeCall({ status: "rejected" }, true, true);
            throw input.makeKeyAlreadyRegisteredError();
          }
          if (inlineResolution === "missing_transfer_scope" && input.makeReconnectRequiredError) {
            reportUncertainOpenIfNeeded();
            await finalizeCall({ status: "uncertain" }, false);
            throw input.makeReconnectRequiredError();
          }
          // Never trust gateway error text alone to discard a signed opening transaction:
          // track conservative debit through validBefore and reconcile authoritatively on-chain.
          reportUncertainOpenIfNeeded();
        }
        input.charge.markDispatched({ streamOwned: true });
        return await meterUpstreamResponse(res, finalizeCall, input.charge.controller);
      } catch (error) {
        const dispatchedNetwork = voucherFetch?.state().dispatchedNetwork ?? false;
        if (input.shared.channel?.channelId && dispatchedNetwork) {
          input.charge.markDispatched({ externalId: input.shared.channel.channelId });
        }
        const preConnectFailure = isPreConnectNetworkError(error);
        if (
          !preConnectFailure &&
          dispatchedNetwork &&
          !input.shared.channel?.opened &&
          openingChannelId &&
          openingMeta.usedKeyAuthorization &&
          input.resolveRejectedInlineKeyOpen &&
          error instanceof Error &&
          /payment outcome( is)? unknown/i.test(error.message)
        ) {
          const inlineResolution = await input
            .resolveRejectedInlineKeyOpen(openingChannelId)
            .catch(() => "keep_uncertain" as const);
          if (inlineResolution === "retry_registered" && input.makeKeyAlreadyRegisteredError) {
            await env.deleteOpeningRecord(openingChannelId);
            await finalizeCall({ status: "rejected" }, true, true);
            throw input.makeKeyAlreadyRegisteredError();
          }
          if (inlineResolution === "missing_transfer_scope" && input.makeReconnectRequiredError) {
            reportUncertainOpenIfNeeded();
            await finalizeCall({ status: "uncertain" }, false);
            throw input.makeReconnectRequiredError();
          }
        }
        if (!dispatchedNetwork && openingChannelId) {
          await env.deleteOpeningRecord(openingChannelId);
        } else if (!preConnectFailure) {
          reportUncertainOpenIfNeeded();
        }
        await finalizeCall(
          dispatchedNetwork && !preConnectFailure
            ? { status: "uncertain" }
            : { status: "rejected" },
          preConnectFailure,
        );
        throw error;
      }
    },
    catch: (cause) => capturedBudgetError ?? env.mapError(cause),
  }).pipe(
    Effect.onInterrupt(() =>
      Effect.sync(() => {
        reportUncertainOpenIfNeeded();
        releaseAllTracking(false);
      }),
    ),
  );
}

export function runOpenRouterChatAttempt<E extends Error>(input: {
  readonly chargeId: string;
  readonly charge: ScopedChargeHandle;
  readonly body: string;
  readonly openRouterKey: string;
  readonly fetchFn: typeof fetch;
  readonly runEffect: <A, Err>(effect: Effect.Effect<A, Err>) => Promise<A>;
  readonly assertSpendAllowed: () => Promise<void>;
  readonly mapError: (cause: unknown) => E;
}): Effect.Effect<Response, E> {
  return Effect.tryPromise({
    try: async (effectSignal) => {
      const onExternalAbort = () => input.charge.controller.abort();
      effectSignal.addEventListener("abort", onExternalAbort, { once: true });
      await input.assertSpendAllowed();
      input.charge.markDispatched();
      let response: Response;
      try {
        response = await input.fetchFn(`${OPENROUTER_API_BASE}/chat/completions`, {
          method: "POST",
          signal: input.charge.controller.signal,
          body: input.body,
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${input.openRouterKey}`,
            accept: "text/event-stream",
          },
        });
      } catch (error) {
        effectSignal.removeEventListener("abort", onExternalAbort);
        if (isPreConnectNetworkError(error)) {
          await input.runEffect(input.charge.settle({ actualMicro: 0, confirmed: true }));
        } else {
          await input.runEffect(
            input.charge.settle({
              actualMicro: input.charge.budget().holdMicro,
              confirmed: false,
            }),
          );
        }
        throw error;
      }
      input.charge.markDispatched({ streamOwned: true });
      return await meterUpstreamResponse(
        response,
        async (meter) => {
          effectSignal.removeEventListener("abort", onExternalAbort);
          if (meter.status === "rejected") {
            await input.runEffect(input.charge.settle({ actualMicro: 0, confirmed: true }));
            return;
          }
          if (
            meter.status === "uncertain" &&
            meter.httpStatus !== undefined &&
            meter.httpStatus >= 500 &&
            !meter.generationId &&
            meter.observedCostMicro === undefined &&
            meter.inputTokens === undefined &&
            meter.outputTokens === undefined
          ) {
            await input.runEffect(input.charge.settle({ actualMicro: 0, confirmed: true }));
            return;
          }
          let resolvedMicro = meter.observedCostMicro;
          let confirmed = resolvedMicro !== undefined;
          const genExternalId = meter.generationId
            ? `${OPENROUTER_GEN_EXTERNAL_PREFIX}${meter.generationId}`
            : undefined;
          let pendingRecovery: { readonly key: string; readonly value: string } | undefined;

          if (!confirmed && meter.generationId && input.openRouterKey) {
            const lookedUp = await lookupOpenRouterGenerationCostMicro(
              input.fetchFn,
              input.openRouterKey,
              meter.generationId,
            );
            if (lookedUp.status === "found") {
              resolvedMicro = lookedUp.costMicro;
              confirmed = true;
            } else {
              pendingRecovery = {
                key: `${OPENROUTER_PENDING_PREFIX}${meter.generationId}`,
                value: JSON.stringify({
                  chargeId: input.chargeId,
                  generationId: meter.generationId,
                  attempts: 0,
                  notFoundCount: lookedUp.status === "not_found" ? 1 : 0,
                }),
              };
            }
          }
          await input.runEffect(
            input.charge.settle({
              actualMicro:
                resolvedMicro !== undefined ? resolvedMicro : input.charge.budget().holdMicro,
              confirmed,
              ...(genExternalId ? { externalId: genExternalId } : {}),
              ...(pendingRecovery ? { pendingRecovery } : {}),
              ...(meter.inputTokens !== undefined ? { inputTokens: meter.inputTokens } : {}),
              ...(meter.outputTokens !== undefined ? { outputTokens: meter.outputTokens } : {}),
            }),
          );
        },
        input.charge.controller,
      );
    },
    catch: input.mapError,
  });
}
