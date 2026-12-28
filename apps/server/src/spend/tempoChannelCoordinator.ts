import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import { type ChannelStore, createJsonChannelStore } from "mppx/tempo/client";
import type { Address, Hex } from "viem";

import { parseJsonSafe } from "./inferenceMeter.ts";
import type { SpendChannelStore } from "./SpendLedger.ts";
import { type ScopedKeyStatus, TEMPO_RPC_UNAVAILABLE_MESSAGE } from "./TempoWallet.ts";

const encodeJsonUnknown = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

/**
 * Merges a channel store write monotonically so concurrent updates can never regress
 * `cumulativeAmount` or `deposit` for the same channel ID, nor reinstate a stale
 * `uncertainTopUp` flag after on-chain reconciliation has already recorded a higher deposit.
 */
function mergeMonotonicChannelJson(existingRaw: string | null, nextRaw: string): string {
  if (!existingRaw) return nextRaw;
  const prev = parseJsonSafe(existingRaw);
  const next = parseJsonSafe(nextRaw);
  if (!prev || !next) return nextRaw;
  if (
    typeof prev.channelId !== "string" ||
    typeof next.channelId !== "string" ||
    prev.channelId.toLowerCase() !== next.channelId.toLowerCase()
  ) {
    return nextRaw;
  }
  let changed = false;
  const merged: Record<string, unknown> = { ...next };
  const prevDeposit =
    typeof prev.deposit === "string" && /^\d+$/.test(prev.deposit)
      ? BigInt(prev.deposit)
      : undefined;
  const nextDeposit =
    typeof next.deposit === "string" && /^\d+$/.test(next.deposit)
      ? BigInt(next.deposit)
      : undefined;
  for (const field of ["cumulativeAmount", "deposit"] as const) {
    const p =
      typeof prev[field] === "string" && /^\d+$/.test(prev[field])
        ? BigInt(prev[field])
        : undefined;
    const n =
      typeof next[field] === "string" && /^\d+$/.test(next[field])
        ? BigInt(next[field])
        : undefined;
    if (p !== undefined && n !== undefined && p > n) {
      merged[field] = prev[field];
      changed = true;
    }
  }
  if (
    prevDeposit !== undefined &&
    nextDeposit !== undefined &&
    prevDeposit > nextDeposit &&
    !prev.uncertainTopUp &&
    merged.uncertainTopUp
  ) {
    delete merged.uncertainTopUp;
    changed = true;
  }
  return changed ? JSON.stringify(merged) : nextRaw;
}

export interface ChannelSessionLocks {
  readonly acquireVoucherPermit: (signal?: AbortSignal) => Promise<() => void>;
  readonly waitForInitialOpen: <T>(input: {
    readonly isOpened: () => boolean;
    readonly runOpen: () => Promise<T>;
    readonly signal?: AbortSignal;
    readonly timeoutMs: number;
    readonly onTimeout: () => Error;
  }) => Promise<T>;
}

/**
 * Single-owner handle for a reserved gross Tempo key deposit (open or top-up).
 * Settled either when the deposit lands on-chain (`markLanded`) or when the attempt fails/ends (`release`).
 */
export interface DepositReservation {
  readonly amountMicro: number;
  readonly markLanded: () => void;
  readonly release: () => void;
}

export interface ManagedChannelLane {
  readonly baseKey: string;
  readonly poolKey: string;
  readonly signerAddress: Address;
  readonly channel:
    | {
        readonly deposit: bigint;
        readonly cumulativeAmount: bigint;
        readonly opened: boolean;
      }
    | undefined;
  readonly inFlight: number;
  readonly headerInFlight: number;
  pendingCalls: number;
  pendingFundingMicro: number;
  readonly closingPromise: Promise<string | undefined> | undefined;
}

export interface AcquiredChannelLane<L extends ManagedChannelLane> {
  readonly lane: L;
  readonly reservation: DepositReservation | undefined;
  readonly needsKeyRefresh: boolean;
  readonly finishRegistration: (registered: boolean) => void;
  readonly release: () => void;
}

export type ReserveTopUpResult =
  | {
      readonly ok: true;
      readonly reservation: DepositReservation;
    }
  | {
      readonly ok: false;
      readonly retryable: boolean;
      readonly aborted?: boolean;
      readonly reason: string;
    };

function abortSignalEffect(signal: AbortSignal): Effect.Effect<never, DOMException> {
  return Effect.callback<never, DOMException>((resume) => {
    const onAbort = () => resume(Effect.fail(new DOMException("Request cancelled.", "AbortError")));
    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener("abort", onAbort, { once: true });
    return Effect.sync(() => signal.removeEventListener("abort", onAbort));
  });
}

/**
 * Effect-backed per-channel, per-namespace, and per-signer coordinator.
 * Centralizes namespace close-vs-call leases, monotonic store writes, initial-open gating,
 * strict monotonic voucher permits, and interruption-safe signer-wide lane/funding allocation.
 */
export function makeTempoChannelCoordinator(input: {
  readonly channelStore: SpendChannelStore;
  readonly runEffect: <A, E>(
    effect: Effect.Effect<A, E>,
    options?: { readonly signal?: AbortSignal },
  ) => Promise<A>;
}) {
  const { channelStore, runEffect } = input;
  const activeNamespaces = new Map<string, number>();
  const closingNamespaces = new Map<string, Deferred.Deferred<void>>();
  const inFlightChannelIds = new Map<string, number>();
  const storeKeyLocks = new Map<string, Semaphore.Semaphore>();

  const getStoreKeyLock = (fullKey: string): Semaphore.Semaphore => {
    let lock = storeKeyLocks.get(fullKey);
    if (!lock) {
      lock = Semaphore.makeUnsafe(1);
      storeKeyLocks.set(fullKey, lock);
    }
    return lock;
  };

  const markChannelInFlight = (channelId: Hex) => {
    const key = channelId.toLowerCase();
    inFlightChannelIds.set(key, (inFlightChannelIds.get(key) ?? 0) + 1);
  };

  const unmarkChannelInFlight = (channelId: Hex) => {
    const key = channelId.toLowerCase();
    const next = (inFlightChannelIds.get(key) ?? 0) - 1;
    if (next <= 0) inFlightChannelIds.delete(key);
    else inFlightChannelIds.set(key, next);
  };

  const acquireNamespaceLease = async (
    storeNamespace: string,
    signal?: AbortSignal,
  ): Promise<() => void> => {
    while (closingNamespaces.has(storeNamespace)) {
      const closing = closingNamespaces.get(storeNamespace)!;
      await runEffect(Deferred.await(closing), signal ? { signal } : undefined);
    }
    activeNamespaces.set(storeNamespace, (activeNamespaces.get(storeNamespace) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = (activeNamespaces.get(storeNamespace) ?? 0) - 1;
      if (next <= 0) activeNamespaces.delete(storeNamespace);
      else activeNamespaces.set(storeNamespace, next);
    };
  };

  const tryClaimRecoveryClose = (
    storeNamespace: string,
    channelId: Hex,
  ): (() => void) | undefined => {
    if (
      activeNamespaces.has(storeNamespace) ||
      closingNamespaces.has(storeNamespace) ||
      inFlightChannelIds.has(channelId.toLowerCase())
    ) {
      return undefined;
    }
    const gate = Deferred.makeUnsafe<void>();
    closingNamespaces.set(storeNamespace, gate);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (closingNamespaces.get(storeNamespace) === gate) {
        closingNamespaces.delete(storeNamespace);
      }
      Deferred.doneUnsafe(gate, Effect.void);
    };
  };

  const withNamespaceClose = async <T>(
    storeNamespace: string,
    fn: () => Promise<T>,
  ): Promise<T> => {
    const ownsGate = !closingNamespaces.has(storeNamespace);
    const gate = ownsGate ? Deferred.makeUnsafe<void>() : undefined;
    if (gate) closingNamespaces.set(storeNamespace, gate);
    try {
      return await fn();
    } finally {
      if (gate) {
        if (closingNamespaces.get(storeNamespace) === gate) {
          closingNamespaces.delete(storeNamespace);
        }
        Deferred.doneUnsafe(gate, Effect.void);
      }
    }
  };

  const isBusy = (storeNamespace: string | undefined, channelId: string): boolean => {
    const idLower = channelId.toLowerCase();
    if (inFlightChannelIds.has(idLower)) return true;
    if (
      storeNamespace !== undefined &&
      (activeNamespaces.has(storeNamespace) || closingNamespaces.has(storeNamespace))
    ) {
      return true;
    }
    return false;
  };

  const isNamespaceActive = (storeNamespace: string): boolean =>
    activeNamespaces.has(storeNamespace);

  const isChannelInFlight = (channelId: string): boolean =>
    inFlightChannelIds.has(channelId.toLowerCase());

  const makeScopedChannelStore = (namespace: string): ChannelStore =>
    createJsonChannelStore({
      get: (key) =>
        runEffect(
          channelStore.get(`${namespace}:${key}`).pipe(Effect.orElseSucceed(() => null)),
        ).then((v) => v ?? undefined),
      set: (key, value) => {
        const fullKey = `${namespace}:${key}`;
        return runEffect(
          getStoreKeyLock(fullKey).withPermits(1)(
            Effect.gen(function* () {
              const existing = yield* channelStore
                .get(fullKey)
                .pipe(Effect.orElseSucceed(() => null));
              const merged = mergeMonotonicChannelJson(existing, value);
              yield* channelStore.set(fullKey, merged);
            }),
          ),
        );
      },
      delete: (key) => runEffect(channelStore.delete(`${namespace}:${key}`).pipe(Effect.ignore)),
    });

  /**
   * Serializes on-chain deposit reconciliation through the same per-key semaphore as mppx's
   * ChannelStore writes so mppx and background reconciliation never overwrite each other.
   */
  const reconcileChannelDeposit = async (
    storeNamespace: string,
    channelId: Hex,
    confirmedDeposit: bigint,
  ): Promise<void> => {
    const rows = await runEffect(channelStore.list().pipe(Effect.orElseSucceed(() => [])));
    const prefix = `${storeNamespace}:`;
    const needle = channelId.toLowerCase();
    for (const row of rows) {
      if (!row.key.startsWith(prefix) || !row.value.toLowerCase().includes(needle)) continue;
      await runEffect(
        getStoreKeyLock(row.key).withPermits(1)(
          Effect.gen(function* () {
            const current = yield* channelStore.get(row.key).pipe(Effect.orElseSucceed(() => null));
            const parsed = current ? parseJsonSafe(current) : undefined;
            if (!parsed) return;
            const prevDeposit =
              typeof parsed.deposit === "string" && /^\d+$/.test(parsed.deposit)
                ? BigInt(parsed.deposit)
                : 0n;
            const nextDeposit = confirmedDeposit > prevDeposit ? confirmedDeposit : prevDeposit;
            parsed.deposit = nextDeposit.toString();
            delete parsed.uncertainTopUp;
            yield* channelStore.set(row.key, encodeJsonUnknown(parsed)).pipe(Effect.ignore);
          }),
        ),
      );
    }
  };

  const makeChannelSessionLocks = (): ChannelSessionLocks => {
    const voucherLock = Semaphore.makeUnsafe(1);
    let openingGate: Deferred.Deferred<void> | undefined;

    const acquireVoucherPermit = async (signal?: AbortSignal): Promise<() => void> => {
      if (signal?.aborted) {
        throw new DOMException("Aborted while waiting for payment slot.", "AbortError");
      }
      await runEffect(voucherLock.take(1), signal ? { signal } : undefined);
      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        void runEffect(voucherLock.release(1));
      };
      if (signal?.aborted) {
        release();
        throw new DOMException("Aborted while waiting for payment slot.", "AbortError");
      }
      return release;
    };

    const waitForInitialOpen: ChannelSessionLocks["waitForInitialOpen"] = async (opts) => {
      const deadlineMs = (await runEffect(Clock.currentTimeMillis)) + opts.timeoutMs;
      while (!opts.isOpened()) {
        const currentGate = openingGate;
        if (!currentGate) break;
        if (opts.signal?.aborted) {
          throw new DOMException("Aborted while waiting for channel open.", "AbortError");
        }
        const remainingMs = deadlineMs - (await runEffect(Clock.currentTimeMillis));
        if (remainingMs <= 0) {
          throw opts.onTimeout();
        }
        if (openingGate !== currentGate) continue;
        const outcome = await runEffect(
          Effect.raceFirst(
            Deferred.await(currentGate).pipe(Effect.as("ready" as const)),
            Effect.sleep(Duration.millis(remainingMs)).pipe(Effect.as("timeout" as const)),
          ),
          opts.signal ? { signal: opts.signal } : undefined,
        );
        if (outcome === "timeout") {
          throw opts.onTimeout();
        }
      }
      if (opts.isOpened()) {
        return await opts.runOpen();
      }
      const gate = Deferred.makeUnsafe<void>();
      openingGate = gate;
      try {
        return await opts.runOpen();
      } finally {
        if (openingGate === gate) openingGate = undefined;
        Deferred.doneUnsafe(gate, Effect.void);
      }
    };

    return { acquireVoucherPermit, waitForInitialOpen };
  };

  // Signer-wide funding, registration, and wakeup state.
  const registeredSigners = new Set<string>();
  const registeringSigners = new Map<string, Deferred.Deferred<void>>();
  const reservedDepositsBySigner = new Map<string, number>();
  const signerFundingEpoch = new Map<string, number>();
  const signerFundingLocks = new Map<string, Semaphore.Semaphore>();
  const laneFreedWaiters = new Map<string, Set<Deferred.Deferred<void>>>();
  const signerFreedWaiters = new Map<string, Set<Deferred.Deferred<void>>>();
  const laneVersionByBase = new Map<string, number>();

  const getSignerFundingLock = (signerLower: string): Semaphore.Semaphore => {
    let lock = signerFundingLocks.get(signerLower);
    if (!lock) {
      lock = Semaphore.makeUnsafe(1);
      signerFundingLocks.set(signerLower, lock);
    }
    return lock;
  };

  const bumpFundingEpoch = (signerLower: string) => {
    signerFundingEpoch.set(signerLower, (signerFundingEpoch.get(signerLower) ?? 0) + 1);
  };

  const registerWaiterGate = (
    map: Map<string, Set<Deferred.Deferred<void>>>,
    key: string,
    gate: Deferred.Deferred<void>,
  ): (() => void) => {
    let set = map.get(key);
    if (!set) {
      set = new Set();
      map.set(key, set);
    }
    set.add(gate);
    return () => {
      set!.delete(gate);
      if (set!.size === 0) map.delete(key);
    };
  };

  /**
   * Shared interruptible wakeup primitive used by both `acquireChannelLaneScoped` and
   * `reserveAdditionalTopUp` so every funding wait shares one timeout/abort/cleanup path.
   */
  const awaitGateOrTimeout = <E>(opts: {
    readonly gate: Deferred.Deferred<void>;
    readonly waitMs: number;
    readonly signal?: AbortSignal;
    readonly onAborted: () => E;
    readonly cleanup?: () => void;
  }): Effect.Effect<"woke" | "timeout", E> =>
    Effect.raceFirst(
      Deferred.await(opts.gate).pipe(Effect.as("woke" as const)),
      opts.signal
        ? Effect.raceFirst(
            Effect.sleep(Duration.millis(Math.max(1, opts.waitMs))).pipe(
              Effect.as("timeout" as const),
            ),
            abortSignalEffect(opts.signal).pipe(Effect.mapError(() => opts.onAborted())),
          )
        : Effect.sleep(Duration.millis(Math.max(1, opts.waitMs))).pipe(
            Effect.as("timeout" as const),
          ),
    ).pipe(Effect.ensuring(Effect.sync(() => opts.cleanup?.())));

  const wakeWaiters = (map: Map<string, Set<Deferred.Deferred<void>>>, key: string) => {
    const waiters = map.get(key);
    if (!waiters || waiters.size === 0) return;
    map.delete(key);
    for (const deferred of waiters) {
      Deferred.doneUnsafe(deferred, Effect.void);
    }
  };

  const notifyLaneAvailable = (baseKey: string) => {
    laneVersionByBase.set(baseKey, (laneVersionByBase.get(baseKey) ?? 0) + 1);
    wakeWaiters(laneFreedWaiters, baseKey);
  };

  const notifySignerAvailable = (signerLower: string) => {
    bumpFundingEpoch(signerLower);
    wakeWaiters(signerFreedWaiters, signerLower);
  };

  const markSignerRegisteredLower = (signerLower: string) => {
    registeredSigners.add(signerLower);
    const gate = registeringSigners.get(signerLower);
    if (gate) {
      registeringSigners.delete(signerLower);
      Deferred.doneUnsafe(gate, Effect.void);
    }
  };

  const markSignerRegistered = (signerAddress: Address) => {
    markSignerRegisteredLower(signerAddress.toLowerCase());
  };

  const hasOutstandingReservation = (signerLower: string): boolean =>
    (reservedDepositsBySigner.get(signerLower) ?? 0) > 0;

  const getReservedMicro = (signerAddress: Address): number =>
    reservedDepositsBySigner.get(signerAddress.toLowerCase()) ?? 0;

  const availableKeyCapMicro = (
    signerLower: string,
    remainingMicro: number | undefined,
    feeHeadroomMicro: number,
  ): number | undefined => {
    if (remainingMicro === undefined) return undefined;
    const alreadyReserved = reservedDepositsBySigner.get(signerLower) ?? 0;
    return Math.max(0, remainingMicro - feeHeadroomMicro - alreadyReserved);
  };

  const reserveSignerDeposit = (
    lane: ManagedChannelLane,
    amountMicro: number,
    baseKey: string,
  ): DepositReservation => {
    const signerLower = lane.signerAddress.toLowerCase();
    const clamped = Math.max(0, Math.round(amountMicro));
    if (clamped <= 0) {
      return { amountMicro: 0, markLanded: () => {}, release: () => {} };
    }
    reservedDepositsBySigner.set(
      signerLower,
      (reservedDepositsBySigner.get(signerLower) ?? 0) + clamped,
    );
    lane.pendingFundingMicro += clamped;
    bumpFundingEpoch(signerLower);

    let settled = false;
    const settle = () => {
      if (settled) return;
      settled = true;
      const next = Math.max(0, (reservedDepositsBySigner.get(signerLower) ?? 0) - clamped);
      if (next === 0) reservedDepositsBySigner.delete(signerLower);
      else reservedDepositsBySigner.set(signerLower, next);
      lane.pendingFundingMicro = Math.max(0, lane.pendingFundingMicro - clamped);
      notifySignerAvailable(signerLower);
      notifyLaneAvailable(baseKey);
    };
    return { amountMicro: clamped, markLanded: settle, release: settle };
  };

  /**
   * Acquires the per-signer funding lock interruptibly while executing the critical section
   * uninterruptibly, so cancelling during an RPC read never leaks permits, reservations, or gates.
   */
  const withSignerLockUninterruptible = <A, E>(
    signerLower: string,
    fn: () => Promise<A>,
    options: {
      readonly signal?: AbortSignal;
      readonly onAborted: () => E;
      readonly mapError: (cause: unknown) => E;
      readonly restoreInterrupt?: <X, Y, Z>(
        effect: Effect.Effect<X, Y, Z>,
      ) => Effect.Effect<X, Y, Z>;
    },
  ): Effect.Effect<A, E> => {
    const lock = getSignerFundingLock(signerLower);
    return Effect.uninterruptibleMask((innerRestore) =>
      Effect.gen(function* () {
        const restore = options.restoreInterrupt ?? innerRestore;
        if (options.signal?.aborted) {
          return yield* Effect.fail(options.onAborted());
        }
        yield* restore(
          options.signal
            ? Effect.raceFirst(
                lock.take(1).pipe(Effect.as("ok" as const)),
                abortSignalEffect(options.signal).pipe(Effect.mapError(() => options.onAborted())),
              )
            : lock.take(1).pipe(Effect.as("ok" as const)),
        );
        return yield* Effect.tryPromise({
          try: fn,
          catch: (cause) =>
            options.signal?.aborted ||
            (cause instanceof DOMException && cause.name === "AbortError")
              ? options.onAborted()
              : options.mapError(cause),
        }).pipe(Effect.ensuring(lock.release(1)));
      }),
    );
  };

  /**
   * Reads signer remaining capacity with epoch consistency: if a deposit lands or reservation
   * changes on another thread while the RPC is in flight, re-reads once so capacity is never stale.
   */
  const readCapacity = async (
    signerLower: string,
    feeHeadroomMicro: number,
    readKeyStatus: () => Promise<ScopedKeyStatus>,
    signal?: AbortSignal,
  ): Promise<
    | {
        readonly ok: true;
        readonly capMicro: number | undefined;
        readonly registered: boolean;
        readonly cached: boolean;
        readonly revoked: boolean;
      }
    | { readonly ok: false; readonly aborted?: boolean; readonly reason: string }
  > => {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      if (signal?.aborted) {
        return { ok: false, aborted: true, reason: "Request cancelled." };
      }
      const epochBefore = signerFundingEpoch.get(signerLower) ?? 0;
      const status = await readKeyStatus();
      if (signal?.aborted) {
        return { ok: false, aborted: true, reason: "Request cancelled." };
      }
      if (!status.ok) {
        return {
          ok: false,
          ...(status.aborted ? { aborted: true } : {}),
          reason: status.reason,
        };
      }
      if (status.registered) markSignerRegisteredLower(signerLower);
      if ((signerFundingEpoch.get(signerLower) ?? 0) === epochBefore || attempt === 2) {
        return {
          ok: true,
          capMicro: availableKeyCapMicro(signerLower, status.remainingMicro, feeHeadroomMicro),
          registered: registeredSigners.has(signerLower) || status.registered,
          cached: Boolean(status.cached),
          revoked: Boolean(status.revoked),
        };
      }
    }
    return { ok: false, reason: TEMPO_RPC_UNAVAILABLE_MESSAGE };
  };

  /**
   * Reserves an exact mid-stream top-up atomically using the same wait-or-fail policy as
   * `acquireChannelLaneScoped`: waits when another thread holds an in-flight deposit reservation
   * on this signer, refuses cleanly when exhausted, and never deposits an undersized partial amount.
   */
  const reserveAdditionalTopUp = async (opts: {
    readonly lane: ManagedChannelLane;
    readonly requestedMicro: number;
    readonly feeHeadroomMicro: number;
    readonly maxWaitMs?: number;
    readonly signal?: AbortSignal;
    readonly readKeyStatus: () => Promise<ScopedKeyStatus>;
    readonly reconcilePendingForSigner?: () => Promise<boolean>;
  }): Promise<ReserveTopUpResult> => {
    const signerLower = opts.lane.signerAddress.toLowerCase();
    const requested = Math.max(1, Math.round(opts.requestedMicro));
    const waitLimitMs = opts.maxWaitMs ?? 15_000;

    type TopUpStep =
      | { readonly kind: "done"; readonly result: ReserveTopUpResult }
      | { readonly kind: "wait" };

    const effect = Effect.gen(function* () {
      const startMs = yield* Clock.currentTimeMillis;
      const deadlineMs = startMs + waitLimitMs;

      while (true) {
        if (opts.signal?.aborted) {
          return {
            ok: false,
            retryable: false,
            aborted: true,
            reason: "Request cancelled.",
          } satisfies ReserveTopUpResult;
        }
        const now = yield* Clock.currentTimeMillis;
        if (now >= deadlineMs) {
          return {
            ok: false,
            retryable: true,
            reason: "Timed out waiting for another Tempo deposit to settle. Try again.",
          } satisfies ReserveTopUpResult;
        }
        const epochBefore = signerFundingEpoch.get(signerLower) ?? 0;

        const step = yield* withSignerLockUninterruptible<TopUpStep, ReserveTopUpResult>(
          signerLower,
          async (): Promise<TopUpStep> => {
            let capRes = await readCapacity(
              signerLower,
              opts.feeHeadroomMicro,
              opts.readKeyStatus,
              opts.signal,
            );
            if (
              capRes.ok &&
              !capRes.revoked &&
              capRes.capMicro !== undefined &&
              capRes.capMicro < requested &&
              opts.reconcilePendingForSigner &&
              (await opts.reconcilePendingForSigner())
            ) {
              capRes = await readCapacity(
                signerLower,
                opts.feeHeadroomMicro,
                opts.readKeyStatus,
                opts.signal,
              );
            }
            if (!capRes.ok) {
              return {
                kind: "done",
                result: {
                  ok: false,
                  retryable: !capRes.aborted,
                  ...(capRes.aborted ? { aborted: true } : {}),
                  reason: capRes.reason,
                },
              };
            }
            if (opts.signal?.aborted) {
              return {
                kind: "done",
                result: {
                  ok: false,
                  retryable: false,
                  aborted: true,
                  reason: "Request cancelled.",
                },
              };
            }
            if (capRes.revoked) {
              return {
                kind: "done",
                result: {
                  ok: false,
                  retryable: false,
                  reason: "Tempo access key was revoked. Reconnect with your passkey.",
                },
              };
            }
            if (capRes.capMicro === undefined || capRes.capMicro >= requested) {
              const reservation = reserveSignerDeposit(opts.lane, requested, opts.lane.baseKey);
              return { kind: "done", result: { ok: true, reservation } };
            }
            if (hasOutstandingReservation(signerLower)) {
              return { kind: "wait" };
            }
            if (capRes.cached) {
              return {
                kind: "done",
                result: {
                  ok: false,
                  retryable: true,
                  reason: TEMPO_RPC_UNAVAILABLE_MESSAGE,
                },
              };
            }
            return {
              kind: "done",
              result: {
                ok: false,
                retryable: false,
                reason:
                  "Tempo spending key allowance is exhausted. Re-authorize a fresh key in the Wallet.",
              },
            };
          },
          {
            ...(opts.signal ? { signal: opts.signal } : {}),
            onAborted: () => ({
              ok: false,
              retryable: false,
              aborted: true,
              reason: "Request cancelled.",
            }),
            mapError: (cause) => ({
              ok: false,
              retryable: true,
              reason: cause instanceof Error ? cause.message : "Failed to reserve Tempo top-up.",
            }),
          },
        );

        if (step.kind === "done") return step.result;
        if ((signerFundingEpoch.get(signerLower) ?? 0) !== epochBefore) continue;

        const afterNow = yield* Clock.currentTimeMillis;
        const remainingMs = deadlineMs - afterNow;
        if (remainingMs <= 0) {
          return {
            ok: false,
            retryable: true,
            reason: "Timed out waiting for another Tempo deposit to settle. Try again.",
          } satisfies ReserveTopUpResult;
        }
        const gate = Deferred.makeUnsafe<void>();
        const removeSignerWaiter = registerWaiterGate(signerFreedWaiters, signerLower, gate);
        const waitOutcome = yield* awaitGateOrTimeout({
          gate,
          waitMs: remainingMs,
          ...(opts.signal ? { signal: opts.signal } : {}),
          onAborted: () =>
            ({
              ok: false,
              retryable: false,
              aborted: true,
              reason: "Request cancelled.",
            }) satisfies ReserveTopUpResult,
          cleanup: removeSignerWaiter,
        });
        if (waitOutcome === "timeout") {
          return {
            ok: false,
            retryable: true,
            reason: "Timed out waiting for another Tempo deposit to settle. Try again.",
          } satisfies ReserveTopUpResult;
        }
      }
    }).pipe(Effect.catch((failure) => Effect.succeed(failure)));
    return await runEffect(effect);
  };

  /**
   * Interruption-safe Effect-scoped lane & funding allocator.
   * Coordinates one-time TIP-1011 registration across ALL threads sharing a signer,
   * atomically reserves gross key limits with epoch-consistent capacity reads, prefers funded
   * lanes over underfunded idle lanes, and attaches deterministic Scope finalizer cleanup.
   */
  const acquireChannelLaneScoped = <L extends ManagedChannelLane, E>(opts: {
    readonly baseKey: string;
    readonly signerAddress: Address;
    readonly initialHoldMicro: number;
    readonly unencumberedMicro: number;
    readonly defaultBatchDepositMicro: number;
    readonly feeHeadroomMicro: number;
    readonly maxLanes: number;
    readonly spilloverWaitMs: number;
    readonly maxWaitMs: number;
    readonly allowImmediateShare: boolean;
    readonly signal: AbortSignal;
    readonly listLanes: () => ReadonlyArray<L>;
    readonly hasLane: (laneIndex: number) => boolean;
    readonly createLane: (laneIndex: number) => Promise<L>;
    readonly readKeyStatus: (lane: L) => Promise<ScopedKeyStatus>;
    readonly reconcilePendingForSigner?: () => Promise<boolean>;
    readonly onTimeout: () => E;
    readonly onRpcUnavailable: (reason: string) => E;
    readonly onAborted: () => E;
    readonly mapError: (cause: unknown) => E;
  }): Effect.Effect<AcquiredChannelLane<L>, E, Scope.Scope> => {
    const signerLower = opts.signerAddress.toLowerCase();
    const channelFree = (lane: L): number =>
      lane.channel?.opened
        ? Math.max(0, Number(lane.channel.deposit - lane.channel.cumulativeAmount))
        : 0;
    const isIdle = (lane: L): boolean =>
      lane.inFlight === 0 && lane.pendingCalls === 0 && !lane.closingPromise;
    const isShareReady = (lane: L): boolean =>
      Boolean(lane.channel?.opened) &&
      lane.headerInFlight === 0 &&
      lane.pendingCalls === 0 &&
      !lane.closingPromise;
    const hasFundedOrOpeningLane = (lanes: ReadonlyArray<L>): boolean =>
      lanes.some(
        (l) =>
          !l.closingPromise &&
          (channelFree(l) + l.pendingFundingMicro >= opts.initialHoldMicro ||
            (!l.channel?.opened && l.inFlight + l.pendingCalls > 0)),
      );
    const pickFunded = (candidates: ReadonlyArray<L>): L | undefined =>
      candidates
        .filter((l) => channelFree(l) >= opts.initialHoldMicro)
        .toSorted((a, b) => channelFree(b) - channelFree(a))[0];

    const claim = (
      lane: L,
      params: {
        readonly reservation?: DepositReservation;
        readonly needsKeyRefresh: boolean;
        readonly regGate?: Deferred.Deferred<void>;
      },
    ): AcquiredChannelLane<L> => {
      lane.pendingCalls += 1;
      let released = false;
      let regFinished = false;
      const finishRegistration = (registered: boolean) => {
        if (regFinished) return;
        regFinished = true;
        if (registered) {
          markSignerRegisteredLower(signerLower);
        } else if (params.regGate) {
          if (registeringSigners.get(signerLower) === params.regGate) {
            registeringSigners.delete(signerLower);
          }
          Deferred.doneUnsafe(params.regGate, Effect.void);
        }
      };
      return {
        lane,
        reservation: params.reservation,
        needsKeyRefresh: params.needsKeyRefresh,
        finishRegistration,
        release: () => {
          if (released) return;
          released = true;
          lane.pendingCalls = Math.max(0, lane.pendingCalls - 1);
          params.reservation?.release();
          finishRegistration(false);
          if (isIdle(lane) || isShareReady(lane)) {
            notifyLaneAvailable(opts.baseKey);
          }
        },
      };
    };

    const tryClaimFunded = (
      lanes: ReadonlyArray<L>,
      includeShareReady: boolean,
    ): AcquiredChannelLane<L> | undefined => {
      const fundedIdle = pickFunded(lanes.filter((l) => Boolean(l.channel?.opened) && isIdle(l)));
      if (fundedIdle) {
        return claim(fundedIdle, { needsKeyRefresh: false });
      }
      if (includeShareReady) {
        const fundedShare = pickFunded(lanes.filter(isShareReady));
        if (fundedShare) {
          return claim(fundedShare, { needsKeyRefresh: false });
        }
      }
      return undefined;
    };

    const planFundingAmount = (
      neededMicro: number,
      availableKeyCap: number | undefined,
    ): number => {
      const budgetHeadroom = Math.max(neededMicro, opts.unencumberedMicro);
      const batchTarget = Math.max(neededMicro, opts.defaultBatchDepositMicro);
      return Math.min(availableKeyCap ?? budgetHeadroom, budgetHeadroom, batchTarget);
    };

    type AllocationStep =
      | { readonly kind: "acquired"; readonly result: AcquiredChannelLane<L> }
      | {
          readonly kind: "wait";
          readonly regGate?: Deferred.Deferred<void>;
          readonly waitOnSigner?: boolean;
        }
      | { readonly kind: "rpc_unavailable"; readonly reason: string }
      | { readonly kind: "aborted" };

    const tryAllocate = (
      allowSpillover: boolean,
      restore: <X, Y, Z>(effect: Effect.Effect<X, Y, Z>) => Effect.Effect<X, Y, Z>,
    ): Effect.Effect<AllocationStep, E> =>
      withSignerLockUninterruptible<AllocationStep, E>(
        signerLower,
        async (): Promise<AllocationStep> => {
          if (opts.signal.aborted) return { kind: "aborted" };
          const lanes = opts.listLanes();

          // 1. Funded idle lane (or share-ready funded lane when immediate sharing is allowed).
          const fastFunded = tryClaimFunded(lanes, opts.allowImmediateShare || allowSpillover);
          if (fastFunded) return { kind: "acquired", result: fastFunded };

          // 2. Signer-wide registration barrier: never send a duplicate keyAuthorization.
          const activeRegGate = registeringSigners.get(signerLower);
          if (activeRegGate && !registeredSigners.has(signerLower)) {
            return { kind: "wait", regGate: activeRegGate };
          }

          // 3. Pick one funding candidate (cold/unopened open -> underfunded idle -> spillover -> underfunded ready).
          type Candidate =
            | { readonly mode: "open"; readonly lane: L }
            | { readonly mode: "topup_idle"; readonly lane: L }
            | { readonly mode: "spillover"; readonly freeIndex: number; readonly probeLane: L }
            | { readonly mode: "topup_ready"; readonly lane: L };

          let candidate: Candidate | undefined;
          const unopenedIdle = lanes.find((l) => !l.channel?.opened && isIdle(l));
          if (unopenedIdle) {
            candidate = { mode: "open", lane: unopenedIdle };
          } else if (lanes.length === 0 && !opts.hasLane(0)) {
            const coldLane = await opts.createLane(0);
            if (opts.signal.aborted) return { kind: "aborted" };
            candidate = { mode: "open", lane: coldLane };
          } else {
            const underfundedIdle = lanes
              .filter((l) => Boolean(l.channel?.opened) && isIdle(l))
              .toSorted((a, b) => channelFree(b) - channelFree(a))[0];
            if (underfundedIdle) {
              candidate = { mode: "topup_idle", lane: underfundedIdle };
            } else if (allowSpillover) {
              let freeIndex: number | undefined;
              for (let i = 0; i < opts.maxLanes; i += 1) {
                if (!opts.hasLane(i)) {
                  freeIndex = i;
                  break;
                }
              }
              const probeLane = lanes[0];
              if (
                freeIndex !== undefined &&
                probeLane &&
                opts.unencumberedMicro >= opts.initialHoldMicro
              ) {
                candidate = { mode: "spillover", freeIndex, probeLane };
              } else {
                const underfundedReady = lanes
                  .filter(isShareReady)
                  .toSorted((a, b) => channelFree(b) - channelFree(a))[0];
                if (underfundedReady) {
                  candidate = { mode: "topup_ready", lane: underfundedReady };
                }
              }
            }
          }

          if (!candidate) return { kind: "wait" };

          // 4. Single epoch-consistent capacity check, followed by post-read re-check and atomic claim.
          const probeLane = candidate.mode === "spillover" ? candidate.probeLane : candidate.lane;
          let capRes = await readCapacity(
            signerLower,
            opts.feeHeadroomMicro,
            () => opts.readKeyStatus(probeLane),
            opts.signal,
          );
          if (
            capRes.ok &&
            !capRes.revoked &&
            capRes.capMicro !== undefined &&
            capRes.capMicro < opts.initialHoldMicro &&
            opts.reconcilePendingForSigner &&
            (await opts.reconcilePendingForSigner())
          ) {
            capRes = await readCapacity(
              signerLower,
              opts.feeHeadroomMicro,
              () => opts.readKeyStatus(probeLane),
              opts.signal,
            );
          }
          if (!capRes.ok) {
            return capRes.aborted
              ? { kind: "aborted" }
              : { kind: "rpc_unavailable", reason: capRes.reason };
          }
          if (opts.signal.aborted) return { kind: "aborted" };

          const latest = opts.listLanes();
          const postReadFunded = tryClaimFunded(latest, opts.allowImmediateShare || allowSpillover);
          if (postReadFunded) return { kind: "acquired", result: postReadFunded };

          const waitOrExhausted = (
            fallbackLane: L | undefined,
            isStillValid: boolean,
          ): AllocationStep => {
            if (
              !capRes.revoked &&
              (hasFundedOrOpeningLane(latest) || hasOutstandingReservation(signerLower))
            ) {
              return { kind: "wait", waitOnSigner: true };
            }
            if (!capRes.revoked && capRes.cached) {
              return {
                kind: "rpc_unavailable",
                reason: "Could not reach Tempo network to verify remaining spending key allowance.",
              };
            }
            if (fallbackLane && isStillValid) {
              return {
                kind: "acquired",
                result: claim(fallbackLane, {
                  needsKeyRefresh: true,
                }),
              };
            }
            return { kind: "wait" };
          };

          if (candidate.mode === "open") {
            const lane = candidate.lane;
            const needed = opts.initialHoldMicro;
            if (!isIdle(lane)) return { kind: "wait" };
            if (capRes.revoked || (capRes.capMicro !== undefined && capRes.capMicro < needed)) {
              return waitOrExhausted(lane, isIdle(lane));
            }
            const planned = planFundingAmount(needed, capRes.capMicro);
            const reservation = reserveSignerDeposit(lane, planned, opts.baseKey);
            let regGate: Deferred.Deferred<void> | undefined;
            if (!capRes.registered) {
              regGate = Deferred.makeUnsafe<void>();
              registeringSigners.set(signerLower, regGate);
            }
            return {
              kind: "acquired",
              result: claim(lane, {
                reservation,
                needsKeyRefresh: false,
                ...(regGate ? { regGate } : {}),
              }),
            };
          }

          if (candidate.mode === "topup_idle" || candidate.mode === "topup_ready") {
            const lane = candidate.lane;
            const valid = candidate.mode === "topup_idle" ? isIdle(lane) : isShareReady(lane);
            if (!valid) return { kind: "wait" };
            const needed = Math.max(0, opts.initialHoldMicro - channelFree(lane));
            if (capRes.revoked || (capRes.capMicro !== undefined && capRes.capMicro < needed)) {
              return waitOrExhausted(lane, valid);
            }
            // Batch planned top-ups when the key has generous room (>= 4x batch), exact shortfall when tight.
            const planned =
              capRes.capMicro === undefined ||
              capRes.capMicro >= opts.defaultBatchDepositMicro * opts.maxLanes
                ? planFundingAmount(needed, capRes.capMicro)
                : needed;
            const reservation = reserveSignerDeposit(lane, planned, opts.baseKey);
            return {
              kind: "acquired",
              result: claim(lane, {
                reservation,
                needsKeyRefresh: false,
              }),
            };
          }

          // Spillover candidate: open new lane if registered and key can cover it; otherwise fall back to ready lane.
          if (
            !capRes.revoked &&
            capRes.registered &&
            !opts.hasLane(candidate.freeIndex) &&
            (capRes.capMicro === undefined || capRes.capMicro >= opts.initialHoldMicro)
          ) {
            const newLane = await opts.createLane(candidate.freeIndex);
            if (opts.signal.aborted) return { kind: "aborted" };
            const postCreateFunded = tryClaimFunded(opts.listLanes(), true);
            if (postCreateFunded) return { kind: "acquired", result: postCreateFunded };
            const planned = planFundingAmount(opts.initialHoldMicro, capRes.capMicro);
            const reservation = reserveSignerDeposit(newLane, planned, opts.baseKey);
            return {
              kind: "acquired",
              result: claim(newLane, {
                reservation,
                needsKeyRefresh: false,
              }),
            };
          }

          const underfundedReady = latest
            .filter(isShareReady)
            .toSorted((a, b) => channelFree(b) - channelFree(a))[0];
          if (underfundedReady) {
            const needed = Math.max(0, opts.initialHoldMicro - channelFree(underfundedReady));
            if (!capRes.revoked && (capRes.capMicro === undefined || capRes.capMicro >= needed)) {
              const planned =
                capRes.capMicro === undefined ||
                capRes.capMicro >= opts.defaultBatchDepositMicro * opts.maxLanes
                  ? planFundingAmount(needed, capRes.capMicro)
                  : needed;
              const reservation = reserveSignerDeposit(underfundedReady, planned, opts.baseKey);
              return {
                kind: "acquired",
                result: claim(underfundedReady, {
                  reservation,
                  needsKeyRefresh: false,
                }),
              };
            }
            return waitOrExhausted(underfundedReady, isShareReady(underfundedReady));
          }

          return { kind: "wait", waitOnSigner: hasOutstandingReservation(signerLower) };
        },
        {
          signal: opts.signal,
          onAborted: opts.onAborted,
          mapError: opts.mapError,
          restoreInterrupt: restore,
        },
      );

    return Effect.gen(function* () {
      const scope = yield* Effect.scope;
      return yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const startMs = yield* Clock.currentTimeMillis;
          const spilloverAtMs = startMs + opts.spilloverWaitMs;
          const maxDeadlineMs = startMs + opts.maxWaitMs;

          while (true) {
            if (opts.signal.aborted) return yield* Effect.fail(opts.onAborted());
            const now = yield* Clock.currentTimeMillis;
            if (now >= maxDeadlineMs) return yield* Effect.fail(opts.onTimeout());

            // Fast zero-lock path: a thread whose lane already has funds never waits behind another thread's slow RPC.
            const lockFreeFunded = tryClaimFunded(
              opts.listLanes(),
              opts.allowImmediateShare || now >= spilloverAtMs,
            );
            if (lockFreeFunded) {
              yield* Scope.addFinalizer(
                scope,
                Effect.sync(() => lockFreeFunded.release()),
              );
              return lockFreeFunded;
            }

            const laneVerBefore = laneVersionByBase.get(opts.baseKey) ?? 0;
            const signerEpochBefore = signerFundingEpoch.get(signerLower) ?? 0;

            const step = yield* tryAllocate(now >= spilloverAtMs, restore);

            if (step.kind === "aborted") return yield* Effect.fail(opts.onAborted());
            if (step.kind === "rpc_unavailable") {
              return yield* Effect.fail(opts.onRpcUnavailable(step.reason));
            }
            if (step.kind === "acquired") {
              yield* Scope.addFinalizer(
                scope,
                Effect.sync(() => step.result.release()),
              );
              return step.result;
            }

            const afterNow = yield* Clock.currentTimeMillis;
            if (afterNow >= maxDeadlineMs) return yield* Effect.fail(opts.onTimeout());
            if (
              (laneVersionByBase.get(opts.baseKey) ?? 0) !== laneVerBefore ||
              (step.waitOnSigner &&
                (signerFundingEpoch.get(signerLower) ?? 0) !== signerEpochBefore)
            ) {
              continue;
            }

            if (step.regGate) {
              const outcome = yield* restore(
                awaitGateOrTimeout({
                  gate: step.regGate,
                  waitMs: maxDeadlineMs - afterNow,
                  signal: opts.signal,
                  onAborted: opts.onAborted,
                }),
              );
              if (outcome === "timeout") return yield* Effect.fail(opts.onTimeout());
              continue;
            }

            const wakeAtMs =
              afterNow < spilloverAtMs ? Math.min(spilloverAtMs, maxDeadlineMs) : maxDeadlineMs;
            const gate = Deferred.makeUnsafe<void>();
            const removeLaneWaiter = registerWaiterGate(laneFreedWaiters, opts.baseKey, gate);
            const removeSignerWaiter = step.waitOnSigner
              ? registerWaiterGate(signerFreedWaiters, signerLower, gate)
              : () => {};

            const outcome = yield* restore(
              awaitGateOrTimeout({
                gate,
                waitMs: wakeAtMs - afterNow,
                signal: opts.signal,
                onAborted: opts.onAborted,
                cleanup: () => {
                  removeLaneWaiter();
                  removeSignerWaiter();
                },
              }),
            );

            if (outcome === "timeout" && (yield* Clock.currentTimeMillis) >= maxDeadlineMs) {
              return yield* Effect.fail(opts.onTimeout());
            }
          }
        }),
      );
    });
  };

  return {
    markChannelInFlight,
    unmarkChannelInFlight,
    acquireNamespaceLease,
    tryClaimRecoveryClose,
    withNamespaceClose,
    isBusy,
    isNamespaceActive,
    isChannelInFlight,
    makeScopedChannelStore,
    reconcileChannelDeposit,
    makeChannelSessionLocks,
    notifyLaneAvailable,
    markSignerRegistered,
    getReservedMicro,
    reserveAdditionalTopUp,
    acquireChannelLaneScoped,
  };
}
