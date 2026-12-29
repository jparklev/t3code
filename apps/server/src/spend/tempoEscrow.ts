import { Challenge, Receipt } from "mppx";
import { Mppx, tempo } from "mppx/client";
import { Session } from "mppx/tempo";
import type { ChannelStore } from "mppx/tempo/client";
import {
  type Address,
  type Client,
  type Hex,
  createClient,
  decodeEventLog,
  encodeEventTopics,
  http,
  parseAbiItem,
} from "viem";
import { getBlockNumber, readContract, waitForTransactionReceipt } from "viem/actions";
import { Actions, Chain } from "viem/tempo";

import { TEMPO_ESCROW, connectTempoSigner, tempoTokenForChain } from "./TempoWallet.ts";

const SETTLE_TIMEOUT_MS = 15_000;
const PAYER_EXIT_AFTER_FAILURES = 3;
// Keep strictly under Tempo RPC's 100,000-block max range so advancing tips never trigger range errors.
const CHANNEL_CLOSED_LOG_LOOKBACK_BLOCKS = 99_000n;
// Up to 20 bounded 99k-block chunks (~1.98M blocks, ~11.5 days on Tempo) for aged recovery scans.
const HISTORICAL_LOG_SCAN_CHUNKS = 20;
// Under one chunk's ~14.7h, so the scan always reaches past the channel's creation.
const HISTORICAL_LOG_CHUNK_MS = 12 * 60 * 60 * 1_000;
// Exceeds mppx's 270s open-tx validity window so a late-landing open is never dropped prematurely.
const UNOPENED_CHANNEL_VALIDITY_MS = 300_000;
// Exceeds the 99k-block lookback (~14.7h on Tempo mainnet/testnet) so recent missing logs are never aged out.
const MIN_HISTORICAL_FALLBACK_AGE_MS = 18 * 60 * 60 * 1_000;
const UNSIGNED_DECIMAL_PATTERN = /^\d+$/;
const MAX_UINT96 = (1n << 96n) - 1n;
// ChannelClosed non-indexed data encodes exactly two 32-byte uint96 slots (settledToPayee, refundedToPayer).
const CHANNEL_CLOSED_DATA_PATTERN = /^0x[0-9a-fA-F]{128}$/;
const ESCROW_ABI = Session.Precompile.escrowAbi;
const CHANNEL_CLOSED_EVENT = parseAbiItem(
  "event ChannelClosed(bytes32 indexed channelId, address indexed payer, address indexed payee, uint96 settledToPayee, uint96 refundedToPayer)",
);

export interface RecoveryRecord {
  readonly channelId: Hex;
  readonly descriptor?: unknown;
  readonly cumulativeAmount: string;
  readonly chatUrl: string;
  readonly chainId: number;
  readonly rpcUrl?: string;
  readonly storeNamespace: string;
  readonly signerAddress: Address;
  readonly opened?: boolean;
  readonly usedKeyAuthorization?: boolean;
  readonly createdAtMs?: number;
  readonly withdrawnAtMs?: number;
  readonly withdrawTxHash?: Hex;
  readonly verifiedSettledMicro?: number;
  readonly verifiedTxUrl?: string;
  readonly failedAttempts?: number;
}

export function explorerTxUrl(
  chain: typeof Chain.testnet | typeof Chain.mainnet,
  txHash: Hex,
): string {
  const host = chain.id === Chain.testnet.id ? "explore.testnet.tempo.xyz" : "explore.tempo.xyz";
  return `https://${host}/tx/${txHash}`;
}

function parseStrictUint96Decimal(raw: unknown): bigint | undefined {
  if (typeof raw !== "string" || !UNSIGNED_DECIMAL_PATTERN.test(raw)) return undefined;
  try {
    const val = BigInt(raw);
    if (val < 0n || val > MAX_UINT96 || val > BigInt(Number.MAX_SAFE_INTEGER)) return undefined;
    return val;
  } catch {
    return undefined;
  }
}

interface ChannelStateOnChain {
  readonly settled: bigint;
  readonly deposit: bigint;
  readonly closeRequestedAt: number;
}

export async function readChannelStateOnChain(
  client: Client,
  channelId: Hex,
): Promise<ChannelStateOnChain | undefined> {
  try {
    const state = (await readContract(client, {
      address: TEMPO_ESCROW,
      abi: ESCROW_ABI,
      functionName: "getChannelState",
      args: [channelId],
    })) as
      | { readonly settled?: bigint; readonly deposit?: bigint; readonly closeRequestedAt?: number }
      | undefined;
    if (!state || typeof state.deposit !== "bigint") return undefined;
    return {
      settled: state.settled ?? 0n,
      deposit: state.deposit,
      closeRequestedAt: Number(state.closeRequestedAt ?? 0),
    };
  } catch {
    return undefined;
  }
}

type ClosedLogLookup =
  | { readonly status: "found"; readonly txHash?: Hex; readonly settledMicro: number }
  | { readonly status: "missing" }
  | { readonly status: "malformed" }
  | { readonly status: "rpc_error" };

interface RawEscrowLog {
  readonly address?: Address;
  readonly data: Hex;
  readonly topics: ReadonlyArray<Hex>;
  readonly transactionHash?: Hex;
  readonly removed?: boolean;
}

/**
 * Single strict decoder for `ChannelClosed` logs emitted by `TEMPO_ESCROW`, shared by log lookup and payer-exit.
 * Rejects removed logs, trailing/short ABI payloads, and out-of-range uint96 values (>= 2^96).
 */
function decodeStrictChannelClosedLog(
  rawLog: RawEscrowLog,
  expectedChannelId: Hex,
):
  | { readonly ok: true; readonly settledMicro: number; readonly txHash?: Hex }
  | { readonly ok: false } {
  if (rawLog.removed === true) return { ok: false };
  if (rawLog.address?.toLowerCase() !== TEMPO_ESCROW.toLowerCase()) return { ok: false };
  if (rawLog.topics.length !== 4) return { ok: false };
  if (!CHANNEL_CLOSED_DATA_PATTERN.test(rawLog.data)) return { ok: false };
  const slot0 = BigInt(`0x${rawLog.data.slice(2, 66)}`);
  const slot1 = BigInt(`0x${rawLog.data.slice(66, 130)}`);
  if (slot0 > MAX_UINT96 || slot1 > MAX_UINT96 || slot0 > BigInt(Number.MAX_SAFE_INTEGER)) {
    return { ok: false };
  }
  try {
    const decoded = decodeEventLog({
      abi: ESCROW_ABI,
      data: rawLog.data,
      topics: rawLog.topics as [Hex, ...Array<Hex>],
    }) as {
      readonly eventName?: string;
      readonly args?: { readonly channelId?: Hex; readonly settledToPayee?: bigint };
    };
    if (
      decoded.eventName !== "ChannelClosed" ||
      decoded.args?.channelId?.toLowerCase() !== expectedChannelId.toLowerCase() ||
      decoded.args.settledToPayee !== slot0
    ) {
      return { ok: false };
    }
    return {
      ok: true,
      settledMicro: Number(slot0),
      ...(rawLog.transactionHash ? { txHash: rawLog.transactionHash } : {}),
    };
  } catch {
    return { ok: false };
  }
}

/** A channel cannot close before it opens, so recent channels need one chunk and only aged ones scan further. */
export const historicalScanChunks = (createdAtMs: number | undefined, nowMs: number): number =>
  Math.min(
    HISTORICAL_LOG_SCAN_CHUNKS,
    1 + Math.floor(Math.max(0, nowMs - (createdAtMs ?? 0)) / HISTORICAL_LOG_CHUNK_MS),
  );

/** Scans backwards in bounded 99,000-block chunks for a `ChannelClosed` log filtered by `[topic0, channelId]`. */
export async function readChannelClosedLog(
  client: Client,
  channelId: Hex,
  options?: { readonly maxChunks?: number },
): Promise<ClosedLogLookup> {
  const maxChunks = Math.max(1, options?.maxChunks ?? 1);
  try {
    const latest = await getBlockNumber(client);
    const [topic0] = encodeEventTopics({
      abi: [CHANNEL_CLOSED_EVENT],
      eventName: "ChannelClosed",
    });
    let toBlock = latest;
    for (let chunk = 0; chunk < maxChunks; chunk += 1) {
      const fromBlock =
        toBlock > CHANNEL_CLOSED_LOG_LOOKBACK_BLOCKS
          ? toBlock - CHANNEL_CLOSED_LOG_LOOKBACK_BLOCKS
          : 0n;
      const rawLogs = (await client.request({
        method: "eth_getLogs",
        params: [
          {
            address: TEMPO_ESCROW,
            topics: [topic0, channelId],
            fromBlock: `0x${fromBlock.toString(16)}`,
            toBlock: chunk === 0 ? "latest" : `0x${toBlock.toString(16)}`,
          },
        ],
      })) as ReadonlyArray<RawEscrowLog> | null;
      if (!Array.isArray(rawLogs)) return { status: "rpc_error" };
      const matching = rawLogs.filter(
        (log) =>
          log.address?.toLowerCase() === TEMPO_ESCROW.toLowerCase() &&
          log.topics[0]?.toLowerCase() === topic0?.toLowerCase() &&
          log.topics[1]?.toLowerCase() === channelId.toLowerCase(),
      );
      if (matching.length > 0) {
        for (let i = matching.length - 1; i >= 0; i -= 1) {
          const decoded = decodeStrictChannelClosedLog(matching[i]!, channelId);
          if (decoded.ok) {
            return {
              status: "found",
              ...(decoded.txHash ? { txHash: decoded.txHash } : {}),
              settledMicro: decoded.settledMicro,
            };
          }
        }
        return { status: "malformed" };
      }
      if (fromBlock === 0n) break;
      toBlock = fromBlock - 1n;
    }
    return { status: "missing" };
  } catch {
    return { status: "rpc_error" };
  }
}

type OnChainResolution =
  | {
      readonly resolved: true;
      readonly txUrl?: string;
      readonly settledMicro: number;
      readonly estimated?: boolean;
    }
  | {
      readonly resolved: false;
      readonly withdrawnAtMs?: number;
      readonly withdrawTxHash?: Hex;
    };

/**
 * Authoritative on-chain closed-channel resolver for main close and payer-exit: confirms exact logs,
 * retains recovery on RPC/malformed errors, confirms $0 past 300s only when positively proven, else Est. past 18h.
 */
async function resolveZeroDepositChannel(input: {
  readonly client: Client;
  readonly chain: typeof Chain.testnet | typeof Chain.mainnet;
  readonly channelId: Hex;
  readonly onChain: ChannelStateOnChain;
  readonly cumulativeAmount: bigint;
  readonly opened: boolean;
  readonly provenNeverOpened?: boolean;
  readonly createdAtMs: number;
  readonly withdrawnAtMs?: number;
  readonly nowMs: () => Promise<number>;
  readonly fallbackTxHash?: Hex;
  readonly allowHistoricalFallback?: boolean;
}): Promise<OnChainResolution> {
  const lookup = await readChannelClosedLog(input.client, input.channelId, {
    maxChunks: historicalScanChunks(input.createdAtMs, await input.nowMs()),
  });
  if (lookup.status === "found") {
    const hash = lookup.txHash ?? input.fallbackTxHash;
    return {
      resolved: true,
      settledMicro: lookup.settledMicro,
      ...(hash ? { txUrl: explorerTxUrl(input.chain, hash) } : {}),
    };
  }
  if (lookup.status === "rpc_error" || lookup.status === "malformed") {
    return { resolved: false };
  }
  // lookup.status === "missing":
  const now = await input.nowMs();
  if (!input.opened && input.provenNeverOpened) {
    return now < input.createdAtMs + UNOPENED_CHANNEL_VALIDITY_MS
      ? { resolved: false }
      : { resolved: true, settledMicro: 0 };
  }
  // Measure historical fallback age from the latest known closure event (withdrawal when one occurred).
  const referenceMs = Math.max(input.createdAtMs, input.withdrawnAtMs ?? 0);
  if (
    input.allowHistoricalFallback === false ||
    now < referenceMs + MIN_HISTORICAL_FALLBACK_AGE_MS
  ) {
    return { resolved: false };
  }
  const hasOnChainSettled = input.onChain.settled > 0n;
  const settledMicro = hasOnChainSettled
    ? Number(input.onChain.settled)
    : Number(input.cumulativeAmount);
  return {
    resolved: true,
    settledMicro,
    // Approximating from the voucher ceiling without a close log or settled counter is estimated, not confirmed.
    ...(!hasOnChainSettled ? { estimated: true } : {}),
    ...(input.fallbackTxHash ? { txUrl: explorerTxUrl(input.chain, input.fallbackTxHash) } : {}),
  };
}

async function tryPayerExitOnChain(input: {
  readonly client: Client;
  readonly account: Awaited<ReturnType<typeof connectTempoSigner>>["account"];
  readonly chain: typeof Chain.testnet | typeof Chain.mainnet;
  readonly feeToken: Address;
  readonly channelId: Hex;
  readonly descriptor: unknown;
  readonly cumulativeAmount: bigint;
  readonly opened: boolean;
  readonly provenNeverOpened?: boolean;
  readonly createdAtMs: number;
  readonly withdrawnAtMs?: number;
  readonly withdrawTxHash?: Hex;
  readonly onWithdrawalAttempt?: (atMs: number, txHash?: Hex) => Promise<void>;
  readonly nowMs: () => Promise<number>;
}): Promise<OnChainResolution> {
  const state = await readChannelStateOnChain(input.client, input.channelId);
  if (!state) return { resolved: false };
  if (state.deposit === 0n) {
    return resolveZeroDepositChannel({
      client: input.client,
      chain: input.chain,
      channelId: input.channelId,
      onChain: state,
      cumulativeAmount: input.cumulativeAmount,
      opened: input.opened,
      ...(input.provenNeverOpened !== undefined
        ? { provenNeverOpened: input.provenNeverOpened }
        : {}),
      createdAtMs: input.createdAtMs,
      ...(input.withdrawnAtMs !== undefined ? { withdrawnAtMs: input.withdrawnAtMs } : {}),
      ...(input.withdrawTxHash ? { fallbackTxHash: input.withdrawTxHash } : {}),
      nowMs: input.nowMs,
    });
  }

  const channelArg = input.descriptor as never;
  try {
    if (state.closeRequestedAt === 0) {
      await Actions.channel.requestCloseSync(input.client as never, {
        account: input.account as never,
        chain: input.chain,
        feeToken: input.feeToken,
        channel: channelArg,
      });
      return { resolved: false };
    }
    const grace = Number(
      (await readContract(input.client, {
        address: TEMPO_ESCROW,
        abi: ESCROW_ABI,
        functionName: "CLOSE_GRACE_PERIOD",
      }).catch(() => 900n)) as bigint,
    );
    const nowSec = Math.floor((await input.nowMs()) / 1000);
    if (nowSec >= state.closeRequestedAt + grace) {
      // Persist attempt timestamp strictly BEFORE submission: if durable storage is unavailable,
      // abort before broadcasting withdraw so we can never lose withdrawal timing evidence.
      const attemptAtMs = await input.nowMs();
      await input.onWithdrawalAttempt?.(attemptAtMs);
      const submittedTxHash = await Actions.channel.withdraw(input.client as never, {
        account: input.account as never,
        chain: input.chain,
        feeToken: input.feeToken,
        channel: channelArg,
      });
      await input.onWithdrawalAttempt?.(attemptAtMs, submittedTxHash).catch(() => undefined);
      let txReceipt:
        | {
            readonly transactionHash?: Hex;
            readonly logs?: ReadonlyArray<{
              readonly address?: Address;
              readonly data: Hex;
              readonly topics: ReadonlyArray<Hex>;
              readonly removed?: boolean;
            }>;
          }
        | undefined;
      try {
        txReceipt = await waitForTransactionReceipt(input.client, {
          hash: submittedTxHash,
          timeout: SETTLE_TIMEOUT_MS,
        });
      } catch {
        return {
          resolved: false,
          withdrawnAtMs: attemptAtMs,
          withdrawTxHash: submittedTxHash,
        };
      }
      const nowAtWithdraw = await input.nowMs();
      const withdrawTxHash = txReceipt?.transactionHash ?? submittedTxHash;
      let verifiedSettledMicro: number | undefined;
      for (const rawLog of txReceipt?.logs ?? []) {
        const decoded = decodeStrictChannelClosedLog(rawLog, input.channelId);
        if (decoded.ok) {
          verifiedSettledMicro = decoded.settledMicro;
        }
      }
      // A strict ChannelClosed log in the mined withdrawal receipt is authoritative proof of settlement,
      // even if a subsequent getChannelState RPC call fails transiently.
      if (verifiedSettledMicro !== undefined) {
        return {
          resolved: true,
          settledMicro: verifiedSettledMicro,
          ...(withdrawTxHash ? { txUrl: explorerTxUrl(input.chain, withdrawTxHash) } : {}),
        };
      }
      const post = await readChannelStateOnChain(input.client, input.channelId);
      if (post?.deposit === 0n) {
        const postResolution = await resolveZeroDepositChannel({
          client: input.client,
          chain: input.chain,
          channelId: input.channelId,
          onChain: post,
          cumulativeAmount: input.cumulativeAmount,
          opened: true,
          createdAtMs: input.createdAtMs,
          withdrawnAtMs: nowAtWithdraw,
          nowMs: input.nowMs,
          allowHistoricalFallback: false,
          ...(withdrawTxHash ? { fallbackTxHash: withdrawTxHash } : {}),
        });
        if (postResolution.resolved) return postResolution;
      }
      // Always preserve withdrawal timestamp & txHash on any unresolved exit (including failed post-state read).
      return {
        resolved: false,
        withdrawnAtMs: nowAtWithdraw,
        ...(withdrawTxHash ? { withdrawTxHash } : {}),
      };
    }
  } catch {
    // Grace period not elapsed or RPC transient error.
  }
  return { resolved: false };
}

export async function closeTempoChannel(input: {
  readonly fetchFn: typeof fetch;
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
  readonly nowMs: () => Promise<number>;
  readonly attachChannelTxUrl: (
    channelId: Hex,
    url: string | undefined,
    reconciledSpentMicro: number | undefined,
    confirmed: boolean,
    estimated?: boolean,
  ) => Promise<void>;
  readonly persistOpeningRecord: (record: RecoveryRecord) => Promise<void>;
  readonly cleanupClosedChannel: (storeNamespace: string, channelId: Hex) => Promise<void>;
  readonly notifyChanged: () => Promise<void>;
}): Promise<{ readonly closed: boolean; readonly txUrl?: string }> {
  const { address: tokenAddress } = tempoTokenForChain(input.chainId);
  const channelToken = (
    typeof (input.descriptor as { readonly token?: unknown } | undefined)?.token === "string"
      ? (input.descriptor as { readonly token: string }).token
      : tokenAddress
  ).toLowerCase();
  const createdAtMs = input.createdAtMs ?? (await input.nowMs());
  const opened = input.opened !== false;
  const rpcClient: Client =
    input.signal && input.rpcUrl
      ? createClient({
          account: input.account,
          chain: input.chain,
          transport: http(input.rpcUrl, {
            retryCount: 0,
            timeout: SETTLE_TIMEOUT_MS,
            fetchOptions: { signal: input.signal },
          }),
        })
      : input.client;
  const closeFetch: typeof fetch = async (req, init) => {
    const res = await input.fetchFn(req, init);
    if (res.status !== 402) return res;
    try {
      const challenges = Challenge.fromResponseList(res);
      if (challenges.length <= 1) return res;
      const matched = challenges.filter(
        (c) =>
          String((c.request as { readonly currency?: unknown }).currency ?? "").toLowerCase() ===
          channelToken,
      );
      if (matched.length === 0 || matched.length === challenges.length) return res;
      const headers = new Headers(res.headers);
      headers.set("www-authenticate", matched.map((c) => Challenge.serialize(c)).join(", "));
      return new Response(res.body, {
        status: res.status,
        statusText: res.statusText,
        headers,
      });
    } catch {
      return res;
    }
  };
  const closeMppx = Mppx.create({
    polyfill: false,
    fetch: closeFetch,
    methods: [
      tempo.session({
        account: input.account as never,
        getClient: () => rpcClient as never,
        channelStore: input.channelStore,
        currencies: [tokenAddress],
        decimals: 6,
        allowedChainIds: [input.chainId],
        escrow: TEMPO_ESCROW,
        ...(input.expectedRecipients ? { expectedRecipients: input.expectedRecipients } : {}),
      }),
    ],
  });

  let withdrawnAtMs = input.withdrawnAtMs;
  let withdrawTxHash = input.withdrawTxHash;

  const persistPending = async (extra: {
    readonly opened: boolean;
    readonly failedAttempts: number;
    readonly withdrawnAtMs?: number;
    readonly withdrawTxHash?: Hex;
    readonly verifiedSettledMicro?: number;
    readonly verifiedTxUrl?: string;
    readonly strict?: boolean;
  }) => {
    const nextWithdrawnAtMs = extra.withdrawnAtMs ?? withdrawnAtMs;
    const nextWithdrawTxHash = extra.withdrawTxHash ?? withdrawTxHash;
    const write = input.persistOpeningRecord({
      channelId: input.channelId,
      ...(input.descriptor ? { descriptor: input.descriptor } : {}),
      cumulativeAmount: input.cumulativeAmount.toString(),
      chatUrl: input.chatUrl,
      chainId: input.chainId,
      ...(input.rpcUrl ? { rpcUrl: input.rpcUrl } : {}),
      storeNamespace: input.storeNamespace,
      signerAddress: input.signerAddress,
      opened: extra.opened,
      ...(input.usedKeyAuthorization ? { usedKeyAuthorization: true } : {}),
      createdAtMs,
      ...(nextWithdrawnAtMs !== undefined ? { withdrawnAtMs: nextWithdrawnAtMs } : {}),
      ...(nextWithdrawTxHash ? { withdrawTxHash: nextWithdrawTxHash } : {}),
      ...(extra.verifiedSettledMicro !== undefined
        ? { verifiedSettledMicro: extra.verifiedSettledMicro }
        : {}),
      ...(extra.verifiedTxUrl ? { verifiedTxUrl: extra.verifiedTxUrl } : {}),
      failedAttempts: extra.failedAttempts,
    });
    if (extra.strict) {
      await write;
    } else {
      await write.catch(() => undefined);
    }
  };

  const finalizeClosed = async (res: {
    readonly txUrl?: string;
    readonly settledMicro: number;
    readonly estimated?: boolean;
  }) => {
    try {
      await input.attachChannelTxUrl(
        input.channelId,
        res.txUrl,
        res.settledMicro,
        !res.estimated,
        res.estimated,
      );
    } catch {
      // Persist authoritative settlement evidence before returning so retries reconcile exact spend
      // even if indexed RPC logs are later unavailable.
      if (!res.estimated) {
        await persistPending({
          opened: true,
          failedAttempts: input.failedAttempts ?? 0,
          verifiedSettledMicro: res.settledMicro,
          ...(res.txUrl ? { verifiedTxUrl: res.txUrl } : {}),
        });
      }
      return { closed: false as const };
    }
    await input.cleanupClosedChannel(input.storeNamespace, input.channelId);
    await input.notifyChanged();
    return { closed: true as const, ...(res.txUrl ? { txUrl: res.txUrl } : {}) };
  };

  // If a prior close/withdrawal already decoded authoritative settlement evidence but ledger write failed,
  // finalize directly from that persisted evidence without re-probing the chain.
  if (input.verifiedSettledMicro !== undefined) {
    return await finalizeClosed({
      settledMicro: input.verifiedSettledMicro,
      ...(input.verifiedTxUrl ? { txUrl: input.verifiedTxUrl } : {}),
    });
  }

  try {
    const closeSignal = input.signal
      ? AbortSignal.any([input.signal, AbortSignal.timeout(SETTLE_TIMEOUT_MS)])
      : AbortSignal.timeout(SETTLE_TIMEOUT_MS);
    const closeRes = await closeMppx.fetch(input.chatUrl, {
      method: "POST",
      signal: closeSignal,
      context: {
        action: "close",
        channelId: input.channelId,
        cumulativeAmountRaw: input.cumulativeAmount.toString(),
        ...(input.descriptor ? { descriptor: input.descriptor } : {}),
      } as never,
    });
    if (closeRes.ok) {
      try {
        const receipt = Receipt.fromResponse(closeRes) as {
          readonly method?: string;
          readonly channelId?: string;
          readonly reference?: string;
          readonly txHash?: string;
          readonly spent?: string;
        };
        // Never treat `reference` as `txHash` — mppx session receipts put the 64-hex channelId in `reference`.
        const candidateTx = receipt.txHash;
        const matchesChannel =
          typeof receipt.channelId === "string" &&
          receipt.channelId.toLowerCase() === input.channelId.toLowerCase();
        const matchesMethod = receipt.method === "tempo";
        const hasValidTxHash =
          typeof candidateTx === "string" &&
          /^0x[0-9a-fA-F]{64}$/.test(candidateTx) &&
          candidateTx.toLowerCase() !== input.channelId.toLowerCase();
        const parsedSpent = parseStrictUint96Decimal(receipt.spent);
        // On-chain cooperative close can legitimately settle less than the cumulative voucher amount.
        const validSpent = parsedSpent !== undefined && parsedSpent <= input.cumulativeAmount;
        if (matchesChannel && matchesMethod && hasValidTxHash && validSpent) {
          return await finalizeClosed({
            txUrl: explorerTxUrl(input.chain, candidateTx as Hex),
            settledMicro: Number(parsedSpent),
          });
        }
      } catch {
        // Fall through to on-chain confirmation.
      }
    }
  } catch {
    // Fall through to on-chain confirmation / payer exit.
  }

  if (input.signal?.aborted) {
    await persistPending({ opened, failedAttempts: (input.failedAttempts ?? 0) + 1 });
    return { closed: false };
  }

  const onChain = await readChannelStateOnChain(rpcClient, input.channelId);
  if (onChain) {
    const knownOpened = opened || onChain.deposit > 0n;
    if (onChain.deposit === 0n) {
      const resolution = await resolveZeroDepositChannel({
        client: rpcClient,
        chain: input.chain,
        channelId: input.channelId,
        onChain,
        cumulativeAmount: input.cumulativeAmount,
        opened: knownOpened,
        ...(input.provenNeverOpened !== undefined
          ? { provenNeverOpened: input.provenNeverOpened }
          : {}),
        createdAtMs,
        ...(withdrawnAtMs !== undefined ? { withdrawnAtMs } : {}),
        ...(withdrawTxHash ? { fallbackTxHash: withdrawTxHash } : {}),
        nowMs: input.nowMs,
      });
      if (resolution.resolved) {
        return await finalizeClosed(resolution);
      }
    }
  }

  const attempts = (input.failedAttempts ?? 0) + 1;
  const knownOpened = opened || (onChain?.deposit ?? 0n) > 0n;
  if (
    !input.signal?.aborted &&
    attempts >= PAYER_EXIT_AFTER_FAILURES &&
    input.descriptor !== undefined
  ) {
    const exited = await tryPayerExitOnChain({
      client: rpcClient,
      account: input.account,
      chain: input.chain,
      feeToken: tokenAddress,
      channelId: input.channelId,
      descriptor: input.descriptor,
      cumulativeAmount: input.cumulativeAmount,
      opened: knownOpened,
      ...(input.provenNeverOpened !== undefined
        ? { provenNeverOpened: input.provenNeverOpened }
        : {}),
      createdAtMs,
      ...(withdrawnAtMs !== undefined ? { withdrawnAtMs } : {}),
      ...(withdrawTxHash ? { withdrawTxHash } : {}),
      onWithdrawalAttempt: async (atMs, txHash) => {
        await persistPending({
          opened: knownOpened,
          failedAttempts: attempts,
          withdrawnAtMs: atMs,
          ...(txHash ? { withdrawTxHash: txHash } : {}),
          strict: true,
        });
        withdrawnAtMs = atMs;
        if (txHash) withdrawTxHash = txHash;
      },
      nowMs: input.nowMs,
    });
    if (exited.resolved) {
      return await finalizeClosed(exited);
    }
    if (exited.withdrawnAtMs !== undefined) withdrawnAtMs = exited.withdrawnAtMs;
    if (exited.withdrawTxHash !== undefined) withdrawTxHash = exited.withdrawTxHash;
  }

  await persistPending({ opened: knownOpened, failedAttempts: attempts });
  await input.notifyChanged();
  return { closed: false };
}
