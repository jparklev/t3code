// oxlint-disable-next-line effecttsgo/node-builtin-import -- Loopback HTTP server for simulated mppx gateway tests.
import * as NodeHttp from "node:http";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ProviderTurnId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { Mppx, Request as MppxRequest, Store, tempo } from "mppx/server";
import { Session } from "mppx/tempo";
import {
  type Address,
  type Hex,
  createClient,
  decodeFunctionData,
  encodeAbiParameters,
  encodeEventTopics,
  encodeFunctionResult,
  http,
  parseAbiItem,
  zeroAddress,
  zeroHash,
} from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { Abis, Chain, Transaction } from "viem/tempo";
import { KeyAuthorization } from "ox/tempo";
import { pathusd } from "viem/tokens";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as SpendLedger from "./SpendLedger.ts";
import * as TempoChannel from "./TempoChannel.ts";
import { type RecoveryRecord, closeTempoChannel } from "./tempoEscrow.ts";
import { TempoWallet, type TempoSigningConfig } from "./TempoWallet.ts";

const CHAIN_ID = Chain.testnet.id;
const ESCROW = Session.Precompile.Protocol.tip20ChannelEscrow as Address;
const TOKEN = pathusd(CHAIN_ID).address;
const PAYER_PK = "0xac0974bec39a17e36ba6a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80" as Hex;
const PAYEE_PK = "0x59c6995e998f97a5a0044966f094538a009d74290f5811cfba6a6b4d238ff944" as Hex;
const PAYER = privateKeyToAccount(PAYER_PK);
const PAYEE = privateKeyToAccount(PAYEE_PK);
const ESCROW_ABI = Session.Precompile.escrowAbi;
const SCOPED_KEY_EXPIRY = 4_000_000_000;

interface SimHarness {
  readonly gatewayUrl: string;
  readonly rpcUrl: string;
  readonly stats: () => {
    readonly opens: number;
    readonly closes: number;
    readonly topUps: number;
    readonly registrations: number;
    readonly openChannels: number;
  };
  readonly closeAllChannelsAsPayee: (settledMicro: bigint) => void;
  readonly emitSyntheticClosedLog: (
    channelId: Hex,
    settledMicro: bigint,
    blockNumber?: bigint,
  ) => void;
  readonly setBlockNumber: (blockNumber: bigint) => void;
  readonly setChallengeAmount: (usd: string) => void;
  readonly setStreamCostMicro: (micro: bigint) => void;
  readonly close: () => Promise<void>;
}

function listenServer(
  handler: NodeHttp.RequestListener,
): Promise<{ readonly port: number; readonly server: NodeHttp.Server }> {
  return new Promise((resolve) => {
    const server = NodeHttp.createServer(handler);
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      resolve({ port: typeof addr === "object" && addr ? addr.port : 0, server });
    });
  });
}

async function startSimulatedTempoGateway(opts?: {
  readonly amountUsd?: string;
  readonly suggestedDepositUsd?: string;
  readonly omitSuggestedDeposit?: boolean;
  readonly unitType?: string;
  readonly streamCostMicro?: bigint;
  readonly overrideGetLogs?: (
    defaultLogs: ReadonlyArray<Record<string, unknown>>,
  ) => ReadonlyArray<Record<string, unknown>>;
  readonly priceByPrompt?: (body: string) => {
    readonly amountUsd: string;
    readonly costMicro: bigint;
  };
  readonly scopedKey?: {
    readonly accessKey: Address;
    readonly rootAccount: Address;
    readonly limitMicro: bigint;
    readonly initiallyRegistered?: boolean;
  };
  readonly onRpcBefore?: (method: string, fnName: string | undefined) => Promise<void> | void;
}): Promise<SimHarness> {
  let txNonce = 0;
  let customTipBlock: bigint | undefined;
  let opens = 0;
  let closes = 0;
  let topUps = 0;
  let amountUsd = opts?.amountUsd ?? "0.000001";
  let streamCostMicro = opts?.streamCostMicro ?? 42_000n;
  const unitType = opts?.unitType ?? "token";
  const suggestedDeposit = opts?.omitSuggestedDeposit
    ? undefined
    : (opts?.suggestedDepositUsd ?? "2");

  const receipts = new Map<Hex, Record<string, unknown>>();
  const channels = new Map<Hex, { deposit: bigint; settled: bigint; closeRequestedAt: number }>();
  let keyRegistered = opts?.scopedKey?.initiallyRegistered ?? false;
  let remainingKeyLimit = opts?.scopedKey?.limitMicro ?? 0n;
  let registrations = 0;
  const payerAddress = opts?.scopedKey?.rootAccount ?? PAYER.address;

  const sendRaw = (raw: Hex): Hex => {
    const txHash = `0x${(++txNonce).toString(16).padStart(64, "0")}` as Hex;
    const tx = Transaction.deserialize(raw as never) as {
      calls: ReadonlyArray<{ to?: Address; data?: Hex }>;
      keyAuthorization?: unknown;
    };
    const justRegistered = Boolean(opts?.scopedKey && tx.keyAuthorization);
    if (justRegistered) {
      if (keyRegistered) {
        throw new Error("KeyAlreadyExists");
      }
      keyRegistered = true;
    }
    const tokenTransferCall = tx.calls.find(
      (c) =>
        c.to?.toLowerCase() === TOKEN.toLowerCase() &&
        typeof c.data === "string" &&
        c.data.toLowerCase().startsWith("0xa9059cbb"),
    );
    if (tokenTransferCall && tx.calls.length === 1) {
      if (justRegistered) registrations += 1;
      const gasFeeMicro = 2_600n;
      if (opts?.scopedKey) {
        if (gasFeeMicro > remainingKeyLimit) {
          throw new Error("SpendingLimitExceeded");
        }
        remainingKeyLimit -= gasFeeMicro;
      }
      receipts.set(txHash, {
        status: "0x1",
        transactionHash: txHash,
        blockNumber: `0x${txNonce.toString(16)}`,
        gasUsed: "0x40000",
        effectiveGasPrice: "0x1",
        logs: [
          ...(justRegistered && opts?.scopedKey
            ? [
                {
                  address: "0xaaaaaaaa00000000000000000000000000000000",
                  topics: encodeEventTopics({
                    abi: Abis.accountKeychain,
                    eventName: "KeyAuthorized",
                    args: {
                      account: opts.scopedKey.rootAccount,
                      publicKey: opts.scopedKey.accessKey,
                    },
                  } as never),
                  data: encodeAbiParameters(
                    [{ type: "uint8" }, { type: "uint64" }],
                    [0, BigInt(SCOPED_KEY_EXPIRY)],
                  ),
                  logIndex: "0x0",
                },
              ]
            : []),
          {
            address: TOKEN,
            topics: encodeEventTopics({
              abi: [
                {
                  type: "event",
                  name: "Transfer",
                  inputs: [
                    { name: "from", type: "address", indexed: true },
                    { name: "to", type: "address", indexed: true },
                    { name: "amount", type: "uint256", indexed: false },
                  ],
                },
              ],
              eventName: "Transfer",
              args: { from: payerAddress, to: payerAddress },
            } as never),
            data: encodeAbiParameters([{ type: "uint256" }], [0n]),
            logIndex: justRegistered ? "0x1" : "0x0",
          },
        ],
      });
      return txHash;
    }
    const callData =
      tx.calls.find((c) => c.to?.toLowerCase() === ESCROW.toLowerCase() && c.data)?.data ??
      tx.calls.find((c) => c.data)?.data;
    if (!callData) throw new Error("Missing call data");
    const decoded = decodeFunctionData({ abi: ESCROW_ABI, data: callData }) as {
      functionName: string;
      args: ReadonlyArray<unknown>;
    };
    const recordReceipt = (
      eventName: string,
      args: Record<string, unknown>,
      types: ReadonlyArray<{ readonly type: string }>,
      vals: ReadonlyArray<unknown>,
    ) => {
      receipts.set(txHash, {
        status: "0x1",
        transactionHash: txHash,
        blockNumber: `0x${txNonce.toString(16)}`,
        logs: [
          {
            address: ESCROW,
            topics: encodeEventTopics({ abi: ESCROW_ABI, eventName, args } as never),
            data: encodeAbiParameters(types as never, vals as never),
            logIndex: "0x0",
          },
        ],
      });
    };

    if (decoded.functionName === "open") {
      const [payee, operator, token, deposit, salt, rawAuth] = decoded.args as [
        Address,
        Address,
        Address,
        bigint,
        Hex,
        Address,
      ];
      if (opts?.scopedKey) {
        if (deposit > remainingKeyLimit) {
          throw new Error("SpendingLimitExceeded");
        }
        remainingKeyLimit -= deposit;
      }
      opens += 1;
      const authorizedSigner = BigInt(rawAuth) === 0n ? payerAddress : rawAuth;
      const C = Session.Precompile.Channel;
      const enh = C.computeExpiringNonceHash(
        C.transactionForExpiringNonceHash({ transaction: tx as never }),
        { sender: payerAddress },
      );
      const id = C.computeId({
        payer: payerAddress,
        payee,
        operator,
        token,
        salt,
        authorizedSigner,
        expiringNonceHash: enh,
        chainId: CHAIN_ID,
        escrow: ESCROW,
      });
      channels.set(id, { deposit, settled: 0n, closeRequestedAt: 0 });
      recordReceipt(
        "ChannelOpened",
        { channelId: id, payer: payerAddress, payee },
        ["address", "address", "address", "bytes32", "bytes32", "uint96"].map((type) => ({
          type,
        })),
        [operator, token, authorizedSigner, salt, enh, deposit],
      );
    } else if (decoded.functionName === "topUp") {
      const [desc, additional] = decoded.args as [Record<string, unknown>, bigint];
      if (opts?.scopedKey) {
        if (additional > remainingKeyLimit) {
          throw new Error("SpendingLimitExceeded");
        }
        remainingKeyLimit -= additional;
      }
      topUps += 1;
      const id = Session.Precompile.Channel.computeId(
        Object.assign({}, desc, { chainId: CHAIN_ID, escrow: ESCROW }) as never,
      );
      const existing = channels.get(id);
      if (existing) existing.deposit += additional;
      recordReceipt(
        "TopUp",
        { channelId: id, payer: payerAddress, payee: desc.payee },
        [{ type: "uint96" }, { type: "uint96" }],
        [additional, existing?.deposit ?? additional],
      );
    } else if (decoded.functionName === "close") {
      closes += 1;
      const [desc, , cumulativeAmount] = decoded.args as [Record<string, unknown>, unknown, bigint];
      const id = Session.Precompile.Channel.computeId(
        Object.assign({}, desc, { chainId: CHAIN_ID, escrow: ESCROW }) as never,
      );
      const state = channels.get(id) ?? { deposit: cumulativeAmount, settled: 0n };
      channels.delete(id);
      recordReceipt(
        "ChannelClosed",
        { channelId: id, payer: desc.payer, payee: desc.payee },
        [{ type: "uint96" }, { type: "uint96" }],
        [cumulativeAmount, state.deposit - cumulativeAmount],
      );
    } else {
      throw new Error(`Unexpected escrow fn: ${decoded.functionName}`);
    }
    return txHash;
  };

  const currentTipBlock = (): bigint =>
    customTipBlock !== undefined ? customTipBlock : BigInt(Math.max(1, txNonce));
  const zeroState = { settled: 0n, deposit: 0n, closeRequestedAt: 0 };
  const handleRpc = (method: string, params: ReadonlyArray<unknown>): unknown => {
    if (method === "eth_chainId") return `0x${CHAIN_ID.toString(16)}`;
    if (method === "eth_blockNumber") return `0x${currentTipBlock().toString(16)}`;
    if (method === "eth_getTransactionCount") return `0x${txNonce.toString(16)}`;
    if (method === "eth_estimateGas") return "0x30d40";
    if (method === "eth_maxPriorityFeePerGas" || method === "eth_gasPrice") return "0x1";
    if (method === "eth_getBlockByNumber") {
      return {
        number: `0x${Math.max(1, txNonce).toString(16)}`,
        baseFeePerGas: "0x1",
        timestamp: "0x6950a000",
      };
    }
    if (method === "eth_sendRawTransaction") return sendRaw(params[0] as Hex);
    if (method === "eth_sendRawTransactionSync") return receipts.get(sendRaw(params[0] as Hex));
    if (method === "eth_getTransactionReceipt") return receipts.get(params[0] as Hex) ?? null;
    if (method === "eth_call") {
      const rawCall = params[0] as {
        readonly to?: string;
        readonly data?: Hex;
        readonly calls?: ReadonlyArray<{ readonly to?: string; readonly data?: Hex }>;
      };
      const callObj = rawCall?.calls?.[0] ?? rawCall;
      const to = callObj?.to;
      const data = callObj?.data ?? "0x";
      if (data.startsWith("0x70a08231") || data.startsWith("0xdd62ed3e")) {
        return encodeAbiParameters([{ type: "uint256" }], [500_000_000n]);
      }
      if (to?.toLowerCase() === "0xaaaaaaaa00000000000000000000000000000000") {
        if (opts?.scopedKey) {
          try {
            const kfn = decodeFunctionData({ abi: Abis.accountKeychain, data }) as {
              functionName: string;
              args: ReadonlyArray<unknown>;
            };
            if (kfn.functionName === "getKey") {
              const isScopedKey =
                String(kfn.args[1]).toLowerCase() === opts.scopedKey.accessKey.toLowerCase();
              return encodeFunctionResult({
                abi: Abis.accountKeychain,
                functionName: "getKey",
                result: {
                  signatureType: 0,
                  keyId: keyRegistered && isScopedKey ? opts.scopedKey.accessKey : zeroAddress,
                  expiry: BigInt(SCOPED_KEY_EXPIRY),
                  enforceLimits: true,
                  isRevoked: false,
                },
              } as never);
            }
            if (kfn.functionName === "getRemainingLimit") {
              return encodeFunctionResult({
                abi: Abis.accountKeychain,
                functionName: "getRemainingLimit",
                result: remainingKeyLimit,
              } as never);
            }
            if (kfn.functionName === "getRemainingLimitWithPeriod") {
              return encodeFunctionResult({
                abi: Abis.accountKeychain,
                functionName: "getRemainingLimitWithPeriod",
                result: [remainingKeyLimit, 0n],
              } as never);
            }
          } catch {
            // fall through
          }
        }
        return zeroHash;
      }
      try {
        const fn = decodeFunctionData({ abi: ESCROW_ABI, data }) as {
          functionName: string;
          args: ReadonlyArray<unknown>;
        };
        if (fn.functionName === "getChannel") {
          const id = Session.Precompile.Channel.computeId(
            Object.assign({}, fn.args[0], { chainId: CHAIN_ID, escrow: ESCROW }) as never,
          );
          return encodeFunctionResult({
            abi: ESCROW_ABI,
            functionName: "getChannel",
            result: { descriptor: fn.args[0], state: channels.get(id) ?? zeroState },
          } as never);
        }
        if (fn.functionName === "getChannelState") {
          return encodeFunctionResult({
            abi: ESCROW_ABI,
            functionName: "getChannelState",
            result: channels.get(fn.args[0] as Hex) ?? zeroState,
          } as never);
        }
      } catch {
        // fallback below
      }
      return encodeAbiParameters([{ type: "uint256" }], [0n]);
    }
    if (method === "eth_getLogs") {
      const filter = (params[0] ?? {}) as {
        readonly fromBlock?: string;
        readonly toBlock?: string;
      };
      const tip = currentTipBlock();
      const parseBlockParam = (raw: string | undefined, fallback: bigint): bigint => {
        if (!raw) return fallback;
        if (raw === "latest") return tip;
        if (raw === "earliest") return 0n;
        return BigInt(raw);
      };
      const fromBlock = parseBlockParam(filter.fromBlock, 0n);
      const toBlock = parseBlockParam(filter.toBlock, tip);
      if (toBlock >= fromBlock && toBlock - fromBlock >= 100_000n) {
        throw new Error("eth_getLogs range exceeds Tempo 100,000-block limit");
      }
      const emitted: Array<Record<string, unknown>> = [];
      for (const receipt of receipts.values()) {
        const txHash = receipt.transactionHash;
        const blockNumber = receipt.blockNumber;
        const logBlock = typeof blockNumber === "string" ? BigInt(blockNumber) : 0n;
        if (logBlock < fromBlock || logBlock > toBlock) continue;
        const logs = Array.isArray(receipt.logs)
          ? (receipt.logs as ReadonlyArray<Record<string, unknown>>)
          : [];
        for (const log of logs) {
          emitted.push({
            ...log,
            transactionHash: txHash,
            blockNumber,
            removed: false,
          });
        }
      }
      return opts?.overrideGetLogs ? opts.overrideGetLogs(emitted) : emitted;
    }
    throw new Error(`Unsupported RPC method: ${method}`);
  };

  const rpcSrv = await listenServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk;
    });
    req.on("end", () => {
      const decodeRpcFnName = (
        method: string,
        params: ReadonlyArray<unknown>,
      ): string | undefined => {
        if (method !== "eth_call") return undefined;
        const rawCall = params[0] as {
          readonly to?: string;
          readonly data?: Hex;
          readonly calls?: ReadonlyArray<{ readonly to?: string; readonly data?: Hex }>;
        };
        const callObj = rawCall?.calls?.[0] ?? rawCall;
        if (
          callObj?.to?.toLowerCase() === "0xaaaaaaaa00000000000000000000000000000000" &&
          callObj.data
        ) {
          try {
            return (
              decodeFunctionData({ abi: Abis.accountKeychain, data: callObj.data }) as {
                functionName: string;
              }
            ).functionName;
          } catch {
            return undefined;
          }
        }
        return undefined;
      };
      const one = async (item: { id: unknown; method: string; params: ReadonlyArray<unknown> }) => {
        try {
          if (opts?.onRpcBefore) {
            await opts.onRpcBefore(item.method, decodeRpcFnName(item.method, item.params));
          }
          return { jsonrpc: "2.0", id: item.id, result: handleRpc(item.method, item.params) };
        } catch (error) {
          return {
            jsonrpc: "2.0",
            id: item.id,
            error: {
              code: -32000,
              message: error instanceof Error ? error.message : String(error),
            },
          };
        }
      };
      const parsed = JSON.parse(body);
      void (async () => {
        const result = Array.isArray(parsed)
          ? await Promise.all(parsed.map(one))
          : await one(parsed);
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify(result));
      })();
    });
  });

  const rpcUrl = `http://127.0.0.1:${rpcSrv.port}`;
  const mppxServer = Mppx.create({
    secretKey: "test-secret-key-at-least-32-bytes-long!!",
    methods: [
      tempo.session({
        account: PAYEE,
        chainId: CHAIN_ID,
        currencies: [TOKEN],
        getClient: () =>
          createClient({ account: PAYEE, chain: Chain.testnet, transport: http(rpcUrl) }) as never,
        store: Store.memory(),
        sse: true,
        reusableChallenges: true,
      }),
    ],
  } as never) as unknown as {
    session: (opts: Record<string, unknown>) => (req: Request) => Promise<{
      status: number;
      challenge: Response;
      withReceipt: (stream?: unknown) => Promise<Response> | Response;
    }>;
  };

  const gwSrv = await listenServer(
    MppxRequest.toNodeListener(async (req: Request) => {
      const rawBody = await req
        .clone()
        .text()
        .catch(() => "");
      const dynamic = opts?.priceByPrompt ? opts.priceByPrompt(rawBody) : undefined;
      const effectiveAmount = dynamic?.amountUsd ?? amountUsd;
      const effectiveCost = dynamic?.costMicro ?? streamCostMicro;

      const res = await mppxServer.session({
        amount: effectiveAmount,
        ...(suggestedDeposit ? { suggestedDeposit } : {}),
        unitType,
      })(req);
      if (res.status === 402) return res.challenge;
      try {
        return await res.withReceipt();
      } catch (error) {
        if (!Mppx.isMissingReceiptResponseError(error)) throw error;
      }
      return res.withReceipt(async function* (stream: { charge: (n: bigint) => Promise<void> }) {
        yield JSON.stringify({ choices: [{ delta: { content: "ok" }, finish_reason: "stop" }] });
        // For unitType === "token", charge dynamically over SSE; for "request", the voucher already charged amountUsd.
        if (unitType === "token" && effectiveCost > 0n) {
          await stream.charge(effectiveCost);
        }
        yield JSON.stringify({
          choices: [],
          usage: {
            prompt_tokens: 10,
            completion_tokens: 5,
            cost: Number(effectiveCost) / 1_000_000,
          },
        });
      });
    }),
  );

  return {
    gatewayUrl: `http://127.0.0.1:${gwSrv.port}`,
    rpcUrl,
    stats: () => ({ opens, closes, topUps, registrations, openChannels: channels.size }),
    closeAllChannelsAsPayee: (settledMicro: bigint) => {
      for (const [id, state] of Array.from(channels.entries())) {
        channels.delete(id);
        closes += 1;
        const txHash = `0x${(++txNonce).toString(16).padStart(64, "0")}` as Hex;
        const [topic0] = encodeEventTopics({
          abi: ESCROW_ABI,
          eventName: "ChannelClosed",
        });
        const data = encodeAbiParameters(
          [{ type: "uint96" }, { type: "uint96" }],
          [settledMicro, state.deposit > settledMicro ? state.deposit - settledMicro : 0n],
        );
        const paddedPayer = `0x${payerAddress.slice(2).toLowerCase().padStart(64, "0")}` as Hex;
        const paddedPayee = `0x${PAYEE.address.slice(2).toLowerCase().padStart(64, "0")}` as Hex;
        receipts.set(txHash, {
          status: "0x1",
          transactionHash: txHash,
          blockNumber: `0x${txNonce.toString(16)}`,
          logs: [
            {
              address: ESCROW,
              topics: [topic0, id, paddedPayer, paddedPayee],
              data,
              transactionHash: txHash,
              blockNumber: `0x${txNonce.toString(16)}`,
              logIndex: "0x0",
              removed: false,
            },
          ],
        });
      }
    },
    emitSyntheticClosedLog: (id: Hex, settledMicro: bigint, blockNumber?: bigint) => {
      const txHash = `0x${(++txNonce).toString(16).padStart(64, "0")}` as Hex;
      const logBlock = blockNumber ?? BigInt(txNonce);
      const [topic0] = encodeEventTopics({
        abi: ESCROW_ABI,
        eventName: "ChannelClosed",
      });
      const data = encodeAbiParameters(
        [{ type: "uint96" }, { type: "uint96" }],
        [settledMicro, 0n],
      );
      const paddedPayer = `0x${payerAddress.slice(2).toLowerCase().padStart(64, "0")}` as Hex;
      const paddedPayee = `0x${PAYEE.address.slice(2).toLowerCase().padStart(64, "0")}` as Hex;
      receipts.set(txHash, {
        status: "0x1",
        transactionHash: txHash,
        blockNumber: `0x${logBlock.toString(16)}`,
        logs: [
          {
            address: ESCROW,
            topics: [topic0, id, paddedPayer, paddedPayee],
            data,
            transactionHash: txHash,
            blockNumber: `0x${logBlock.toString(16)}`,
            logIndex: "0x0",
            removed: false,
          },
        ],
      });
    },
    setBlockNumber: (blockNumber: bigint) => {
      customTipBlock = blockNumber;
    },
    setChallengeAmount: (usd: string) => {
      amountUsd = usd;
    },
    setStreamCostMicro: (micro: bigint) => {
      streamCostMicro = micro;
    },
    close: async () => {
      await Promise.all([
        new Promise<void>((resolve) => gwSrv.server.close(() => resolve())),
        new Promise<void>((resolve) => rpcSrv.server.close(() => resolve())),
      ]);
    },
  };
}

function makeTempoWalletLayer(opts: {
  readonly gatewayUrl?: string;
  readonly chainId?: number;
  readonly rpcUrl?: string;
  readonly openRouterKey?: string;
  readonly scopedKeyConfig?: {
    readonly payerKey: Hex;
    readonly rootAccount: Address;
    readonly authorization?: Hex;
    readonly limitMicro: number;
  };
  readonly resolveSigningConfig?: () => TempoSigningConfig | undefined;
  readonly resolveSigningConfigBySigner?: (signer: Address) => TempoSigningConfig | undefined;
}) {
  const signingConfig: TempoSigningConfig | undefined = opts.gatewayUrl
    ? {
        url: opts.gatewayUrl,
        payerKey: opts.scopedKeyConfig?.payerKey ?? PAYER_PK,
        chainId: opts.chainId ?? CHAIN_ID,
        ...(opts.rpcUrl ? { rpcUrl: opts.rpcUrl } : {}),
        ...(opts.scopedKeyConfig
          ? {
              rootAccount: opts.scopedKeyConfig.rootAccount,
              ...(opts.scopedKeyConfig.authorization
                ? { authorization: opts.scopedKeyConfig.authorization }
                : {}),
              limitMicro: opts.scopedKeyConfig.limitMicro,
            }
          : {}),
      }
    : undefined;

  return Layer.succeed(
    TempoWallet,
    TempoWallet.of({
      isConnected: () => Effect.succeed(Boolean(opts.gatewayUrl || opts.resolveSigningConfig)),
      getPendingConnect: () => Effect.undefined,
      getLastConnectError: () => Effect.undefined,
      getSigningConfig: () =>
        Effect.succeed(opts.resolveSigningConfig ? opts.resolveSigningConfig() : signingConfig),
      getSigningConfigBySigner: (signer) =>
        Effect.succeed(
          opts.resolveSigningConfigBySigner
            ? opts.resolveSigningConfigBySigner(signer)
            : opts.resolveSigningConfig
              ? opts.resolveSigningConfig()
              : signingConfig,
        ),
      getOpenRouterApiKey: () => Effect.succeed(opts.openRouterKey),
      readBalance: () => Effect.succeed(null),
      startConnect: () => Effect.fail({ _tag: "TempoWalletError", message: "noop" } as never),
      cancelConnect: () => Effect.void,
      disconnect: () => Effect.void,
      clearThreadKey: () => Effect.void,
      authorizeThreadBudgetPasskey: () => Effect.succeed(true),
    }),
  );
}

function makeTestAbortController(): AbortController {
  return new AbortController();
}

function makePostDispatch503Fetch(
  gatewayUrl: string,
  open1Broadcast: Promise<void>,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let interceptedFirst = false;
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const authHeader = new Headers(init?.headers).get("authorization") ?? "";
    if (!interceptedFirst && url.startsWith(gatewayUrl) && authHeader.startsWith("Payment ")) {
      interceptedFirst = true;
      void innerFetch(input, init).catch(() => undefined);
      await open1Broadcast;
      return new Response("gateway proxy 503", { status: 503 });
    }
    return await innerFetch(input, init);
  };
}

function makeFailCloseFetch(
  gatewayUrl: string,
  shouldFail: () => boolean,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    if (shouldFail() && url.startsWith(gatewayUrl)) {
      return new Response("close unavailable", { status: 503 });
    }
    return await innerFetch(input, init);
  };
}

function makeForwardThenContradictory500Fetch(
  gatewayUrl: string,
  errorText: string,
  openLanded: Promise<void>,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let intercepted = false;
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const authHeader = new Headers(init?.headers).get("authorization") ?? "";
    if (!intercepted && url.startsWith(gatewayUrl) && authHeader.startsWith("Payment ")) {
      intercepted = true;
      void innerFetch(input, init).catch(() => undefined);
      await openLanded;
      return new Response(JSON.stringify({ error: { message: errorText } }), {
        status: 500,
        headers: { "content-type": "application/json" },
      });
    }
    return await innerFetch(input, init);
  };
}

function makeUnpaidErrorFetch(
  gatewayUrl: string,
  status: number,
  body: string,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    if (url.startsWith(gatewayUrl)) {
      return new Response(body, {
        status,
        headers: { "content-type": "application/problem+json" },
      });
    }
    return await innerFetch(input, init);
  };
}

function makeStreamBodyHoldFetch(
  options: {
    readonly shouldDropTopUp: () => boolean;
    readonly shouldHoldStreamBody: (body: string) => boolean;
    readonly onStreamChunkHeld: () => void;
    readonly streamGate: Promise<void>;
  },
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  return async (u, init) => {
    const headers = new Headers(init?.headers);
    const hasAuth = headers.has("authorization");
    const hasBody = init?.body !== undefined && init?.body !== null;
    if (hasAuth && !hasBody && options.shouldDropTopUp()) {
      throw new TypeError("fetch failed");
    }
    const res = await innerFetch(u, init);
    if (
      hasAuth &&
      typeof init?.body === "string" &&
      options.shouldHoldStreamBody(init.body) &&
      res.body
    ) {
      const reader = res.body.getReader();
      const gatedStream = new ReadableStream<Uint8Array>({
        async pull(controller) {
          const chunk = await reader.read();
          if (chunk.done) {
            controller.close();
            return;
          }
          controller.enqueue(chunk.value);
          options.onStreamChunkHeld();
          await options.streamGate;
        },
      });
      return new Response(gatedStream, {
        status: res.status,
        statusText: res.statusText,
        headers: res.headers,
      });
    }
    return res;
  };
}

function makeGatedVoucherFetch(
  gatewayUrl: string,
  options: {
    readonly shouldHoldVoucher?: () => boolean;
    readonly onFirstVoucherPost?: (signal?: AbortSignal | null) => Promise<void>;
    readonly onSlowChatPost?: (
      body: string,
      signal?: AbortSignal | null,
    ) => Promise<void> | undefined;
    readonly afterSlowChatPost?: (body: string) => Promise<void> | undefined;
    readonly onPrompt?: (prompt: string) => Response | undefined;
    readonly onVoucherConcurrency?: (inFlight: number) => void;
  } = {},
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let heldVoucher = false;
  let inFlightVouchers = 0;
  return async (input, init) => {
    const u = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    if (u.startsWith(gatewayUrl) && init?.method === "POST") {
      const hasBody = init.body !== undefined && init.body !== null;
      if (hasBody && typeof init.body === "string") {
        const auth = new Headers(init.headers).get("authorization");
        if (auth) {
          const override = options.onPrompt?.(init.body);
          if (override) return override;
          const gate = options.onSlowChatPost?.(init.body, init.signal);
          if (gate) await gate;
          if (options.afterSlowChatPost) {
            const res = await innerFetch(input, init);
            const after = options.afterSlowChatPost(init.body);
            if (after) await after;
            return res;
          }
        }
      }
      if (!hasBody) {
        inFlightVouchers += 1;
        options.onVoucherConcurrency?.(inFlightVouchers);
        try {
          if (
            !heldVoucher &&
            options.onFirstVoucherPost &&
            (options.shouldHoldVoucher?.() ?? true)
          ) {
            heldVoucher = true;
            await options.onFirstVoucherPost(init.signal);
          }
          return await innerFetch(input, init);
        } finally {
          inFlightVouchers -= 1;
        }
      }
    }
    return innerFetch(input, init);
  };
}

function makeSlowCloseFetch(
  gatewayUrl: string,
  onClose: () => Promise<void>,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let held = false;
  return async (input, init) => {
    const u = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const auth = new Headers(init?.headers).get("authorization") ?? "";
    if (!held && u.startsWith(gatewayUrl) && init?.method === "POST" && !init.body && auth) {
      held = true;
      await onClose();
    }
    return innerFetch(input, init);
  };
}

function makeSlowOpenFetch(
  gatewayUrl: string,
  onSecondPost: () => Promise<void>,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let chatPosts = 0;
  return async (input, init) => {
    const u = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    if (u.startsWith(gatewayUrl) && init?.method === "POST") {
      chatPosts += 1;
      if (chatPosts === 2) {
        await onSecondPost();
      }
    }
    return innerFetch(input, init);
  };
}

function makeStripReceiptFetch(
  gatewayUrl: string,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const res = await innerFetch(input, init);
    if (url.startsWith(gatewayUrl) && res.ok && res.headers.has("payment-receipt")) {
      return new Response("{}", {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return res;
  };
}

function makeRejectInlineKeyAuthFetch(
  gatewayUrl: string,
  mode: "openrouter_402" | "openrouter_402_replaced" | "boundless_500",
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let lastChallengeHeader: string | null = null;
  return async (input, init) => {
    const url =
      typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const headers = new Headers(
      init?.headers ?? (input instanceof Request ? input.headers : undefined),
    );
    const authHeader = headers.get("authorization");
    if (url.startsWith(gatewayUrl) && authHeader?.startsWith("Payment ")) {
      const token = authHeader.slice("Payment ".length).trim();
      const parsed = JSON.parse(Buffer.from(token, "base64url").toString("utf8")) as {
        payload?: { action?: string; transaction?: Hex };
      };
      if (parsed.payload?.action === "open" && parsed.payload.transaction) {
        const tx = Transaction.deserialize(parsed.payload.transaction as never) as {
          keyAuthorization?: unknown;
        };
        if (tx.keyAuthorization) {
          if (mode === "openrouter_402" || mode === "openrouter_402_replaced") {
            const challengeHeader =
              mode === "openrouter_402_replaced" && lastChallengeHeader
                ? lastChallengeHeader.replace(/id="[^"]+"/, 'id="replacement-challenge-id"')
                : lastChallengeHeader;
            return new Response(
              JSON.stringify({
                type: "https://paymentauth.org/problems/verification-failed",
                status: 402,
                detail:
                  "Payment verification failed: credential source is not authenticated by transaction signature.",
              }),
              {
                status: 402,
                headers: {
                  "content-type": "application/problem+json",
                  ...(challengeHeader ? { "www-authenticate": challengeHeader } : {}),
                },
              },
            );
          }
          return new Response(JSON.stringify({ message: "An internal payment error occurred." }), {
            status: 500,
            headers: { "content-type": "application/json" },
          });
        }
      }
    }
    const res = await innerFetch(input, init);
    if (url.startsWith(gatewayUrl) && res.status === 402) {
      lastChallengeHeader = res.headers.get("www-authenticate");
    }
    return res;
  };
}

function makeDropFirstAuthorizedOpenFetch(
  gatewayUrl: string,
  status = 503,
  innerFetch: typeof fetch = globalThis.fetch,
): typeof fetch {
  let dropped = false;
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const auth = new Headers(init?.headers).get("authorization") ?? "";
    if (!dropped && url.startsWith(`${gatewayUrl}/v1/chat/completions`) && auth.length > 0) {
      dropped = true;
      return new Response(JSON.stringify({ error: { message: "Gateway timeout" } }), {
        status,
        headers: { "content-type": "application/json" },
      });
    }
    return innerFetch(input, init);
  };
}

function makeTempoTestLayer(opts: {
  readonly gatewayUrl?: string;
  readonly chainId?: number;
  readonly rpcUrl?: string;
  readonly openRouterKey?: string;
  readonly baseFetch?: typeof fetch;
  readonly monthlySpendAllowanceUsd?: number;
  readonly voucherPostTimeoutMs?: number;
  readonly laneSpilloverWaitMs?: number;
  readonly scopedKeyConfig?: {
    readonly payerKey: Hex;
    readonly rootAccount: Address;
    readonly authorization?: Hex;
    readonly limitMicro: number;
  };
}) {
  const wallet = makeTempoWalletLayer(opts);
  const base = SpendLedger.layer.pipe(
    Layer.provideMerge(
      ServerSettingsService.layerTest({
        monthlySpendAllowanceUsd: opts.monthlySpendAllowanceUsd ?? 20,
      }),
    ),
    Layer.provideMerge(SqlitePersistence.layerMemory),
  );
  return Layer.effect(
    TempoChannel.TempoChannel,
    TempoChannel.makeTempoChannel({
      ...(opts.baseFetch ? { baseFetch: opts.baseFetch } : {}),
      ...(opts.voucherPostTimeoutMs !== undefined
        ? { voucherPostTimeoutMs: opts.voucherPostTimeoutMs }
        : {}),
      ...(opts.laneSpilloverWaitMs !== undefined
        ? { laneSpilloverWaitMs: opts.laneSpilloverWaitMs }
        : {}),
      idleCloseMs: 60_000,
    }),
  ).pipe(Layer.provideMerge(base), Layer.provide(wallet), Layer.provideMerge(NodeCrypto.layer));
}

describe("TempoChannel (loopback mppx + simulated chain)", () => {
  it.live(
    "opens 1 channel for 3 sequential calls, persists in spend_channels, closes & attaches tx URL",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() => startSimulatedTempoGateway({ streamCostMicro: 42_000n })),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const sql = yield* SqlClient.SqlClient;
            const threadId = ThreadId.make("thread:seq");
            const turnId = ProviderTurnId.make("turn:seq");

            yield* ledger.allowThread(threadId);

            for (let i = 0; i < 3; i += 1) {
              const res = yield* channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                providerTurnId: turnId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: `prompt ${i}`,
              });
              expect(res.text).toBe("ok");
              expect(res.costUsd).toBeCloseTo(0.042, 6);
            }

            const persisted = yield* sql<{ readonly cnt: number }>`
              SELECT COUNT(*) AS cnt FROM spend_channels
            `;
            expect(Number(persisted[0]?.cnt ?? 0)).toBeGreaterThan(0);

            yield* channel.settleAll();
            expect(sim.stats().opens).toBe(1);
            expect(sim.stats().closes).toBe(1);
            expect(sim.stats().openChannels).toBe(0);

            const snap = yield* ledger.snapshot({ rootThreadId: threadId });
            expect(snap.charges).toHaveLength(3);
            expect(snap.budgets[0]?.spentUsd).toBeCloseTo(0.126, 6);
            expect(
              snap.charges.every(
                (c) => c.confirmed && c.url?.startsWith("https://explore.testnet.tempo.xyz/tx/0x"),
              ),
            ).toBe(true);
          }).pipe(
            Effect.provide(makeTempoTestLayer({ gatewayUrl: sim.gatewayUrl, rpcUrl: sim.rpcUrl })),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "6 concurrent calls share 1 channel and batch without per-call top-ups when suggestedDeposit is omitted",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.025",
            unitType: "request",
            omitSuggestedDeposit: true,
            streamCostMicro: 25_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make("thread:par-batch");
            yield* ledger.allowThread(threadId);

            const results = yield* Effect.forEach(
              [0, 1, 2, 3, 4, 5],
              (i) =>
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: `parallel ${i}`,
                }),
              { concurrency: 6 },
            );
            expect(results).toHaveLength(6);
            yield* channel.settleAll();

            expect(sim.stats().opens).toBe(1);
            expect(sim.stats().topUps).toBe(0);
            expect(sim.stats().closes).toBe(1);
            expect(sim.stats().openChannels).toBe(0);

            const snap = yield* ledger.snapshot({ rootThreadId: threadId });
            expect(snap.budgets[0]?.spentUsd).toBeCloseTo(0.15, 5);
          }).pipe(
            Effect.provide(
              makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                laneSpilloverWaitMs: 5_000,
              }),
            ),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "enforces strict shared ceiling alongside concurrent Mercator holds (no $2.10 overrun on $2 grant)",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.000001",
            unitType: "token",
            streamCostMicro: 400_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make("thread:shared-ceiling");
            yield* ledger.allowThread(threadId);

            // Mercator holds $1.70 of the $2.00 allowance -> only $0.30 remains!
            yield* ledger.reserve({
              rootThreadId: threadId,
              threadId,
              chargeId: "mercator:hold-1",
              source: "mercator",
              label: "Exa search",
              amountMicro: 1_700_000,
            });

            // A frontier model call with max_tokens=20000 estimates > $0.30 even at catalog Sonnet prices -> MUST block cleanly!
            const err = yield* Effect.flip(
              channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "anthropic/claude-sonnet-4.5",
                prompt: "expensive call",
                maxTokens: 20_000,
              }),
            );
            expect(err.status).toBe(402);

            yield* ledger.settle({
              chargeId: "mercator:hold-1",
              heldMicro: 1_700_000,
              actualMicro: 1_700_000,
              confirmed: true,
            });
            const snap = yield* ledger.snapshot({ rootThreadId: threadId });
            expect(snap.budgets[0]?.spentUsd).toBeCloseTo(1.7, 5);
          }).pipe(
            Effect.provide(
              makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 2,
              }),
            ),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live("supports mid-channel budget top-up past initial $2 without waiting for idle close", () =>
    Effect.acquireUseRelease(
      Effect.promise(() =>
        startSimulatedTempoGateway({
          amountUsd: "1.50",
          unitType: "request",
          suggestedDepositUsd: "1.50",
          streamCostMicro: 1_500_000n,
        }),
      ),
      (sim) =>
        Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const settings = yield* ServerSettingsService;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:mid-topup");

          yield* ledger.allowThread(threadId);
          const r1 = yield* channel.runModelCall({
            threadId,
            rootThreadId: threadId,
            model: "deepseek/deepseek-chat-v3.1",
            prompt: "first $1.50",
          });
          expect(r1.text).toBe("ok");

          // Raise monthly allowance from $2 to $4 while channel is still open, then run another $1.50 call immediately!
          yield* settings.updateSettings({ monthlySpendAllowanceUsd: 4 });
          yield* ledger.notifyAllowanceChanged();
          const r2 = yield* channel.runModelCall({
            threadId,
            rootThreadId: threadId,
            model: "deepseek/deepseek-chat-v3.1",
            prompt: "second $1.50",
          });
          expect(r2.text).toBe("ok");

          yield* channel.settleAll();
          expect(sim.stats().opens).toBe(1);
          expect(sim.stats().topUps).toBeGreaterThanOrEqual(1);
          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(snap.budgets[0]?.spentUsd).toBeCloseTo(3.0, 5);
        }).pipe(
          Effect.provide(
            makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              monthlySpendAllowanceUsd: 2,
            }),
          ),
        ),
      (sim) => Effect.promise(() => sim.close()),
    ),
  );

  it.live("concurrent calls at DIFFERENT prices succeed without clobbering maxAmount", () =>
    Effect.acquireUseRelease(
      Effect.promise(() =>
        startSimulatedTempoGateway({
          unitType: "request",
          suggestedDepositUsd: "1.00",
          priceByPrompt: (body) =>
            body.includes("expensive")
              ? { amountUsd: "0.30", costMicro: 300_000n }
              : { amountUsd: "0.05", costMicro: 50_000n },
        }),
      ),
      (sim) =>
        Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:mixed-prices");
          yield* ledger.allowThread(threadId);

          const results = yield* Effect.forEach(
            ["cheap-1", "expensive-1", "cheap-2", "expensive-2"],
            (prompt) =>
              channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt,
              }),
            { concurrency: 4 },
          );
          expect(results).toHaveLength(4);
          yield* channel.settleAll();
          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(snap.budgets[0]?.spentUsd).toBeCloseTo(0.7, 5);
        }).pipe(
          Effect.provide(makeTempoTestLayer({ gatewayUrl: sim.gatewayUrl, rpcUrl: sim.rpcUrl })),
        ),
      (sim) => Effect.promise(() => sim.close()),
    ),
  );

  it.live(
    "restart recovery closes orphaned channel, clears mppx store, and post-restart calls succeed",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.05",
            unitType: "request",
            suggestedDepositUsd: "0.50",
            streamCostMicro: 50_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const sharedBase = SpendLedger.layer.pipe(
              Layer.provideMerge(ServerSettingsService.layerTest()),
              Layer.provideMerge(SqlitePersistence.layerMemory),
              Layer.provideMerge(NodeCrypto.layer),
            );
            const wallet = makeTempoWalletLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
            });
            const builtBase = yield* Layer.build(Layer.mergeAll(sharedBase, wallet));
            const baseCtx = Layer.succeedContext(builtBase);
            const threadId = ThreadId.make("thread:restart-ok");

            // Process 1: open channel and leave it open (simulate crash/restart without settleAll).
            const ch1 = yield* TempoChannel.makeTempoChannel({ idleCloseMs: 60_000 }).pipe(
              Effect.provide(baseCtx),
            );
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              yield* ledger.allowThread(threadId);
              const r1 = yield* ch1.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: "before restart",
              });
              expect(r1.text).toBe("ok");
            }).pipe(Effect.provide(baseCtx));

            expect(sim.stats().openChannels).toBe(1);

            // Process 2 (fresh TempoChannel on same SQLite DB): recover, then run another call!
            const ch2 = yield* TempoChannel.makeTempoChannel({ idleCloseMs: 60_000 }).pipe(
              Effect.provide(baseCtx),
            );
            yield* ch2.recoverOrphanedChannels();
            expect(sim.stats().openChannels).toBe(0);
            expect(yield* ch2.getUnsettledChannelCount()).toBe(0);

            // Post-restart call MUST succeed cleanly (never 410 channel_finalized)!
            const r2 = yield* ch2.runModelCall({
              threadId,
              rootThreadId: threadId,
              model: "deepseek/deepseek-chat-v3.1",
              prompt: "after restart",
            });
            expect(r2.text).toBe("ok");
            yield* ch2.settleAll();
            expect(sim.stats().openChannels).toBe(0);
          }).pipe(Effect.scoped),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "settles early-cancelled OpenRouter stream at conservative hold (unconfirmed), NEVER $0",
    () =>
      Effect.gen(function* () {
        const encoder = new TextEncoder();
        const fakeFetch: typeof fetch = async () => {
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                encoder.encode('data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'),
              );
              // Usage chunk NEVER sent before client cancels!
            },
          });
          return new Response(stream, {
            status: 200,
            headers: { "content-type": "text/event-stream" },
          });
        };

        const layer = makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 2,
        });
        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:early-cancel");
          yield* ledger.allowThread(threadId);

          const res = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 1000,
              messages: [{ role: "user", content: "hi" }],
            }),
          });
          const settledWaiter = yield* Effect.forkChild(Stream.runHead(ledger.changes));
          yield* Effect.yieldNow;
          const reader = res.body!.getReader();
          yield* Effect.promise(async () => {
            await reader.read();
            await reader.cancel();
          });
          yield* Fiber.join(settledWaiter);

          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(snap.charges).toHaveLength(1);
          expect(snap.charges[0]!.spentUsd).toBeGreaterThan(0);
          // Without a generation ID no background lookup can confirm it, so mark estimated instead of Settling or falsely Confirmed.
          expect(snap.charges[0]!.confirmed).toBe(false);
          expect(snap.charges[0]!.estimated).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live("interrupting runModelCall immediately aborts the upstream stream", () =>
    Effect.gen(function* () {
      let aborted = false;
      let markStarted!: () => void;
      const fetchStarted = new Promise<void>((resolve) => {
        markStarted = resolve;
      });
      const fakeFetch: typeof fetch = (input, init) => {
        const url =
          typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        if (url.endsWith("/models")) {
          return Promise.resolve(new Response("not mocked", { status: 404 }));
        }
        return new Promise<Response>((_resolve, reject) => {
          markStarted();
          init?.signal?.addEventListener("abort", () => {
            aborted = true;
            reject(new DOMException("Aborted", "AbortError"));
          });
        });
      };

      const layer = makeTempoTestLayer({
        openRouterKey: "sk-or-test",
        baseFetch: fakeFetch,
        monthlySpendAllowanceUsd: 1,
      });
      yield* Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const channel = yield* TempoChannel.TempoChannel;
        const threadId = ThreadId.make("thread:abort-stop");
        yield* ledger.allowThread(threadId);

        const fiber = yield* Effect.forkChild(
          channel.runModelCall({
            threadId,
            rootThreadId: threadId,
            model: "deepseek/deepseek-chat-v3.1",
            prompt: "hang forever",
            maxTokens: 100,
          }),
        );
        yield* Effect.promise(() => fetchStarted);
        yield* Fiber.interrupt(fiber);
        expect(aborted).toBe(true);
        // Post-dispatch abort MUST settle conservatively (unconfirmed > $0), never releasing as free!
        expect(yield* ledger.remainingMicro(threadId)).toBeLessThan(1_000_000);
        const snap = yield* ledger.snapshot({ rootThreadId: threadId });
        expect(snap.charges).toHaveLength(1);
        expect(snap.charges[0]!.confirmed).toBe(false);
        expect(snap.charges[0]!.estimated).toBe(true);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.live(
    "retains persisted opening channel record and reports unsettledChannelCount when close fails",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() => startSimulatedTempoGateway({ streamCostMicro: 10_000n })),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            yield* ledger.channelStore.set(
              "opening:0xdeadbeef",
              JSON.stringify({
                channelId: "0xdeadbeef",
                cumulativeAmount: "10000",
                chatUrl: "http://127.0.0.1:1/v1/chat/completions",
                chainId: CHAIN_ID,
                storeNamespace: "chan:dead",
                signerAddress: PAYER.address,
              }),
            );

            yield* channel.recoverOrphanedChannels();

            expect(yield* ledger.channelStore.get("opening:0xdeadbeef")).not.toBeNull();
            expect(yield* channel.getUnsettledChannelCount()).toBe(1);
          }).pipe(
            Effect.provide(makeTempoTestLayer({ gatewayUrl: sim.gatewayUrl, rpcUrl: sim.rpcUrl })),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live("recoverOrphanedChannels skips live pooled channels in other threads", () =>
    Effect.acquireUseRelease(
      Effect.promise(() => startSimulatedTempoGateway({ streamCostMicro: 20_000n })),
      (sim) =>
        Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const liveThread = ThreadId.make("thread:live-channel");
          yield* ledger.allowThread(liveThread);

          // Open a live channel on liveThread.
          const r1 = yield* channel.runModelCall({
            threadId: liveThread,
            rootThreadId: liveThread,
            model: "deepseek/deepseek-chat-v3.1",
            prompt: "keep open",
          });
          expect(r1.text).toBe("ok");
          expect(sim.stats().openChannels).toBe(1);

          // Plant an unrelated orphaned opening record and run recovery.
          yield* ledger.channelStore.set(
            "opening:0xdeadcafe",
            JSON.stringify({
              channelId: "0xdeadcafe",
              cumulativeAmount: "10000",
              chatUrl: "http://127.0.0.1:1/v1/chat/completions",
              chainId: CHAIN_ID,
              storeNamespace: "chan:orphan",
              signerAddress: PAYER.address,
            }),
          );
          yield* channel.recoverOrphanedChannels();

          // Live channel MUST remain open and usable, and unsettled count is only the 1 orphan!
          expect(sim.stats().openChannels).toBe(1);
          expect(yield* channel.getUnsettledChannelCount()).toBe(1);
          const r2 = yield* channel.runModelCall({
            threadId: liveThread,
            rootThreadId: liveThread,
            model: "deepseek/deepseek-chat-v3.1",
            prompt: "still alive",
          });
          expect(r2.text).toBe("ok");
          expect(sim.stats().opens).toBe(1);

          yield* channel.settleAll();
        }).pipe(
          Effect.provide(makeTempoTestLayer({ gatewayUrl: sim.gatewayUrl, rpcUrl: sim.rpcUrl })),
        ),
      (sim) => Effect.promise(() => sim.close()),
    ),
  );

  it.live(
    "enforces Tempo-first shared ceiling when token-metered quote is 50 micro/token alongside $1.70 Mercator hold",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.000050",
            unitType: "token",
            streamCostMicro: 400_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make("thread:tempo-first-ceiling");
            yield* ledger.allowThread(threadId);

            // First call reserves 50 micro * 8000 = $0.40, leaving only $1.60 for Mercator.
            const res = yield* channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                messages: [{ role: "user", content: "hi" }],
                max_tokens: 8000,
              }),
            });
            // While stream is still open, $1.70 Mercator reserve MUST NOT fit!
            const mercatorErr = yield* Effect.flip(
              ledger.reserve({
                rootThreadId: threadId,
                threadId,
                chargeId: "mercator:concurrent-170",
                source: "mercator",
                label: "Exa search",
                amountMicro: 1_700_000,
                isToolCall: true,
              }),
            );
            expect(mercatorErr._tag).toBe("SpendDeniedError");

            // Drain stream cleanly and settle.
            yield* Effect.promise(() => res.text());
            yield* channel.settleAll();
            const snap = yield* ledger.snapshot({ rootThreadId: threadId });
            expect(snap.budgets[0]?.spentUsd).toBeLessThanOrEqual(2.0);
          }).pipe(
            Effect.provide(
              makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 2,
              }),
            ),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "confirms on-chain closure via standalone readContract when close returns receipt-less 200",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() => startSimulatedTempoGateway({ streamCostMicro: 10_000n })),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make("thread:onchain-readcontract");
            yield* ledger.allowThread(threadId);
            yield* channel.runModelCall({
              threadId,
              rootThreadId: threadId,
              model: "deepseek/deepseek-chat-v3.1",
              prompt: "test receiptless close",
            });
            yield* channel.settleAll();

            expect(yield* channel.getUnsettledChannelCount()).toBe(0);
            expect(sim.stats().openChannels).toBe(0);
          }).pipe(
            Effect.provide(
              makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: makeStripReceiptFetch(sim.gatewayUrl),
              }),
            ),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "fixes OpenRouter listModels URL, sends provider.max_price, and looks up generation cost on cancel",
    () =>
      Effect.gen(function* () {
        const seenUrls: Array<string> = [];
        let seenMaxPrice: unknown;
        const fakeFetch: typeof fetch = async (input, init) => {
          const url =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          seenUrls.push(url);
          if (url.endsWith("/models")) {
            return new Response(JSON.stringify({ data: [] }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          }
          if (url.includes("/generation?id=gen-123")) {
            return new Response(JSON.stringify({ data: { total_cost: 0.0042 } }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          }
          const parsedBody = JSON.parse(String(init?.body ?? "{}")) as {
            provider?: { max_price?: unknown };
          };
          seenMaxPrice = parsedBody.provider?.max_price;
          const encoder = new TextEncoder();
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                encoder.encode(
                  'data: {"id":"gen-123","choices":[{"delta":{"content":"partial"}}]}\n\n',
                ),
              );
            },
          });
          return new Response(stream, {
            status: 200,
            headers: { "content-type": "text/event-stream" },
          });
        };

        const layer = makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 1,
        });
        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:openrouter-polish");
          yield* ledger.allowThread(threadId);

          const modelsRes = yield* channel.listModels();
          expect(modelsRes.status).toBe(200);
          expect(seenUrls[0]).toBe("https://openrouter.ai/api/v1/models");

          const res = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              messages: [{ role: "user", content: "hello" }],
              max_tokens: 1000,
            }),
          });
          expect(seenMaxPrice).toEqual({
            prompt: 2,
            completion: 6,
            request: 0,
            image: 0,
          });

          const settledWaiter = yield* Effect.forkChild(Stream.runHead(ledger.changes));
          yield* Effect.yieldNow;
          const reader = res.body!.getReader();
          yield* Effect.promise(async () => {
            await reader.read();
            await reader.cancel();
          });
          yield* Fiber.join(settledWaiter);

          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(snap.charges).toHaveLength(1);
          expect(snap.charges[0]!.spentUsd).toBeCloseTo(0.0042, 6);
          expect(snap.charges[0]!.confirmed).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "retains signed Tempo voucher liability when gateway under-reports usage.cost (stops at $1 on $1 allowance)",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.10",
            unitType: "request",
            suggestedDepositUsd: "1.00",
            // Gateway quotes $0.10 per request, but response lies and claims $0.001!
            streamCostMicro: 1_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make("thread:underreport-voucher");
            yield* ledger.allowThread(threadId, "unusual");

            let succeeded = 0;
            for (let i = 0; i < 15; i += 1) {
              const res = yield* Effect.result(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: `call ${i}`,
                }),
              );
              if (res._tag === "Success") succeeded += 1;
              else break;
            }
            expect(succeeded).toBe(10);
            yield* channel.settleAll();
            const snap = yield* ledger.snapshot({ rootThreadId: threadId });
            expect(snap.monthlyUsedUsd).toBeCloseTo(1.0, 5);
          }).pipe(
            Effect.provide(
              makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 1,
              }),
            ),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "hardens OpenRouter: enforces max_completion_tokens, overwrites max_price, rejects :online/plugins, settles post-dispatch drops, and aborts on Pause",
    () =>
      Effect.gen(function* () {
        let seenBody: Record<string, unknown> | undefined;
        let streamAborted = false;
        let markStreamStarted!: () => void;
        const streamStarted = new Promise<void>((resolve) => {
          markStreamStarted = resolve;
        });

        const fakeFetch: typeof fetch = async (_url, init) => {
          const parsed = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
          seenBody = parsed;
          const prompt = String(
            (parsed.messages as Array<{ content?: string }>)?.[0]?.content ?? "",
          );
          if (prompt === "drop-after-dispatch") {
            throw new Error("socket hang up");
          }
          if (prompt === "pause-me") {
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  markStreamStarted();
                  init?.signal?.addEventListener("abort", () => {
                    streamAborted = true;
                    controller.error(new DOMException("Paused", "AbortError"));
                  });
                },
              }),
              { status: 200, headers: { "content-type": "text/event-stream" } },
            );
          }
          return new Response(
            JSON.stringify({
              choices: [{ message: { content: "ok" } }],
              usage: { prompt_tokens: 10, completion_tokens: 5, cost: 0.001 },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        };

        const layer = makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 1,
        });

        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const settings = yield* ServerSettingsService;
          const threadId = ThreadId.make("thread:or-hard");
          yield* ledger.allowThread(threadId, "unusual");

          // Reject :online and plugins.
          const onlineErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1:online",
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(onlineErr.status).toBe(400);

          const pluginErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                plugins: [{ id: "web" }],
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(pluginErr.status).toBe(400);

          // max_tokens: 1 + max_completion_tokens: 100000 MUST reserve on 100k (fails $1 cap!) and overwrite max_price.
          const bigCompletionErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              isToolCall: true,
              rawBody: JSON.stringify({
                model: "anthropic/claude-sonnet-4.5",
                max_tokens: 1,
                max_completion_tokens: 100_000,
                provider: { max_price: { prompt: 999, completion: 999 } },
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(bigCompletionErr.status).toBe(402);

          // Normal call overwrites caller's higher provider.max_price and drops max_completion_tokens.
          const okRes = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            isToolCall: true,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 10,
              max_completion_tokens: 50,
              provider: { max_price: { prompt: 999, completion: 999 } },
              messages: [{ role: "user", content: "hello" }],
            }),
          });
          yield* Effect.promise(() => okRes.text());
          expect(seenBody?.max_tokens).toBe(50);
          expect(seenBody?.max_completion_tokens).toBeUndefined();
          expect((seenBody?.provider as { max_price?: unknown })?.max_price).toEqual({
            prompt: 2,
            completion: 6,
            request: 0,
            image: 0,
          });

          // Post-dispatch socket drop MUST settle conservatively (unconfirmed > $0), NEVER $0!
          const dropErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              isToolCall: true,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                max_tokens: 100,
                messages: [{ role: "user", content: "drop-after-dispatch" }],
              }),
            }),
          );
          expect(dropErr.status).toBe(502);
          const afterDrop = yield* ledger.snapshot({ rootThreadId: threadId });
          // Post-dispatch drop without a generation ID marks the charge estimated (> $0) instead of "Settling" forever.
          expect(afterDrop.charges.length).toBeGreaterThanOrEqual(2);
          expect(afterDrop.charges.every((c) => c.spentUsd > 0)).toBe(true);
          expect(afterDrop.charges.some((c) => !c.confirmed && c.estimated === true)).toBe(true);

          // Pause MUST immediately abort active OpenRouter stream!
          const pauseRes = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            isToolCall: true,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 100,
              messages: [{ role: "user", content: "pause-me" }],
            }),
          });
          yield* Effect.promise(() => streamStarted);
          yield* settings.updateSettings({ spendingPaused: true });
          yield* ledger.notifyPauseChanged(true);
          expect(streamAborted).toBe(true);
          yield* Effect.promise(() =>
            pauseRes.body ? pauseRes.body.cancel().catch(() => {}) : Promise.resolve(),
          );
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "prices 1 MB base64 screenshot as fixed image tokens, rejects models[]:online and openrouter:* tools, treats 502 and partial $0 streams as uncertain, and reconciles delayed OpenRouter generation cost",
    () =>
      Effect.gen(function* () {
        const encoder = new TextEncoder();
        let genLookupCalls = 0;
        const fakeFetch: typeof fetch = async (input, init) => {
          const url =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.endsWith("/api/v1/models")) {
            return new Response(
              JSON.stringify({
                data: [
                  {
                    id: "anthropic/claude-sonnet-4.5",
                    pricing: { prompt: "0.000003", completion: "0.000015" },
                  },
                ],
              }),
              { status: 200, headers: { "content-type": "application/json" } },
            );
          }
          if (url.includes("/generation?id=gen-delayed")) {
            genLookupCalls += 1;
            if (genLookupCalls === 1) {
              return new Response("not ready", { status: 404 });
            }
            return new Response(JSON.stringify({ data: { total_cost: 0.0004 } }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          }
          const raw = typeof init?.body === "string" ? init.body : "";
          if (raw.includes("trigger-502")) {
            return new Response("Bad Gateway", {
              status: 502,
              headers: { "x-generation-id": "gen-502-uncertain" },
            });
          }
          if (raw.includes("partial-zero-stream")) {
            const stream = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(
                  encoder.encode(
                    'data: {"id":"gen-delayed","choices":[{"delta":{"content":"hi"}}],"usage":{"cost":0}}\n\n',
                  ),
                );
              },
            });
            return new Response(stream, {
              status: 200,
              headers: { "content-type": "text/event-stream" },
            });
          }
          return new Response(
            JSON.stringify({
              id: "gen-image-ok",
              choices: [{ message: { content: "looks good" } }],
              usage: { prompt_tokens: 2100, completion_tokens: 20, cost: 0.0066 },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        };

        const layer = makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 20,
        });

        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:or-metering-fixes");
          yield* ledger.allowThread(threadId, "unusual");

          // 1. 1 MB base64 screenshot fits comfortably inside $20 allowance (NOT $21.49 hold)!
          const bigBase64 = "A".repeat(1_024 * 1_024);
          const imgRes = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "anthropic/claude-sonnet-4.5",
              max_tokens: 1024,
              messages: [
                {
                  role: "user",
                  content: [
                    { type: "text", text: "Describe this screenshot." },
                    { type: "image_url", image_url: { url: `data:image/png;base64,${bigBase64}` } },
                  ],
                },
              ],
            }),
          });
          expect(imgRes.status).toBe(200);
          yield* Effect.promise(() => imgRes.text());

          // 2. Reject :online in models[] and openrouter:* server tools!
          const fallbackOnlineErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                models: ["openai/gpt-4o:online"],
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(fallbackOnlineErr.status).toBe(400);

          const serverToolErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                tools: [{ type: "openrouter:web_search" }],
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(serverToolErr.status).toBe(400);

          // 3. HTTP 502 MUST settle uncertain (unconfirmed > $0), NEVER $0!
          const res502 = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 500,
              messages: [{ role: "user", content: "trigger-502" }],
            }),
          });
          expect(res502.status).toBe(502);
          const snapAfter502 = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(snapAfter502.charges.some((c) => !c.confirmed && c.spentUsd > 0)).toBe(true);

          // 4. Cancelled SSE stream with partial usage:{cost:0} settles uncertain, then reconciles to $0.0004!
          const streamRes = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 1000,
              messages: [{ role: "user", content: "partial-zero-stream" }],
            }),
          });
          const settledWaiter = yield* Effect.forkChild(Stream.runHead(ledger.changes));
          yield* Effect.yieldNow;
          const reader = streamRes.body!.getReader();
          yield* Effect.promise(async () => {
            await reader.read();
            await reader.cancel();
          });
          yield* Fiber.join(settledWaiter);

          expect(genLookupCalls).toBe(1);
          expect(yield* ledger.channelStore.get("openrouter-pending:gen-delayed")).not.toBeNull();

          yield* channel.recoverOrphanedChannels();
          expect(genLookupCalls).toBe(2);
          expect(yield* ledger.channelStore.get("openrouter-pending:gen-delayed")).toBeNull();
          const finalSnap = yield* ledger.snapshot({ rootThreadId: threadId });
          const reconciled = finalSnap.charges.find((c) => Math.abs(c.spentUsd - 0.0004) < 1e-6);
          expect(reconciled?.confirmed).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "rejects combined :online:floor variants and PDF file parts, treats truncated EOF $0 streams as uncertain, and releases 503 routing rejections at $0",
    () =>
      Effect.gen(function* () {
        const encoder = new TextEncoder();
        const fakeFetch: typeof fetch = async (input, init) => {
          const url =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.endsWith("/api/v1/models")) {
            // Documented OpenRouter catalog shape: nested `pricing.overrides` + `:free`/`:batch`/`:tee` variant rows!
            return new Response(
              JSON.stringify({
                data: [
                  {
                    id: "google/gemini-3-pro",
                    pricing: {
                      prompt: "0.000002",
                      completion: "0.000010",
                      image: "0.001",
                      overrides: [{ prompt: "0.000004", completion: "0.000020" }],
                    },
                  },
                  {
                    id: "google/gemini-3-pro:free",
                    pricing: { prompt: "0", completion: "0" },
                  },
                  {
                    id: "google/gemini-3-pro:batch",
                    pricing: { prompt: "0.000001", completion: "0.000005" },
                  },
                ],
              }),
              { status: 200, headers: { "content-type": "application/json" } },
            );
          }
          if (url.includes("/generation?id=")) {
            return new Response("not ready", { status: 404 });
          }
          const raw = typeof init?.body === "string" ? init.body : "";
          if (raw.includes("routing-503")) {
            return new Response(
              JSON.stringify({
                error: { message: "No allowed providers are available for the selected model." },
              }),
              { status: 503, headers: { "content-type": "application/json" } },
            );
          }
          if (raw.includes("truncated-eof-zero")) {
            // Stream ends with EOF cleanly after partial usage:{cost:0} WITHOUT [DONE] or finish_reason!
            const stream = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(
                  encoder.encode(
                    'data: {"id":"gen-trunc","choices":[{"delta":{"content":"cut off"}}],"usage":{"cost":0}}\n\n',
                  ),
                );
                controller.close();
              },
            });
            return new Response(stream, {
              status: 200,
              headers: { "content-type": "text/event-stream" },
            });
          }
          return new Response(
            JSON.stringify({
              id: "gen-gemini",
              choices: [{ message: { content: "ok" } }],
              usage: { prompt_tokens: 100, completion_tokens: 10, cost: 0.002 },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        };

        const layer = makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 20,
        });

        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:channel-hardening");
          yield* ledger.allowThread(threadId, "unusual");

          // Combined variant :online:floor MUST be rejected!
          const combinedErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1:online:floor",
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(combinedErr.status).toBe(400);

          // PDF file part MUST be rejected (prevents uncapped mistral-ocr charges)!
          const pdfErr = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                messages: [
                  {
                    role: "user",
                    content: [{ type: "file", file: { filename: "doc.pdf", file_data: "..." } }],
                  },
                ],
              }),
            }),
          );
          expect(pdfErr.status).toBe(400);

          // 503 pre-execution routing rejection settles cleanly at $0 confirmed!
          const r503 = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "google/gemini-3-pro:floor",
              max_tokens: 100,
              messages: [{ role: "user", content: "routing-503" }],
            }),
          });
          expect(r503.status).toBe(503);
          const snap503 = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(snap503.charges.every((c) => c.spentUsd === 0 && c.confirmed)).toBe(true);

          // Truncated EOF stream with usage:{cost:0} MUST NOT confirm $0; MUST stay uncertain & persist pending!
          const truncRes = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "google/gemini-3-pro",
              max_tokens: 200,
              messages: [{ role: "user", content: "truncated-eof-zero" }],
            }),
          });
          yield* Effect.promise(() => truncRes.text());
          const snapTrunc = yield* ledger.snapshot({ rootThreadId: threadId });
          const truncCharge = snapTrunc.charges.find((c) => !c.confirmed);
          expect(truncCharge).toBeDefined();
          expect(truncCharge!.spentUsd).toBeGreaterThan(0);
          expect(yield* ledger.channelStore.get("openrouter-pending:gen-trunc")).not.toBeNull();

          // `runModelCall` on a truncated SSE stream MUST fail instead of returning empty/partial success!
          const truncRunErr = yield* Effect.flip(
            channel.runModelCall({
              threadId,
              rootThreadId: threadId,
              model: "google/gemini-3-pro",
              prompt: "truncated-eof-zero",
              maxTokens: 100,
            }),
          );
          expect(truncRunErr.message).toMatch(/before completion|ended unexpectedly/i);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live("releases hold at $0 confirmed on pre-connect offline ENOTFOUND errors", () =>
    Effect.gen(function* () {
      const offLedger = yield* SpendLedger.SpendLedger;
      const offChannel = yield* TempoChannel.TempoChannel;
      const offThread = ThreadId.make("thread:offline-enotfound");
      yield* offLedger.allowThread(offThread, "unusual");
      const offErr = yield* Effect.flip(
        offChannel.executeChatCompletion({
          threadId: offThread,
          rootThreadId: offThread,
          rawBody: JSON.stringify({
            model: "deepseek/deepseek-chat-v3.1",
            max_tokens: 100,
            messages: [{ role: "user", content: "offline" }],
          }),
        }),
      );
      expect(offErr.status).toBe(502);
      expect(yield* offLedger.remainingMicro(offThread)).toBe(1_000_000);
    }).pipe(
      Effect.provide(
        makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: async (input) => {
            const u =
              typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
            if (u.endsWith("/api/v1/models")) return new Response("{}", { status: 404 });
            throw Object.assign(new Error("getaddrinfo ENOTFOUND openrouter.ai"), {
              code: "ENOTFOUND",
            });
          },
          monthlySpendAllowanceUsd: 1,
        }),
      ),
    ),
  );

  it.live(
    "releases hold on pre-connect timeouts/TLS/bare 502s, queues 502 with X-Generation-Id, and rejects @preset & web_search tools",
    () =>
      Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const channel = yield* TempoChannel.TempoChannel;
        const threadId = ThreadId.make("thread:spend-hardening");
        yield* ledger.allowThread(threadId, "unusual");

        for (const body of [
          { model: "@preset/expensive", messages: [{ role: "user", content: "hi" }] },
          { model: "openai/gpt-4o@preset/search", messages: [{ role: "user", content: "hi" }] },
          {
            model: "deepseek/deepseek-chat-v3.1",
            models: ["openai/gpt-4o@preset/foo"],
            messages: [{ role: "user", content: "hi" }],
          },
          {
            model: "deepseek/deepseek-chat-v3.1",
            tools: [{ type: "web_search_preview" }],
            messages: [{ role: "user", content: "hi" }],
          },
        ]) {
          const err = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify(body),
            }),
          );
          expect(err.status).toBe(400);
        }

        for (const prompt of ["timeout", "cert"]) {
          const err = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                max_tokens: 100,
                messages: [{ role: "user", content: prompt }],
              }),
            }),
          );
          expect(err.status).toBe(502);
        }

        const bare502 = yield* channel.executeChatCompletion({
          threadId,
          rootThreadId: threadId,
          rawBody: JSON.stringify({
            model: "deepseek/deepseek-chat-v3.1",
            max_tokens: 100,
            messages: [{ role: "user", content: "bare-502" }],
          }),
        });
        expect(bare502.status).toBe(502);
        expect(yield* ledger.remainingMicro(threadId)).toBe(1_000_000);

        const header502 = yield* channel.executeChatCompletion({
          threadId,
          rootThreadId: threadId,
          rawBody: JSON.stringify({
            model: "deepseek/deepseek-chat-v3.1",
            max_tokens: 100,
            messages: [{ role: "user", content: "gen-header-502" }],
          }),
        });
        expect(header502.status).toBe(502);
        expect(yield* ledger.channelStore.get("openrouter-pending:gen-502-hdr")).not.toBeNull();

        // Reject openrouter/fusion and non-function tools (strict allow-list)
        for (const badBody of [
          { model: "openrouter/fusion", messages: [{ role: "user", content: "hi" }] },
          { model: "openrouter/fusion-flash", messages: [{ role: "user", content: "hi" }] },
          {
            model: "deepseek/deepseek-chat-v3.1",
            tools: [{ type: "code_interpreter" }],
            messages: [{ role: "user", content: "hi" }],
          },
        ]) {
          const err = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify(badBody),
            }),
          );
          expect(err.status).toBe(400);
        }

        // Stop before first byte (abort without generation ID) MUST NOT stay "Settling" forever
        const abortErr = yield* Effect.flip(
          channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            signal: AbortSignal.abort(),
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 100,
              messages: [{ role: "user", content: "abort-before-first-byte" }],
            }),
          }),
        );
        expect(abortErr.status).toBe(402);

        // 502 with observed usage.cost MUST preserve observed cost instead of confirming $0!
        const usage502 = yield* channel.executeChatCompletion({
          threadId,
          rootThreadId: threadId,
          rawBody: JSON.stringify({
            model: "deepseek/deepseek-chat-v3.1",
            max_tokens: 100,
            messages: [{ role: "user", content: "usage-502" }],
          }),
        });
        expect(usage502.status).toBe(502);
        const snapUsage502 = yield* ledger.snapshot({ rootThreadId: threadId });
        expect(snapUsage502.charges.some((c) => c.confirmed && c.spentUsd === 0.0123)).toBe(true);
      }).pipe(
        Effect.provide(
          makeTempoTestLayer({
            openRouterKey: "sk-or-test",
            baseFetch: async (input, init) => {
              const u =
                typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
              if (u.endsWith("/api/v1/models")) return new Response("{}", { status: 404 });
              if (u.includes("/generation?")) return new Response("{}", { status: 500 });
              const parsed = JSON.parse(String(init?.body ?? "{}")) as {
                readonly messages?: Array<{ readonly content?: string }>;
              };
              const content = parsed.messages?.[0]?.content ?? "";
              if (content === "timeout") {
                throw Object.assign(new Error("connect timeout"), {
                  code: "UND_ERR_CONNECT_TIMEOUT",
                });
              }
              if (content === "cert") {
                throw Object.assign(new Error("cert expired"), { code: "CERT_HAS_EXPIRED" });
              }
              if (content === "bare-502") {
                return new Response("Bad Gateway", { status: 502 });
              }
              if (content === "usage-502") {
                return new Response(
                  JSON.stringify({
                    error: { message: "upstream failed after work" },
                    usage: { prompt_tokens: 100, completion_tokens: 50, cost: 0.0123 },
                  }),
                  { status: 502, headers: { "content-type": "application/json" } },
                );
              }
              return new Response("Bad Gateway", {
                status: 502,
                headers: { "x-generation-id": "gen-502-hdr" },
              });
            },
            monthlySpendAllowanceUsd: 1,
          }),
        ),
      ),
  );

  it.live(
    "preserves unopened recovery record across ticks until 300s validity window expires, then settles $0 when on-chain key status proves never opened",
    () =>
      Effect.gen(function* () {
        const pkUnopened =
          "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000231" as Hex;
        const akUnopened = privateKeyToAccount(pkUnopened);
        const authUnopened = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akUnopened.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 1_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              streamCostMicro: 5_000n,
              scopedKey: {
                accessKey: akUnopened.address,
                rootAccount: PAYER.address,
                limitMicro: 1_000_000n,
                initiallyRegistered: false,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const fakeChannelId =
                "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" as Hex;
              const threadId = ThreadId.make("thread:late-open");
              yield* ledger.allowThread(threadId, "unusual");

              // Seed a charge linked to an unopened channel created right now
              const res = yield* ledger.reserve({
                rootThreadId: threadId,
                threadId,
                chargeId: "model:late-open:1",
                source: "tempo",
                label: "deepseek/deepseek-chat-v3.1",
                amountMicro: 50_000,
                isToolCall: false,
              });
              expect(res.remainingAfterMicro).toBeGreaterThan(0);
              yield* ledger.settle({
                chargeId: "model:late-open:1",
                heldMicro: 50_000,
                actualMicro: 50_000,
                confirmed: false,
                externalId: fakeChannelId,
              });

              // Persist an unopened recovery record created now -> recovery tick MUST retain it!
              const nowMs = yield* Clock.currentTimeMillis;
              yield* ledger.channelStore.set(
                `opening:${fakeChannelId}`,
                JSON.stringify({
                  channelId: fakeChannelId,
                  cumulativeAmount: "50000",
                  chatUrl: `${sim.gatewayUrl}/v1/chat/completions`,
                  chainId: Chain.testnet.id,
                  storeNamespace: `chan:${threadId}:test`,
                  signerAddress: akUnopened.address,
                  opened: false,
                  usedKeyAuthorization: true,
                  createdAtMs: nowMs,
                }),
              );
              yield* channel.recoverOrphanedChannels();
              expect(yield* ledger.channelStore.get(`opening:${fakeChannelId}`)).not.toBeNull();

              // Once >300s have elapsed and on-chain getKey proves the fresh key never registered -> settles $0 confirmed!
              yield* ledger.channelStore.set(
                `opening:${fakeChannelId}`,
                JSON.stringify({
                  channelId: fakeChannelId,
                  cumulativeAmount: "50000",
                  chatUrl: `${sim.gatewayUrl}/v1/chat/completions`,
                  chainId: Chain.testnet.id,
                  storeNamespace: `chan:${threadId}:test`,
                  signerAddress: akUnopened.address,
                  opened: false,
                  usedKeyAuthorization: true,
                  createdAtMs: nowMs - 310_000,
                }),
              );
              yield* channel.recoverOrphanedChannels();
              expect(yield* ledger.channelStore.get(`opening:${fakeChannelId}`)).toBeNull();
              const snap = yield* ledger.snapshot({ rootThreadId: threadId });
              expect(snap.monthlyUsedUsd).toBe(0);
              expect(snap.charges).toHaveLength(0);
              expect(yield* ledger.remainingMicro(threadId)).toBe(1_000_000);
            }).pipe(
              Effect.provide(
                makeTempoTestLayer({
                  gatewayUrl: sim.gatewayUrl,
                  rpcUrl: sim.rpcUrl,
                  monthlySpendAllowanceUsd: 1,
                  scopedKeyConfig: {
                    payerKey: pkUnopened,
                    rootAccount: PAYER.address,
                    authorization: authUnopened,
                    limitMicro: 1_000_000,
                  },
                }),
              ),
            ),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "recovery tick during a slow first Tempo open never closes the live channel or reports false unsettled warnings",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() => startSimulatedTempoGateway({ streamCostMicro: 10_000n })),
        (sim) =>
          Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make("thread:slow-first-open");
            yield* ledger.allowThread(threadId, "unusual");

            let releaseGateway!: () => void;
            let markGatewayHit!: () => void;
            const gatewayHit = new Promise<void>((resolve) => {
              markGatewayHit = resolve;
            });
            const gatewayGate = new Promise<void>((resolve) => {
              releaseGateway = resolve;
            });
            const slowOpenFetch = makeSlowOpenFetch(sim.gatewayUrl, async () => {
              markGatewayHit();
              await gatewayGate;
            });

            const slowLayer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              baseFetch: slowOpenFetch,
              monthlySpendAllowanceUsd: 2,
            });

            yield* Effect.gen(function* () {
              const slowLedger = yield* SpendLedger.SpendLedger;
              const slowChannel = yield* TempoChannel.TempoChannel;
              yield* slowLedger.allowThread(threadId, "unusual");

              const fiber = yield* Effect.forkChild(
                slowChannel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "slow first open",
                }),
              );
              yield* Effect.promise(() => gatewayHit);

              // While the first open request is in flight: recovery MUST skip it and report 0 unsettled!
              expect(yield* slowChannel.getUnsettledChannelCount()).toBe(0);
              yield* slowChannel.recoverOrphanedChannels();
              expect(sim.stats().closes).toBe(0);

              releaseGateway();
              const r1 = yield* Fiber.join(fiber);
              expect(r1.text).toBe("ok");

              // Subsequent call reuses the exact same healthy channel (no 410 channel_finalized)!
              const r2 = yield* slowChannel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: "follow-up on live channel",
              });
              expect(r2.text).toBe("ok");
              expect(sim.stats().opens).toBe(1);
              yield* slowChannel.settleAll();
            }).pipe(Effect.provide(slowLayer));

            // Keep outer layer clean (avoid unused warning).
            expect(yield* channel.getUnsettledChannelCount()).toBe(0);
          }).pipe(
            Effect.provide(makeTempoTestLayer({ gatewayUrl: sim.gatewayUrl, rpcUrl: sim.rpcUrl })),
          ),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "preserves observed cost on 503 routing-like error, rejects perplexity/sonar, allows Claude with optional pricing.web_search, and retains recovery on malformed/removed/2^96/missing fresh logs",
    () =>
      Effect.gen(function* () {
        const fakeFetch: typeof fetch = async (input, init) => {
          const url =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.endsWith("/api/v1/models")) {
            return new Response(
              JSON.stringify({
                data: [
                  {
                    id: "anthropic/claude-opus-5.6",
                    pricing: {
                      prompt: "0.000005",
                      completion: "0.000025",
                      web_search: "0.01",
                    },
                  },
                ],
              }),
              { status: 200, headers: { "content-type": "application/json" } },
            );
          }
          const raw = typeof init?.body === "string" ? init.body : "";
          if (raw.includes("billed-503")) {
            return new Response(
              JSON.stringify({
                error: { message: "No allowed providers are available after partial execution" },
                usage: { prompt_tokens: 100, completion_tokens: 20, cost: 0.0077 },
              }),
              { status: 503, headers: { "content-type": "application/json" } },
            );
          }
          return new Response(
            JSON.stringify({
              id: "gen-claude-ok",
              choices: [{ message: { content: "ok" } }],
              usage: { prompt_tokens: 10, completion_tokens: 5, cost: 0.0002 },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        };

        const layer = makeTempoTestLayer({
          openRouterKey: "sk-or-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 20,
        });
        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:or-regressions");
          yield* ledger.allowThread(threadId, "unusual");

          // Built-in search models rejected cleanly.
          for (const badModel of [
            "perplexity/sonar-deep-research",
            "openai/gpt-4o-search-preview",
          ]) {
            const err = yield* Effect.flip(
              channel.executeChatCompletion({
                threadId,
                rootThreadId: threadId,
                rawBody: JSON.stringify({
                  model: badModel,
                  messages: [{ role: "user", content: "hi" }],
                }),
              }),
            );
            expect(err.status).toBe(400);
          }

          // Standard flagship model with optional catalog `pricing.web_search` is ALLOWED!
          const claudeRes = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "anthropic/claude-opus-5.6",
              max_tokens: 100,
              messages: [{ role: "user", content: "hi" }],
            }),
          });
          expect(claudeRes.status).toBe(200);
          yield* Effect.promise(() => claudeRes.text());

          // 503 with routing-like message AND positive usage.cost MUST record $0.0077, NEVER $0!
          const res503 = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "anthropic/claude-opus-5.6",
              max_tokens: 100,
              messages: [{ role: "user", content: "billed-503" }],
            }),
          });
          expect(res503.status).toBe(503);
          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(
            snap.charges.some((c) => c.confirmed && Math.abs(c.spentUsd - 0.0077) < 1e-6),
          ).toBe(true);
        }).pipe(Effect.provide(layer));

        // Strict ChannelClosed log checks: removed, extra topic, malformed 2^96, and missing fresh logs MUST retain recovery!
        for (const variant of [
          "removed",
          "extra_topic",
          "overflow_uint96",
          "missing_fresh",
        ] as const) {
          yield* Effect.acquireUseRelease(
            Effect.promise(() =>
              startSimulatedTempoGateway({
                streamCostMicro: 10_000n,
                overrideGetLogs: (logs) => {
                  if (variant === "missing_fresh") return [];
                  if (variant === "removed") return logs.map((l) => ({ ...l, removed: true }));
                  if (variant === "extra_topic") {
                    return logs.map((l) => ({
                      ...l,
                      topics: [
                        ...(Array.isArray(l.topics) ? l.topics : []),
                        `0x${"11".repeat(32)}`,
                      ],
                    }));
                  }
                  // 2^96 overflows uint96 (0x...0001000000000000000000000000)
                  const overflowHex = `0x${(1n << 96n).toString(16).padStart(64, "0")}${"0".repeat(64)}`;
                  return logs.map((l) => ({ ...l, data: overflowHex }));
                },
              }),
            ),
            (sim) =>
              Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make(`thread:escrow-strict-${variant}`);
                yield* ledger.allowThread(threadId, "unusual");
                yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "test strict log validation",
                });
                yield* channel.settleAll();
                // Must NOT fabricate confirmation or drop recovery record when log is removed/extra-topic/overflow/missing-fresh!
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);
              }).pipe(
                Effect.provide(
                  makeTempoTestLayer({
                    gatewayUrl: sim.gatewayUrl,
                    rpcUrl: sim.rpcUrl,
                    baseFetch: makeStripReceiptFetch(sim.gatewayUrl),
                  }),
                ),
              ),
            (sim) => Effect.promise(() => sim.close()),
          );
        }
      }),
  );

  it.live("handles 3 parallel first Tempo calls + 4th follow-up cleanly on 1 channel", () =>
    Effect.acquireUseRelease(
      Effect.promise(() =>
        startSimulatedTempoGateway({
          amountUsd: "0.01",
          unitType: "request",
          streamCostMicro: 10_000n,
        }),
      ),
      (sim) =>
        Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:parallel-first-open");
          yield* ledger.allowThread(threadId, "unusual");

          const firstThree = yield* Effect.forEach(
            [1, 2, 3],
            (idx) =>
              channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: `parallel call ${idx}`,
              }),
            { concurrency: "unbounded" },
          );
          expect(firstThree.every((r) => r.text === "ok")).toBe(true);

          const fourth = yield* channel.runModelCall({
            threadId,
            rootThreadId: threadId,
            model: "deepseek/deepseek-chat-v3.1",
            prompt: "follow-up 4",
          });
          expect(fourth.text).toBe("ok");
          expect(sim.stats().opens).toBe(1);

          yield* channel.settleAll();
          expect(sim.stats().openChannels).toBe(0);
          expect(yield* channel.getUnsettledChannelCount()).toBe(0);
        }).pipe(
          Effect.provide(
            makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              monthlySpendAllowanceUsd: 2,
            }),
          ),
        ),
      (sim) => Effect.promise(() => sim.close()),
    ),
  );

  it.live("reconciles generation-bearing 503 and billed 429 on OpenRouter", () =>
    Effect.gen(function* () {
      const fakeFetch: typeof fetch = async (input, init) => {
        const u = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        if (u.endsWith("/api/v1/models")) return new Response("{}", { status: 404 });
        if (u.includes("/generation?id=gen-503-billed")) {
          return new Response(JSON.stringify({ data: { total_cost: 0.0077 } }), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }
        const raw = typeof init?.body === "string" ? init.body : "";
        if (raw.includes("gen-routing-503")) {
          return new Response(
            JSON.stringify({
              id: "gen-503-billed",
              error: { message: "No allowed providers are available" },
            }),
            { status: 503, headers: { "content-type": "application/json" } },
          );
        }
        return new Response(
          JSON.stringify({
            error: { message: "Rate limit exceeded after work" },
            usage: { prompt_tokens: 50, completion_tokens: 10, cost: 0.0033 },
          }),
          { status: 429, headers: { "content-type": "application/json" } },
        );
      };
      yield* Effect.gen(function* () {
        const ledger = yield* SpendLedger.SpendLedger;
        const channel = yield* TempoChannel.TempoChannel;
        const threadId = ThreadId.make("thread:or-503-429");
        yield* ledger.allowThread(threadId, "unusual");

        const r503 = yield* channel.executeChatCompletion({
          threadId,
          rootThreadId: threadId,
          rawBody: JSON.stringify({
            model: "deepseek/deepseek-chat-v3.1",
            max_tokens: 100,
            messages: [{ role: "user", content: "gen-routing-503" }],
          }),
        });
        expect(r503.status).toBe(503);

        const r429 = yield* channel.executeChatCompletion({
          threadId,
          rootThreadId: threadId,
          rawBody: JSON.stringify({
            model: "deepseek/deepseek-chat-v3.1",
            max_tokens: 100,
            messages: [{ role: "user", content: "billed-429" }],
          }),
        });
        expect(r429.status).toBe(429);

        const snap = yield* ledger.snapshot({ rootThreadId: threadId });
        expect(snap.charges.some((c) => c.confirmed && Math.abs(c.spentUsd - 0.0077) < 1e-6)).toBe(
          true,
        );
        expect(snap.charges.some((c) => c.confirmed && Math.abs(c.spentUsd - 0.0033) < 1e-6)).toBe(
          true,
        );
      }).pipe(
        Effect.provide(
          makeTempoTestLayer({
            openRouterKey: "sk-or-test",
            baseFetch: fakeFetch,
            monthlySpendAllowanceUsd: 2,
          }),
        ),
      );
    }),
  );

  it.live(
    "separates bodyless voucher timeout from slow inference headers without aborting slow model calls",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.000001",
            unitType: "token",
            streamCostMicro: 42_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            let markSlowHeaderHit!: () => void;
            const slowHeaderHit = new Promise<void>((resolve) => {
              markSlowHeaderHit = resolve;
            });
            let releaseSlowHeader!: () => void;
            const slowHeaderGate = new Promise<void>((resolve) => {
              releaseSlowHeader = resolve;
            });
            let slowSignalAborted = false;
            let markVoucherTimedOut!: () => void;
            const voucherTimedOut = new Promise<void>((resolve) => {
              markVoucherTimedOut = resolve;
            });
            let hangVoucher = false;

            const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
              shouldHoldVoucher: () => hangVoucher,
              onFirstVoucherPost: async (signal) => {
                await new Promise<void>((resolve) => {
                  if (signal?.aborted) {
                    markVoucherTimedOut();
                    resolve();
                    return;
                  }
                  signal?.addEventListener(
                    "abort",
                    () => {
                      markVoucherTimedOut();
                      resolve();
                    },
                    { once: true },
                  );
                });
              },
              onSlowChatPost: (body, signal) =>
                body.includes("slow-chat-headers")
                  ? (async () => {
                      signal?.addEventListener(
                        "abort",
                        () => {
                          slowSignalAborted = true;
                        },
                        { once: true },
                      );
                      markSlowHeaderHit();
                      await slowHeaderGate;
                    })()
                  : undefined,
            });
            const layer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              baseFetch: gatedFetch,
              monthlySpendAllowanceUsd: 5,
              voucherPostTimeoutMs: 60,
            });
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const threadSlow = ThreadId.make("thread:slow-chat-headers");
              const threadVoucher = ThreadId.make("thread:hung-voucher-timeout");
              yield* ledger.allowThread(threadSlow, "unusual");
              yield* ledger.allowThread(threadVoucher, "unusual");

              const slowFiber = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId: threadSlow,
                  rootThreadId: threadSlow,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "slow-chat-headers",
                }),
              );
              yield* Effect.promise(() => slowHeaderHit);

              // Trigger a hung bodyless voucher POST on a second thread so the real voucher timeout fires.
              hangVoucher = true;
              const hungVoucherFiber = yield* Effect.forkChild(
                Effect.result(
                  channel.runModelCall({
                    threadId: threadVoucher,
                    rootThreadId: threadVoucher,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "hung-voucher",
                  }),
                ),
              );
              yield* Effect.promise(() => voucherTimedOut);
              expect(slowSignalAborted).toBe(false);

              releaseSlowHeader();
              const slowRes = yield* Fiber.join(slowFiber);
              expect(slowRes.text).toBe("ok");
              yield* Fiber.join(hungVoucherFiber);
              yield* channel.settleAll();
              expect(sim.stats().openChannels).toBe(0);
            }).pipe(Effect.provide(layer));
          }),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "serializes concurrent token-metered vouchers with peak concurrency 1 across live-stream sibling 429 and cancel-during-wait",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.000001",
            unitType: "token",
            streamCostMicro: 42_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            let markVoucherHeld!: () => void;
            const voucherHeld = new Promise<void>((resolve) => {
              markVoucherHeld = resolve;
            });
            let releaseVoucher!: () => void;
            const voucherGate = new Promise<void>((resolve) => {
              releaseVoucher = resolve;
            });
            let peakVoucherConcurrency = 0;
            let armVoucherHold = false;
            const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
              shouldHoldVoucher: () => armVoucherHold,
              onVoucherConcurrency: (n) => {
                if (n > peakVoucherConcurrency) peakVoucherConcurrency = n;
              },
              onFirstVoucherPost: async () => {
                markVoucherHeld();
                await voucherGate;
              },
              onPrompt: (body) =>
                body.includes("trigger-429-sibling")
                  ? new Response(JSON.stringify({ error: { message: "rate limited" } }), {
                      status: 429,
                      headers: { "content-type": "application/json" },
                    })
                  : undefined,
            });
            const layer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              baseFetch: gatedFetch,
              monthlySpendAllowanceUsd: 5,
            });
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const threadId = ThreadId.make("thread:gated-concurrent-streams");
              yield* ledger.allowThread(threadId, "unusual");

              // Warm the channel first so sibling calls share an open session.
              const warm = yield* channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: "warm",
              });
              expect(warm.text).toBe("ok");

              // While stream B holds the voucher slot, cancel stream A AND fire a concurrent sibling 429.
              armVoucherHold = true;
              const fiberB = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "stream-B",
                }),
              );
              yield* Effect.promise(() => voucherHeld);
              const fiberA = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "stream-A-cancel",
                }),
              );
              const fiber429 = yield* Effect.forkChild(
                Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "trigger-429-sibling",
                  }),
                ),
              );
              yield* Fiber.interrupt(fiberA);
              releaseVoucher();
              const [resB, err429] = yield* Effect.all([Fiber.join(fiberB), Fiber.join(fiber429)]);
              expect(resB.text).toBe("ok");
              expect(err429.status).toBe(429);

              // Subsequent call succeeds cleanly on the single shared channel.
              const afterCancel = yield* channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: "post-cancel-ok",
              });
              expect(afterCancel.text).toBe("ok");
              expect(peakVoucherConcurrency).toBe(1);
              expect(sim.stats().opens).toBe(1);
              yield* channel.settleAll();
              expect(sim.stats().openChannels).toBe(0);

              const snap = yield* ledger.snapshot({ rootThreadId: threadId });
              const paidCharges = snap.charges.filter((c) => c.spentUsd > 0);
              expect(paidCharges).toHaveLength(3);
              expect(
                paidCharges.every((c) => c.confirmed && Math.abs(c.spentUsd - 0.042) < 1e-6),
              ).toBe(true);
            }).pipe(Effect.provide(layer));
          }),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live("isolates slow channel closes across threads", () =>
    Effect.acquireUseRelease(
      Effect.promise(() =>
        startSimulatedTempoGateway({
          amountUsd: "0.01",
          unitType: "request",
          streamCostMicro: 10_000n,
        }),
      ),
      (sim) =>
        Effect.gen(function* () {
          let releaseSlowClose!: () => void;
          const slowCloseGate = new Promise<void>((resolve) => {
            releaseSlowClose = resolve;
          });
          let slowCloseHit!: () => void;
          const slowCloseStarted = new Promise<void>((resolve) => {
            slowCloseHit = resolve;
          });
          const slowCloseFetch = makeSlowCloseFetch(sim.gatewayUrl, async () => {
            slowCloseHit();
            await slowCloseGate;
          });

          const layer = makeTempoTestLayer({
            gatewayUrl: sim.gatewayUrl,
            rpcUrl: sim.rpcUrl,
            baseFetch: slowCloseFetch,
            monthlySpendAllowanceUsd: 5,
          });

          yield* Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadA = ThreadId.make("thread:slow-close-A");
            const threadB = ThreadId.make("thread:fast-thread-B");
            yield* ledger.allowThread(threadA, "unusual");
            yield* ledger.allowThread(threadB, "unusual");

            yield* channel.runModelCall({
              threadId: threadA,
              rootThreadId: threadA,
              model: "deepseek/deepseek-chat-v3.1",
              prompt: "open A",
            });

            const closeFiber = yield* Effect.forkChild(channel.settleAll());
            yield* Effect.promise(() => slowCloseStarted);

            const resB = yield* channel.runModelCall({
              threadId: threadB,
              rootThreadId: threadB,
              model: "deepseek/deepseek-chat-v3.1",
              prompt: "fast B",
            });
            expect(resB.text).toBe("ok");

            releaseSlowClose();
            yield* Fiber.join(closeFiber);
            yield* channel.settleAll();
          }).pipe(Effect.provide(layer));
        }),
      (sim) => Effect.promise(() => sim.close()),
    ),
  );

  it.live(
    "reconciles generation-only 429 and zero-cost generation 503 via /generation lookup",
    () =>
      Effect.gen(function* () {
        const gen429Fetch: typeof fetch = async (input, init) => {
          const u =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (u.endsWith("/api/v1/models")) return new Response("{}", { status: 404 });
          if (u.includes("/generation?id=gen-429-only")) {
            return new Response(JSON.stringify({ data: { total_cost: 0.0077 } }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          }
          if (u.includes("/generation?id=gen-503-zero")) {
            return new Response(JSON.stringify({ data: { total_cost: 0.0044 } }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          }
          const raw = typeof init?.body === "string" ? init.body : "";
          if (raw.includes("gen-429-only")) {
            return new Response(JSON.stringify({ id: "gen-429-only", error: { message: "429" } }), {
              status: 429,
              headers: { "content-type": "application/json" },
            });
          }
          return new Response(
            JSON.stringify({
              id: "gen-503-zero",
              error: { message: "503" },
              usage: { cost: 0 },
            }),
            { status: 503, headers: { "content-type": "application/json" } },
          );
        };
        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:or-gen429-503zero");
          yield* ledger.allowThread(threadId, "unusual");

          const r429 = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 100,
              messages: [{ role: "user", content: "gen-429-only" }],
            }),
          });
          expect(r429.status).toBe(429);

          const r503 = yield* channel.executeChatCompletion({
            threadId,
            rootThreadId: threadId,
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-chat-v3.1",
              max_tokens: 100,
              messages: [{ role: "user", content: "gen-503-zero" }],
            }),
          });
          expect(r503.status).toBe(503);

          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          expect(
            snap.charges.some((c) => c.confirmed && Math.abs(c.spentUsd - 0.0077) < 1e-6),
          ).toBe(true);
          expect(
            snap.charges.some((c) => c.confirmed && Math.abs(c.spentUsd - 0.0044) < 1e-6),
          ).toBe(true);
        }).pipe(
          Effect.provide(
            makeTempoTestLayer({
              openRouterKey: "sk-or-test",
              baseFetch: gen429Fetch,
              monthlySpendAllowanceUsd: 2,
            }),
          ),
        );
      }),
  );

  it.live(
    "preserves withdrawal timestamp, txHash, and verified settlement evidence across undecodable receipts and failed ledger writes",
    () =>
      Effect.promise(async () => {
        const channelId =
          "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" as Hex;
        const txHash = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" as Hex;
        const channelClosedEvent = parseAbiItem(
          "event ChannelClosed(bytes32 indexed channelId, address indexed payer, address indexed payee, uint96 settledToPayee, uint96 refundedToPayer)",
        );
        const validTopics = encodeEventTopics({
          abi: [channelClosedEvent],
          eventName: "ChannelClosed",
          args: { channelId, payer: PAYER.address, payee: PAYEE.address },
        });
        const validData = encodeAbiParameters(
          [{ type: "uint96" }, { type: "uint96" }],
          [1_000n, 41_000n],
        );

        let receiptLogs: ReadonlyArray<Record<string, unknown>> = [];
        let rpcDown = false;
        const fakeRpcFetch: typeof fetch = async (_input, init) => {
          if (rpcDown) {
            return new Response("rpc down", { status: 503 });
          }
          const req = JSON.parse(String(init?.body ?? "{}")) as {
            readonly id?: number;
            readonly method: string;
            readonly params?: ReadonlyArray<unknown>;
          };
          const ok = (result: unknown) =>
            new Response(JSON.stringify({ jsonrpc: "2.0", id: req.id ?? 1, result }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          if (req.method === "eth_chainId") return ok(`0x${CHAIN_ID.toString(16)}`);
          if (req.method === "eth_blockNumber") return ok("0x10");
          if (req.method === "eth_getTransactionCount") return ok("0x0");
          if (req.method === "eth_estimateGas") return ok("0x5208");
          if (req.method === "eth_gasPrice" || req.method === "eth_maxPriorityFeePerGas") {
            return ok("0x1");
          }
          if (req.method === "eth_getBlockByNumber") {
            return ok({
              number: "0x10",
              hash: zeroHash,
              parentHash: zeroHash,
              timestamp: "0x67000000",
              baseFeePerGas: "0x1",
              gasLimit: "0x1000000",
              gasUsed: "0x0",
              transactions: [],
            });
          }
          if (req.method === "eth_call") {
            const call = (req.params?.[0] ?? {}) as { readonly data?: Hex };
            const fn = decodeFunctionData({ abi: ESCROW_ABI, data: call.data ?? "0x" });
            if (fn.functionName === "getChannelState") {
              return ok(
                encodeFunctionResult({
                  abi: ESCROW_ABI,
                  functionName: "getChannelState",
                  result: {
                    deposit: 42_000n,
                    settled: 0n,
                    closeRequestedAt: 100,
                  },
                }),
              );
            }
            if (fn.functionName === "CLOSE_GRACE_PERIOD") {
              return ok(
                encodeFunctionResult({
                  abi: ESCROW_ABI,
                  functionName: "CLOSE_GRACE_PERIOD",
                  result: 900n,
                }),
              );
            }
          }
          if (req.method === "eth_sendRawTransaction") return ok(txHash);
          if (req.method === "eth_getTransactionReceipt") {
            return ok({
              blockHash: zeroHash,
              blockNumber: "0x10",
              contractAddress: null,
              cumulativeGasUsed: "0x5208",
              effectiveGasPrice: "0x1",
              from: PAYER.address,
              gasUsed: "0x5208",
              logs: receiptLogs,
              logsBloom: `0x${"0".repeat(512)}`,
              status: "0x1",
              to: ESCROW,
              transactionHash: txHash,
              transactionIndex: "0x0",
              type: "0x2",
            });
          }
          if (req.method === "eth_getLogs") return ok([]);
          return ok(null);
        };

        const client = createClient({
          chain: Chain.testnet,
          transport: http("http://mock-rpc.local", { fetchFn: fakeRpcFetch }),
        });
        const descriptor = {
          payer: PAYER.address,
          payee: PAYEE.address,
          token: TOKEN,
          salt: zeroHash,
          expiringNonceHash: zeroHash,
          authorizedSigner: PAYER.address,
        };
        const memStore = new Map<string, unknown>();
        const channelStore = {
          get: async (k: string) => memStore.get(k) ?? null,
          set: async (k: string, v: unknown) => {
            memStore.set(k, v);
          },
          delete: async (k: string) => {
            memStore.delete(k);
          },
          update: async () => null,
        } as never;

        // 1. Mined withdrawal receipt with undecodable/empty logs MUST retain both withdrawnAtMs and withdrawTxHash.
        const savedRecords: Array<RecoveryRecord> = [];
        const failFetch: typeof fetch = async () => new Response("gateway down", { status: 503 });
        const res1 = await closeTempoChannel({
          fetchFn: failFetch,
          channelId,
          descriptor,
          cumulativeAmount: 42_000n,
          chatUrl: "http://mock-gw.local/v1/chat/completions",
          chainId: CHAIN_ID,
          storeNamespace: "ns:withdraw-evidence",
          signerAddress: PAYER.address,
          account: PAYER,
          client,
          chain: Chain.testnet,
          channelStore,
          opened: true,
          createdAtMs: 1_000,
          failedAttempts: 3,
          nowMs: async () => 2_000_000_000,
          attachChannelTxUrl: async () => undefined,
          persistOpeningRecord: async (rec) => {
            savedRecords.push(rec);
          },
          cleanupClosedChannel: async () => undefined,
          notifyChanged: async () => undefined,
        });
        expect(res1.closed).toBe(false);
        const rec1 = savedRecords.at(-1);
        expect(rec1?.withdrawnAtMs).toBe(2_000_000_000);
        expect(rec1?.withdrawTxHash).toBe(txHash);

        // 2. Valid ChannelClosed log + failed ledger attachment MUST persist verifiedSettledMicro & reconcile on retry even when RPC is down.
        receiptLogs = [
          {
            address: ESCROW,
            blockHash: zeroHash,
            blockNumber: "0x10",
            data: validData,
            logIndex: "0x0",
            removed: false,
            topics: validTopics,
            transactionHash: txHash,
            transactionIndex: "0x0",
          },
        ];
        savedRecords.length = 0;
        const res2 = await closeTempoChannel({
          fetchFn: failFetch,
          channelId,
          descriptor,
          cumulativeAmount: 42_000n,
          chatUrl: "http://mock-gw.local/v1/chat/completions",
          chainId: CHAIN_ID,
          storeNamespace: "ns:withdraw-evidence",
          signerAddress: PAYER.address,
          account: PAYER,
          client,
          chain: Chain.testnet,
          channelStore,
          opened: true,
          createdAtMs: 1_000,
          failedAttempts: 3,
          nowMs: async () => 2_000_000_000,
          attachChannelTxUrl: async () => {
            throw new Error("sqlite busy");
          },
          persistOpeningRecord: async (rec) => {
            savedRecords.push(rec);
          },
          cleanupClosedChannel: async () => undefined,
          notifyChanged: async () => undefined,
        });
        expect(res2.closed).toBe(false);
        const rec2 = savedRecords.at(-1);
        expect(rec2?.verifiedSettledMicro).toBe(1_000);
        expect(rec2?.verifiedTxUrl).toContain(txHash);

        // Retry with RPC completely down: MUST finalize directly from persisted verifiedSettledMicro = 1_000 confirmed!
        rpcDown = true;
        let attached: {
          readonly spent: number | undefined;
          readonly confirmed: boolean;
          readonly url: string | undefined;
        } | null = null;
        const res3 = await closeTempoChannel({
          fetchFn: failFetch,
          channelId,
          descriptor,
          cumulativeAmount: 42_000n,
          chatUrl: "http://mock-gw.local/v1/chat/completions",
          chainId: CHAIN_ID,
          storeNamespace: "ns:withdraw-evidence",
          signerAddress: PAYER.address,
          account: PAYER,
          client,
          chain: Chain.testnet,
          channelStore,
          opened: true,
          createdAtMs: 1_000,
          failedAttempts: 4,
          ...(rec2?.verifiedSettledMicro !== undefined
            ? { verifiedSettledMicro: rec2.verifiedSettledMicro }
            : {}),
          ...(rec2?.verifiedTxUrl ? { verifiedTxUrl: rec2.verifiedTxUrl } : {}),
          nowMs: async () => 2_000_000_000,
          attachChannelTxUrl: async (_id, url, spent, confirmed) => {
            attached = { spent, confirmed, url };
          },
          persistOpeningRecord: async () => undefined,
          cleanupClosedChannel: async () => undefined,
          notifyChanged: async () => undefined,
        });
        expect(res3.closed).toBe(true);
        expect(attached).toEqual({
          spent: 1_000,
          confirmed: true,
          url: rec2?.verifiedTxUrl,
        });

        // 3. If pre-submission persistence fails, withdraw transaction MUST NOT be submitted on-chain!
        rpcDown = false;
        let sendRawTxCalled = false;
        const strictClient = createClient({
          chain: Chain.testnet,
          transport: http("http://mock-rpc.local", {
            fetchFn: async (input, init) => {
              const req = JSON.parse(String(init?.body ?? "{}")) as { readonly method?: string };
              if (req.method === "eth_sendRawTransaction") {
                sendRawTxCalled = true;
              }
              return fakeRpcFetch(input, init);
            },
          }),
        });
        const res4 = await closeTempoChannel({
          fetchFn: failFetch,
          channelId,
          descriptor,
          cumulativeAmount: 42_000n,
          chatUrl: "http://mock-gw.local/v1/chat/completions",
          chainId: CHAIN_ID,
          storeNamespace: "ns:withdraw-strict",
          signerAddress: PAYER.address,
          account: PAYER,
          client: strictClient,
          chain: Chain.testnet,
          channelStore,
          opened: true,
          createdAtMs: 1_000,
          failedAttempts: 3,
          nowMs: async () => 2_000_000_000,
          attachChannelTxUrl: async () => undefined,
          persistOpeningRecord: async () => {
            throw new Error("sqlite read-only");
          },
          cleanupClosedChannel: async () => undefined,
          notifyChanged: async () => undefined,
        });
        expect(res4.closed).toBe(false);
        expect(sendRawTxCalled).toBe(false);
      }),
  );

  it.live(
    "closes OUSD channels cooperatively on multi-currency 402 challenges and passes OUSD feeToken on mainnet payer exit",
    () =>
      Effect.promise(async () => {
        const mainnetId = Chain.mainnet.id;
        const ousdAddr = "0x20c0000000000000000000006a37DA5C996874BE" as Address;
        const usdceAddr = "0x20c000000000000000000000b9537d11c60e8b50" as Address;
        const payee = "0x323075C60574080466691d9FE155e1bB80622f65" as Address;
        const operator = "0x515D66247528710Bd536FD46082e74C2C416E647" as Address;
        const descriptor = {
          payer: PAYER.address,
          payee,
          operator,
          token: ousdAddr,
          authorizedSigner: PAYER.address,
          salt: zeroHash,
          expiringNonceHash: zeroHash,
        };
        const channelId = Session.Precompile.Channel.computeId({
          ...descriptor,
          chainId: mainnetId,
          escrow: ESCROW,
        });
        const closeTxHash = `0x${"7".repeat(64)}` as Hex;
        const makeChallenge = (id: string, currency: Address) => {
          const req = Buffer.from(
            JSON.stringify({
              amount: "1",
              currency,
              methodDetails: {
                chainId: mainnetId,
                escrowContract: ESCROW,
                feeToken: usdceAddr,
                operator,
                sessionProtocol: "v2",
              },
              recipient: payee,
              suggestedDeposit: "250000",
              unitType: "request",
            }),
          ).toString("base64url");
          return `Payment id="${id}", realm="api.inference.boundless.network", method="tempo", intent="session", request="${req}"`;
        };
        const multiHeader = [
          makeChallenge("ch-usdce", usdceAddr),
          makeChallenge("ch-ousd", ousdAddr),
        ].join(", ");

        let seenCloseAuth = false;
        const multiFetch: typeof fetch = async (_url, init) => {
          const auth = new Headers(init?.headers).get("authorization");
          if (!auth) {
            return new Response("payment required", {
              status: 402,
              headers: { "www-authenticate": multiHeader },
            });
          }
          seenCloseAuth = true;
          const receiptHeader = Buffer.from(
            JSON.stringify({
              method: "tempo",
              reference: channelId,
              timestamp: "2026-12-29T00:00:00.000Z",
              channelId,
              txHash: closeTxHash,
              spent: "8997",
              status: "success",
            }),
          ).toString("base64url");
          return new Response("", {
            status: 200,
            headers: { "payment-receipt": receiptHeader },
          });
        };

        const memStore = new Map<string, unknown>();
        const channelStore = {
          get: async (k: string) => memStore.get(k) ?? null,
          set: async (k: string, v: unknown) => {
            memStore.set(k, v);
          },
          delete: async (k: string) => {
            memStore.delete(k);
          },
          update: async () => null,
        } as never;

        let attached: { readonly spent: number | undefined; readonly confirmed: boolean } | null =
          null;
        const mainnetClient = createClient({
          chain: Chain.mainnet,
          transport: http("http://mock-rpc.local", {
            fetchFn: async () =>
              new Response(JSON.stringify({ jsonrpc: "2.0", id: 1, result: "0x0" }), {
                headers: { "content-type": "application/json" },
              }),
          }),
        });
        const coopRes = await closeTempoChannel({
          fetchFn: multiFetch,
          channelId,
          descriptor,
          cumulativeAmount: 8_997n,
          chatUrl: "https://api.inference.boundless.network/mpp/v1/chat/completions",
          chainId: mainnetId,
          storeNamespace: "ns:multi-currency-close",
          signerAddress: PAYER.address,
          account: PAYER,
          client: mainnetClient,
          chain: Chain.mainnet,
          channelStore,
          opened: true,
          createdAtMs: 1_000,
          failedAttempts: 0,
          nowMs: async () => 2_000,
          attachChannelTxUrl: async (_id, _url, spent, confirmed) => {
            attached = { spent, confirmed };
          },
          persistOpeningRecord: async () => undefined,
          cleanupClosedChannel: async () => undefined,
          notifyChanged: async () => undefined,
        });
        expect(seenCloseAuth).toBe(true);
        expect(coopRes.closed).toBe(true);
        expect(attached).toEqual({ spent: 8_997, confirmed: true });

        // When cooperative close is down on mainnet, unilateral requestClose MUST pass OUSD feeToken.
        const seenFeeTokens: Array<unknown> = [];
        const exitClient = createClient({
          chain: Chain.mainnet,
          transport: http("http://mock-rpc.local", {
            fetchFn: async (_input, init) => {
              const req = JSON.parse(String(init?.body ?? "{}")) as {
                readonly id?: unknown;
                readonly method?: string;
                readonly params?: ReadonlyArray<Record<string, unknown>>;
              };
              const ok = (result: unknown) =>
                new Response(JSON.stringify({ jsonrpc: "2.0", id: req.id ?? 1, result }), {
                  headers: { "content-type": "application/json" },
                });
              if (req.method === "eth_chainId") return ok(`0x${mainnetId.toString(16)}`);
              if (req.method === "eth_call") {
                const encoded = encodeAbiParameters(
                  [{ type: "uint96" }, { type: "uint96" }, { type: "uint64" }],
                  [0n, 250_000n, 0n],
                );
                return ok(encoded);
              }
              if (req.method === "eth_fillTransaction" || req.method === "eth_estimateGas") {
                seenFeeTokens.push(req.params?.[0]?.feeToken);
                return new Response(
                  JSON.stringify({
                    jsonrpc: "2.0",
                    id: req.id ?? 1,
                    error: { code: -32000, message: "stop-after-inspect" },
                  }),
                  { headers: { "content-type": "application/json" } },
                );
              }
              return ok("0x1");
            },
          }),
        });
        await closeTempoChannel({
          fetchFn: async () => new Response("down", { status: 503 }),
          channelId,
          descriptor,
          cumulativeAmount: 8_997n,
          chatUrl: "https://api.inference.boundless.network/mpp/v1/chat/completions",
          chainId: mainnetId,
          storeNamespace: "ns:mainnet-payer-exit",
          signerAddress: PAYER.address,
          account: PAYER,
          client: exitClient,
          chain: Chain.mainnet,
          channelStore,
          opened: true,
          createdAtMs: 1_000,
          failedAttempts: 3,
          nowMs: async () => 2_000,
          attachChannelTxUrl: async () => undefined,
          persistOpeningRecord: async () => undefined,
          cleanupClosedChannel: async () => undefined,
          notifyChanged: async () => undefined,
        });
        expect(seenFeeTokens.length).toBeGreaterThan(0);
        expect(
          seenFeeTokens.every((t) => String(t ?? "").toLowerCase() === ousdAddr.toLowerCase()),
        ).toBe(true);
      }),
  );

  it.live(
    "spills slow parallel headers onto concurrent lanes so fast siblings never stall behind slow calls",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.01",
            unitType: "request",
            streamCostMicro: 10_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            let markSlowHit!: () => void;
            const slowHit = new Promise<void>((resolve) => {
              markSlowHit = resolve;
            });
            let releaseSlow!: () => void;
            const slowGate = new Promise<void>((resolve) => {
              releaseSlow = resolve;
            });
            const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
              onSlowChatPost: (body) =>
                body.includes("slow-lane-0")
                  ? (async () => {
                      markSlowHit();
                      await slowGate;
                    })()
                  : undefined,
            });
            const layer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              baseFetch: gatedFetch,
              monthlySpendAllowanceUsd: 5,
              laneSpilloverWaitMs: 30,
            });
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const threadId = ThreadId.make("thread:spillover-lanes");
              yield* ledger.allowThread(threadId, "unusual");

              // Hold a slow header on Lane 0; a fast sibling MUST spill to Lane 1 and complete BEFORE Lane 0 is released!
              const slowFiber = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "slow-lane-0",
                }),
              );
              yield* Effect.promise(() => slowHit);

              const fastRes = yield* channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: "fast-sibling",
              });
              expect(fastRes.text).toBe("ok");

              releaseSlow();
              const slowRes = yield* Fiber.join(slowFiber);
              expect(slowRes.text).toBe("ok");
              expect(sim.stats().opens).toBe(2);

              yield* channel.settleAll();
              expect(sim.stats().openChannels).toBe(0);
              const snap = yield* ledger.snapshot({ rootThreadId: threadId });
              expect(snap.budgets[0]?.spentUsd).toBeCloseTo(0.02, 6);
            }).pipe(Effect.provide(layer));
          }),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "finalizes persisted verifiedSettledMicro during recovery even when wallet signer is disconnected and handles fast-opener gate races",
    () =>
      Effect.gen(function* () {
        const layer = makeTempoTestLayer({
          // No gatewayUrl / no signer configured -> simulates revoked key / disconnected wallet!
          monthlySpendAllowanceUsd: 5,
        });
        yield* Effect.gen(function* () {
          const ledger = yield* SpendLedger.SpendLedger;
          const channel = yield* TempoChannel.TempoChannel;
          const threadId = ThreadId.make("thread:signer-free-recovery");
          const channelId =
            "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" as Hex;

          yield* ledger.reserve({
            rootThreadId: threadId,
            threadId,
            chargeId: "tempo:verified-offline",
            source: "tempo",
            label: "DeepSeek",
            amountMicro: 42_000,
          });
          yield* ledger.attachChargeExternalId("tempo:verified-offline", channelId);
          yield* ledger.channelStore.set(
            `opening:${channelId}`,
            JSON.stringify({
              channelId,
              cumulativeAmount: "42000",
              chatUrl: "http://offline.local/v1/chat/completions",
              chainId: CHAIN_ID,
              storeNamespace: "ns:verified-offline",
              signerAddress: PAYER.address,
              opened: true,
              createdAtMs: 1_000,
              verifiedSettledMicro: 7_500,
              verifiedTxUrl: "https://explore.testnet.tempo.xyz/tx/0xverified",
              failedAttempts: 3,
            } satisfies RecoveryRecord),
          );

          yield* channel.recoverOrphanedChannels();
          const snap = yield* ledger.snapshot({ rootThreadId: threadId });
          const row = snap.charges.find((c) => c.id === "tempo:verified-offline");
          expect(row?.spentUsd).toBeCloseTo(0.0075, 6);
          expect(row?.confirmed).toBe(true);
          expect(row?.url).toBe("https://explore.testnet.tempo.xyz/tx/0xverified");
          expect(yield* ledger.channelStore.get(`opening:${channelId}`)).toBeNull();
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "handles 12 concurrent calls racing a fast cold channel open on one lane without throwing",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.01",
            unitType: "request",
            streamCostMicro: 10_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const layer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              monthlySpendAllowanceUsd: 5,
              laneSpilloverWaitMs: 0,
            });
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const threadId = ThreadId.make("thread:fast-open-gate-race");
              yield* ledger.allowThread(threadId, "unusual");

              // With laneSpilloverWaitMs: 0 and 12 concurrent cold callers, 4 lanes open in parallel
              // and the remaining 8 race directly through waitForInitialOpen on fast openers.
              const results = yield* Effect.forEach(
                Array.from({ length: 12 }, (_, idx) => idx),
                (idx) =>
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: `fast-race-${idx}`,
                  }),
                { concurrency: 12 },
              );
              expect(results).toHaveLength(12);
              expect(results.every((r) => r.text === "ok")).toBe(true);
              yield* channel.settleAll();
              expect(sim.stats().openChannels).toBe(0);
            }).pipe(Effect.provide(layer));
          }),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "gates spillover until TIP-1011 key registration, reserves gross key deposits atomically, and avoids unnecessary passkey reauthorization",
    () =>
      Effect.gen(function* () {
        const accessKeyPk =
          "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a" as Hex;
        const accessKeyAccount = privateKeyToAccount(accessKeyPk);
        const signedAuth = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: accessKeyAccount.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 600_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          const yParity = v >= 27 ? v - 27 : v;
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, { signature: { type: "secp256k1", r, s, yParity } }),
          );
        });
        // 1. Fresh unregistered scoped key + slow open: siblings MUST NOT spill before Lane 0 registers (zero KeyAlreadyExists).
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: accessKeyAccount.address,
                rootAccount: PAYER.address,
                limitMicro: 600_000n,
                initiallyRegistered: false,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              let markSlowOpen!: () => void;
              const slowOpenHit = new Promise<void>((resolve) => {
                markSlowOpen = resolve;
              });
              let releaseSlowOpen!: () => void;
              const slowOpenGate = new Promise<void>((resolve) => {
                releaseSlowOpen = resolve;
              });
              let heldOnce = false;
              const slowOpenFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                onSlowChatPost: () => {
                  if (heldOnce) return undefined;
                  heldOnce = true;
                  return (async () => {
                    markSlowOpen();
                    await slowOpenGate;
                  })();
                },
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: slowOpenFetch,
                monthlySpendAllowanceUsd: 5,
                laneSpilloverWaitMs: 25,
                scopedKeyConfig: {
                  payerKey: accessKeyPk,
                  rootAccount: PAYER.address,
                  authorization: signedAuth,
                  limitMicro: 600_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:scoped-key-fresh-batch");
                yield* ledger.allowThread(threadId, "unusual");

                const batchFiber = yield* Effect.forkChild(
                  Effect.forEach(
                    [1, 2, 3],
                    (idx) =>
                      channel.runModelCall({
                        threadId,
                        rootThreadId: threadId,
                        model: "deepseek/deepseek-chat-v3.1",
                        prompt: `fresh-scoped-${idx}`,
                      }),
                    { concurrency: 3 },
                  ),
                );
                yield* Effect.promise(() => slowOpenHit);
                releaseSlowOpen();
                const results = yield* Fiber.join(batchFiber);
                expect(results).toHaveLength(3);
                expect(results.every((r) => r.text === "ok")).toBe(true);

                // 2. With 600k limit & registered key, 4 parallel calls MUST NOT trigger SpendingLimitExceeded!
                const fourResults = yield* Effect.forEach(
                  [1, 2, 3, 4],
                  (idx) =>
                    channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `tight-limit-${idx}`,
                    }),
                  { concurrency: 4 },
                );
                expect(fourResults).toHaveLength(4);
                expect(fourResults.every((r) => r.text === "ok")).toBe(true);

                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // 3. Tight key limit (275k) with 250k already deposited on Lane 0 (220k free): 3rd parallel call MUST reuse Lane 0 with zero refresh_key!
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.015",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 15_000n,
              scopedKey: {
                accessKey: accessKeyAccount.address,
                rootAccount: PAYER.address,
                limitMicro: 275_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              let markSlow2!: () => void;
              const slow2Hit = new Promise<void>((resolve) => {
                markSlow2 = resolve;
              });
              let releaseSlow2!: () => void;
              const slow2Gate = new Promise<void>((resolve) => {
                releaseSlow2 = resolve;
              });
              const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                onSlowChatPost: (body) =>
                  body.includes("slow-funded-2")
                    ? (async () => {
                        markSlow2();
                        await slow2Gate;
                      })()
                    : undefined,
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: gatedFetch,
                monthlySpendAllowanceUsd: 5,
                laneSpilloverWaitMs: 25,
                scopedKeyConfig: {
                  payerKey: accessKeyPk,
                  rootAccount: PAYER.address,
                  limitMicro: 275_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:tight-funded-reuse");
                yield* ledger.allowThread(threadId, "unusual");

                const shortfalls: Array<string> = [];
                const sfFiber = yield* Effect.forkChild(
                  Stream.runForEach(ledger.shortfalls, (sf) =>
                    Effect.sync(() => {
                      shortfalls.push(sf.kind);
                    }),
                  ),
                );

                // First call deposits 250k on Lane 0 (25k left on key, 235k free on Lane 0).
                const first = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "funded-1",
                });
                expect(first.text).toBe("ok");

                // Second call holds Lane 0 briefly while third arrives in parallel: third MUST wait & reuse Lane 0 with zero refresh_key!
                const f2 = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "slow-funded-2",
                  }),
                );
                yield* Effect.promise(() => slow2Hit);
                const f3 = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "funded-3",
                  }),
                );
                releaseSlow2();
                const [r2, r3] = yield* Effect.all([Fiber.join(f2), Fiber.join(f3)]);
                expect(r2.text).toBe("ok");
                expect(r3.text).toBe("ok");
                expect(shortfalls).toEqual([]);
                expect(sim.stats().opens).toBe(1);

                yield* Fiber.interrupt(sfFiber);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "avoids head-of-line blocking when all 4 lanes are busy and evicts closed lanes so subsequent fast batches use 1 channel",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.01",
            unitType: "request",
            omitSuggestedDeposit: true,
            streamCostMicro: 10_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            const hits = new Map<string, () => void>();
            const hitPromises = new Map<string, Promise<void>>();
            const releases = new Map<string, () => void>();
            const gates = new Map<string, Promise<void>>();
            for (const tag of ["lane-a", "lane-b", "lane-c", "lane-d"]) {
              hitPromises.set(
                tag,
                new Promise<void>((resolve) => {
                  hits.set(tag, resolve);
                }),
              );
              gates.set(
                tag,
                new Promise<void>((resolve) => {
                  releases.set(tag, resolve);
                }),
              );
            }
            const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
              onSlowChatPost: (body) => {
                for (const tag of ["lane-a", "lane-b", "lane-c", "lane-d"]) {
                  if (body.includes(tag)) {
                    return (async () => {
                      hits.get(tag)?.();
                      await gates.get(tag);
                    })();
                  }
                }
                return undefined;
              },
            });
            const layer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              baseFetch: gatedFetch,
              monthlySpendAllowanceUsd: 10,
              laneSpilloverWaitMs: 250,
            });
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const threadId = ThreadId.make("thread:hol-and-eviction");
              yield* ledger.allowThread(threadId, "unusual");

              // Fill all 4 lanes concurrently.
              const fA = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "lane-a",
                }),
              );
              const fB = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "lane-b",
                }),
              );
              const fC = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "lane-c",
                }),
              );
              const fD = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "lane-d",
                }),
              );
              yield* Effect.forEach(
                ["lane-a", "lane-b", "lane-c", "lane-d"],
                (tag) => Effect.promise(() => hitPromises.get(tag)!),
                { concurrency: "unbounded" },
              );

              // Launch 5th call while all 4 lanes are held; release ONLY lane-b -> 5th call MUST complete BEFORE lane-a/c/d release!
              const f5 = yield* Effect.forkChild(
                channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "fifth-fast",
                }),
              );
              releases.get("lane-b")?.();
              const [rB, r5] = yield* Effect.all([Fiber.join(fB), Fiber.join(f5)]);
              expect(rB.text).toBe("ok");
              expect(r5.text).toBe("ok");

              releases.get("lane-a")?.();
              releases.get("lane-c")?.();
              releases.get("lane-d")?.();
              yield* Effect.all([Fiber.join(fA), Fiber.join(fC), Fiber.join(fD)]);

              // Close all 4 lanes -> evicted from pool. Subsequent fast 6-call batch MUST open ONLY 1 channel!
              yield* channel.settleAll();
              const opensBeforeFastBatch = sim.stats().opens;
              const fastBatch = yield* Effect.forEach(
                [0, 1, 2, 3, 4, 5],
                (i) =>
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: `post-close-fast-${i}`,
                  }),
                { concurrency: 6 },
              );
              expect(fastBatch).toHaveLength(6);
              expect(sim.stats().opens - opensBeforeFastBatch).toBe(1);

              yield* channel.settleAll();
              expect(sim.stats().openChannels).toBe(0);
            }).pipe(Effect.provide(layer));
          }),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "serializes fresh shared-signer registration across 3 parallel distinct root threads",
    () =>
      Effect.gen(function* () {
        const pk1 = "0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a6" as Hex;
        const ak1 = privateKeyToAccount(pk1);
        const auth1 = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: ak1.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 900_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: ak1.address,
                rootAccount: PAYER.address,
                limitMicro: 900_000n,
                initiallyRegistered: false,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                laneSpilloverWaitMs: 25,
                scopedKeyConfig: {
                  payerKey: pk1,
                  rootAccount: PAYER.address,
                  authorization: auth1,
                  limitMicro: 900_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threads = [
                  ThreadId.make("thread:shared-reg-1"),
                  ThreadId.make("thread:shared-reg-2"),
                  ThreadId.make("thread:shared-reg-3"),
                ];
                for (const t of threads) {
                  yield* ledger.allowThread(t, "unusual");
                }
                const results = yield* Effect.forEach(
                  threads,
                  (t, idx) =>
                    channel.runModelCall({
                      threadId: t,
                      rootThreadId: t,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `root-reg-${idx}`,
                    }),
                  { concurrency: 3 },
                );
                expect(results).toHaveLength(3);
                expect(results.every((r) => r.text === "ok")).toBe(true);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "waits for a busy funded lane instead of claiming a drained idle lane and triggering refresh_key",
    () =>
      Effect.gen(function* () {
        const pk2 = "0x47e179ec197488593b187f80a00eb0da91f1b9d0b13f8733639f19c30a34926a" as Hex;
        const ak2 = privateKeyToAccount(pk2);
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.015",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 15_000n,
              priceByPrompt: (body) =>
                body.includes("drain-lane-1")
                  ? { amountUsd: "0.06", costMicro: 60_000n }
                  : { amountUsd: "0.015", costMicro: 15_000n },
              scopedKey: {
                accessKey: ak2.address,
                rootAccount: PAYER.address,
                limitMicro: 340_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              let markHold0!: () => void;
              const hold0Hit = new Promise<void>((resolve) => {
                markHold0 = resolve;
              });
              let releaseHold0!: () => void;
              const hold0Gate = new Promise<void>((resolve) => {
                releaseHold0 = resolve;
              });
              let markHold0Second!: () => void;
              const hold0SecondHit = new Promise<void>((resolve) => {
                markHold0Second = resolve;
              });
              let releaseHold0Second!: () => void;
              const hold0SecondGate = new Promise<void>((resolve) => {
                releaseHold0Second = resolve;
              });
              const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                onSlowChatPost: (body) => {
                  if (body.includes("hold-lane-0-initial")) {
                    return (async () => {
                      markHold0();
                      await hold0Gate;
                    })();
                  }
                  if (body.includes("hold-lane-0-busy")) {
                    return (async () => {
                      markHold0Second();
                      await hold0SecondGate;
                    })();
                  }
                  return undefined;
                },
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: gatedFetch,
                monthlySpendAllowanceUsd: 10,
                laneSpilloverWaitMs: 30,
                scopedKeyConfig: {
                  payerKey: pk2,
                  rootAccount: PAYER.address,
                  limitMicro: 340_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:drained-idle-vs-funded-busy");
                yield* ledger.allowThread(threadId, "unusual");

                const shortfalls: Array<string> = [];
                const sfFiber = yield* Effect.forkChild(
                  Stream.runForEach(ledger.shortfalls, (sf) =>
                    Effect.sync(() => {
                      shortfalls.push(sf.kind);
                    }),
                  ),
                );

                // Open Lane 0 (250k deposit, leaving 90k on key -> 70k after 20k fee headroom).
                const f0 = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "hold-lane-0-initial",
                  }),
                );
                yield* Effect.raceFirst(
                  Effect.promise(() => hold0Hit),
                  Fiber.join(f0).pipe(Effect.asVoid),
                );

                // Spill to Lane 1 (70k deposit, spending 60k -> Lane 1 left with 10k free; key left with 20k -> 0 available!).
                const drain1 = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "drain-lane-1",
                });
                expect(drain1.text).toBe("ok");
                releaseHold0();
                expect((yield* Fiber.join(f0)).text).toBe("ok");

                // Hold Lane 0 busy, then send a 15k call: MUST wait for Lane 0 instead of claiming drained Lane 1 & prompting refresh_key!
                const fBusy0 = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "hold-lane-0-busy",
                  }),
                );
                yield* Effect.raceFirst(
                  Effect.promise(() => hold0SecondHit),
                  Fiber.join(fBusy0).pipe(Effect.asVoid),
                );
                const fWaiter = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "needs-funded-lane-0",
                  }),
                );
                releaseHold0Second();
                const [rBusy0, rWaiter] = yield* Effect.all([
                  Fiber.join(fBusy0),
                  Fiber.join(fWaiter),
                ]);
                expect(rBusy0.text).toBe("ok");
                expect(rWaiter.text).toBe("ok");
                expect(shortfalls).toEqual([]);

                yield* Fiber.interrupt(sfFiber);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "reserves parallel top-ups atomically across drained lanes under a tight key limit without SpendingLimitExceeded",
    () =>
      Effect.gen(function* () {
        const pk3 = "0x8b3a350cf5c34c9194ca85829a2df0ec3153be0318b5e2d3348e872092edffba" as Hex;
        const ak3 = privateKeyToAccount(pk3);
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.015",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 15_000n,
              priceByPrompt: (body) =>
                body.includes("drain-240k")
                  ? { amountUsd: "0.24", costMicro: 240_000n }
                  : { amountUsd: "0.015", costMicro: 15_000n },
              scopedKey: {
                accessKey: ak3.address,
                rootAccount: PAYER.address,
                limitMicro: 560_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              let markHoldA!: () => void;
              const holdAHit = new Promise<void>((resolve) => {
                markHoldA = resolve;
              });
              let releaseHoldA!: () => void;
              const holdAGate = new Promise<void>((resolve) => {
                releaseHoldA = resolve;
              });
              const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                onSlowChatPost: (body) =>
                  body.includes("drain-240k-lane-0")
                    ? (async () => {
                        markHoldA();
                        await holdAGate;
                      })()
                    : undefined,
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: gatedFetch,
                monthlySpendAllowanceUsd: 10,
                laneSpilloverWaitMs: 30,
                scopedKeyConfig: {
                  payerKey: pk3,
                  rootAccount: PAYER.address,
                  limitMicro: 560_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:parallel-topup-reservation");
                yield* ledger.allowThread(threadId, "unusual");

                // Drain Lane 0 (250k deposit, 240k spent -> 10k free) and Lane 1 (250k deposit, 240k spent -> 10k free).
                // Key has 60k left (40k after 20k fee headroom).
                const fA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-240k-lane-0",
                  }),
                );
                yield* Effect.raceFirst(
                  Effect.promise(() => holdAHit),
                  Fiber.join(fA).pipe(Effect.asVoid),
                );
                const rB = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "drain-240k-lane-1",
                });
                expect(rB.text).toBe("ok");
                releaseHoldA();
                expect((yield* Fiber.join(fA)).text).toBe("ok");

                // Two parallel 15k calls on the 2 drained lanes MUST coordinate top-up reservation with zero 502/SpendingLimitExceeded!
                const pair = yield* Effect.forEach(
                  [1, 2],
                  (idx) =>
                    channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `parallel-topup-${idx}`,
                    }),
                  { concurrency: 2 },
                );
                expect(pair).toHaveLength(2);
                expect(pair.every((r) => r.text === "ok")).toBe(true);

                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "cleans up lane, reservation, and registration gate when cancelled during an in-flight key-status RPC read",
    () =>
      Effect.gen(function* () {
        const pk = "0x92db14e403b83dfe3df233f83dfa3a0d7096f21ca9b0d6d6b8d88b2b4ec1564e" as Hex;
        const ak = privateKeyToAccount(pk);
        const authorization = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: ak.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 1_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let getKeyCount = 0;
        let markBlocked!: () => void;
        const blocked = new Promise<void>((resolve) => {
          markBlocked = resolve;
        });
        let releaseBlocked!: () => void;
        const gate = new Promise<void>((resolve) => {
          releaseBlocked = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 1_000_000n,
                initiallyRegistered: false,
              },
              onRpcBefore: async (_method, fnName) => {
                if (fnName === "getKey" && ++getKeyCount === 2) {
                  markBlocked();
                  await gate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  authorization,
                  limitMicro: 1_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:cancel-status-a");
                const threadB = ThreadId.make("thread:cancel-status-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                const ac = makeTestAbortController();
                const cancelledFiber = yield* Effect.forkChild(
                  Effect.result(
                    channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "cancel-during-getKey",
                      signal: ac.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => blocked);
                ac.abort();
                releaseBlocked();
                const cancelledRes = yield* Fiber.join(cancelledFiber);
                expect(cancelledRes._tag).toBe("Failure");

                // Both the same thread and another root sharing the fresh key must succeed immediately.
                const [nextA, nextB] = yield* Effect.forEach(
                  [threadA, threadB],
                  (tid) =>
                    channel.runModelCall({
                      threadId: tid,
                      rootThreadId: tid,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `after-cancel-${tid}`,
                    }),
                  { concurrency: 2 },
                );
                expect(nextA?.text).toBe("ok");
                expect(nextB?.text).toBe("ok");
                expect(sim.stats().opens).toBe(2);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "returns retryable 503 on cold RPC failure without clearing the key or caching an auth-less lane",
    () =>
      Effect.gen(function* () {
        const pk = "0x4bbbf85ce3377467afe5d46f804f221813b2bb87f24d81f60f1fcdbf7cbf4356" as Hex;
        const ak = privateKeyToAccount(pk);
        const authorization = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: ak.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 1_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let rpcDown = true;

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 1_000_000n,
                initiallyRegistered: false,
              },
              onRpcBefore: (_method, fnName) => {
                if (
                  rpcDown &&
                  (fnName === "getKey" ||
                    fnName === "getRemainingLimit" ||
                    fnName === "getRemainingLimitWithPeriod")
                ) {
                  throw new Error("rpc unavailable");
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  authorization,
                  limitMicro: 1_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:cold-rpc-outage");
                yield* ledger.allowThread(threadId, "unusual");

                const shortfalls: Array<string> = [];
                const sfFiber = yield* Effect.forkChild(
                  Stream.runForEach(ledger.shortfalls, (req) =>
                    Effect.sync(() => {
                      shortfalls.push(req.kind);
                    }),
                  ),
                );

                const failed = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "while-rpc-down",
                  }),
                );
                expect(failed.status).toBe(503);
                expect(shortfalls).toEqual([]);

                // Once RPC recovers, the same fresh key registers and succeeds on its first open.
                rpcDown = false;
                const recovered = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "after-rpc-recovers",
                });
                expect(recovered.text).toBe("ok");
                expect(sim.stats().opens).toBe(1);

                yield* Fiber.interrupt(sfFiber);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "holds token-priced mid-stream top-up reservations until landing and sizes down affordable top-ups",
    () =>
      Effect.gen(function* () {
        const pk = "0xdbda1821b80551c9d65939329250298aa3472ba22feea921c0cf5d620ea67b97" as Hex;
        const ak = privateKeyToAccount(pk);
        let holdFirstTopUp = false;
        let topUpBroadcasts = 0;
        let markTopUpInFlight!: () => void;
        const topUpInFlight = new Promise<void>((resolve) => {
          markTopUpInFlight = resolve;
        });
        let releaseTopUp!: () => void;
        const topUpGate = new Promise<void>((resolve) => {
          releaseTopUp = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.0001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 60_000n,
              priceByPrompt: (body) => ({
                amountUsd: "0.0001",
                costMicro: body.includes("drain") ? 240_000n : 60_000n,
              }),
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 825_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (
                  holdFirstTopUp &&
                  method.startsWith("eth_sendRawTransaction") &&
                  ++topUpBroadcasts === 1
                ) {
                  markTopUpInFlight();
                  await topUpGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 825_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:token-topup-a");
                const threadB = ThreadId.make("thread:token-topup-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                // Drain two channels to ~10k free each (500k deposited -> 325k remaining, 300k usable).
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-a",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-b",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // Hold Call A's top-up broadcast while Call B starts its 50k-shortfall mid-stream top-up.
                // Both MUST reserve atomically without releasing before landing and both MUST succeed!
                holdFirstTopUp = true;
                const fiberA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "go-a",
                    maxTokens: 16,
                  }),
                );
                yield* Effect.promise(() => topUpInFlight);
                const fiberB = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "go-b",
                    maxTokens: 16,
                  }),
                );
                const resB = yield* Fiber.join(fiberB);
                releaseTopUp();
                const resA = yield* Fiber.join(fiberA);
                expect(resA.text).toBe("ok");
                expect(resB.text).toBe("ok");

                // Also verify a third affordable mid-stream top-up when usable key cap is tight (100k left, needs 50k).
                const resA2 = yield* channel.runModelCall({
                  threadId: threadA,
                  rootThreadId: threadA,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "go-a-second",
                  maxTokens: 16,
                });
                expect(resA2.text).toBe("ok");
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "waits on an in-flight sibling deposit reservation instead of raising refresh_key when deposit already landed on-chain",
    () =>
      Effect.gen(function* () {
        const pk = "0x2a871d0798f97d79848a013d4936a73bf4cc922c825d33c1cf7073dff6d409c6" as Hex;
        const ak = privateKeyToAccount(pk);
        let markSlowHeadersHit!: () => void;
        const slowHeadersHit = new Promise<void>((resolve) => {
          markSlowHeadersHit = resolve;
        });
        let releaseSlowHeaders!: () => void;
        const slowHeadersGate = new Promise<void>((resolve) => {
          releaseSlowHeaders = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 500_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                afterSlowChatPost: (body) =>
                  body.includes("slow-open")
                    ? (async () => {
                        // Open tx has already landed on-chain (remaining = 250k), while headers are still delayed.
                        markSlowHeadersHit();
                        await slowHeadersGate;
                      })()
                    : undefined,
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: gatedFetch,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 500_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:landing-overlap-a");
                const threadB = ThreadId.make("thread:landing-overlap-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                const shortfalls: Array<string> = [];
                const sfFiber = yield* Effect.forkChild(
                  Stream.runForEach(ledger.shortfalls, (req) =>
                    Effect.sync(() => {
                      shortfalls.push(req.kind);
                    }),
                  ),
                );

                const fiberA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "slow-open",
                  }),
                );
                yield* Effect.promise(() => slowHeadersHit);

                // Thread B starts while Thread A's 250k deposit already hit the chain (250k left)
                // AND Thread A's 250k reservation is still outstanding: MUST wait, never trigger refresh_key!
                const fiberB = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "second-root",
                  }),
                );
                releaseSlowHeaders();

                const [resA, resB] = yield* Effect.all([Fiber.join(fiberA), Fiber.join(fiberB)]);
                expect(resA.text).toBe("ok");
                expect(resB.text).toBe("ok");
                expect(shortfalls).toEqual([]);

                yield* Fiber.interrupt(sfFiber);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "decrements cached scoped key remaining limit on landed deposits so RPC outages cap or fail 503 safely",
    () =>
      Effect.gen(function* () {
        const pk425 = "0xf214f2b2cd398c806f84e317254e0f0b801d0643303237d97a22a48e01628897" as Hex;
        const ak425 = privateKeyToAccount(pk425);
        const pk275 = "0x701b615bbdfb9de65240bc28bd21bbc0d996645a3dd57e7b12bc2bdf6f192c82" as Hex;
        const ak275 = privateKeyToAccount(pk275);

        // Case 1: 425k key deposits 250k on Thread A -> RPC fails -> Thread B opens capped to 150k (succeeds!).
        let down1 = false;
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: ak425.address,
                rootAccount: PAYER.address,
                limitMicro: 425_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: (_method, fnName) => {
                if (
                  down1 &&
                  (fnName === "getRemainingLimit" || fnName === "getRemainingLimitWithPeriod")
                ) {
                  throw new Error("rpc down");
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk425,
                  rootAccount: PAYER.address,
                  limitMicro: 425_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:cache-cap-425-a");
                const threadB = ThreadId.make("thread:cache-cap-425-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "deposit-250k",
                  })).text,
                ).toBe("ok");

                down1 = true;
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "capped-150k-open",
                  })).text,
                ).toBe("ok");
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 2: 275k key deposits 250k on Thread A -> RPC fails -> Thread B returns 503 (never SpendingLimitExceeded, never refresh_key!).
        let down2 = false;
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: ak275.address,
                rootAccount: PAYER.address,
                limitMicro: 275_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: (_method, fnName) => {
                if (
                  down2 &&
                  (fnName === "getKey" ||
                    fnName === "getRemainingLimit" ||
                    fnName === "getRemainingLimitWithPeriod")
                ) {
                  throw new Error("rpc down");
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk275,
                  rootAccount: PAYER.address,
                  limitMicro: 275_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:cache-cap-275-a");
                const threadB = ThreadId.make("thread:cache-cap-275-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                const shortfalls: Array<string> = [];
                const sfFiber = yield* Effect.forkChild(
                  Stream.runForEach(ledger.shortfalls, (req) =>
                    Effect.sync(() => {
                      shortfalls.push(req.kind);
                    }),
                  ),
                );

                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "deposit-250k",
                  })).text,
                ).toBe("ok");

                down2 = true;
                const failed = yield* Effect.flip(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "blocked-by-rpc-outage",
                  }),
                );
                expect(failed.status).toBe(503);
                expect(shortfalls).toEqual([]);
                const snapB = yield* ledger.snapshot({ rootThreadId: threadB });
                expect(snapB.charges.filter((c) => !c.confirmed)).toHaveLength(0);

                yield* Fiber.interrupt(sfFiber);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "holds token-priced planned top-up reservations until deposit lands so parallel underfunded lanes never overspend key limit",
    () =>
      Effect.gen(function* () {
        const pk = "0xa267530f49f8280200edf313ee7af6b827f2a8bce2897751d06a843f6449b7b1" as Hex;
        const ak = privateKeyToAccount(pk);
        let holdFirstTopUp = false;
        let topUpBroadcasts = 0;
        let markTopUpInFlight!: () => void;
        const topUpInFlight = new Promise<void>((resolve) => {
          markTopUpInFlight = resolve;
        });
        let releaseTopUp!: () => void;
        const topUpGate = new Promise<void>((resolve) => {
          releaseTopUp = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              priceByPrompt: (body) => ({
                amountUsd: "0.001",
                costMicro: body.includes("drain") ? 240_000n : 20_000n,
              }),
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 800_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (
                  holdFirstTopUp &&
                  method.startsWith("eth_sendRawTransaction") &&
                  ++topUpBroadcasts === 1
                ) {
                  markTopUpInFlight();
                  await topUpGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 800_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:planned-token-topup-a");
                const threadB = ThreadId.make("thread:planned-token-topup-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                // Drain both channels to ~9k free (500k deposited -> 300k left, 275k usable).
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-a",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-b",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // Both calls need ~16k hold (>9k free), so BOTH plan pre-call top-ups.
                // Hold Call A's 250k top-up broadcast -> Call B sees only 25k left, tops up 25k, both succeed!
                holdFirstTopUp = true;
                const fiberA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "go-a",
                    maxTokens: 16,
                  }),
                );
                yield* Effect.promise(() => topUpInFlight);
                const fiberB = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "go-b",
                    maxTokens: 16,
                  }),
                );
                const resB = yield* Fiber.join(fiberB);
                releaseTopUp();
                const resA = yield* Fiber.join(fiberA);
                expect(resA.text).toBe("ok");
                expect(resB.text).toBe("ok");
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "requests exact mid-stream top-up shortfalls under tight concurrency without origin mismatch or partial-deposit waste",
    () =>
      Effect.gen(function* () {
        // Case 1: 625k key (500k deposited -> 100k usable), two threads each needing ~50k simultaneously.
        const pk1 = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690a" as Hex;
        const ak1 = privateKeyToAccount(pk1);
        let holdFirst = false;
        let sends = 0;
        let markSendHit!: () => void;
        const sendHit = new Promise<void>((resolve) => {
          markSendHit = resolve;
        });
        let releaseSend!: () => void;
        const sendGate = new Promise<void>((resolve) => {
          releaseSend = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.0001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 50_000n,
              priceByPrompt: (body) => ({
                amountUsd: "0.0001",
                costMicro: body.includes("drain") ? 239_900n : 59_000n,
              }),
              scopedKey: {
                accessKey: ak1.address,
                rootAccount: PAYER.address,
                limitMicro: 625_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (holdFirst && method.startsWith("eth_sendRawTransaction") && ++sends === 1) {
                  markSendHit();
                  await sendGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk1,
                  rootAccount: PAYER.address,
                  limitMicro: 625_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:exact-shortfall-a");
                const threadB = ThreadId.make("thread:exact-shortfall-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-a",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-b",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // 100k usable left for two simultaneous ~49.1k mid-stream shortfalls: both MUST succeed!
                holdFirst = true;
                const fiberA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "go-a",
                    maxTokens: 16,
                  }),
                );
                yield* Effect.promise(() => sendHit);
                const fiberB = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "go-b",
                    maxTokens: 16,
                  }),
                );
                const resB = yield* Fiber.join(fiberB);
                releaseSend();
                const resA = yield* Fiber.join(fiberA);
                expect(resA.text).toBe("ok");
                expect(resB.text).toBe("ok");
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 2: Shortfall larger than remaining key (needs 50k, only 10k usable) MUST deposit $0 and return 402.
        const pk2 = "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365b" as Hex;
        const ak2 = privateKeyToAccount(pk2);
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.0001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 60_000n,
              priceByPrompt: (body) => ({
                amountUsd: "0.0001",
                costMicro: body.includes("drain") ? 239_900n : 60_000n,
              }),
              scopedKey: {
                accessKey: ak2.address,
                rootAccount: PAYER.address,
                limitMicro: 285_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk2,
                  rootAccount: PAYER.address,
                  limitMicro: 285_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:shortfall-exceeds-key");
                yield* ledger.allowThread(threadId, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // 10k free on channel + 10k usable on key (< 50k shortfall): must fail 402 with 0 top-ups!
                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "needs-50k",
                    maxTokens: 16,
                  }),
                );
                expect(err.status).toBe(402);
                expect(sim.stats().topUps).toBe(0);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "recovers automatically when Stop interrupts a mid-stream top-up so the next message on the same thread succeeds",
    () =>
      Effect.gen(function* () {
        const pk = "0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a9" as Hex;
        const ak = privateKeyToAccount(pk);
        let holdTopUp = false;
        let markTopUpHit!: () => void;
        const topUpHit = new Promise<void>((resolve) => {
          markTopUpHit = resolve;
        });
        let releaseTopUp!: () => void;
        const topUpGate = new Promise<void>((resolve) => {
          releaseTopUp = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.0001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 60_000n,
              priceByPrompt: (body) => ({
                amountUsd: "0.0001",
                costMicro: body.includes("drain") ? 239_900n : 60_000n,
              }),
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (holdTopUp && method.startsWith("eth_sendRawTransaction")) {
                  holdTopUp = false;
                  markTopUpHit();
                  await topUpGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:stop-during-topup");
                yield* ledger.allowThread(threadId, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // Press Stop right in the middle of the top-up broadcast -> mppx flags uncertainTopUp.
                holdTopUp = true;
                const ac = makeTestAbortController();
                const abortedFiber = yield* Effect.forkChild(
                  Effect.flip(
                    channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "stop-mid-topup",
                      maxTokens: 16,
                      signal: ac.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => topUpHit);
                ac.abort();
                const err = yield* Fiber.join(abortedFiber);
                expect(err.status).toBe(499);
                expect(err.message).toBe("Request cancelled.");
                releaseTopUp();

                // Next message on the exact same thread MUST succeed cleanly without uncertainTopUp failure!
                const recovered = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "next-message-after-stop",
                  maxTokens: 16,
                });
                expect(recovered.text).toBe("ok");

                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "guards cache publication against stale RPC responses, lets funded threads bypass slow RPCs, and omits raw RPC URLs from 503 errors",
    () =>
      Effect.gen(function* () {
        const pk = "0x92db14e403b83dfe3df233f83dfa3a0d7096f21ca9b0d6d6b8d88b2b4ec1564f" as Hex;
        const ak = privateKeyToAccount(pk);
        let pauseSlowStatus = false;
        let failStatusReads = false;
        let markSlowStatusHit!: () => void;
        const slowStatusHit = new Promise<void>((resolve) => {
          markSlowStatusHit = resolve;
        });
        let releaseSlowStatus!: () => void;
        const slowStatusGate = new Promise<void>((resolve) => {
          releaseSlowStatus = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.01",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 10_000n,
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 275_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (_method, fnName) => {
                if (fnName === "getRemainingLimit" || fnName === "getRemainingLimitWithPeriod") {
                  if (pauseSlowStatus) {
                    pauseSlowStatus = false;
                    markSlowStatusHit();
                    await slowStatusGate;
                  }
                  if (failStatusReads) {
                    throw new Error("secret-rpc-down");
                  }
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 275_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:stale-cache-a");
                const threadB = ThreadId.make("thread:stale-cache-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                // Warm Thread A (250k deposited -> 25k remaining on 275k key; Thread A has 240k free on channel).
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "warm-a",
                  })).text,
                ).toBe("ok");

                // Hold Thread B's status read on the signer lock -> funded Thread A MUST still complete immediately,
                // and pressing Stop on Thread B MUST cancel cleanly in <100ms!
                pauseSlowStatus = true;
                const acB = makeTestAbortController();
                const hungB = yield* Effect.forkChild(
                  Effect.flip(
                    channel.runModelCall({
                      threadId: threadB,
                      rootThreadId: threadB,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "hung-rpc-b",
                      signal: acB.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => slowStatusHit);

                // Funded Thread A proceeds with zero lock wait while Thread B's RPC is hung!
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "fast-funded-a",
                  })).text,
                ).toBe("ok");

                // Pressing Stop aborts Thread B's in-flight RPC read immediately (without releasing slowStatusGate first!).
                acB.abort();
                const errB = yield* Fiber.join(hungB);
                expect(errB.status).toBe(499);
                releaseSlowStatus();

                // Now fail all status RPCs: error MUST be concise 503 with ZERO raw RPC URL or internal error dump!
                failStatusReads = true;
                const err503 = yield* Effect.flip(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "rpc-outage-b",
                  }),
                );
                expect(err503.status).toBe(503);
                expect(err503.message).not.toContain("127.0.0.1");
                expect(err503.message).not.toContain("secret-rpc-down");

                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "holds reservation and registration gate across Stop during an open broadcast so immediate resend on same and sibling threads succeeds",
    () =>
      Effect.gen(function* () {
        // Case 1: Fresh 2M key — Stop during first open, immediate resend on SAME thread AND sibling thread (zero KeyAlreadyExists).
        const pkFresh = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000101" as Hex;
        const akFresh = privateKeyToAccount(pkFresh);
        const authFresh = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akFresh.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let holdFreshOpen = true;
        let markFreshHit!: () => void;
        const freshHit = new Promise<void>((resolve) => {
          markFreshHit = resolve;
        });
        let releaseFreshOpen!: () => void;
        const freshGate = new Promise<void>((resolve) => {
          releaseFreshOpen = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akFresh.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              onRpcBefore: async (method) => {
                if (holdFreshOpen && method.startsWith("eth_sendRawTransaction")) {
                  holdFreshOpen = false;
                  markFreshHit();
                  await freshGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkFresh,
                  rootAccount: PAYER.address,
                  authorization: authFresh,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:stop-open-fresh-a");
                const threadB = ThreadId.make("thread:stop-open-fresh-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                const ac = makeTestAbortController();
                const firstFiber = yield* Effect.forkChild(
                  Effect.flip(
                    channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "aborted-fresh-open",
                      signal: ac.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => freshHit);
                ac.abort();
                const err = yield* Fiber.join(firstFiber);
                expect(err.status).toBe(499);

                // Immediately resend on BOTH thread A and sibling thread B BEFORE the aborted open finishes broadcasting!
                const resendA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "resend-same-thread",
                  }),
                );
                const resendB = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "resend-sibling-thread",
                  }),
                );
                releaseFreshOpen();
                const [rA, rB] = yield* Effect.all([Fiber.join(resendA), Fiber.join(resendB)]);
                expect(rA.text).toBe("ok");
                expect(rB.text).toBe("ok");

                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 2: Tight 425k key — Stop during open, immediate resend caps to 150k without SpendingLimitExceeded.
        const pkTight = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000102" as Hex;
        const akTight = privateKeyToAccount(pkTight);
        let holdTightOpen = true;
        let markTightHit!: () => void;
        const tightHit = new Promise<void>((resolve) => {
          markTightHit = resolve;
        });
        let releaseTightOpen!: () => void;
        const tightGate = new Promise<void>((resolve) => {
          releaseTightOpen = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akTight.address,
                rootAccount: PAYER.address,
                limitMicro: 425_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (holdTightOpen && method.startsWith("eth_sendRawTransaction")) {
                  holdTightOpen = false;
                  markTightHit();
                  await tightGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkTight,
                  rootAccount: PAYER.address,
                  limitMicro: 425_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:stop-open-tight-a");
                yield* ledger.allowThread(threadA, "unusual");

                const ac = makeTestAbortController();
                const firstFiber = yield* Effect.forkChild(
                  Effect.flip(
                    channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "aborted-tight-open",
                      signal: ac.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => tightHit);
                ac.abort();
                expect((yield* Fiber.join(firstFiber)).status).toBe(499);

                const resendFiber = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "resend-tight-150k",
                  }),
                );
                releaseTightOpen();
                expect((yield* Fiber.join(resendFiber)).text).toBe("ok");

                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "conservatively debits cache on lost top-up acknowledgement so subsequent RPC outage caps retry safely",
    () =>
      Effect.gen(function* () {
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000103" as Hex;
        const ak = privateKeyToAccount(pk);
        let holdTopUp = false;
        let failStatusReads = false;
        let markTopUpHit!: () => void;
        const topUpHit = new Promise<void>((resolve) => {
          markTopUpHit = resolve;
        });
        let releaseTopUp!: () => void;
        const topUpGate = new Promise<void>((resolve) => {
          releaseTopUp = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.0001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 60_000n,
              priceByPrompt: (body) => ({
                amountUsd: "0.0001",
                costMicro: body.includes("drain") ? 239_900n : 60_000n,
              }),
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 425_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method, fnName) => {
                if (holdTopUp && method.startsWith("eth_sendRawTransaction")) {
                  holdTopUp = false;
                  markTopUpHit();
                  await topUpGate;
                }
                if (
                  failStatusReads &&
                  (fnName === "getRemainingLimit" || fnName === "getRemainingLimitWithPeriod")
                ) {
                  throw new Error("rpc-down");
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 425_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:lost-ack-outage-a");
                yield* ledger.allowThread(threadA, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // Stop during 50k top-up broadcast -> ack lost, tx lands (125k left on chain -> 100k usable).
                holdTopUp = true;
                const ac = makeTestAbortController();
                const stopFiber = yield* Effect.forkChild(
                  Effect.flip(
                    channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "stop-topup",
                      maxTokens: 16,
                      signal: ac.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => topUpHit);
                ac.abort();
                expect((yield* Fiber.join(stopFiber)).status).toBe(499);

                // RPC limit reads now fail, AND top-up lands -> conservative cache (125k -> 100k cap) lets retry open safely!
                failStatusReads = true;
                releaseTopUp();
                const retry = yield* channel.runModelCall({
                  threadId: threadA,
                  rootThreadId: threadA,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "retry-under-outage",
                  maxTokens: 16,
                });
                expect(retry.text).toBe("ok");
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "reserves exact planned top-up shortfalls so sibling threads on a 625k key never starve each other",
    () =>
      Effect.gen(function* () {
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000104" as Hex;
        const ak = privateKeyToAccount(pk);
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.10",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 100_000n,
              priceByPrompt: (body) =>
                body.includes("spend-200k")
                  ? { amountUsd: "0.20", costMicro: 200_000n }
                  : { amountUsd: "0.10", costMicro: 100_000n },
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 625_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 625_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:exact-planned-a");
                const threadB = ThreadId.make("thread:exact-planned-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                const shortfalls: Array<string> = [];
                const sfFiber = yield* Effect.forkChild(
                  Stream.runForEach(ledger.shortfalls, (sf) =>
                    Effect.sync(() => {
                      shortfalls.push(sf.kind);
                    }),
                  ),
                );

                // Each thread opens 250k and spends 200k (50k free on each channel; 100k usable left on 625k key).
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "spend-200k-a",
                  })).text,
                ).toBe("ok");
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "spend-200k-b",
                  })).text,
                ).toBe("ok");

                // Both simultaneously request 100k (50k shortfall each = 100k total): BOTH MUST succeed with zero refresh_key!
                const [rA, rB] = yield* Effect.forEach(
                  [threadA, threadB],
                  (tid) =>
                    channel.runModelCall({
                      threadId: tid,
                      rootThreadId: tid,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `need-100k-${tid}`,
                    }),
                  { concurrency: 2 },
                );
                expect(rA?.text).toBe("ok");
                expect(rB?.text).toBe("ok");
                expect(shortfalls).toEqual([]);

                yield* Fiber.interrupt(sfFiber);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "releases unused planned reservations on header arrival so long streams do not block sibling top-ups, and translates mppx payment-outcome errors cleanly",
    () =>
      Effect.gen(function* () {
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000105" as Hex;
        const ak = privateKeyToAccount(pk);
        let markStreamAHeld!: () => void;
        const streamAHeld = new Promise<void>((resolve) => {
          markStreamAHeld = resolve;
        });
        let releaseStreamA!: () => void;
        const streamAGate = new Promise<void>((resolve) => {
          releaseStreamA = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.0001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 60_000n,
              priceByPrompt: (body) =>
                body.includes("drain")
                  ? { amountUsd: "0.0001", costMicro: 239_900n }
                  : body.includes("long-a")
                    ? { amountUsd: "0.005", costMicro: 4_000n }
                    : { amountUsd: "0.0001", costMicro: 60_000n },
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 625_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              // Hold the SSE body chunk on long-a AFTER headers arrive, proving unused planned reservation is freed on headers!
              let dropNextTopUp = false;
              const customFetch = makeStreamBodyHoldFetch({
                shouldDropTopUp: () => {
                  if (!dropNextTopUp) return false;
                  dropNextTopUp = false;
                  return true;
                },
                shouldHoldStreamBody: (body) => body.includes("long-a"),
                onStreamChunkHeld: markStreamAHeld,
                streamGate: streamAGate,
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: customFetch,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 625_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:unused-res-a");
                const threadB = ThreadId.make("thread:unused-res-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-a",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-b",
                    maxTokens: 16,
                  })).text,
                ).toBe("ok");

                // Thread A plans ~70k top-up (maxTokens: 16 * 5k = 80k vs 10k free) out of 100k usable,
                // but initial voucher is 5k (fits in 10k) -> headers arrive and MUST release unused reservation!
                const fiberA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "long-a",
                    maxTokens: 16,
                  }),
                );
                yield* Effect.promise(() => streamAHeld);

                // Thread B needs 50k mid-stream WHILE Thread A is still streaming: MUST succeed immediately!
                const resB = yield* channel.runModelCall({
                  threadId: threadB,
                  rootThreadId: threadB,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "go-b",
                  maxTokens: 16,
                });
                expect(resB.text).toBe("ok");

                releaseStreamA();
                expect((yield* Fiber.join(fiberA)).text).toBe("ok");

                // Dropped top-up POST produces clean user-facing retry message (never raw "payment outcome unknown").
                dropNextTopUp = true;
                const droppedErr = yield* Effect.flip(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drop-topup-b",
                    maxTokens: 16,
                  }),
                );
                expect(droppedErr.status).toBe(502);
                expect(droppedErr.message).toBe(
                  "Tempo payment channel needs a retry. Please try again.",
                );

                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "handles Fiber.interrupt during a cold open without an AbortSignal so immediate resends on same and sibling threads succeed",
    () =>
      Effect.gen(function* () {
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000201" as Hex;
        const ak = privateKeyToAccount(pk);
        const authorization = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: ak.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let holdFirstOpen = true;
        let markOpenHit!: () => void;
        const openHit = new Promise<void>((resolve) => {
          markOpenHit = resolve;
        });
        let releaseOpen!: () => void;
        const openGate = new Promise<void>((resolve) => {
          releaseOpen = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              onRpcBefore: async (method) => {
                if (holdFirstOpen && method.startsWith("eth_sendRawTransaction")) {
                  holdFirstOpen = false;
                  markOpenHit();
                  await openGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  authorization,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:fiber-int-open-a");
                const threadB = ThreadId.make("thread:fiber-int-open-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                // Interrupt via Effect Fiber.interrupt (NO AbortSignal, matching InferenceGatewayHttp).
                const fiber = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "fiber-interrupted-open",
                  }),
                );
                yield* Effect.promise(() => openHit);
                yield* Fiber.interrupt(fiber);

                // Immediate resends on same thread AND sibling thread BEFORE aborted open finishes broadcasting.
                const resendA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "after-int-a",
                  }),
                );
                const resendB = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "after-int-b",
                  }),
                );
                releaseOpen();
                const [rA, rB] = yield* Effect.all([Fiber.join(resendA), Fiber.join(resendB)]);
                expect(rA.text).toBe("ok");
                expect(rB.text).toBe("ok");
                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "releases reservation and registration gate immediately when first open returns 503 or 429",
    () =>
      Effect.gen(function* () {
        for (const [idx, statusCode] of ([503, 429] as const).entries()) {
          const pk =
            `0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a00021${idx}` as Hex;
          const ak = privateKeyToAccount(pk);
          const authorization = yield* Effect.promise(async () => {
            const auth = KeyAuthorization.from({
              address: ak.address,
              chainId: BigInt(CHAIN_ID),
              type: "secp256k1",
              expiry: SCOPED_KEY_EXPIRY,
              limits: [{ token: TOKEN, limit: 2_000_000n }],
            });
            const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
            const r = BigInt(`0x${sig.slice(2, 66)}`);
            const s = BigInt(`0x${sig.slice(66, 130)}`);
            const v = Number.parseInt(sig.slice(130, 132), 16);
            return KeyAuthorization.serialize(
              KeyAuthorization.from(auth, {
                signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
              }),
            );
          });

          yield* Effect.acquireUseRelease(
            Effect.promise(() =>
              startSimulatedTempoGateway({
                amountUsd: "0.02",
                unitType: "request",
                omitSuggestedDeposit: true,
                streamCostMicro: 20_000n,
                scopedKey: {
                  accessKey: ak.address,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000n,
                  initiallyRegistered: false,
                },
              }),
            ),
            (sim) =>
              Effect.gen(function* () {
                let firstAuthed = true;
                const failOnceFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                  onPrompt: () => {
                    if (!firstAuthed) return undefined;
                    firstAuthed = false;
                    return new Response("busy", { status: statusCode });
                  },
                });
                const layer = makeTempoTestLayer({
                  gatewayUrl: sim.gatewayUrl,
                  rpcUrl: sim.rpcUrl,
                  baseFetch: failOnceFetch,
                  monthlySpendAllowanceUsd: 10,
                  scopedKeyConfig: {
                    payerKey: pk,
                    rootAccount: PAYER.address,
                    authorization,
                    limitMicro: 2_000_000,
                  },
                });
                yield* Effect.gen(function* () {
                  const ledger = yield* SpendLedger.SpendLedger;
                  const channel = yield* TempoChannel.TempoChannel;
                  const threadA = ThreadId.make(`thread:fail-open-${statusCode}-a`);
                  const threadB = ThreadId.make(`thread:fail-open-${statusCode}-b`);
                  yield* ledger.allowThread(threadA, "unusual");
                  yield* ledger.allowThread(threadB, "unusual");

                  const firstErr = yield* Effect.flip(
                    channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "first-fails",
                    }),
                  );
                  expect(firstErr.status).toBe(statusCode);

                  // Subsequent calls on same thread AND sibling thread MUST succeed immediately (no locked key!).
                  expect(
                    (yield* channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "second-ok",
                    })).text,
                  ).toBe("ok");
                  expect(
                    (yield* channel.runModelCall({
                      threadId: threadB,
                      rootThreadId: threadB,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "sibling-ok",
                    })).text,
                  ).toBe("ok");
                  yield* channel.settleAll();
                }).pipe(Effect.provide(layer));
              }),
            (sim) => Effect.promise(() => sim.close()),
          );
        }
      }),
  );

  it.live(
    "batches top-ups on keys with room and preserves pending uncertain debits across pre-landing RPC reads without leaking RPC URLs",
    () =>
      Effect.gen(function* () {
        // Case 1: 5M key — after initial 250k drain, 6 x 30k messages use at most 1 batched top-up (not 6!).
        const pkRich = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000220" as Hex;
        const akRich = privateKeyToAccount(pkRich);
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.03",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 30_000n,
              priceByPrompt: (body) =>
                body.includes("drain")
                  ? { amountUsd: "0.24", costMicro: 240_000n }
                  : { amountUsd: "0.03", costMicro: 30_000n },
              scopedKey: {
                accessKey: akRich.address,
                rootAccount: PAYER.address,
                limitMicro: 5_000_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 20,
                scopedKeyConfig: {
                  payerKey: pkRich,
                  rootAccount: PAYER.address,
                  limitMicro: 5_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:batched-rich-topups");
                yield* ledger.allowThread(threadId, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain",
                  })).text,
                ).toBe("ok");
                for (let i = 0; i < 6; i += 1) {
                  expect(
                    (yield* channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `batch-${i}`,
                    })).text,
                  ).toBe("ok");
                }
                expect(sim.stats().topUps).toBe(1);
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 2: Pre-landing RPC read during aborted 250k open on 425k key + subsequent RPC outage ->
        // pending 250k debit survives the pre-landing read, returns clean 503 with NO RPC URL!
        const pkDebit = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000221" as Hex;
        const akDebit = privateKeyToAccount(pkDebit);
        let holdOpen1 = true;
        let failAllStatus = false;
        let markOpen1Hit!: () => void;
        const open1Hit = new Promise<void>((resolve) => {
          markOpen1Hit = resolve;
        });
        let releaseOpen1!: () => void;
        const open1Gate = new Promise<void>((resolve) => {
          releaseOpen1 = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akDebit.address,
                rootAccount: PAYER.address,
                limitMicro: 425_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method, fnName) => {
                if (holdOpen1 && method.startsWith("eth_sendRawTransaction")) {
                  holdOpen1 = false;
                  markOpen1Hit();
                  await open1Gate;
                }
                if (
                  failAllStatus &&
                  (fnName === "getRemainingLimit" || fnName === "getRemainingLimitWithPeriod")
                ) {
                  throw new Error("rpc down");
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkDebit,
                  rootAccount: PAYER.address,
                  limitMicro: 425_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:prelanding-debit-a");
                const threadB = ThreadId.make("thread:prelanding-debit-b");
                const threadC = ThreadId.make("thread:prelanding-debit-c");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");
                yield* ledger.allowThread(threadC, "unusual");

                // 1. Interrupt Thread A's 250k open while broadcast is held.
                const fA = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "aborted-250k-open",
                  }),
                );
                yield* Effect.promise(() => open1Hit);
                yield* Fiber.interrupt(fA);

                // 2. Thread B reads pre-landing 425k from RPC (while 250k is still reserved) and deposits 150k.
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadB,
                    rootThreadId: threadB,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "resend-150k",
                  })).text,
                ).toBe("ok");

                // 3. Fail RPC status reads BEFORE open1 lands, then let open1 land:
                //    pending 250k debit MUST survive Thread B's pre-landing read -> Thread C gets clean 503 (zero URL, zero SpendingLimitExceeded)!
                failAllStatus = true;
                releaseOpen1();
                const errC = yield* Effect.flip(
                  channel.runModelCall({
                    threadId: threadC,
                    rootThreadId: threadC,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "sibling-c-outage",
                  }),
                );
                expect(errC.status).toBe(503);
                expect(errC.message).not.toContain("127.0.0.1");
                expect(errC.message).not.toContain("http://");

                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "isolates lane store namespaces when stopping one parallel open while a spillover lane succeeds",
    () =>
      Effect.acquireUseRelease(
        Effect.promise(() =>
          startSimulatedTempoGateway({
            amountUsd: "0.02",
            unitType: "request",
            omitSuggestedDeposit: true,
            streamCostMicro: 20_000n,
          }),
        ),
        (sim) =>
          Effect.gen(function* () {
            let markOpen0Hit!: () => void;
            const open0Hit = new Promise<void>((resolve) => {
              markOpen0Hit = resolve;
            });
            let releaseOpen0!: () => void;
            const open0Gate = new Promise<void>((resolve) => {
              releaseOpen0 = resolve;
            });
            let heldFirst = false;

            const gatedFetch = makeGatedVoucherFetch(sim.gatewayUrl, {
              onSlowChatPost: (body) =>
                !heldFirst && body.includes("lane0-stop")
                  ? (async () => {
                      heldFirst = true;
                      markOpen0Hit();
                      await open0Gate;
                    })()
                  : undefined,
            });
            const layer = makeTempoTestLayer({
              gatewayUrl: sim.gatewayUrl,
              rpcUrl: sim.rpcUrl,
              baseFetch: gatedFetch,
              monthlySpendAllowanceUsd: 10,
              laneSpilloverWaitMs: 30,
            });
            yield* Effect.gen(function* () {
              const ledger = yield* SpendLedger.SpendLedger;
              const channel = yield* TempoChannel.TempoChannel;
              const threadId = ThreadId.make("thread:ns-isolation");
              yield* ledger.allowThread(threadId, "unusual");

              // Call 1 opens Lane 0 (held), Call 2 spills over to Lane 1 and succeeds.
              const ctrl0 = makeTestAbortController();
              const f0 = yield* Effect.forkChild(
                Effect.result(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "lane0-stop",
                    signal: ctrl0.signal,
                  }),
                ),
              );
              yield* Effect.promise(() => open0Hit);

              const r1 = yield* channel.runModelCall({
                threadId,
                rootThreadId: threadId,
                model: "deepseek/deepseek-chat-v3.1",
                prompt: "lane1-ok",
              });
              expect(r1.text).toBe("ok");

              // Abort Lane 0's open; cleaning up chan:BASE:g0 must NOT delete chan:BASE:lane:1:g0!
              ctrl0.abort();
              releaseOpen0();
              yield* Fiber.join(f0);

              // Subsequent sends on the same thread MUST succeed cleanly on Lane 1.
              for (let i = 0; i < 2; i += 1) {
                const followUp = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: `follow-up-${i}`,
                });
                expect(followUp.text).toBe("ok");
              }

              yield* channel.settleAll();
              expect(sim.stats().openChannels).toBe(0);
            }).pipe(Effect.provide(layer));
          }),
        (sim) => Effect.promise(() => sim.close()),
      ),
  );

  it.live(
    "reconciles a sibling stream voucher cleanly right after a stopped top-up lands without mppx reinstating uncertainTopUp",
    () =>
      Effect.gen(function* () {
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000230" as Hex;
        const ak = privateKeyToAccount(pk);
        let markTopUpHit!: () => void;
        const topUpHit = new Promise<void>((resolve) => {
          markTopUpHit = resolve;
        });
        let releaseTopUp!: () => void;
        const topUpGate = new Promise<void>((resolve) => {
          releaseTopUp = resolve;
        });
        let holdTopUp = false;

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.000001",
              unitType: "token",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              priceByPrompt: (body) =>
                body.includes("drain-channel")
                  ? { amountUsd: "0.000001", costMicro: 240_000n }
                  : body.includes("trigger-topup")
                    ? { amountUsd: "0.000001", costMicro: 60_000n }
                    : { amountUsd: "0.000001", costMicro: 20_000n },
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 425_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (holdTopUp && method.startsWith("eth_sendRawTransaction")) {
                  holdTopUp = false;
                  markTopUpHit();
                  await topUpGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              let releaseStream!: () => void;
              const streamGate = new Promise<void>((resolve) => {
                releaseStream = resolve;
              });
              let markSiblingStreaming!: () => void;
              const siblingStreaming = new Promise<void>((resolve) => {
                markSiblingStreaming = resolve;
              });

              const gatedFetch = makeStreamBodyHoldFetch({
                shouldDropTopUp: () => false,
                shouldHoldStreamBody: (body) => body.includes("sibling-stream"),
                onStreamChunkHeld: markSiblingStreaming,
                streamGate,
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: gatedFetch,
                monthlySpendAllowanceUsd: 10,
                laneSpilloverWaitMs: 60_000,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 425_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:sibling-after-topup");
                yield* ledger.allowThread(threadId, "unusual");

                // Drain initial 250k channel to 10k remaining.
                expect(
                  (yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-channel",
                  })).text,
                ).toBe("ok");

                // Start a sibling stream on the same lane and hold its stream body right before its voucher POST.
                const siblingFiber = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "sibling-stream",
                  }),
                );
                yield* Effect.promise(() => siblingStreaming);

                // Start a call that triggers a 50k top-up on the same lane, abort it while broadcasting, then let the top-up land.
                holdTopUp = true;
                const topUpCtrl = makeTestAbortController();
                const topUpFiber = yield* Effect.forkChild(
                  Effect.result(
                    channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "trigger-topup",
                      signal: topUpCtrl.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => topUpHit);
                topUpCtrl.abort();
                yield* Fiber.join(topUpFiber);
                releaseTopUp();

                // Release sibling stream; it must reconcile cleanly and return 200 (never 502 uncertainTopUp!).
                releaseStream();
                const siblingRes = yield* Fiber.join(siblingFiber);
                expect(siblingRes.text).toBe("ok");

                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "does not track an open aborted during eth_fillTransaction as sent on Stop or Pause",
    () =>
      Effect.gen(function* () {
        for (const [idx, mode] of (["stop", "pause"] as const).entries()) {
          const pk =
            `0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a00024${idx}` as Hex;
          const ak = privateKeyToAccount(pk);
          const authorization = yield* Effect.promise(async () => {
            const auth = KeyAuthorization.from({
              address: ak.address,
              chainId: BigInt(CHAIN_ID),
              type: "secp256k1",
              expiry: SCOPED_KEY_EXPIRY,
              limits: [{ token: TOKEN, limit: 2_000_000n }],
            });
            const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
            const r = BigInt(`0x${sig.slice(2, 66)}`);
            const s = BigInt(`0x${sig.slice(66, 130)}`);
            const v = Number.parseInt(sig.slice(130, 132), 16);
            return KeyAuthorization.serialize(
              KeyAuthorization.from(auth, {
                signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
              }),
            );
          });

          let holdFill = true;
          let markFillHit!: () => void;
          const fillHit = new Promise<void>((resolve) => {
            markFillHit = resolve;
          });
          let releaseFill!: () => void;
          const fillGate = new Promise<void>((resolve) => {
            releaseFill = resolve;
          });

          yield* Effect.acquireUseRelease(
            Effect.promise(() =>
              startSimulatedTempoGateway({
                amountUsd: "0.02",
                unitType: "request",
                omitSuggestedDeposit: true,
                streamCostMicro: 20_000n,
                scopedKey: {
                  accessKey: ak.address,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000n,
                  initiallyRegistered: false,
                },
                onRpcBefore: async (method) => {
                  if (holdFill && method === "eth_estimateGas") {
                    holdFill = false;
                    markFillHit();
                    await fillGate;
                  }
                },
              }),
            ),
            (sim) =>
              Effect.gen(function* () {
                const layer = makeTempoTestLayer({
                  gatewayUrl: sim.gatewayUrl,
                  rpcUrl: sim.rpcUrl,
                  monthlySpendAllowanceUsd: 10,
                  scopedKeyConfig: {
                    payerKey: pk,
                    rootAccount: PAYER.address,
                    authorization,
                    limitMicro: 2_000_000,
                  },
                });
                yield* Effect.gen(function* () {
                  const settings = yield* ServerSettingsService;
                  const ledger = yield* SpendLedger.SpendLedger;
                  const channel = yield* TempoChannel.TempoChannel;
                  const threadId = ThreadId.make(`thread:abort-fill-${mode}`);
                  yield* ledger.allowThread(threadId, "unusual");

                  const ctrl = makeTestAbortController();
                  const f = yield* Effect.forkChild(
                    Effect.result(
                      channel.runModelCall({
                        threadId,
                        rootThreadId: threadId,
                        model: "deepseek/deepseek-chat-v3.1",
                        prompt: `fill-${mode}`,
                        signal: ctrl.signal,
                      }),
                    ),
                  );
                  yield* Effect.promise(() => fillHit);
                  if (mode === "stop") {
                    ctrl.abort();
                  } else {
                    yield* settings.updateSettings({ spendingPaused: true });
                    yield* ledger.notifyPauseChanged(true);
                  }
                  releaseFill();
                  const abortedOutcome = yield* Fiber.join(f);
                  expect(abortedOutcome._tag).toBe("Failure");
                  if (abortedOutcome._tag === "Failure") {
                    expect(abortedOutcome.failure.status).toBe(499);
                  }
                  if (mode === "pause") {
                    yield* settings.updateSettings({ spendingPaused: false });
                    yield* ledger.notifyPauseChanged(false);
                  }
                  // Pre-dispatch cancellation must leave zero phantom spend and zero unsettled records.
                  const snapAfterAbort = yield* ledger.snapshot({ rootThreadId: threadId });
                  expect(snapAfterAbort.charges.every((c) => c.confirmed && c.spentUsd === 0)).toBe(
                    true,
                  );
                  expect(yield* channel.getUnsettledChannelCount()).toBe(0);

                  // Must succeed immediately (never 61s) with 0 opens from the aborted call.
                  const next = yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: `after-fill-${mode}`,
                  });
                  expect(next.text).toBe("ok");
                  expect(sim.stats().opens).toBe(1);
                  yield* channel.settleAll();
                  expect(sim.stats().openChannels).toBe(0);
                }).pipe(Effect.provide(layer));
              }),
            (sim) => Effect.promise(() => sim.close()),
          );
        }
      }),
  );

  it.live(
    "auto-recovers KeyAlreadyExists after a post-dispatch 503 and bounds settleAll under 5s on hung RPCs",
    () =>
      Effect.gen(function* () {
        // Case 1: Upstream returns 503 after forwarding a fresh-key open (broadcast lands at 120ms);
        // immediate retry (broadcast lands at 240ms) hits KeyAlreadyExists, auto-recovers without
        // keyAuthorization, returns 200, and closes the orphaned channel cleanly.
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000250" as Hex;
        const ak = privateKeyToAccount(pk);
        const authorization = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: ak.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });

        let sendCount = 0;
        let markOpen1Broadcast!: () => void;
        const open1Broadcast = new Promise<void>((resolve) => {
          markOpen1Broadcast = resolve;
        });
        let releaseOpen1!: () => void;
        const open1Gate = new Promise<void>((resolve) => {
          releaseOpen1 = resolve;
        });
        let markOpen2Started!: () => void;
        const open2Started = new Promise<void>((resolve) => {
          markOpen2Started = resolve;
        });
        let releaseOpen2!: () => void;
        const open2Gate = new Promise<void>((resolve) => {
          releaseOpen2 = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              onRpcBefore: async (method) => {
                if (method.startsWith("eth_sendRawTransaction")) {
                  sendCount += 1;
                  if (sendCount === 1) {
                    markOpen1Broadcast();
                    await open1Gate;
                  } else if (sendCount === 2) {
                    markOpen2Started();
                    releaseOpen1();
                    await open2Gate;
                  }
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const postDispatch503Fetch = makePostDispatch503Fetch(sim.gatewayUrl, open1Broadcast);

              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: postDispatch503Fetch,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  authorization,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:post-dispatch-503");
                yield* ledger.allowThread(threadId, "unusual");

                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "first-503-after-forward",
                  }),
                );
                expect(err.status).toBe(503);

                // Start retry while open 1 is still held; once open 2 enters broadcast, let open 1 land
                // first and then release open 2 so it hits KeyAlreadyExists and auto-recovers with 200.
                const retryFiber = yield* Effect.forkChild(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "retry-after-503",
                  }),
                );
                yield* Effect.promise(() => open2Started);
                yield* Effect.promise(() => Promise.resolve().then(() => Promise.resolve()));
                releaseOpen2();
                const retry = yield* Fiber.join(retryFiber);
                expect(retry.text).toBe("ok");

                yield* channel.settleAll();
                expect(sim.stats().openChannels).toBe(0);
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.charges.filter((c) => !c.confirmed)).toHaveLength(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 2: Open channel + failed cooperative close + hung RPC -> settleAll() returns cleanly within bounded shutdown.
        let hangCloseRpc = false;
        let releaseHungRpc!: () => void;
        const hungRpcGate = new Promise<void>((resolve) => {
          releaseHungRpc = resolve;
        });
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              onRpcBefore: async () => {
                if (hangCloseRpc) {
                  await hungRpcGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const failCloseFetch = makeFailCloseFetch(sim.gatewayUrl, () => hangCloseRpc);
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: failCloseFetch,
                monthlySpendAllowanceUsd: 10,
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:bounded-settle-all");
                yield* ledger.allowThread(threadId, "unusual");

                expect(
                  (yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "open-then-hang-rpc",
                  })).text,
                ).toBe("ok");

                hangCloseRpc = true;
                const settledInTime = yield* channel
                  .settleAll()
                  .pipe(Effect.as(true), Effect.timeoutOption(Duration.seconds(5)));
                expect(Option.isSome(settledInTime)).toBe(true);
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);
                releaseHungRpc();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => {
            releaseHungRpc();
            return Effect.promise(() => sim.close());
          },
        );
      }),
  );

  it.live(
    "keeps recovery tracking intact when a fresh-key open lands between getChannelState and getKey (Stop and 503)",
    () =>
      Effect.gen(function* () {
        for (const [idx, trigger] of (["stop", "proxy_503"] as const).entries()) {
          const pk =
            `0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a00026${idx}` as Hex;
          const ak = privateKeyToAccount(pk);
          const authorization = yield* Effect.promise(async () => {
            const auth = KeyAuthorization.from({
              address: ak.address,
              chainId: BigInt(CHAIN_ID),
              type: "secp256k1",
              expiry: SCOPED_KEY_EXPIRY,
              limits: [{ token: TOKEN, limit: 2_000_000n }],
            });
            const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
            const r = BigInt(`0x${sig.slice(2, 66)}`);
            const s = BigInt(`0x${sig.slice(66, 130)}`);
            const v = Number.parseInt(sig.slice(130, 132), 16);
            return KeyAuthorization.serialize(
              KeyAuthorization.from(auth, {
                signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
              }),
            );
          });

          let holdOpen = true;
          let markOpenHit!: () => void;
          const openHit = new Promise<void>((resolve) => {
            markOpenHit = resolve;
          });
          let releaseOpen!: () => void;
          const openGate = new Promise<void>((resolve) => {
            releaseOpen = resolve;
          });
          let interleaveOnNextGetKey = false;
          let openLandedAfterGetKey = false;

          yield* Effect.acquireUseRelease(
            Effect.promise(() =>
              startSimulatedTempoGateway({
                amountUsd: "0.02",
                unitType: "request",
                omitSuggestedDeposit: true,
                streamCostMicro: 20_000n,
                scopedKey: {
                  accessKey: ak.address,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000n,
                  initiallyRegistered: false,
                },
                onRpcBefore: async (method, fnName) => {
                  if (holdOpen && method.startsWith("eth_sendRawTransaction")) {
                    holdOpen = false;
                    markOpenHit();
                    await openGate;
                    return;
                  }
                  // Once the reconciler/probe enters getKey after seeing deposit=0n, release the
                  // held open so key registration + deposit land right before getKey responds!
                  if (interleaveOnNextGetKey && fnName === "getKey" && !openLandedAfterGetKey) {
                    openLandedAfterGetKey = true;
                    interleaveOnNextGetKey = false;
                    releaseOpen();
                    // Wait one macrotask so the synchronous sendRaw completes before getKey returns registered=true.
                    await Promise.resolve().then(() => Promise.resolve());
                  }
                },
              }),
            ),
            (sim) =>
              Effect.gen(function* () {
                const baseFetch =
                  trigger === "proxy_503"
                    ? makePostDispatch503Fetch(sim.gatewayUrl, openHit)
                    : undefined;
                const layer = makeTempoTestLayer({
                  gatewayUrl: sim.gatewayUrl,
                  rpcUrl: sim.rpcUrl,
                  ...(baseFetch ? { baseFetch } : {}),
                  monthlySpendAllowanceUsd: 10,
                  scopedKeyConfig: {
                    payerKey: pk,
                    rootAccount: PAYER.address,
                    authorization,
                    limitMicro: 2_000_000,
                  },
                });
                yield* Effect.gen(function* () {
                  const ledger = yield* SpendLedger.SpendLedger;
                  const channel = yield* TempoChannel.TempoChannel;
                  const threadId = ThreadId.make(`thread:interleave-open-${trigger}`);
                  yield* ledger.allowThread(threadId, "unusual");

                  if (trigger === "stop") {
                    const ctrl = makeTestAbortController();
                    const f = yield* Effect.forkChild(
                      Effect.result(
                        channel.runModelCall({
                          threadId,
                          rootThreadId: threadId,
                          model: "deepseek/deepseek-chat-v3.1",
                          prompt: "interleave-stop",
                          signal: ctrl.signal,
                        }),
                      ),
                    );
                    yield* Effect.promise(() => openHit);
                    interleaveOnNextGetKey = true;
                    ctrl.abort();
                    yield* Fiber.join(f);
                  } else {
                    interleaveOnNextGetKey = true;
                    const err = yield* Effect.flip(
                      channel.runModelCall({
                        threadId,
                        rootThreadId: threadId,
                        model: "deepseek/deepseek-chat-v3.1",
                        prompt: "interleave-503",
                      }),
                    );
                    expect(err.status).toBe(503);
                  }

                  // Release open if the reconciler hadn't hit getKey yet, then settle & recover.
                  releaseOpen();
                  yield* channel.settleAll();
                  yield* channel.recoverOrphanedChannels();

                  // The landed channel MUST NOT have been mistaken for dead or leaked open!
                  expect(sim.stats().opens).toBe(1);
                  expect(sim.stats().openChannels).toBe(0);
                  expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                }).pipe(Effect.provide(layer));
              }),
            (sim) => {
              releaseOpen();
              return Effect.promise(() => sim.close());
            },
          );
        }
      }),
  );

  it.live(
    "does not track a top-up aborted during preparation as sent and sanitizes raw 5xx RPC URLs on executeChatCompletion",
    () =>
      Effect.gen(function* () {
        // Case 1: Stop during eth_estimateGas of a top-up on a 625k key -> sibling thread succeeds
        // with NO refresh_key card and settleAll closes cleanly.
        const pk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000270" as Hex;
        const ak = privateKeyToAccount(pk);
        let holdTopUpPrep = false;
        let markTopUpPrepHit!: () => void;
        const topUpPrepHit = new Promise<void>((resolve) => {
          markTopUpPrepHit = resolve;
        });
        let releaseTopUpPrep!: () => void;
        const topUpPrepGate = new Promise<void>((resolve) => {
          releaseTopUpPrep = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              priceByPrompt: (body) =>
                body.includes("drain-625")
                  ? { amountUsd: "0.24", costMicro: 240_000n }
                  : body.includes("abort-topup-prep")
                    ? { amountUsd: "0.10", costMicro: 100_000n }
                    : { amountUsd: "0.02", costMicro: 20_000n },
              scopedKey: {
                accessKey: ak.address,
                rootAccount: PAYER.address,
                limitMicro: 625_000n,
                initiallyRegistered: true,
              },
              onRpcBefore: async (method) => {
                if (holdTopUpPrep && method === "eth_estimateGas") {
                  holdTopUpPrep = false;
                  markTopUpPrepHit();
                  await topUpPrepGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pk,
                  rootAccount: PAYER.address,
                  limitMicro: 625_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadA = ThreadId.make("thread:abort-topup-prep-a");
                const threadB = ThreadId.make("thread:abort-topup-prep-b");
                yield* ledger.allowThread(threadA, "unusual");
                yield* ledger.allowThread(threadB, "unusual");

                // Drain Lane 0 (240k of 250k).
                expect(
                  (yield* channel.runModelCall({
                    threadId: threadA,
                    rootThreadId: threadA,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "drain-625",
                  })).text,
                ).toBe("ok");

                // Trigger a top-up on Thread A and Stop during eth_estimateGas (before POSTing top-up).
                holdTopUpPrep = true;
                const ctrl = makeTestAbortController();
                const f = yield* Effect.forkChild(
                  Effect.result(
                    channel.runModelCall({
                      threadId: threadA,
                      rootThreadId: threadA,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "abort-topup-prep",
                      signal: ctrl.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => topUpPrepHit);
                ctrl.abort();
                releaseTopUpPrep();
                yield* Fiber.join(f);

                // Thread B must open & succeed cleanly without refresh_key and with 0 leaked top-ups!
                const rB = yield* channel.runModelCall({
                  threadId: threadB,
                  rootThreadId: threadB,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "sibling-b-ok",
                });
                expect(rB.text).toBe("ok");
                expect(sim.stats().topUps).toBe(0);

                const settled = yield* channel
                  .settleAll()
                  .pipe(Effect.as(true), Effect.timeoutOption(Duration.seconds(3)));
                expect(Option.isSome(settled)).toBe(true);
                expect(sim.stats().openChannels).toBe(0);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => {
            releaseTopUpPrep();
            return Effect.promise(() => sim.close());
          },
        );

        // Case 2: Raw gateway 500 with RPC URL in body through executeChatCompletion (/inference/v1 path)
        // must be sanitized so no RPC URL leaks.
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const raw500Fetch = makeGatedVoucherFetch(sim.gatewayUrl, {
                onPrompt: () =>
                  new Response(
                    JSON.stringify({
                      error: {
                        message: "RPC failed at http://127.0.0.1:49999/secret-rpc-token",
                      },
                    }),
                    { status: 500, headers: { "content-type": "application/json" } },
                  ),
              });
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: raw500Fetch,
                monthlySpendAllowanceUsd: 10,
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:sanitize-500-route");
                yield* ledger.allowThread(threadId, "unusual");

                const res = yield* channel.executeChatCompletion({
                  threadId,
                  rootThreadId: threadId,
                  rawBody: JSON.stringify({
                    model: "deepseek/deepseek-chat-v3.1",
                    max_tokens: 100,
                    messages: [{ role: "user", content: "trigger-raw-500" }],
                  }),
                });
                expect(res.status).toBe(500);
                const text = yield* Effect.promise(() => res.text());
                expect(text).not.toContain("127.0.0.1");
                expect(text).not.toContain("http://");
                expect(text).not.toContain("secret-rpc-token");
                yield* channel.settleAll();
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "preserves settled spend when recovery closes an aborted fresh-key open before the tracker polls, ignores contradictory 500 error text, and sanitizes unpaid 4xx/5xx gateway responses",
    () =>
      Effect.gen(function* () {
        // Case 1a: Stop a fresh-key open -> open lands -> payee closes channel for $0.02 ->
        // first eth_getLogs returns [] -> tracker polls -> subsequent recoverOrphanedChannels finds
        // the $0.02 ChannelClosed log and confirms $0.02 (never zeroed!).
        const pkSettled =
          "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000280" as Hex;
        const akSettled = privateKeyToAccount(pkSettled);
        const authSettled = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akSettled.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let holdOpen1 = true;
        let markOpen1Hit!: () => void;
        const open1Hit = new Promise<void>((resolve) => {
          markOpen1Hit = resolve;
        });
        let releaseOpen1!: () => void;
        const open1Gate = new Promise<void>((resolve) => {
          releaseOpen1 = resolve;
        });
        let markOpen1Landed!: () => void;
        const open1Landed = new Promise<void>((resolve) => {
          markOpen1Landed = resolve;
        });
        let holdFirstTrackerPoll = false;
        let markTrackerReady!: () => void;
        const trackerReady = new Promise<void>((resolve) => {
          markTrackerReady = resolve;
        });
        let releaseTrackerPoll!: () => void;
        const trackerPollGate = new Promise<void>((resolve) => {
          releaseTrackerPoll = resolve;
        });
        let payeeClosed = false;
        let emptyLogServed = false;
        let markEmptyLogServed!: () => void;
        const emptyLogDone = new Promise<void>((resolve) => {
          markEmptyLogServed = resolve;
        });

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akSettled.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              overrideGetLogs: (logs) => {
                if (payeeClosed && !emptyLogServed) {
                  emptyLogServed = true;
                  queueMicrotask(() => markEmptyLogServed());
                  return [];
                }
                return logs;
              },
              onRpcBefore: async (method) => {
                if (holdOpen1 && method.startsWith("eth_sendRawTransaction")) {
                  holdOpen1 = false;
                  markOpen1Hit();
                  await open1Gate;
                  queueMicrotask(() => markOpen1Landed());
                } else if (holdFirstTrackerPoll && method === "eth_call") {
                  holdFirstTrackerPoll = false;
                  markTrackerReady();
                  await trackerPollGate;
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkSettled,
                  rootAccount: PAYER.address,
                  authorization: authSettled,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:payee-close-tracker-lag");
                yield* ledger.allowThread(threadId, "unusual");

                const ctrl = makeTestAbortController();
                const f = yield* Effect.forkChild(
                  Effect.result(
                    channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "stop-then-payee-close",
                      signal: ctrl.signal,
                    }),
                  ),
                );
                yield* Effect.promise(() => open1Hit);
                holdFirstTrackerPoll = true;
                ctrl.abort();
                yield* Fiber.join(f);

                // Land open, close as payee for $0.02, then release tracker so it hits eth_getLogs: []!
                releaseOpen1();
                yield* Effect.promise(() => open1Landed);
                yield* Effect.promise(() => trackerReady);
                sim.closeAllChannelsAsPayee(20_000n);
                payeeClosed = true;
                releaseTrackerPoll();
                yield* Effect.promise(() => emptyLogDone);

                // Let the tracker itself survive eth_getLogs: [], retain the record, re-poll, and
                // drive recovery once the real $0.02 ChannelClosed log is served (no premature manual recovery!).
                yield* channel.settleAll();

                expect(sim.stats().opens).toBe(1);
                expect(sim.stats().openChannels).toBe(0);
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.monthlyUsedUsd).toBeGreaterThanOrEqual(0.0199);
                expect(snap.charges.some((c) => c.confirmed && c.spentUsd >= 0.0199)).toBe(true);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => {
            releaseOpen1();
            releaseTrackerPoll();
            return Effect.promise(() => sim.close());
          },
        );

        // Case 1b: Synchronous 5xx path — gateway forwards open, payee closes for $0.02, gateway
        // returns HTTP 500, and first eth_getLogs returns [] -> MUST NOT open a 2nd channel or zero $0.02!
        const pkSync = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000285" as Hex;
        const akSync = privateKeyToAccount(pkSync);
        const authSync = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akSync.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let markSyncLanded!: () => void;
        const syncLanded = new Promise<void>((resolve) => {
          markSyncLanded = resolve;
        });
        let syncPayeeClosed = false;
        let syncEmptyServed = false;

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akSync.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              overrideGetLogs: (logs) => {
                if (syncPayeeClosed && !syncEmptyServed) {
                  syncEmptyServed = true;
                  return [];
                }
                return logs;
              },
              onRpcBefore: async (method) => {
                if (method.startsWith("eth_sendRawTransaction")) {
                  queueMicrotask(() => markSyncLanded());
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const closeThen500 = makeForwardThenContradictory500Fetch(
                sim.gatewayUrl,
                "Internal Payment Error",
                syncLanded.then(() => {
                  sim.closeAllChannelsAsPayee(20_000n);
                  syncPayeeClosed = true;
                }),
              );
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: closeThen500,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkSync,
                  rootAccount: PAYER.address,
                  authorization: authSync,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:payee-close-sync-500-lag");
                yield* ledger.allowThread(threadId, "unusual");

                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "payee-close-then-500",
                  }),
                );
                expect(err.status).toBe(500);

                // Recovery sees the real $0.02 ChannelClosed log on next query; zero duplicate opens!
                yield* channel.recoverOrphanedChannels();
                yield* channel.settleAll();

                expect(sim.stats().opens).toBe(1);
                expect(sim.stats().openChannels).toBe(0);
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.monthlyUsedUsd).toBeGreaterThanOrEqual(0.0199);
                expect(snap.charges.some((c) => c.confirmed && c.spentUsd >= 0.0199)).toBe(true);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 2: Contradictory gateway 500 text ("KeyAlreadyExists" / "SpendingLimitExceeded") after
        // forwarding a real open MUST NOT delete recovery records or silently double-open!
        for (const [idx, errText] of (
          ["KeyAlreadyExists", "SpendingLimitExceeded"] as const
        ).entries()) {
          const pkC =
            `0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a00029${idx}` as Hex;
          const akC = privateKeyToAccount(pkC);
          const authC = yield* Effect.promise(async () => {
            const auth = KeyAuthorization.from({
              address: akC.address,
              chainId: BigInt(CHAIN_ID),
              type: "secp256k1",
              expiry: SCOPED_KEY_EXPIRY,
              limits: [{ token: TOKEN, limit: 2_000_000n }],
            });
            const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
            const r = BigInt(`0x${sig.slice(2, 66)}`);
            const s = BigInt(`0x${sig.slice(66, 130)}`);
            const v = Number.parseInt(sig.slice(130, 132), 16);
            return KeyAuthorization.serialize(
              KeyAuthorization.from(auth, {
                signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
              }),
            );
          });
          let markLanded!: () => void;
          const openLanded = new Promise<void>((resolve) => {
            markLanded = resolve;
          });

          yield* Effect.acquireUseRelease(
            Effect.promise(() =>
              startSimulatedTempoGateway({
                amountUsd: "0.02",
                unitType: "request",
                omitSuggestedDeposit: true,
                streamCostMicro: 20_000n,
                scopedKey: {
                  accessKey: akC.address,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000n,
                  initiallyRegistered: false,
                },
                onRpcBefore: async (method) => {
                  if (method.startsWith("eth_sendRawTransaction")) {
                    // Schedule markLanded right after synchronous sendRaw finishes.
                    queueMicrotask(() => markLanded());
                  }
                },
              }),
            ),
            (sim) =>
              Effect.gen(function* () {
                const layer = makeTempoTestLayer({
                  gatewayUrl: sim.gatewayUrl,
                  rpcUrl: sim.rpcUrl,
                  baseFetch: makeForwardThenContradictory500Fetch(
                    sim.gatewayUrl,
                    errText,
                    openLanded,
                  ),
                  monthlySpendAllowanceUsd: 10,
                  scopedKeyConfig: {
                    payerKey: pkC,
                    rootAccount: PAYER.address,
                    authorization: authC,
                    limitMicro: 2_000_000,
                  },
                });
                yield* Effect.gen(function* () {
                  const ledger = yield* SpendLedger.SpendLedger;
                  const channel = yield* TempoChannel.TempoChannel;
                  const threadId = ThreadId.make(`thread:contradictory-${idx}`);
                  yield* ledger.allowThread(threadId, "unusual");

                  const err = yield* Effect.flip(
                    channel.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: `contradictory-${errText}`,
                    }),
                  );
                  expect(err.status).toBe(500);

                  yield* channel.settleAll();
                  yield* channel.recoverOrphanedChannels();

                  // Single open only (never silent duplicate open!), closed cleanly with zero locked deposit!
                  expect(sim.stats().opens).toBe(1);
                  expect(sim.stats().openChannels).toBe(0);
                  expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                }).pipe(Effect.provide(layer));
              }),
            (sim) => Effect.promise(() => sim.close()),
          );
        }

        // Case 3: Unpaid initial gateway 500 (RFC-9457 with RPC URL) and 400 context-overflow
        // (with >200-char message, JSON-encoded metadata.raw containing quoted HTTPS:// and wss:// URLs)
        // on executeChatCompletion: URLs are redacted without breaking JSON escaping, while overflow
        // text and metadata.raw survive intact and remain valid JSON for Pi compaction.
        const decodeUnknownJson = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));
        const nestedRawJson = JSON.stringify({
          detail: "context_length_exceeded: maximum context length is 131072 tokens",
          url: "HTTPS://127.0.0.1:49999/secret-rpc",
          ws: "wss://127.0.0.1:49999/secret-ws",
        });
        const overflowBody = JSON.stringify({
          error: {
            message:
              "Provider returned error: This endpoint's maximum context length is 131072 tokens. However, you requested about 145000 tokens (140000 of text input, 5000 of output). Please reduce the length of either one and retry against http://127.0.0.1:49999/secret-rpc.",
            code: 400,
            metadata: {
              raw: nestedRawJson,
              provider_name: "DeepSeek",
            },
          },
        });
        for (const [status, body] of [
          [
            500,
            JSON.stringify({
              type: "https://paymentauth.org/problems/internal-error",
              title: "Internal Payment Error",
              status: 500,
              detail: "RPC http://127.0.0.1:49999/secret-rpc failed",
            }),
          ],
          [400, overflowBody],
        ] as const) {
          const layer = makeTempoTestLayer({
            gatewayUrl: "http://127.0.0.1:19999",
            rpcUrl: "http://127.0.0.1:19998",
            baseFetch: makeUnpaidErrorFetch("http://127.0.0.1:19999", status, body),
            monthlySpendAllowanceUsd: 10,
          });
          yield* Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make(`thread:unpaid-sanitize-${status}`);
            yield* ledger.allowThread(threadId, "unusual");

            const res = yield* channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                max_tokens: 100,
                messages: [{ role: "user", content: `unpaid-${status}` }],
              }),
            });
            expect(res.status).toBe(status);
            const text = yield* Effect.promise(() => res.text());
            expect(text).not.toContain("127.0.0.1");
            expect(text).not.toMatch(/(?:https?|wss?):\/\//i);
            expect(text).not.toContain("secret-rpc");
            expect(text).not.toContain("secret-ws");
            if (status === 400) {
              expect(text).toContain("maximum context length is 131072 tokens");
              const outer = (yield* decodeUnknownJson(text)) as {
                readonly error?: { readonly metadata?: { readonly raw?: string } };
              };
              const inner = (yield* decodeUnknownJson(outer.error?.metadata?.raw ?? "")) as {
                readonly detail?: string;
                readonly url?: string;
                readonly ws?: string;
              };
              expect(inner.detail).toContain("context_length_exceeded");
              expect(inner.url).toBe("[redacted]");
              expect(inner.ws).toBe("[redacted]");
            }
          }).pipe(Effect.provide(layer));
        }

        // Case 4: Go \u0026-escaped query URLs & apostrophes in 4xx + slash-escaped https:\/\/ in 5xx
        // MUST be fully redacted without leaking secret query parameters or breaking JSON validity.
        const goEscaped400 = JSON.stringify({
          error: {
            message: "Provider returned error: context length exceeded",
            metadata: {
              raw: '{"detail":"context_length_exceeded","url":"https://rpc.example.com/v1?chain=1\\u0026key=SECRET_TOKEN","quote":"https://rpc.example.com/v1/foo\'bar?key=SECRET2"}',
            },
          },
        });
        const slashEscaped500 = JSON.stringify({
          error: {
            message: "Upstream https:\\/\\/127.0.0.1:49999\\/secret-rpc failed",
          },
        });
        for (const [status, body] of [
          [400, goEscaped400],
          [500, slashEscaped500],
        ] as const) {
          const layer = makeTempoTestLayer({
            gatewayUrl: "http://127.0.0.1:19999",
            rpcUrl: "http://127.0.0.1:19998",
            baseFetch: makeUnpaidErrorFetch("http://127.0.0.1:19999", status, body),
            monthlySpendAllowanceUsd: 10,
          });
          yield* Effect.gen(function* () {
            const ledger = yield* SpendLedger.SpendLedger;
            const channel = yield* TempoChannel.TempoChannel;
            const threadId = ThreadId.make(`thread:redact-escaped-${status}`);
            yield* ledger.allowThread(threadId, "unusual");

            const res = yield* channel.executeChatCompletion({
              threadId,
              rootThreadId: threadId,
              rawBody: JSON.stringify({
                model: "deepseek/deepseek-chat-v3.1",
                max_tokens: 100,
                messages: [{ role: "user", content: `escaped-${status}` }],
              }),
            });
            expect(res.status).toBe(status);
            const text = yield* Effect.promise(() => res.text());
            expect(text).not.toContain("SECRET_TOKEN");
            expect(text).not.toContain("SECRET2");
            expect(text).not.toContain("secret-rpc");
            expect(text).not.toContain("127.0.0.1");
            yield* decodeUnknownJson(text);
          }).pipe(Effect.provide(layer));
        }

        // Case 5: Payee closes a fresh-key open for $0.02 while eth_getLogs returns [] for >301s ->
        // recovery MUST NOT falsely confirm $0 after 301s, and MUST confirm exact $0.02 once logs return!
        const pkAged = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a00029a" as Hex;
        const akAged = privateKeyToAccount(pkAged);
        const authAged = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akAged.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let markAgedLanded!: () => void;
        const agedLanded = new Promise<void>((resolve) => {
          markAgedLanded = resolve;
        });
        let forceEmptyLogs = false;

        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akAged.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              overrideGetLogs: (logs) => (forceEmptyLogs ? [] : logs),
              onRpcBefore: async (method) => {
                if (method.startsWith("eth_sendRawTransaction")) {
                  queueMicrotask(() => markAgedLanded());
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const closeThen500 = makeForwardThenContradictory500Fetch(
                sim.gatewayUrl,
                "Internal Payment Error",
                agedLanded.then(() => {
                  sim.closeAllChannelsAsPayee(20_000n);
                  forceEmptyLogs = true;
                }),
              );
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: closeThen500,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkAged,
                  rootAccount: PAYER.address,
                  authorization: authAged,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:aged-payee-close-empty-logs");
                yield* ledger.allowThread(threadId, "unusual");

                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "aged-payee-close",
                  }),
                );
                expect(err.status).toBe(500);

                // Age the opening recovery record by 301s while logs remain empty.
                const stored = yield* ledger.channelStore.list();
                const openingRow = stored.find((r) => r.key.startsWith("opening:"));
                expect(openingRow).toBeDefined();
                const parsedRec = JSON.parse(openingRow!.value) as { createdAtMs?: number };
                parsedRec.createdAtMs = (parsedRec.createdAtMs ?? 0) - 301_000;
                yield* ledger.channelStore.set(openingRow!.key, JSON.stringify(parsedRec));

                // Recovery MUST NOT falsely confirm $0 or delete the recovery record!
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);
                const duringOutage = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(duringOutage.charges.some((c) => c.confirmed && c.spentUsd === 0)).toBe(
                  false,
                );

                // Restore logs -> next recovery pass confirms exact $0.02 and clears recovery!
                forceEmptyLogs = false;
                yield* channel.recoverOrphanedChannels();
                yield* channel.settleAll();
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                const afterRestore = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(afterRestore.monthlyUsedUsd).toBeGreaterThanOrEqual(0.0199);
                expect(afterRestore.charges.some((c) => c.confirmed && c.spentUsd >= 0.0199)).toBe(
                  true,
                );
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case 6: Fresh-key open gets 503 before landing, resend registers the key first and
        // returns HTTP 200 -> recovery immediately finalizes the superseded open to $0 confirmed
        // with zero unresolved/pending charges!
        const pkSup = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a00029b" as Hex;
        const akSup = privateKeyToAccount(pkSup);
        const authSup = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akSup.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akSup.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const dropFirstOpen503 = makeDropFirstAuthorizedOpenFetch(sim.gatewayUrl, 503);
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: dropFirstOpen503,
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkSup,
                  rootAccount: PAYER.address,
                  authorization: authSup,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:superseded-503-retry");
                yield* ledger.allowThread(threadId, "unusual");

                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "first-open-503",
                  }),
                );
                expect(err.status).toBe(503);

                // Resend registers the key first and succeeds with HTTP 200.
                const ok = yield* channel.runModelCall({
                  threadId,
                  rootThreadId: threadId,
                  model: "deepseek/deepseek-chat-v3.1",
                  prompt: "resend-succeeds",
                });
                expect(ok.text).toBe("ok");

                // Recovery + settle immediately clears the superseded first open to $0 confirmed!
                yield* channel.recoverOrphanedChannels();
                yield* channel.settleAll();
                expect(sim.stats().opens).toBe(1);
                expect(sim.stats().openChannels).toBe(0);
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.monthlyHeldUsd).toBe(0);
                expect(snap.monthlyUsedUsd).toBeCloseTo(0.02, 4);
                expect(snap.charges.every((c) => c.confirmed)).toBe(true);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "resolves already-registered failed opens via 18h Est. fallback, rejects cached/swapped key status as $0 proof, and persists supersession across restarts",
    () =>
      Effect.gen(function* () {
        // Case A (Opus R25 #1): Already-registered key failed open (503 before chain) stays pending at 301s
        // (never falsely confirms $0) and resolves via the 18h fallback as Est. instead of sticking forever.
        const pkReg = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a0002a1" as Hex;
        const akReg = privateKeyToAccount(pkReg);
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akReg.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: true,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const layer = makeTempoTestLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                baseFetch: makeDropFirstAuthorizedOpenFetch(sim.gatewayUrl, 503),
                monthlySpendAllowanceUsd: 10,
                scopedKeyConfig: {
                  payerKey: pkReg,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000,
                },
              });
              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:reg-key-failed-open");
                yield* ledger.allowThread(threadId, "unusual");

                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "reg-503",
                  }),
                );
                expect(err.status).toBe(503);

                const stored = yield* ledger.channelStore.list();
                const openingRow = stored.find((r) => r.key.startsWith("opening:"));
                expect(openingRow).toBeDefined();
                const rec = JSON.parse(openingRow!.value) as { createdAtMs?: number };

                // At 301s: must still remain pending (never confirm $0 without proof).
                rec.createdAtMs = (yield* Clock.currentTimeMillis) - 301_000;
                yield* ledger.channelStore.set(openingRow!.key, JSON.stringify(rec));
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);

                // Past 18h: falls through to estimated settlement so the warning does not stick forever.
                rec.createdAtMs = (yield* Clock.currentTimeMillis) - 19 * 60 * 60 * 1_000;
                yield* ledger.channelStore.set(openingRow!.key, JSON.stringify(rec));
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.charges.some((c) => c.estimated && c.spentUsd >= 0.0199)).toBe(true);
              }).pipe(Effect.provide(layer));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case B (Astra R25 #1 + Opus R25 #2): Cached unregistered status during RPC outage AND a rotated
        // unregistered fallback key MUST NOT confirm a real $0.02 payee-closed charge as $0 at 301s.
        const pkOut = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a0002a2" as Hex;
        const akOut = privateKeyToAccount(pkOut);
        const pkNew = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a0002a3" as Hex;
        const authOut = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akOut.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        let markOutLanded!: () => void;
        const outLanded = new Promise<void>((resolve) => {
          markOutLanded = resolve;
        });
        let outEmptyLogs = false;
        let failKeyReadsRemaining = 0;
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akOut.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
              overrideGetLogs: (logs) => (outEmptyLogs ? [] : logs),
              onRpcBefore: async (method, fnName) => {
                if (method.startsWith("eth_sendRawTransaction")) {
                  queueMicrotask(() => markOutLanded());
                } else if (fnName === "getKey" && failKeyReadsRemaining > 0) {
                  failKeyReadsRemaining -= 1;
                  throw new Error("Simulated keychain RPC outage");
                }
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const originalSigner: TempoSigningConfig = {
                payerKey: pkOut,
                url: sim.gatewayUrl,
                chainId: CHAIN_ID,
                rpcUrl: sim.rpcUrl,
                rootAccount: PAYER.address,
                authorization: authOut,
                limitMicro: 2_000_000,
              };
              let activeSigner: TempoSigningConfig | undefined = originalSigner;
              const walletLayer = makeTempoWalletLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                resolveSigningConfig: () => activeSigner,
                resolveSigningConfigBySigner: (signer) =>
                  signer.toLowerCase() === akOut.address.toLowerCase() &&
                  activeSigner?.payerKey === pkOut
                    ? activeSigner
                    : undefined,
              });
              const sqliteLayer = SqlitePersistence.layerMemory;
              const ledgerLayer = SpendLedger.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    sqliteLayer,
                    ServerSettingsService.layerTest({
                      monthlySpendAllowanceUsd: 10,
                    }),
                  ),
                ),
              );
              const closeThen500 = makeForwardThenContradictory500Fetch(
                sim.gatewayUrl,
                "Internal Payment Error",
                outLanded.then(() => {
                  sim.closeAllChannelsAsPayee(20_000n);
                  outEmptyLogs = true;
                }),
              );
              const channelLayer = Layer.effect(
                TempoChannel.TempoChannel,
                TempoChannel.makeTempoChannel({ baseFetch: closeThen500, idleCloseMs: 60_000 }),
              ).pipe(Layer.provide(Layer.mergeAll(ledgerLayer, walletLayer, NodeCrypto.layer)));

              yield* Effect.gen(function* () {
                const sql = yield* SqlClient.SqlClient;
                const ledger = yield* SpendLedger.SpendLedger;
                const channel = yield* TempoChannel.TempoChannel;
                const threadId = ThreadId.make("thread:cached-and-swapped-key");
                yield* ledger.allowThread(threadId, "unusual");

                const err = yield* Effect.flip(
                  channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "outage-payee-close",
                  }),
                );
                expect(err.status).toBe(500);

                const stored = yield* ledger.channelStore.list();
                const openingRow = stored.find((r) => r.key.startsWith("opening:"));
                expect(openingRow).toBeDefined();
                const parsedRec = JSON.parse(openingRow!.value) as { createdAtMs?: number };
                parsedRec.createdAtMs = (yield* Clock.currentTimeMillis) - 301_000;
                yield* ledger.channelStore.set(openingRow!.key, JSON.stringify(parsedRec));

                // 1) Fail both readScopedKeyStatus getKey retries (forcing cached unregistered fallback)
                // while allowing connectTempoSigner to succeed -> MUST NOT confirm $0!
                failKeyReadsRemaining = 2;
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);

                // 2) Rotating to a different unregistered fallback key MUST NOT confirm $0 either!
                failKeyReadsRemaining = 0;
                activeSigner = {
                  payerKey: pkNew,
                  url: sim.gatewayUrl,
                  chainId: CHAIN_ID,
                  rpcUrl: sim.rpcUrl,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000,
                };
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);

                // 3) Restoring closure logs persists verifiedSettledMicro before writing to the ledger
                // even during a sustained keychain outage, and settles exact $0.02 even if the first
                // ledger write fails, logs later disappear, and the signing key has expired/disconnected!
                activeSigner = originalSigner;
                failKeyReadsRemaining = 100;
                outEmptyLogs = false;
                yield* sql`CREATE TRIGGER block_early_ledger_update BEFORE UPDATE ON spend_ledger BEGIN SELECT RAISE(ABORT, 'simulated ledger failure'); END`;
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(1);
                expect(failKeyReadsRemaining).toBe(100);
                yield* sql`DROP TRIGGER block_early_ledger_update`;

                // Now drop logs AND remove signing config (expired/disconnected key) -> persisted evidence still confirms exact $0.02!
                outEmptyLogs = true;
                activeSigner = undefined;
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                expect(failKeyReadsRemaining).toBe(100);
                yield* channel.settleAll();
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.monthlyUsedUsd).toBeGreaterThanOrEqual(0.0199);
                expect(snap.charges.some((c) => c.confirmed && c.spentUsd >= 0.0199)).toBe(true);

                // 4) Expired/missing signing config (`activeSigner = undefined`) still recovers aged
                // (>290k blocks / ~40h old) ChannelClosed logs via bounded 99k-block historical chunks!
                const expiredChannelId =
                  "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" as Hex;
                const threadExpired = ThreadId.make("thread:expired-key-closure-log");
                yield* ledger.allowThread(threadExpired, "unusual");
                yield* ledger.reserve({
                  rootThreadId: threadExpired,
                  threadId: threadExpired,
                  chargeId: "model:expired-key:1",
                  source: "tempo",
                  label: "deepseek/deepseek-chat-v3.1",
                  amountMicro: 20_000,
                  isToolCall: false,
                });
                yield* ledger.settle({
                  chargeId: "model:expired-key:1",
                  heldMicro: 20_000,
                  actualMicro: 20_000,
                  confirmed: false,
                  externalId: expiredChannelId,
                });
                sim.setBlockNumber(400_000n);
                sim.emitSyntheticClosedLog(expiredChannelId, 10_000n, 110_000n);
                outEmptyLogs = false;
                yield* ledger.channelStore.set(
                  `opening:${expiredChannelId}`,
                  JSON.stringify({
                    channelId: expiredChannelId,
                    cumulativeAmount: "20000",
                    chatUrl: `${sim.gatewayUrl}/v1/chat/completions`,
                    chainId: CHAIN_ID,
                    rpcUrl: sim.rpcUrl,
                    storeNamespace: `chan:${threadExpired}:g0`,
                    signerAddress: akOut.address,
                    opened: true,
                    createdAtMs: (yield* Clock.currentTimeMillis) - 40 * 60 * 60 * 1_000,
                  }),
                );
                yield* channel.recoverOrphanedChannels();
                expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                const snapExpired = yield* ledger.snapshot({ rootThreadId: threadExpired });
                expect(snapExpired.monthlyUsedUsd).toBeCloseTo(0.03, 4);
                expect(snapExpired.currentThreadBudget?.spentUsd).toBeCloseTo(0.01, 4);
                expect(snapExpired.charges.some((c) => c.confirmed && c.spentUsd === 0.01)).toBe(
                  true,
                );
              }).pipe(
                Effect.provide(Layer.mergeAll(sqliteLayer, ledgerLayer, walletLayer, channelLayer)),
              );
            }),
          (sim) => Effect.promise(() => sim.close()),
        );

        // Case C (Astra R25 #2 + Opus R25 #3): Service restart before retry (and after retry) preserves
        // durable `keyauth:` supersession proof in SQLite so recovery immediately settles superseded open to $0.
        const pkRestart =
          "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a0002a4" as Hex;
        const akRestart = privateKeyToAccount(pkRestart);
        const authRestart = yield* Effect.promise(async () => {
          const auth = KeyAuthorization.from({
            address: akRestart.address,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        });
        yield* Effect.acquireUseRelease(
          Effect.promise(() =>
            startSimulatedTempoGateway({
              amountUsd: "0.02",
              unitType: "request",
              omitSuggestedDeposit: true,
              streamCostMicro: 20_000n,
              scopedKey: {
                accessKey: akRestart.address,
                rootAccount: PAYER.address,
                limitMicro: 2_000_000n,
                initiallyRegistered: false,
              },
            }),
          ),
          (sim) =>
            Effect.gen(function* () {
              const sharedLedgerLayer = SpendLedger.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    SqlitePersistence.layerMemory,
                    ServerSettingsService.layerTest({
                      monthlySpendAllowanceUsd: 10,
                    }),
                  ),
                ),
              );
              const sharedWalletLayer = makeTempoWalletLayer({
                gatewayUrl: sim.gatewayUrl,
                rpcUrl: sim.rpcUrl,
                scopedKeyConfig: {
                  payerKey: pkRestart,
                  rootAccount: PAYER.address,
                  authorization: authRestart,
                  limitMicro: 2_000_000,
                },
              });
              const sharedBase = Layer.mergeAll(
                sharedLedgerLayer,
                sharedWalletLayer,
                NodeCrypto.layer,
              );

              yield* Effect.gen(function* () {
                const ledger = yield* SpendLedger.SpendLedger;
                const threadId = ThreadId.make("thread:restart-supersession");
                yield* ledger.allowThread(threadId, "unusual");

                // Process 1: fresh-key open gets 503 before landing, then shuts down.
                const ch1Layer = Layer.effect(
                  TempoChannel.TempoChannel,
                  TempoChannel.makeTempoChannel({
                    baseFetch: makeDropFirstAuthorizedOpenFetch(sim.gatewayUrl, 503),
                    idleCloseMs: 60_000,
                  }),
                );
                yield* Effect.gen(function* () {
                  const ch1 = yield* TempoChannel.TempoChannel;
                  const err = yield* Effect.flip(
                    ch1.runModelCall({
                      threadId,
                      rootThreadId: threadId,
                      model: "deepseek/deepseek-chat-v3.1",
                      prompt: "before-restart-503",
                    }),
                  );
                  expect(err.status).toBe(503);
                  yield* ch1.settleAll();
                }).pipe(Effect.provide(ch1Layer));

                // Process 2 (simulated restart with fresh in-memory state): retries and succeeds with HTTP 200.
                const ch2Layer = Layer.effect(
                  TempoChannel.TempoChannel,
                  TempoChannel.makeTempoChannel({ idleCloseMs: 60_000 }),
                );
                yield* Effect.gen(function* () {
                  const ch2 = yield* TempoChannel.TempoChannel;
                  const ok = yield* ch2.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: "after-restart-retry",
                  });
                  expect(ok.text).toBe("ok");
                  yield* ch2.settleAll();
                }).pipe(Effect.provide(ch2Layer));

                // Machine offline ~40h: the superseding open's closure is now outside the newest log chunk.
                for (const row of yield* ledger.channelStore.list()) {
                  if (!row.key.startsWith("opening:")) continue;
                  const createdAtMs = (yield* Clock.currentTimeMillis) - 40 * 60 * 60 * 1_000;
                  yield* ledger.channelStore.set(
                    row.key,
                    JSON.stringify({ ...JSON.parse(row.value), createdAtMs }),
                  );
                }
                sim.setBlockNumber(290_000n);

                // Process 3 (another restart before recovery runs): recovery reads durable `keyauth:` proof
                // from SQLite and immediately clears the superseded Process-1 open to $0 confirmed!
                const ch3Layer = Layer.effect(
                  TempoChannel.TempoChannel,
                  TempoChannel.makeTempoChannel({ idleCloseMs: 60_000 }),
                );
                yield* Effect.gen(function* () {
                  const ch3 = yield* TempoChannel.TempoChannel;
                  yield* ch3.recoverOrphanedChannels();
                  expect(yield* ch3.getUnsettledChannelCount()).toBe(0);
                }).pipe(Effect.provide(ch3Layer));

                expect(sim.stats().opens).toBe(1);
                expect(sim.stats().openChannels).toBe(0);
                const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                expect(snap.monthlyHeldUsd).toBe(0);
                expect(snap.monthlyUsedUsd).toBeCloseTo(0.02, 4);
                expect(snap.charges.every((c) => c.confirmed)).toBe(true);
              }).pipe(Effect.provide(sharedBase));
            }),
          (sim) => Effect.promise(() => sim.close()),
        );
      }),
  );

  it.live(
    "falls back to OpenRouter public /api/v1/models when Tempo gateway /v1/models returns 404",
    () =>
      Effect.gen(function* () {
        const seenUrls: Array<string> = [];
        const fakeFetch: typeof fetch = async (input) => {
          const url =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          seenUrls.push(url);
          if (url === "https://openrouter.mpp.tempo.xyz/v1/models") {
            return new Response("Not Found", { status: 404 });
          }
          if (url === "https://openrouter.ai/api/v1/models") {
            return new Response(
              JSON.stringify({ data: [{ id: "deepseek/deepseek-flash-latest" }] }),
              {
                status: 200,
                headers: { "content-type": "application/json" },
              },
            );
          }
          return new Response("Unexpected", { status: 500 });
        };

        const layer = makeTempoTestLayer({
          gatewayUrl: "https://openrouter.mpp.tempo.xyz",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 20,
        });
        yield* Effect.gen(function* () {
          const channel = yield* TempoChannel.TempoChannel;
          const res = yield* channel.listModels();
          expect(res.status).toBe(200);
          const json = (yield* Effect.promise(() => res.json())) as {
            data: Array<{ id: string }>;
          };
          expect(json.data[0]?.id).toBe("deepseek/deepseek-flash-latest");
          expect(seenUrls).toEqual([
            "https://openrouter.mpp.tempo.xyz/v1/models",
            "https://openrouter.ai/api/v1/models",
          ]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.live(
    "routes Boundless mainnet streams with x-mpp-metered-stream, omits OpenRouter max_price, and resolves Boundless catalog models in runModelCall",
    () =>
      Effect.gen(function* () {
        const seenRequests: Array<{
          url: string;
          meteredHeader: string | null;
          body: Record<string, unknown> | null;
        }> = [];
        const fakeFetch: typeof fetch = async (input, init) => {
          const url =
            typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url === "https://inference.boundless.network/api/catalog") {
            return new Response(
              JSON.stringify({
                currency: "USD",
                unit: "per_million_tokens",
                data: [
                  {
                    id: "deepseek/deepseek-v4.1-flash-1214",
                    name: "DeepSeek V4.1 Flash 1214",
                    contextTokens: 1_048_576,
                    inputPerMillionTokens: 0.098,
                    outputPerMillionTokens: 0.29,
                    cachedInputPerMillionTokens: 0.002,
                    serving: true,
                    supports: ["text", "reasoning", "tool-use"],
                  },
                ],
              }),
              { status: 200, headers: { "content-type": "application/json" } },
            );
          }
          if (url === "https://openrouter.ai/api/v1/models") {
            return new Response("{}", { status: 404 });
          }
          const headers = new Headers(
            init?.headers ?? (input instanceof Request ? input.headers : undefined),
          );
          const rawBody =
            typeof init?.body === "string"
              ? init.body
              : input instanceof Request
                ? await input.clone().text()
                : null;
          seenRequests.push({
            url,
            meteredHeader: headers.get("x-mpp-metered-stream"),
            body: rawBody ? (JSON.parse(rawBody) as Record<string, unknown>) : null,
          });
          // Free 200 response verifies probe URL, headers, and payload cleanly without chain spend.
          return new Response(
            JSON.stringify({
              choices: [{ message: { content: "ok" }, finish_reason: "stop" }],
              usage: { prompt_tokens: 4, completion_tokens: 1 },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        };

        const layer = makeTempoTestLayer({
          gatewayUrl: "https://openrouter.mpp.tempo.xyz",
          chainId: Chain.mainnet.id,
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 20,
        });
        yield* Effect.gen(function* () {
          const channel = yield* TempoChannel.TempoChannel;
          const catalog = yield* channel.listBoundlessModels();
          expect(catalog.map((m) => m.id)).toEqual(["deepseek/deepseek-v4.1-flash-1214"]);

          // Direct streaming call with backend: "boundless" routes to Boundless MPP with x-mpp-metered-stream: 1.
          const streamRes = yield* channel.executeChatCompletion({
            threadId: ThreadId.make("thread-boundless-1"),
            rootThreadId: ThreadId.make("thread-boundless-1"),
            backend: "boundless",
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-v4.1-flash-1214",
              stream: true,
              messages: [{ role: "user", content: "hi" }],
            }),
          });
          expect(streamRes.status).toBe(200);

          // runModelCall auto-routes catalog-matched Boundless models without needing an explicit prefix.
          const toolRes = yield* channel.runModelCall({
            threadId: ThreadId.make("thread-boundless-1"),
            rootThreadId: ThreadId.make("thread-boundless-1"),
            model: "deepseek/deepseek-v4.1-flash-1214",
            prompt: "ping",
            reason: "test boundless routing",
          });
          expect(toolRes.text).toBe("ok");

          expect(seenRequests).toHaveLength(2);
          expect(seenRequests[0]?.url).toBe(
            "https://api.inference.boundless.network/mpp/v1/chat/completions",
          );
          expect(seenRequests[0]?.meteredHeader).toBe("1");
          expect(seenRequests[0]?.body?.provider).toBeUndefined();

          expect(seenRequests[1]?.url).toBe(
            "https://api.inference.boundless.network/mpp/v1/chat/completions",
          );
          expect(seenRequests[1]?.meteredHeader).toBe("1");
          expect(seenRequests[1]?.body?.model).toBe("deepseek/deepseek-v4.1-flash-1214");

          // Non-streaming Boundless request omits x-mpp-metered-stream.
          const nonStreamRes = yield* channel.executeChatCompletion({
            threadId: ThreadId.make("thread-boundless-1"),
            rootThreadId: ThreadId.make("thread-boundless-1"),
            backend: "boundless",
            rawBody: JSON.stringify({
              model: "deepseek/deepseek-v4.1-flash-1214",
              stream: false,
              messages: [{ role: "user", content: "hi" }],
            }),
          });
          expect(nonStreamRes.status).toBe(200);
          expect(seenRequests[2]?.meteredHeader).toBeNull();

          // On Tempo mainnet without an OPENROUTER_API_KEY, non-Boundless requests return 402
          // instead of hitting upfront-billed openrouter.mpp.tempo.xyz.
          const blocked = yield* Effect.flip(
            channel.executeChatCompletion({
              threadId: ThreadId.make("thread-boundless-1"),
              rootThreadId: ThreadId.make("thread-boundless-1"),
              rawBody: JSON.stringify({
                model: "google/gemini-3-flash",
                stream: true,
                messages: [{ role: "user", content: "hi" }],
              }),
            }),
          );
          expect(blocked.status).toBe(402);
          expect(blocked.message).toMatch(/Boundless/i);
        }).pipe(Effect.provide(layer));

        // When OPENROUTER_API_KEY is also configured on Tempo mainnet, OpenRouter requests bill
        // direct OpenRouter credits per token while Boundless still uses Tempo.
        const withOrLayer = makeTempoTestLayer({
          gatewayUrl: "https://openrouter.mpp.tempo.xyz",
          chainId: Chain.mainnet.id,
          openRouterKey: "sk-or-direct-test",
          baseFetch: fakeFetch,
          monthlySpendAllowanceUsd: 20,
        });
        yield* Effect.gen(function* () {
          const channel = yield* TempoChannel.TempoChannel;
          const orRes = yield* channel.executeChatCompletion({
            threadId: ThreadId.make("thread-boundless-or"),
            rootThreadId: ThreadId.make("thread-boundless-or"),
            rawBody: JSON.stringify({
              model: "google/gemini-3-flash",
              stream: false,
              messages: [{ role: "user", content: "hi" }],
            }),
          });
          expect(orRes.status).toBe(200);
          expect(seenRequests[seenRequests.length - 1]?.url).toBe(
            "https://openrouter.ai/api/v1/chat/completions",
          );
        }).pipe(Effect.provide(withOrLayer));
      }),
  );

  it.effect(
    "self-registers an unregistered scoped key on-chain when gateways reject inline keyAuthorization (OpenRouter 402 and Boundless 500)",
    () =>
      Effect.gen(function* () {
        const { channelEscrowScopes } = yield* Effect.promise(() => import("./TempoWallet.ts"));
        const { toFunctionSelector } = yield* Effect.promise(() => import("viem"));
        const transferSelector = toFunctionSelector("transfer(address,uint256)");
        const makeTransferScopedAuth = async (accessAddress: Address) => {
          const auth = KeyAuthorization.from({
            address: accessAddress,
            chainId: BigInt(CHAIN_ID),
            type: "secp256k1",
            expiry: SCOPED_KEY_EXPIRY,
            limits: [{ token: TOKEN, limit: 2_000_000n }],
            scopes: [...channelEscrowScopes(), { address: TOKEN, selector: transferSelector }],
          });
          const sig = await PAYER.sign({ hash: KeyAuthorization.getSignPayload(auth) });
          const r = BigInt(`0x${sig.slice(2, 66)}`);
          const s = BigInt(`0x${sig.slice(66, 130)}`);
          const v = Number.parseInt(sig.slice(130, 132), 16);
          return KeyAuthorization.serialize(
            KeyAuthorization.from(auth, {
              signature: { type: "secp256k1", r, s, yParity: v >= 27 ? v - 27 : v },
            }),
          );
        };

        const cases: ReadonlyArray<{
          readonly label: string;
          readonly mode: "openrouter_402" | "openrouter_402_replaced" | "boundless_500";
          readonly pk: Hex;
        }> = [
          {
            label: "openrouter-402",
            mode: "openrouter_402",
            pk: "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000901",
          },
          {
            label: "openrouter-402-replaced",
            mode: "openrouter_402_replaced",
            pk: "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000903",
          },
          {
            label: "boundless-500",
            mode: "boundless_500",
            pk: "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000902",
          },
        ];

        for (const { label, mode, pk } of cases) {
          const ak = privateKeyToAccount(pk);
          const authHex = yield* Effect.promise(() => makeTransferScopedAuth(ak.address));
          yield* Effect.acquireUseRelease(
            Effect.promise(() =>
              startSimulatedTempoGateway({
                amountUsd: "0.02",
                unitType: "request",
                omitSuggestedDeposit: true,
                streamCostMicro: 20_000n,
                scopedKey: {
                  accessKey: ak.address,
                  rootAccount: PAYER.address,
                  limitMicro: 2_000_000n,
                  initiallyRegistered: false,
                },
              }),
            ),
            (sim) =>
              Effect.gen(function* () {
                const layer = makeTempoTestLayer({
                  gatewayUrl: sim.gatewayUrl,
                  rpcUrl: sim.rpcUrl,
                  scopedKeyConfig: {
                    payerKey: pk,
                    rootAccount: PAYER.address,
                    authorization: authHex,
                    limitMicro: 2_000_000,
                  },
                  baseFetch: makeRejectInlineKeyAuthFetch(sim.gatewayUrl, mode),
                  monthlySpendAllowanceUsd: 10,
                });
                yield* Effect.gen(function* () {
                  const ledger = yield* SpendLedger.SpendLedger;
                  const channel = yield* TempoChannel.TempoChannel;
                  const threadId = ThreadId.make(`thread:inline-reject:${label}`);
                  yield* ledger.allowThread(threadId, "unusual");

                  const result = yield* channel.runModelCall({
                    threadId,
                    rootThreadId: threadId,
                    model: "deepseek/deepseek-chat-v3.1",
                    prompt: `hello-${label}`,
                  });
                  expect(result.text).toBe("ok");
                  expect(sim.stats().registrations).toBe(1);
                  expect(sim.stats().opens).toBe(1);

                  yield* channel.settleAll();
                  expect(yield* channel.getUnsettledChannelCount()).toBe(0);
                  const snap = yield* ledger.snapshot({ rootThreadId: threadId });
                  expect(snap.monthlyUsedUsd).toBeCloseTo(0.02, 4);
                }).pipe(Effect.provide(layer));
              }),
            (sim) => Effect.promise(() => sim.close()),
          );
        }
      }),
  );
});
