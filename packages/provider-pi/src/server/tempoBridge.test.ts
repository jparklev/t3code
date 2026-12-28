import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import { Mppx, Store, tempo } from "mppx/server";
import { Session } from "mppx/tempo";
import {
  type Address,
  type Hex,
  createClient,
  custom,
  decodeFunctionData,
  defineChain,
  encodeAbiParameters,
  encodeEventTopics,
  encodeFunctionResult,
  zeroHash,
} from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { Transaction } from "viem/tempo";
import { pathusd } from "viem/tokens";
import { extractPiTempoConfig, openPiTempoBridge, stripPiTempoEnv } from "./tempoBridge.ts";

const CHAIN_ID = 42431;
const ESCROW = Session.Precompile.Protocol.tip20ChannelEscrow;
const TOKEN = pathusd(CHAIN_ID).address;
const PAYER_KEY = "0xac0974bec39a17e36ba6a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80" as const;
const PAYER = privateKeyToAccount(PAYER_KEY);
const PAYEE = privateKeyToAccount(
  "0x59c6995e998f97a5a0044966f094538a009d74290f5811cfba6a6b4d238ff944",
);
const testChain = defineChain({
  id: CHAIN_ID,
  name: "Tempo Testnet Sim",
  nativeCurrency: { name: "pathUSD", symbol: "pathUSD", decimals: 6 },
  rpcUrls: { default: { http: ["http://localhost"] } },
  blockExplorers: {
    default: { name: "Tempo Testnet Explorer", url: "https://explore.testnet.tempo.xyz" },
  },
});

function createSimulator() {
  let txCounter = 0;
  const receipts = new Map<Hex, Record<string, unknown>>();
  const channels = new Map<Hex, { deposit: bigint; settled: bigint; closeRequestedAt: number }>();

  const sendRaw = (rawTx: Hex): Hex => {
    txCounter += 1;
    const txHash = `0x${txCounter.toString(16).padStart(64, "0")}` as Hex;
    const tx = Transaction.deserialize(rawTx as `0x76${string}`);
    const callData = tx.calls?.find((c) => c.data)?.data;
    if (!callData) throw new Error("missing calldata");
    const decoded = decodeFunctionData({ abi: Session.Precompile.escrowAbi, data: callData });

    if (decoded.functionName === "open") {
      const [payee, operator, token, deposit, salt, rawAuth] = decoded.args;
      const authorizedSigner = BigInt(rawAuth) === 0n ? PAYER.address : rawAuth;
      const expiringNonceHash = Session.Precompile.Channel.computeExpiringNonceHash(
        Session.Precompile.Channel.transactionForExpiringNonceHash({ transaction: tx }),
        { sender: PAYER.address },
      );
      const channelId = Session.Precompile.Channel.computeId({
        payer: PAYER.address,
        payee,
        operator,
        token,
        salt,
        authorizedSigner,
        expiringNonceHash,
        chainId: CHAIN_ID,
        escrow: ESCROW,
      });
      channels.set(channelId, { deposit, settled: 0n, closeRequestedAt: 0 });
      const topics = encodeEventTopics({
        abi: Session.Precompile.escrowAbi,
        eventName: "ChannelOpened",
        args: { channelId, payer: PAYER.address, payee },
      });
      const data = encodeAbiParameters(
        [
          { name: "operator", type: "address" },
          { name: "token", type: "address" },
          { name: "authorizedSigner", type: "address" },
          { name: "salt", type: "bytes32" },
          { name: "expiringNonceHash", type: "bytes32" },
          { name: "deposit", type: "uint96" },
        ],
        [operator, token, authorizedSigner, salt, expiringNonceHash, deposit],
      );
      receipts.set(txHash, {
        status: "0x1",
        transactionHash: txHash,
        blockNumber: `0x${txCounter.toString(16)}`,
        logs: [{ address: ESCROW, topics, data, logIndex: "0x0" }],
      });
      return txHash;
    }

    if (decoded.functionName === "close") {
      const [descriptor, _cumulative, captureAmount] = decoded.args;
      const channelId = Session.Precompile.Channel.computeId({
        ...descriptor,
        chainId: CHAIN_ID,
        escrow: ESCROW,
      });
      const state = channels.get(channelId);
      if (!state) throw new Error("channel not found");
      const settledToPayee = captureAmount - state.settled;
      const refundedToPayer = state.deposit - captureAmount;
      channels.delete(channelId);
      const topics = encodeEventTopics({
        abi: Session.Precompile.escrowAbi,
        eventName: "ChannelClosed",
        args: { channelId, payer: descriptor.payer, payee: descriptor.payee },
      });
      const data = encodeAbiParameters(
        [
          { name: "settledToPayee", type: "uint96" },
          { name: "refundedToPayer", type: "uint96" },
        ],
        [settledToPayee, refundedToPayer],
      );
      receipts.set(txHash, {
        status: "0x1",
        transactionHash: txHash,
        blockNumber: `0x${txCounter.toString(16)}`,
        logs: [{ address: ESCROW, topics, data, logIndex: "0x0" }],
      });
      return txHash;
    }

    throw new Error(`unexpected fn ${decoded.functionName}`);
  };

  const makeClient = (account: typeof PAYER) =>
    createClient({
      account,
      chain: testChain,
      transport: custom(
        {
          async request(args) {
            if (args.method === "eth_chainId") return `0x${CHAIN_ID.toString(16)}`;
            if (args.method === "eth_getTransactionCount") return `0x${txCounter.toString(16)}`;
            if (args.method === "eth_estimateGas") return "0x30d40";
            if (args.method === "eth_maxPriorityFeePerGas" || args.method === "eth_gasPrice")
              return "0x1";
            if (args.method === "eth_getBlockByNumber") {
              return {
                number: `0x${Math.max(1, txCounter).toString(16)}`,
                baseFeePerGas: "0x1",
                timestamp: "0x6950a000",
              };
            }
            if (args.method === "eth_sendRawTransaction") return sendRaw((args.params as [Hex])[0]);
            if (args.method === "eth_sendRawTransactionSync") {
              return receipts.get(sendRaw((args.params as [Hex])[0]));
            }
            if (args.method === "eth_getTransactionReceipt") {
              return receipts.get((args.params as [Hex])[0]) ?? null;
            }
            if (args.method === "eth_call") {
              const call = (args.params as [{ to?: Address; data?: Hex }])[0];
              const data = call.data ?? "0x";
              if (data.startsWith("0x70a08231") || data.startsWith("0xdd62ed3e")) {
                return encodeAbiParameters([{ type: "uint256" }], [100_000_000n]);
              }
              if (call.to?.toLowerCase() === "0xaaaaaaaa00000000000000000000000000000000") {
                return zeroHash;
              }
              try {
                const fn = decodeFunctionData({ abi: Session.Precompile.escrowAbi, data });
                if (fn.functionName === "getChannel") {
                  const descriptor = fn.args[0];
                  const id = Session.Precompile.Channel.computeId({
                    ...descriptor,
                    chainId: CHAIN_ID,
                    escrow: ESCROW,
                  });
                  const state = channels.get(id) ?? {
                    settled: 0n,
                    deposit: 0n,
                    closeRequestedAt: 0,
                  };
                  return encodeFunctionResult({
                    abi: Session.Precompile.escrowAbi,
                    functionName: "getChannel",
                    result: { descriptor, state },
                  });
                }
                if (fn.functionName === "getChannelState") {
                  const state = channels.get(fn.args[0]) ?? {
                    settled: 0n,
                    deposit: 0n,
                    closeRequestedAt: 0,
                  };
                  return encodeFunctionResult({
                    abi: Session.Precompile.escrowAbi,
                    functionName: "getChannelState",
                    result: state,
                  });
                }
              } catch {
                // fall through
              }
              return encodeAbiParameters([{ type: "uint256" }], [0n]);
            }
            throw new Error(`unexpected rpc ${args.method}`);
          },
        },
        { retryCount: 0 },
      ),
    });

  return { makeClient, channels };
}

describe("tempoBridge", () => {
  it("extracts Tempo config and strips private key from child environments", () => {
    const env: NodeJS.ProcessEnv = {
      PATH: "/usr/bin",
      T3_TEMPO_URL: "http://127.0.0.1:8787/",
      T3_TEMPO_PAYER_KEY: PAYER_KEY,
      T3_TEMPO_MAX_DEPOSIT: "5",
    };
    const config = extractPiTempoConfig(env);
    expect(config).toEqual({
      url: "http://127.0.0.1:8787",
      payerKey: PAYER_KEY,
      maxDeposit: "5",
    });
    const stripped = stripPiTempoEnv(env);
    expect(stripped.PATH).toBe("/usr/bin");
    expect(stripped.T3_TEMPO_PAYER_KEY).toBeUndefined();
    expect(stripped.T3_TEMPO_URL).toBeUndefined();
    expect(stripped.T3_TEMPO_MAX_DEPOSIT).toBeUndefined();

    const tip1011 = extractPiTempoConfig({
      T3_TEMPO_URL: "http://127.0.0.1:8787",
      T3_TEMPO_PAYER_KEY: `${PAYER_KEY}@0x18f77AA8c482BDEfE8F7b759C88DeBd81C644270`,
    });
    expect(tip1011).toEqual({
      url: "http://127.0.0.1:8787",
      payerKey: PAYER_KEY,
      rootAccount: "0x18f77AA8c482BDEfE8F7b759C88DeBd81C644270",
      maxDeposit: "2",
    });
  });

  it.effect(
    "authenticates loopback requests, streams metered SSE, and settles a Tempo receipt",
    () =>
      Effect.gen(function* () {
        const httpClient = yield* HttpClient.HttpClient;
        const sim = createSimulator();
        const serverMppx = Mppx.create({
          secretKey: "test-secret-key-at-least-32-bytes-long!!",
          methods: [
            tempo.session({
              account: PAYEE,
              chainId: CHAIN_ID,
              currencies: [TOKEN],
              getClient: () => sim.makeClient(PAYEE),
              store: Store.memory(),
              sse: true,
              reusableChallenges: true,
            }),
          ],
        });

        const proxyFetch: typeof globalThis.fetch = async (input, init) => {
          const req = input instanceof Request ? input : new Request(input, init);
          if (new URL(req.url).pathname === "/health") {
            return Response.json({ ok: true, chainId: CHAIN_ID });
          }
          const res = await serverMppx.session({
            amount: "0.000001",
            suggestedDeposit: "2",
            unitType: "token",
          })(req);
          if (res.status === 402) return res.challenge;
          try {
            return await res.withReceipt();
          } catch (error) {
            if (!Mppx.isMissingReceiptResponseError(error)) throw error;
          }
          return res.withReceipt(async function* (stream) {
            yield JSON.stringify({ choices: [{ delta: { content: "hi" } }] });
            await stream.charge(42n);
            yield JSON.stringify({ choices: [], usage: { cost: 0.000042 } });
          });
        };

        const bridge = yield* openPiTempoBridge(
          { url: "http://127.0.0.1:8787", payerKey: PAYER_KEY, maxDeposit: "2" },
          {
            account: PAYER,
            client: sim.makeClient(PAYER),
            fetch: proxyFetch,
          },
        );

        try {
          const baseUrl = bridge.environment.T3_PI_OPENROUTER_URL;
          const token = bridge.environment.OPENROUTER_API_KEY;
          const forbidden = yield* httpClient.execute(
            HttpClientRequest.post(`${baseUrl}/chat/completions`).pipe(
              HttpClientRequest.bodyText("{}"),
            ),
          );
          expect(forbidden.status).toBe(403);

          const ok = yield* httpClient.execute(
            HttpClientRequest.post(`${baseUrl}/chat/completions`).pipe(
              HttpClientRequest.setHeader("content-type", "application/json"),
              HttpClientRequest.setHeader("authorization", `Bearer ${token}`),
              HttpClientRequest.bodyText(
                JSON.stringify({ model: "deepseek/deepseek-v3.2", messages: [], stream: true }),
              ),
            ),
          );
          expect(ok.status).toBe(200);
          expect(yield* ok.text).toContain('"content":"hi"');

          const receipt = yield* bridge.settle();
          expect(receipt).toBeDefined();
          expect(receipt?.usd).toBe(0.000042);
          expect(receipt?.services).toEqual(["OpenRouter · Tempo"]);
          expect(receipt?.url).toMatch(
            /^https:\/\/explore\.testnet\.tempo\.xyz\/tx\/0x[0-9a-f]{64}$/,
          );
          expect(sim.channels.size).toBe(0);
        } finally {
          bridge.close();
        }
      }).pipe(Effect.provide(FetchHttpClient.layer)),
  );
});
