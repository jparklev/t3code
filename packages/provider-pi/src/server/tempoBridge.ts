// oxlint-disable-next-line effecttsgo/node-builtin-import -- Loopback server bridges Pi's OpenAI client to mppx.
import * as NodeHttp from "node:http";
import type { OrchestrationV2PaymentReceipt } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { Receipt } from "mppx";
import { Mppx, tempo } from "mppx/client";
import { Request as MppxRequest } from "mppx/server";
import { type Account, type Address, type Client, type Hex, createClient, http } from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { Account as TempoAccount, Chain } from "viem/tempo";

const TEMPO_URL_VAR = "T3_TEMPO_URL";
const TEMPO_PAYER_KEY_VAR = "T3_TEMPO_PAYER_KEY";
const TEMPO_MAX_DEPOSIT_VAR = "T3_TEMPO_MAX_DEPOSIT";
const TEMPO_RPC_URL_VAR = "T3_TEMPO_RPC_URL";

const TEMPO_ENV_VARS = new Set<string>([
  TEMPO_URL_VAR,
  TEMPO_PAYER_KEY_VAR,
  TEMPO_MAX_DEPOSIT_VAR,
  TEMPO_RPC_URL_VAR,
]);

const PRIVATE_KEY_PATTERN = /^0x[0-9a-fA-F]{64}$/;
const ACCESS_KEY_PATTERN = /^(0x[0-9a-fA-F]{64})@(0x[0-9a-fA-F]{40})$/;
const DEFAULT_MAX_DEPOSIT = "2";
const SETTLE_TIMEOUT_MS = 15_000;

export class PiTempoBridgeError extends Schema.TaggedError<PiTempoBridgeError>()(
  "PiTempoBridgeError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Unknown),
  },
) {}

const isPiTempoBridgeError = Schema.is(PiTempoBridgeError);

function generateBridgeToken(): string {
  // oxlint-disable-next-line effecttsgo/crypto-random-uuid -- Ephemeral loopback bearer token.
  return globalThis.crypto.randomUUID();
}

export interface PiTempoConfig {
  readonly url: string;
  readonly payerKey: Hex;
  /** When set, `payerKey` is a TIP-1011 scoped access key authorized for this root account. */
  readonly rootAccount?: Address;
  readonly maxDeposit: string;
  readonly rpcUrl?: string;
}

export interface PiTempoBridge {
  readonly environment: Readonly<Record<string, string>>;
  readonly settle: () => Effect.Effect<
    OrchestrationV2PaymentReceipt | undefined,
    PiTempoBridgeError
  >;
  readonly close: () => void;
}

interface ChannelEntry {
  readonly channelId: Hex;
  readonly descriptor?: unknown;
  readonly cumulativeAmount: bigint;
  readonly opened: boolean;
}

function parseHttpUrl(value: string | undefined): string | undefined {
  const trimmed = value?.trim();
  if (!trimmed) return undefined;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return undefined;
    return parsed.toString().replace(/\/+$/, "");
  } catch {
    return undefined;
  }
}

export function extractPiTempoConfig(env: NodeJS.ProcessEnv): PiTempoConfig | undefined {
  const url = parseHttpUrl(env[TEMPO_URL_VAR]);
  const rawKey = env[TEMPO_PAYER_KEY_VAR]?.trim();
  if (!url || !rawKey) return undefined;
  let payerKey: Hex;
  let rootAccount: Address | undefined;
  const accessMatch = ACCESS_KEY_PATTERN.exec(rawKey);
  if (accessMatch) {
    payerKey = accessMatch[1] as Hex;
    rootAccount = accessMatch[2] as Address;
  } else if (PRIVATE_KEY_PATTERN.test(rawKey)) {
    payerKey = rawKey as Hex;
  } else {
    return undefined;
  }
  const maxDepositRaw = env[TEMPO_MAX_DEPOSIT_VAR]?.trim();
  const maxDeposit =
    maxDepositRaw && Number.isFinite(Number(maxDepositRaw)) && Number(maxDepositRaw) > 0
      ? maxDepositRaw
      : DEFAULT_MAX_DEPOSIT;
  const rpcUrl = parseHttpUrl(env[TEMPO_RPC_URL_VAR]);
  return {
    url,
    payerKey,
    ...(rootAccount ? { rootAccount } : {}),
    maxDeposit,
    ...(rpcUrl ? { rpcUrl } : {}),
  };
}

export function stripPiTempoEnv(env: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const next: NodeJS.ProcessEnv = {};
  for (const [key, value] of Object.entries(env)) {
    if (!TEMPO_ENV_VARS.has(key)) next[key] = value;
  }
  return next;
}

async function resolveTempoChain(
  proxyUrl: string,
  baseFetch: typeof globalThis.fetch,
): Promise<typeof Chain.testnet | typeof Chain.mainnet> {
  try {
    const res = await baseFetch(`${proxyUrl}/health`, { signal: AbortSignal.timeout(3_000) });
    if (res.ok) {
      const json = (await res.json()) as { chainId?: unknown };
      if (json.chainId === Chain.testnet.id) return Chain.testnet;
      if (json.chainId === Chain.mainnet.id) return Chain.mainnet;
    }
  } catch {
    // Fall back to loopback -> testnet, remote -> mainnet.
  }
  const hostname = new URL(proxyUrl).hostname;
  return hostname === "127.0.0.1" || hostname === "localhost" || hostname === "::1"
    ? Chain.testnet
    : Chain.mainnet;
}

function explorerTxUrl(chain: typeof Chain.testnet | typeof Chain.mainnet, txHash: Hex): string {
  const base =
    chain.blockExplorers?.default?.url?.replace(/\/+$/, "") ??
    (chain.id === Chain.testnet.id
      ? "https://explore.testnet.tempo.xyz"
      : "https://explore.tempo.xyz");
  return `${base}/tx/${txHash}`;
}

export interface OpenPiTempoBridgeRuntimeOptions {
  readonly account?: Account;
  readonly client?: Client;
  readonly chain?: typeof Chain.testnet | typeof Chain.mainnet;
  readonly fetch?: typeof globalThis.fetch;
}

export const openPiTempoBridge = Effect.fn("openPiTempoBridge")(function* (
  config: PiTempoConfig,
  runtime?: OpenPiTempoBridgeRuntimeOptions,
) {
  return yield* Effect.tryPromise({
    try: async (): Promise<PiTempoBridge> => {
      const baseFetch = runtime?.fetch ?? globalThis.fetch;
      const chain = runtime?.chain ?? (await resolveTempoChain(config.url, baseFetch));
      const account =
        runtime?.account ??
        (config.rootAccount
          ? TempoAccount.fromSecp256k1(config.payerKey, { access: config.rootAccount })
          : privateKeyToAccount(config.payerKey));
      const client =
        runtime?.client ??
        createClient({
          account,
          chain,
          transport: http(config.rpcUrl),
        });
      const chatUrl = `${config.url}/v1/chat/completions`;
      const token = generateBridgeToken();

      let channel: ChannelEntry | undefined;
      let inFlight = 0;

      const makeMppx = () =>
        Mppx.create({
          polyfill: false,
          fetch: baseFetch,
          methods: [
            tempo.session({
              account,
              getClient: () => client,
              maxDeposit: config.maxDeposit,
              ...(chain.id === Chain.mainnet.id ? { autoSwap: true } : {}),
              onChannelUpdate: (entry) => {
                channel = entry as unknown as ChannelEntry;
              },
            }),
          ],
        });

      let mppx = makeMppx();

      const trackStream = (response: Response): Response => {
        if (!response.body) {
          inFlight = Math.max(0, inFlight - 1);
          return response;
        }
        let released = false;
        const release = () => {
          if (released) return;
          released = true;
          inFlight = Math.max(0, inFlight - 1);
        };
        const reader = response.body.getReader();
        const body = new ReadableStream<Uint8Array>({
          async pull(controller) {
            try {
              const { done, value } = await reader.read();
              if (done) {
                release();
                controller.close();
                return;
              }
              controller.enqueue(value);
            } catch (error) {
              release();
              controller.error(error);
            }
          },
          async cancel(reason) {
            release();
            await reader.cancel(reason).catch(() => {});
          },
        });
        return new Response(body, { status: response.status, headers: response.headers });
      };

      const server = NodeHttp.createServer(
        MppxRequest.toNodeListener(async (request) => {
          if (request.headers.get("authorization") !== `Bearer ${token}`) {
            return new Response(null, { status: 403 });
          }
          const pathname = new URL(request.url).pathname;
          if (request.method === "GET" && pathname === "/v1/models") {
            return baseFetch(`${config.url}/v1/models`, { signal: request.signal });
          }
          if (request.method !== "POST" || pathname !== "/v1/chat/completions") {
            return new Response(null, { status: 404 });
          }
          inFlight += 1;
          try {
            const response = await mppx.fetch(chatUrl, {
              method: "POST",
              signal: request.signal,
              body: await request.text(),
              headers: {
                "content-type": "application/json",
                accept: "text/event-stream",
              },
            });
            return trackStream(response);
          } catch (error) {
            inFlight = Math.max(0, inFlight - 1);
            throw error;
          }
        }),
      );

      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(0, "127.0.0.1", () => {
          server.off("error", reject);
          resolve();
        });
      });
      const address = server.address();
      if (!address || typeof address === "string") {
        server.close();
        throw new PiTempoBridgeError({ message: "Failed to bind Tempo loopback bridge port." });
      }

      return {
        environment: {
          T3_PI_OPENROUTER_URL: `http://127.0.0.1:${address.port}/v1`,
          OPENROUTER_API_KEY: token,
        },
        settle: () =>
          Effect.tryPromise({
            try: async (): Promise<OrchestrationV2PaymentReceipt | undefined> => {
              if (inFlight > 0 || !channel?.opened) return undefined;
              const { channelId, descriptor, cumulativeAmount } = channel;
              channel = undefined;
              const response = await mppx.fetch(chatUrl, {
                method: "POST",
                signal: AbortSignal.timeout(SETTLE_TIMEOUT_MS),
                context: {
                  action: "close",
                  channelId,
                  descriptor,
                  cumulativeAmountRaw: String(cumulativeAmount),
                },
              } as RequestInit);
              mppx = makeMppx();
              const receipt = Receipt.fromResponse(response) as { txHash?: Hex; spent?: string };
              const spentRaw = BigInt(receipt.spent ?? "0");
              if (!receipt.txHash || spentRaw <= 0n) return undefined;
              return {
                url: explorerTxUrl(chain, receipt.txHash),
                usd: Number(spentRaw) / 1e6,
                services: ["OpenRouter · Tempo"],
                transactionUrls: [],
              };
            },
            catch: (cause) =>
              isPiTempoBridgeError(cause)
                ? cause
                : new PiTempoBridgeError({
                    message: "Tempo channel settlement failed.",
                    cause,
                  }),
          }),
        close: () => {
          server.close();
          server.closeAllConnections();
        },
      };
    },
    catch: (cause) =>
      isPiTempoBridgeError(cause)
        ? cause
        : new PiTempoBridgeError({
            message: "Failed to open Tempo bridge.",
            cause,
          }),
  });
});
