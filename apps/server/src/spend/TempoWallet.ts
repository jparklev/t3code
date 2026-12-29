import { IsoDateTime, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { SpendTempoPendingConnect, SpendWalletBalance } from "@t3tools/contracts/spend";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { AccessToken, Accounts, Challenge as AccountsChallenge, Store } from "accounts/lite";
import { device } from "accounts/plugins";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import { Session } from "mppx/tempo";
import { KeyAuthorization } from "ox/tempo";
import {
  type Account,
  type Address,
  type Client,
  type Hex,
  createClient,
  formatUnits,
  http,
  toFunctionSelector,
  zeroAddress,
} from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { getGasPrice } from "viem/actions";
import { Account as TempoAccount, Actions, Addresses, Chain } from "viem/tempo";
import { ousd, pathusd } from "viem/tokens";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as SpendLedger from "./SpendLedger.ts";

const TEMPO_WALLET_SECRET_KEY = "t3-spend-tempo-wallet";
const TEMPO_THREAD_KEYS_SECRET_KEY = "t3-spend-tempo-thread-keys";
const TEMPO_CLIENT_ID = "cli:t3-code";
export const TEMPO_ESCROW = Session.Precompile.Protocol.tip20ChannelEscrow as Address;
/** On-chain gas buffer reserved inside TIP-1011 scoped access key limits so default deposits don't revert. */
export const TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO = 25_000;
const DEFAULT_MONTHLY_LIMIT_USD = 20;
const MONTHLY_PERIOD_SECONDS = 30 * 86_400;
const DEFAULT_EXPIRY_DAYS = 30;
const THREAD_KEY_EXPIRY_SECONDS = 86_400;
const THREAD_KEY_EXPIRY_SKEW_SECONDS = 300;
const BALANCE_CACHE_TTL_MS = 15_000;
const TEMPO_WALLET_MANAGE_URL = "https://wallet.tempo.xyz";
export const DEFAULT_TEMPO_OPENROUTER_URL = "https://openrouter.mpp.tempo.xyz";

const PRIVATE_KEY_PATTERN = /^0x[0-9a-fA-F]{64}$/;
const ACCESS_KEY_PATTERN = /^(0x[0-9a-fA-F]{64})@(0x[0-9a-fA-F]{40})$/;

const REVOKED_THREAD_KEY_PREFIX = "revoked-thread-key:";

const StoredTempoWalletStruct = Schema.Struct({
  account: Schema.TemplateLiteral(["0x", Schema.String]),
  key: Schema.TemplateLiteral(["0x", Schema.String]),
  expires: Schema.Number,
  dailyMicro: Schema.Number,
  chainId: Schema.Number,
  authorization: Schema.optionalKey(Schema.TemplateLiteral(["0x", Schema.String])),
});
const StoredTempoWalletSchema = Schema.fromJsonString(StoredTempoWalletStruct);
export type StoredTempoWallet = typeof StoredTempoWalletSchema.Type;
const decodeStoredTempoWallet = Schema.decodeOption(StoredTempoWalletSchema);
const encodeStoredTempoWallet = Schema.encodeSync(StoredTempoWalletSchema);

const StoredThreadKeysSchema = Schema.fromJsonString(
  Schema.Struct({
    byThread: Schema.Record(Schema.String, StoredTempoWalletStruct),
    bySigner: Schema.Record(Schema.String, StoredTempoWalletStruct),
  }),
);
const decodeStoredThreadKeys = Schema.decodeOption(StoredThreadKeysSchema);
const decodeOpeningRecord = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      signerAddress: Schema.optional(Schema.String),
    }),
  ),
);
const encodeStoredThreadKeys = Schema.encodeSync(StoredThreadKeysSchema);

export interface TempoSigningConfig {
  readonly url: string;
  readonly payerKey: Hex;
  readonly rootAccount?: Address;
  readonly authorization?: Hex;
  readonly chainId: number;
  readonly limitMicro?: number;
  readonly expectedRecipients?: ReadonlyArray<Address>;
  readonly rpcUrl?: string;
}

const ADDRESS_PATTERN = /^0x[0-9a-fA-F]{40}$/;

function parseExpectedRecipients(raw: string | undefined): ReadonlyArray<Address> | undefined {
  if (!raw?.trim()) return undefined;
  const list = raw
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry): entry is Address => ADDRESS_PATTERN.test(entry));
  return list.length > 0 ? list : undefined;
}

type VerifiedTempoAccessToken = Awaited<
  ReturnType<ReturnType<typeof AccessToken.create>["verify"]>
>;

/** Verifies a TIP-1011 access key's exact token limit, period, 4 escrow scopes, and bounded expiry. */
function verifyKeyAuthorizationPolicy(input: {
  readonly parsedAuth: ReturnType<typeof KeyAuthorization.fromRpc>;
  readonly privateKey: Hex;
  readonly chainId: number;
  readonly expectedLimitMicro: number;
  readonly expectedPeriodSeconds: number;
  readonly nowMs: number;
  readonly maxExpirySeconds: number;
}): { readonly expirySec: number } {
  const derivedSigner = privateKeyToAccount(input.privateKey).address.toLowerCase();
  if (input.parsedAuth.address.toLowerCase() !== derivedSigner) {
    throw new Error("Authorized access key address does not match the returned private key.");
  }
  if (input.parsedAuth.chainId !== BigInt(input.chainId)) {
    throw new Error("Authorized TIP-1011 access key chain ID does not match.");
  }

  const { address: expectedToken } = tempoTokenForChain(input.chainId);
  const limits = input.parsedAuth.limits ?? [];
  if (limits.length !== 1) {
    throw new Error("Authorized TIP-1011 access key must carry exactly one token spending limit.");
  }
  const matchingLimit = limits[0]!;
  if (matchingLimit.token.toLowerCase() !== expectedToken.toLowerCase()) {
    throw new Error("Authorized TIP-1011 access key limit token does not match.");
  }
  if (matchingLimit.limit !== BigInt(input.expectedLimitMicro)) {
    throw new Error("Authorized TIP-1011 access key limit does not match the requested budget.");
  }
  const actualPeriod =
    "period" in matchingLimit && typeof matchingLimit.period === "number"
      ? matchingLimit.period
      : 0;
  if (actualPeriod !== input.expectedPeriodSeconds) {
    throw new Error(
      "Authorized TIP-1011 access key limit period does not match the requested policy.",
    );
  }

  const allowedEscrowSelectors = new Set(
    channelEscrowScopes().map((scope) => scope.selector.toLowerCase()),
  );
  const transferSelectorLower = TIP20_TRANSFER_SELECTOR.toLowerCase();
  const returnedScopes = input.parsedAuth.scopes ?? [];
  if (returnedScopes.length === 0) {
    throw new Error("Authorized TIP-1011 access key must restrict allowed contract calls.");
  }
  const seenEscrowSelectors = new Set<string>();
  for (const scope of returnedScopes) {
    const targetLower = scope.address.toLowerCase();
    const selectorLower =
      "selector" in scope && typeof scope.selector === "string"
        ? scope.selector.toLowerCase()
        : undefined;
    if (
      targetLower === TEMPO_ESCROW.toLowerCase() &&
      selectorLower &&
      allowedEscrowSelectors.has(selectorLower)
    ) {
      seenEscrowSelectors.add(selectorLower);
      continue;
    }
    if (targetLower === expectedToken.toLowerCase() && selectorLower === transferSelectorLower) {
      continue;
    }
    throw new Error("Authorized TIP-1011 access key includes an unexpected call scope.");
  }
  if (seenEscrowSelectors.size !== allowedEscrowSelectors.size) {
    throw new Error(
      "Authorized TIP-1011 access key must include all four TIP-1034 escrow call scopes.",
    );
  }

  const nowSec = Math.floor(input.nowMs / 1000);
  const maxExpirySec = nowSec + input.maxExpirySeconds + THREAD_KEY_EXPIRY_SKEW_SECONDS;
  const expirySec = input.parsedAuth.expiry;
  if (
    expirySec == null ||
    !Number.isFinite(expirySec) ||
    expirySec <= nowSec ||
    expirySec > maxExpirySec
  ) {
    throw new Error("Authorized TIP-1011 access key expiry is outside the requested window.");
  }

  return { expirySec };
}

/** Verifies a TIP-1053 passkey budget authorization and enforces exact TIP-1011 limits, period, scopes, and expiry. */
export async function verifyBudgetAuthorizationSession(input: {
  readonly session: {
    readonly address?: Hex | undefined;
    readonly accessToken?: string | undefined;
    readonly accessKey?:
      | {
          readonly account: Address;
          readonly privateKey?: Hex | undefined;
          readonly chainId: number;
          readonly keyAuthorization: Parameters<typeof KeyAuthorization.fromRpc>[0];
        }
      | undefined;
  };
  readonly expectedAccount?: Address;
  readonly chainId: number;
  readonly challenge: string;
  readonly grantMicro: number;
  readonly expectedPeriodSeconds: number;
  readonly nowMs: number;
  readonly maxExpirySeconds?: number;
  readonly rpcUrl?: string;
  readonly verifyAccessToken?: (accessToken: string) => Promise<VerifiedTempoAccessToken>;
  readonly verifyChallenge?: typeof AccountsChallenge.verify;
}): Promise<{ readonly kind: "scoped_key"; readonly stored: StoredTempoWallet }> {
  const access = input.session.accessKey;
  if (!access || access.chainId !== input.chainId || !access.privateKey) {
    throw new Error("Tempo passkey response did not include a valid scoped access key.");
  }
  const expectedLower = (input.expectedAccount ?? access.account).toLowerCase();
  const signerAddress = (input.session.address ?? access.account).toLowerCase();
  if (signerAddress !== expectedLower) {
    throw new Error("Signed passkey does not match the connected Tempo wallet.");
  }
  if (access.account.toLowerCase() !== expectedLower) {
    throw new Error("Returned thread access key account does not match the connected wallet.");
  }
  if (!input.session.accessToken) {
    throw new Error("Tempo passkey response did not include a verifiable access token.");
  }

  const chain = tempoChainForId(input.chainId);
  const client = createClient({
    chain,
    transport: http(input.rpcUrl, { retryCount: 0 }),
  });

  const verifier = AccessToken.create(Accounts.from({ clientId: TEMPO_CLIENT_ID }));
  const verifiedToken = input.verifyAccessToken
    ? await input.verifyAccessToken(input.session.accessToken)
    : await verifier.verify({ accessToken: input.session.accessToken });

  const verifyChallengeFn = input.verifyChallenge ?? AccountsChallenge.verify;
  const verifiedProof = await verifyChallengeFn(client as never, {
    accessToken: verifiedToken,
    challenge: input.challenge,
    keyAuthorization: access.keyAuthorization as never,
  });

  if (verifiedProof.account.toLowerCase() !== expectedLower) {
    throw new Error("Verified TIP-1053 challenge proof does not match the connected Tempo wallet.");
  }

  const parsedAuth = KeyAuthorization.fromRpc(access.keyAuthorization);
  const derivedSigner = privateKeyToAccount(access.privateKey).address.toLowerCase();
  if (
    "accessKey" in verifiedProof &&
    typeof verifiedProof.accessKey === "string" &&
    verifiedProof.accessKey.toLowerCase() !== derivedSigner
  ) {
    throw new Error("Verified TIP-1053 access key does not match the returned key.");
  }

  const expectedLimitMicro =
    Math.max(1, Math.round(input.grantMicro)) + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO;
  const { expirySec } = verifyKeyAuthorizationPolicy({
    parsedAuth,
    privateKey: access.privateKey,
    chainId: input.chainId,
    expectedLimitMicro,
    expectedPeriodSeconds: input.expectedPeriodSeconds,
    nowMs: input.nowMs,
    maxExpirySeconds: input.maxExpirySeconds ?? THREAD_KEY_EXPIRY_SECONDS,
  });

  const authorization = KeyAuthorization.serialize(parsedAuth);
  return {
    kind: "scoped_key",
    stored: {
      account: access.account,
      key: access.privateKey,
      expires: expirySec * 1000,
      dailyMicro: expectedLimitMicro,
      chainId: input.chainId,
      authorization,
    },
  };
}

function makeAbortController(): AbortController {
  return new AbortController();
}

class TempoWalletError extends Schema.TaggedError<TempoWalletError>()("TempoWalletError", {
  message: Schema.String,
}) {}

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

function tempoChainForId(chainId: number) {
  return chainId === Chain.testnet.id ? Chain.testnet : Chain.mainnet;
}

export function tempoTokenForChain(chainId: number): {
  readonly address: Address;
  readonly unit: string;
} {
  if (chainId === Chain.testnet.id) {
    return { address: pathusd(Chain.testnet.id).address, unit: "pathUSD" };
  }
  return { address: ousd(Chain.mainnet.id).address, unit: "OUSD" };
}

const TIP20_TRANSFER_SELECTOR = toFunctionSelector("transfer(address,uint256)");
const MAX_KEY_REGISTRATION_FEE_MICRO = 20_000n;

export function channelEscrowScopes() {
  return [
    {
      address: TEMPO_ESCROW,
      selector: toFunctionSelector("open(address,address,address,uint96,bytes32,address)"),
    },
    {
      address: TEMPO_ESCROW,
      selector: toFunctionSelector(
        "topUp((address,address,address,address,bytes32,address,bytes32),uint96)",
      ),
    },
    {
      address: TEMPO_ESCROW,
      selector: toFunctionSelector(
        "requestClose((address,address,address,address,bytes32,address,bytes32))",
      ),
    },
    {
      address: TEMPO_ESCROW,
      selector: toFunctionSelector(
        "withdraw((address,address,address,address,bytes32,address,bytes32))",
      ),
    },
  ] as const;
}

function accessKeyScopes(chainId: number) {
  const { address: token } = tempoTokenForChain(chainId);
  return [...channelEscrowScopes(), { address: token, selector: TIP20_TRANSFER_SELECTOR }] as const;
}

export const TEMPO_RPC_UNAVAILABLE_MESSAGE =
  "Could not reach the Tempo network to verify your spending key. Try again.";

export type ScopedKeyStatus =
  | {
      readonly ok: true;
      readonly remainingMicro: number | undefined;
      readonly registered: boolean;
      readonly cached?: boolean;
      readonly revoked?: boolean;
    }
  | {
      readonly ok: false;
      readonly aborted?: boolean;
      readonly reason: string;
    };

const lastKnownScopedKeyStatus = new Map<
  string,
  { readonly remainingMicro: number; readonly registered: boolean }
>();
const scopedKeyCacheVersion = new Map<string, number>();
const pendingUncertainDebitsByKey = new Map<string, number>();

function scopedKeyCacheKey(config: TempoSigningConfig): string | undefined {
  if (!config.rootAccount) return undefined;
  const accessKeyAddress = privateKeyToAccount(config.payerKey).address;
  return `${config.chainId}:${config.rootAccount.toLowerCase()}:${accessKeyAddress.toLowerCase()}`;
}

function bumpScopedKeyCacheVersion(cacheKey: string): void {
  scopedKeyCacheVersion.set(cacheKey, (scopedKeyCacheVersion.get(cacheKey) ?? 0) + 1);
}

/**
 * Records that an access key is already registered on-chain (e.g. after `KeyAlreadyExists`),
 * bumping the cache version so stale unregistered reads cannot overwrite it.
 */
export function markScopedKeyRegistered(config: TempoSigningConfig): void {
  const cacheKey = scopedKeyCacheKey(config);
  if (!cacheKey) return;
  bumpScopedKeyCacheVersion(cacheKey);
  const cached = lastKnownScopedKeyStatus.get(cacheKey);
  const remainingMicro = cached?.remainingMicro ?? config.limitMicro;
  if (remainingMicro !== undefined) {
    lastKnownScopedKeyStatus.set(cacheKey, { remainingMicro, registered: true });
  }
}

/**
 * Reduces the cached on-chain remaining limit as soon as a channel open or top-up lands,
 * and bumps the cache version so any in-flight stale RPC read cannot overwrite the deposit.
 */
export function recordScopedKeyDeposit(config: TempoSigningConfig, depositedMicro: number): void {
  const cacheKey = scopedKeyCacheKey(config);
  if (!cacheKey || !Number.isFinite(depositedMicro) || depositedMicro <= 0) return;
  bumpScopedKeyCacheVersion(cacheKey);
  const cached = lastKnownScopedKeyStatus.get(cacheKey);
  const base = cached?.remainingMicro ?? config.limitMicro;
  if (base === undefined) return;
  lastKnownScopedKeyStatus.set(cacheKey, {
    remainingMicro: Math.max(0, Math.round(base - depositedMicro)),
    registered: true,
  });
}

/**
 * Tracks a sent-but-unconfirmed deposit separately from the RPC cache so a successful pre-landing
 * RPC read cannot wipe out the conservative debit before the transaction lands on-chain.
 */
export function beginUncertainScopedKeyDebit(
  config: TempoSigningConfig,
  amountMicro: number,
): (landed: boolean) => void {
  const cacheKey = scopedKeyCacheKey(config);
  const clamped = Math.max(0, Math.round(amountMicro));
  if (!cacheKey || clamped <= 0) return () => {};
  pendingUncertainDebitsByKey.set(
    cacheKey,
    (pendingUncertainDebitsByKey.get(cacheKey) ?? 0) + clamped,
  );
  let finished = false;
  return (landed: boolean) => {
    if (finished) return;
    finished = true;
    const next = Math.max(0, (pendingUncertainDebitsByKey.get(cacheKey) ?? 0) - clamped);
    if (next === 0) pendingUncertainDebitsByKey.delete(cacheKey);
    else pendingUncertainDebitsByKey.set(cacheKey, next);
    if (landed) {
      recordScopedKeyDeposit(config, clamped);
    }
  };
}

/**
 * Synchronous conservative estimate of remaining key allowance (accounting for any pending
 * uncertain debits), used only to choose between batched $0.25 top-ups and exact shortfalls.
 */
export function estimatedScopedKeyRemainingMicro(config: TempoSigningConfig): number | undefined {
  const cacheKey = scopedKeyCacheKey(config);
  if (!cacheKey) return config.limitMicro;
  const base = lastKnownScopedKeyStatus.get(cacheKey)?.remainingMicro ?? config.limitMicro;
  if (base === undefined) return undefined;
  return Math.max(0, base - (pendingUncertainDebitsByKey.get(cacheKey) ?? 0));
}

export async function readScopedKeyStatus(
  client: Client,
  config: TempoSigningConfig,
  signal?: AbortSignal,
): Promise<ScopedKeyStatus> {
  if (!config.rootAccount) {
    return { ok: true, remainingMicro: config.limitMicro, registered: true };
  }
  if (signal?.aborted) {
    return { ok: false, aborted: true, reason: "Request cancelled." };
  }
  const accessKeyAddress = privateKeyToAccount(config.payerKey).address;
  const cacheKey = `${config.chainId}:${config.rootAccount.toLowerCase()}:${accessKeyAddress.toLowerCase()}`;
  const { address: token } = tempoTokenForChain(config.chainId);
  const readClient: Client = signal
    ? createClient({
        chain: tempoChainForId(config.chainId),
        transport: http(config.rpcUrl, {
          retryCount: 0,
          timeout: 10_000,
          fetchOptions: { signal },
        }),
      })
    : client;

  let rpcFailures = 0;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    if (signal?.aborted) {
      return { ok: false, aborted: true, reason: "Request cancelled." };
    }
    const versionBefore = scopedKeyCacheVersion.get(cacheKey) ?? 0;
    try {
      const metadata = await Actions.accessKey.getMetadata(readClient, {
        account: config.rootAccount,
        accessKey: accessKeyAddress,
      });
      if (signal?.aborted) {
        return { ok: false, aborted: true, reason: "Request cancelled." };
      }
      if (metadata.isRevoked) {
        const revoked = { remainingMicro: 0, registered: true } as const;
        if ((scopedKeyCacheVersion.get(cacheKey) ?? 0) === versionBefore) {
          lastKnownScopedKeyStatus.set(cacheKey, revoked);
        }
        return { ok: true, ...revoked, revoked: true };
      }
      if (metadata.address === zeroAddress) {
        // If a deposit landed while this read was in flight, discard stale unregistered result and re-read.
        if ((scopedKeyCacheVersion.get(cacheKey) ?? 0) !== versionBefore) {
          continue;
        }
        const pendingUncertain = pendingUncertainDebitsByKey.get(cacheKey) ?? 0;
        if (config.limitMicro !== undefined) {
          lastKnownScopedKeyStatus.set(cacheKey, {
            remainingMicro: config.limitMicro,
            registered: false,
          });
        }
        return {
          ok: true,
          remainingMicro:
            config.limitMicro !== undefined
              ? Math.max(0, config.limitMicro - pendingUncertain)
              : undefined,
          registered: false,
        };
      }
      const remainingLimit = await Actions.accessKey.getRemainingLimit(readClient, {
        account: config.rootAccount,
        accessKey: accessKeyAddress,
        token,
      });
      if (signal?.aborted) {
        return { ok: false, aborted: true, reason: "Request cancelled." };
      }
      // Guard cache publication against intervening deposits so stale RPC reads never overwrite landed spend.
      if ((scopedKeyCacheVersion.get(cacheKey) ?? 0) !== versionBefore) {
        continue;
      }
      const raw =
        typeof remainingLimit === "object" && "remaining" in remainingLimit
          ? Number((remainingLimit as { readonly remaining: bigint }).remaining)
          : typeof remainingLimit === "bigint"
            ? Number(remainingLimit)
            : undefined;
      if (raw !== undefined && Number.isFinite(raw)) {
        const remainingMicro =
          config.limitMicro !== undefined ? Math.min(raw, config.limitMicro) : raw;
        lastKnownScopedKeyStatus.set(cacheKey, { remainingMicro, registered: true });
        const pendingUncertain = pendingUncertainDebitsByKey.get(cacheKey) ?? 0;
        return {
          ok: true,
          remainingMicro: Math.max(0, remainingMicro - pendingUncertain),
          registered: true,
        };
      }
      rpcFailures += 1;
    } catch {
      if (signal?.aborted) {
        return { ok: false, aborted: true, reason: "Request cancelled." };
      }
      rpcFailures += 1;
    }
    if (rpcFailures >= 2) break;
  }

  // Never inflate back to the original grant or wipe out pending uncertain debits on RPC failure.
  const cached = lastKnownScopedKeyStatus.get(cacheKey);
  if (cached) {
    const pendingUncertain = pendingUncertainDebitsByKey.get(cacheKey) ?? 0;
    return {
      ok: true,
      remainingMicro: Math.max(0, cached.remainingMicro - pendingUncertain),
      registered: cached.registered,
      cached: true,
    };
  }
  return {
    ok: false,
    reason: TEMPO_RPC_UNAVAILABLE_MESSAGE,
  };
}

function extractEnvTempoConfig(env: NodeJS.ProcessEnv): TempoSigningConfig | undefined {
  const url = parseHttpUrl(env.T3_TEMPO_URL);
  const rawKey = env.T3_TEMPO_PAYER_KEY?.trim();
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
  const rpcUrl = parseHttpUrl(env.T3_TEMPO_RPC_URL);
  const chainId =
    url.includes("127.0.0.1") || url.includes("localhost") ? Chain.testnet.id : Chain.mainnet.id;
  return {
    url,
    payerKey,
    ...(rootAccount ? { rootAccount } : {}),
    chainId,
    ...(rpcUrl ? { rpcUrl } : {}),
  };
}

function normalizeDeviceCode(code: unknown, kind: "connect" | "budget"): SpendTempoPendingConnect {
  const record = typeof code === "object" && code !== null ? (code as Record<string, unknown>) : {};
  const verificationUrl =
    (typeof record.verificationUriComplete === "string" && record.verificationUriComplete.trim()
      ? record.verificationUriComplete.trim()
      : undefined) ??
    (typeof record.verificationUri === "string" && record.verificationUri.trim()
      ? record.verificationUri.trim()
      : "https://id.tempo.xyz");
  const userCode =
    typeof record.userCode === "string" && record.userCode.trim()
      ? record.userCode.trim()
      : undefined;
  return {
    verificationUrl,
    ...(userCode ? { userCode } : {}),
    kind,
  };
}

function rewriteUnsponsoredTxFeeToken<T>(tx: T, preferredFeeToken: Address): T {
  if (typeof tx !== "object" || tx === null) return tx;
  const rec = tx as Record<string, unknown>;
  if (rec.feePayer || rec.feePayerSignature) return tx;
  if (
    typeof rec.feeToken === "string" &&
    rec.feeToken.toLowerCase() === preferredFeeToken.toLowerCase()
  ) {
    return tx;
  }
  return { ...rec, feeToken: preferredFeeToken } as T;
}

/**
 * Ensures unsponsored Tempo transactions (e.g. Boundless OUSD sessions advertising `feeToken: USDC.e`)
 * pay gas in the wallet's own TIP-20 token (OUSD on mainnet), keeping OUSD-only wallets and
 * OUSD-scoped TIP-1011 access keys working without a separate USDC.e balance.
 */
export function withUnsponsoredFeeToken(
  account: Account,
  client: Client,
  preferredFeeToken: Address,
): { readonly account: Account; readonly client: Client } {
  const originalSignTransaction = account.signTransaction?.bind(account);
  const wrappedAccount: Account = originalSignTransaction
    ? new Proxy(account, {
        get(target, prop, receiver) {
          if (prop === "signTransaction") {
            return (tx: unknown, options?: unknown) =>
              originalSignTransaction(
                rewriteUnsponsoredTxFeeToken(tx, preferredFeeToken) as never,
                options as never,
              );
          }
          return Reflect.get(target, prop, receiver);
        },
      })
    : account;

  const originalRequest = client.request.bind(client);
  const wrappedClient: Client = new Proxy(client, {
    get(target, prop, receiver) {
      if (prop === "account") return wrappedAccount;
      if (prop === "request") {
        return (args: { readonly method?: unknown; readonly params?: unknown }, opts?: unknown) => {
          if (
            (args?.method === "eth_fillTransaction" || args?.method === "eth_estimateGas") &&
            Array.isArray(args.params) &&
            args.params.length > 0
          ) {
            const first = args.params[0];
            const rewritten = rewriteUnsponsoredTxFeeToken(first, preferredFeeToken);
            if (rewritten !== first) {
              return originalRequest(
                { ...args, params: [rewritten, ...args.params.slice(1)] } as never,
                opts as never,
              );
            }
          }
          return originalRequest(args as never, opts as never);
        };
      }
      return Reflect.get(target, prop, receiver);
    },
  });

  return { account: wrappedAccount, client: wrappedClient };
}

export async function connectTempoSigner(input: {
  readonly account?: Address;
  readonly key: Hex;
  readonly chainId: number;
  readonly authorization?: Hex;
  readonly rpcUrl?: string;
  readonly signal?: AbortSignal;
}): Promise<{
  readonly account: Account;
  readonly client: Client;
  readonly chain: typeof Chain.testnet | typeof Chain.mainnet;
}> {
  const chain = tempoChainForId(input.chainId);
  const { address: preferredFeeToken } = tempoTokenForChain(input.chainId);
  const transport = http(input.rpcUrl, { retryCount: 0 });
  const wrap = (account: Account, client: Client) => ({
    ...withUnsponsoredFeeToken(account, client, preferredFeeToken),
    chain,
  });
  if (!input.account) {
    const eoa = privateKeyToAccount(input.key);
    return wrap(eoa, createClient({ account: eoa, chain, transport }));
  }

  const base = TempoAccount.fromSecp256k1(input.key, { access: input.account });
  const baseClient = createClient({ account: base, chain, transport });
  if (!input.authorization) {
    return wrap(base, baseClient);
  }

  const probeClient = input.signal
    ? createClient({
        account: base,
        chain,
        transport: http(input.rpcUrl, {
          retryCount: 0,
          timeout: 10_000,
          fetchOptions: { signal: input.signal },
        }),
      })
    : baseClient;
  const cacheKey = `${input.chainId}:${input.account.toLowerCase()}:${base.accessKeyAddress.toLowerCase()}`;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    if (input.signal?.aborted) {
      throw new DOMException("Request cancelled.", "AbortError");
    }
    try {
      const metadata = await Actions.accessKey.getMetadata(probeClient, {
        account: input.account,
        accessKey: base.accessKeyAddress,
      });
      if (metadata.isRevoked) {
        throw new Error("Tempo access key was revoked. Reconnect with your passkey.");
      }
      if (metadata.address.toLowerCase() === base.accessKeyAddress.toLowerCase()) {
        return wrap(base, baseClient);
      }
      if (metadata.address === zeroAddress && !lastKnownScopedKeyStatus.get(cacheKey)?.registered) {
        const auth = KeyAuthorization.deserialize(input.authorization);
        if (auth.signature && auth.address.toLowerCase() === base.accessKeyAddress.toLowerCase()) {
          const inline = TempoAccount.fromSecp256k1(input.key, {
            access: input.account,
            keyAuthorization: { ...auth, signature: auth.signature },
          });
          return wrap(inline, createClient({ account: inline, chain, transport }));
        }
      }
      return wrap(base, baseClient);
    } catch (error) {
      if (input.signal?.aborted) {
        throw new DOMException("Request cancelled.", "AbortError");
      }
      if (error instanceof Error && error.message.includes("revoked")) throw error;
    }
  }
  if (lastKnownScopedKeyStatus.get(cacheKey)?.registered) {
    return wrap(base, baseClient);
  }
  throw new Error(TEMPO_RPC_UNAVAILABLE_MESSAGE);
}

export type RegisterScopedKeyResult =
  | { readonly kind: "registered"; readonly txHash: Hex; readonly feeMicro: number }
  | { readonly kind: "already_registered" }
  | { readonly kind: "missing_transfer_scope"; readonly configurable: boolean }
  | { readonly kind: "failed"; readonly reason: string };

const inFlightKeyRegistrations = new Map<string, Promise<RegisterScopedKeyResult>>();

/**
 * Registers an unregistered TIP-1011 access key on-chain with one 0-value TIP-20 self-transfer
 * when a gateway declines inline `keyAuthorization` (e.g. TIP-1166 configurable passkey keys).
 * Because Tempo key authorizations are one-shot, a confirmed self-transfer also proves any prior
 * inline-authorized open transaction can never execute.
 */
export async function registerScopedKeyOnChain(input: {
  readonly config: TempoSigningConfig;
  readonly signal?: AbortSignal;
}): Promise<RegisterScopedKeyResult> {
  const { config, signal } = input;
  if (!config.rootAccount || !config.authorization) {
    return { kind: "failed", reason: "No scoped key authorization available to register." };
  }
  const base = TempoAccount.fromSecp256k1(config.payerKey, { access: config.rootAccount });
  const cacheKey = `${config.chainId}:${config.rootAccount.toLowerCase()}:${base.accessKeyAddress.toLowerCase()}`;
  const existing = inFlightKeyRegistrations.get(cacheKey);
  if (existing) return existing;

  const run = (async (): Promise<RegisterScopedKeyResult> => {
    const chain = tempoChainForId(config.chainId);
    const { address: token } = tempoTokenForChain(config.chainId);
    const transport = http(config.rpcUrl, {
      retryCount: 0,
      timeout: 30_000,
      ...(signal ? { fetchOptions: { signal } } : {}),
    });
    const probeClient = createClient({ account: base, chain, transport });
    try {
      const metadata = await Actions.accessKey.getMetadata(probeClient, {
        account: config.rootAccount!,
        accessKey: base.accessKeyAddress,
      });
      if (metadata.isRevoked) {
        return { kind: "failed", reason: "Tempo access key was revoked." };
      }
      if (metadata.address.toLowerCase() === base.accessKeyAddress.toLowerCase()) {
        markScopedKeyRegistered(config);
        return { kind: "already_registered" };
      }
      if (metadata.address !== zeroAddress) {
        return { kind: "failed", reason: "Unexpected on-chain access key state." };
      }

      const auth = KeyAuthorization.deserialize(config.authorization!);
      if (!auth.signature || auth.address.toLowerCase() !== base.accessKeyAddress.toLowerCase()) {
        return { kind: "failed", reason: "Invalid Tempo key authorization." };
      }
      const hasTransferScope = (auth.scopes ?? []).some(
        (scope) =>
          scope.address.toLowerCase() === token.toLowerCase() &&
          "selector" in scope &&
          typeof scope.selector === "string" &&
          scope.selector.toLowerCase() === TIP20_TRANSFER_SELECTOR.toLowerCase(),
      );
      if (!hasTransferScope) {
        return {
          kind: "missing_transfer_scope",
          configurable: auth.signature.type === "configurable",
        };
      }

      const inline = TempoAccount.fromSecp256k1(config.payerKey, {
        access: config.rootAccount!,
        keyAuthorization: { ...auth, signature: auth.signature },
      });
      const regClient = createClient({ account: inline, chain, transport });
      const args = { token, to: config.rootAccount!, feeToken: token, amount: 0n } as const;
      const gas = (await Actions.token.transfer.estimateGas(regClient, args)) + 100_000n;
      const maxFeePerGas = (await getGasPrice(regClient)) + 100_000_000n;
      if (gas * maxFeePerGas > MAX_KEY_REGISTRATION_FEE_MICRO * 10n ** 12n) {
        return {
          kind: "failed",
          reason: "Tempo key registration fee exceeded safety cap.",
        };
      }
      signal?.throwIfAborted();
      const { receipt } = await Actions.token.transferSync(regClient, {
        ...args,
        gas,
        maxFeePerGas,
        maxPriorityFeePerGas: 0n,
      });
      if (receipt.status !== "success") {
        return { kind: "failed", reason: "Tempo key registration transaction reverted." };
      }
      const keychainLogs = receipt.logs.filter(
        (log) => log.address.toLowerCase() === Addresses.accountKeychain.toLowerCase(),
      );
      const { args: authorized } = Actions.accessKey.authorize.extractEvent(keychainLogs);
      if (
        authorized.account.toLowerCase() !== config.rootAccount!.toLowerCase() ||
        authorized.publicKey.toLowerCase() !== base.accessKeyAddress.toLowerCase()
      ) {
        return { kind: "failed", reason: "Tempo key registration event mismatch." };
      }
      const feeMicro = Number(
        (receipt.gasUsed * receipt.effectiveGasPrice + 10n ** 12n - 1n) / 10n ** 12n,
      );
      markScopedKeyRegistered(config);
      if (feeMicro > 0) {
        recordScopedKeyDeposit(config, feeMicro);
      }
      return { kind: "registered", txHash: receipt.transactionHash, feeMicro };
    } catch (error) {
      return {
        kind: "failed",
        reason: error instanceof Error ? error.message : String(error),
      };
    }
  })().finally(() => {
    inFlightKeyRegistrations.delete(cacheKey);
  });

  inFlightKeyRegistrations.set(cacheKey, run);
  return run;
}

async function readOnChainTempoBalance(input: {
  readonly account: Address;
  readonly accessKeyAddress?: Address;
  readonly chainId: number;
  readonly dailyMicro?: number;
  readonly expires?: number;
  readonly rpcUrl?: string;
}): Promise<SpendWalletBalance> {
  const chain = tempoChainForId(input.chainId);
  const { address: token, unit } = tempoTokenForChain(input.chainId);
  const client = createClient({ chain, transport: http(input.rpcUrl, { retryCount: 0 }) });
  const label = input.chainId === Chain.testnet.id ? "Tempo (Moderato testnet)" : "Tempo";

  const addFundsUrl =
    input.chainId === Chain.mainnet.id
      ? `https://id.tempo.xyz/deposit?address=${encodeURIComponent(input.account)}&chain=mainnet&amount=5.00`
      : undefined;
  try {
    const [bal, remainingLimit] = await Promise.all([
      Actions.token.getBalance(client, { account: input.account, token }),
      input.accessKeyAddress
        ? Actions.accessKey
            .getRemainingLimit(client, {
              account: input.account,
              accessKey: input.accessKeyAddress,
              token,
            })
            .catch(() => undefined)
        : Promise.resolve(undefined),
    ]);
    const availableUsd = Number(formatUnits(bal.amount, 6));
    const remainingMicro =
      remainingLimit !== undefined &&
      typeof remainingLimit === "object" &&
      "remaining" in remainingLimit
        ? Number((remainingLimit as { readonly remaining: bigint }).remaining)
        : typeof remainingLimit === "bigint"
          ? Number(remainingLimit)
          : undefined;
    const periodEndSec =
      remainingLimit !== undefined &&
      typeof remainingLimit === "object" &&
      "periodEnd" in remainingLimit
        ? Number((remainingLimit as { readonly periodEnd: bigint }).periodEnd)
        : undefined;
    return {
      source: "tempo",
      label,
      availableUsd: Number.isFinite(availableUsd) ? availableUsd : null,
      unit,
      ...(remainingMicro !== undefined && Number.isFinite(remainingMicro)
        ? { dailyRemainingUsd: remainingMicro / 1_000_000 }
        : {}),
      ...(input.dailyMicro !== undefined ? { dailyLimitUsd: input.dailyMicro / 1_000_000 } : {}),
      ...(periodEndSec !== undefined && periodEndSec > 0
        ? {
            resetsAt: IsoDateTime.make(
              DateTime.formatIso(DateTime.makeUnsafe(periodEndSec * 1000)),
            ),
          }
        : {}),
      ...(input.expires !== undefined
        ? {
            expiresAt: IsoDateTime.make(DateTime.formatIso(DateTime.makeUnsafe(input.expires))),
          }
        : {}),
      account: input.account,
      manageUrl: TEMPO_WALLET_MANAGE_URL,
      ...(addFundsUrl ? { addFundsUrl } : {}),
    };
  } catch {
    return {
      source: "tempo",
      label,
      availableUsd: null,
      unit,
      ...(input.dailyMicro !== undefined ? { dailyLimitUsd: input.dailyMicro / 1_000_000 } : {}),
      ...(input.expires !== undefined
        ? {
            expiresAt: IsoDateTime.make(DateTime.formatIso(DateTime.makeUnsafe(input.expires))),
          }
        : {}),
      account: input.account,
      manageUrl: TEMPO_WALLET_MANAGE_URL,
      ...(addFundsUrl ? { addFundsUrl } : {}),
    };
  }
}

export interface TempoWalletShape {
  readonly isConnected: () => Effect.Effect<boolean>;
  readonly getPendingConnect: () => Effect.Effect<SpendTempoPendingConnect | undefined>;
  readonly getLastConnectError: () => Effect.Effect<string | undefined>;
  readonly getSigningConfig: (
    rootThreadId?: ThreadId,
  ) => Effect.Effect<TempoSigningConfig | undefined>;
  readonly getSigningConfigBySigner: (
    signerAddress: Address,
  ) => Effect.Effect<TempoSigningConfig | undefined>;
  readonly getOpenRouterApiKey: () => Effect.Effect<string | undefined>;
  readonly readBalance: () => Effect.Effect<SpendWalletBalance | null>;
  readonly startConnect: (input?: {
    readonly chainId?: number;
    readonly allowanceUsd?: number;
  }) => Effect.Effect<SpendTempoPendingConnect, TempoWalletError>;
  readonly cancelConnect: () => Effect.Effect<void>;
  readonly disconnect: () => Effect.Effect<void, TempoWalletError>;
  readonly clearThreadKey: (rootThreadId: ThreadId) => Effect.Effect<void, TempoWalletError>;
  readonly authorizeThreadBudgetPasskey: (input: {
    readonly rootThreadId: ThreadId;
    readonly grantMicro: number;
    readonly challenge: string;
    readonly onCode: (code: SpendTempoPendingConnect) => void;
  }) => Effect.Effect<boolean, TempoWalletError>;
}

export class TempoWallet extends Context.Service<TempoWallet, TempoWalletShape>()(
  "t3/spend/TempoWallet",
) {}

const make = Effect.gen(function* () {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const settingsService = yield* ServerSettingsService;
  const ledger = yield* SpendLedger.SpendLedger;
  const hostEnvironment = yield* HostProcess.Environment;
  const run = Effect.runPromiseWith(yield* Effect.context<never>());

  const walletLock = Semaphore.makeUnsafe(1);
  let walletEpoch = 0;

  let activePasskeyFlow: {
    readonly epoch: number;
    readonly abort: AbortController;
    pending: SpendTempoPendingConnect | undefined;
  } | null = null;
  const activeThreadFlows = new Map<
    string,
    { readonly abort: AbortController; pending: SpendTempoPendingConnect | undefined }
  >();
  let lastConnectError: string | undefined;

  // Per-thread TIP-1011 scoped access keys (persisted in ServerSecretStore so restart recovery
  // always retains the exact signer key needed to close open channels).
  const threadScopedKeys = new Map<string, StoredTempoWallet>();
  const signerKeys = new Map<string, StoredTempoWallet>();
  const pendingRevocations = new Set<string>();
  let threadKeysLoaded = false;

  const mapSecretError =
    (action: string) =>
    (cause: unknown): TempoWalletError =>
      new TempoWalletError({
        message: `Failed to ${action}: ${cause instanceof Error ? cause.message : String(cause)}`,
      });

  const loadPersistedThreadKeysStrict = Effect.fnUntraced(function* () {
    if (threadKeysLoaded) return;
    const raw = yield* secrets
      .get(TEMPO_THREAD_KEYS_SECRET_KEY)
      .pipe(Effect.mapError(mapSecretError("read Tempo recovery keys")));
    const decoded = Option.flatMap(raw, (bytes) =>
      decodeStoredThreadKeys(new TextDecoder().decode(bytes)),
    );
    // Fail CLOSED if revoked tombstones cannot be read so revoked keys can never be restored!
    const revokedRows = yield* ledger.channelStore.list().pipe(
      Effect.mapError(
        (cause) =>
          new TempoWalletError({
            message: `Could not verify revoked Tempo thread keys: ${cause.message}`,
          }),
      ),
    );
    const revokedByThread = new Map<string, string>();
    for (const row of revokedRows) {
      if (row.key.startsWith(REVOKED_THREAD_KEY_PREFIX)) {
        revokedByThread.set(row.key.slice(REVOKED_THREAD_KEY_PREFIX.length), row.value);
      }
    }
    threadScopedKeys.clear();
    signerKeys.clear();
    if (Option.isSome(decoded)) {
      const now = yield* Clock.currentTimeMillis;
      for (const [tid, entry] of Object.entries(decoded.value.byThread)) {
        const revokedMarker = revokedByThread.get(tid);
        const signerLower = privateKeyToAccount(entry.key as Hex).address.toLowerCase();
        if (pendingRevocations.has(tid) || revokedMarker === "*" || revokedMarker === signerLower) {
          continue;
        }
        if (entry.expires > now) threadScopedKeys.set(tid, entry);
      }
      for (const [addr, entry] of Object.entries(decoded.value.bySigner)) {
        if (entry.expires > now) signerKeys.set(addr.toLowerCase(), entry);
      }
    }
    threadKeysLoaded = true;
  });

  const loadPersistedThreadKeys = () =>
    loadPersistedThreadKeysStrict().pipe(
      Effect.catch(() =>
        Effect.sync(() => {
          threadScopedKeys.clear();
          threadKeysLoaded = false;
        }),
      ),
    );

  const persistThreadMapsStrict = Effect.fnUntraced(function* (
    nextByThread: ReadonlyMap<string, StoredTempoWallet>,
    nextBySigner: ReadonlyMap<string, StoredTempoWallet>,
  ) {
    const now = yield* Clock.currentTimeMillis;
    const byThread: Record<string, StoredTempoWallet> = {};
    const bySigner: Record<string, StoredTempoWallet> = {};
    for (const [tid, entry] of nextByThread.entries()) {
      if (entry.expires > now) byThread[tid] = entry;
    }
    for (const [addr, entry] of nextBySigner.entries()) {
      if (entry.expires > now) bySigner[addr] = entry;
    }
    if (Object.keys(byThread).length === 0 && Object.keys(bySigner).length === 0) {
      yield* secrets
        .remove(TEMPO_THREAD_KEYS_SECRET_KEY)
        .pipe(Effect.mapError(mapSecretError("remove Tempo recovery keys")));
    } else {
      const encoded = new TextEncoder().encode(encodeStoredThreadKeys({ byThread, bySigner }));
      yield* secrets
        .set(TEMPO_THREAD_KEYS_SECRET_KEY, encoded)
        .pipe(Effect.mapError(mapSecretError("persist Tempo recovery keys")));
    }
    // Publish to memory ONLY after persistent storage succeeds!
    threadScopedKeys.clear();
    for (const [tid, entry] of Object.entries(byThread)) threadScopedKeys.set(tid, entry);
    signerKeys.clear();
    for (const [addr, entry] of Object.entries(bySigner)) signerKeys.set(addr, entry);
  });

  let balanceCache: {
    readonly fetchedAt: number;
    readonly value: SpendWalletBalance | null;
  } | null = null;

  const readStoredWalletStrict = Effect.fnUntraced(function* () {
    const raw = yield* secrets
      .get(TEMPO_WALLET_SECRET_KEY)
      .pipe(Effect.mapError(mapSecretError("read Tempo wallet secret")));
    const decoded = Option.flatMap(raw, (bytes) =>
      decodeStoredTempoWallet(new TextDecoder().decode(bytes)),
    );
    const now = yield* Clock.currentTimeMillis;
    return Option.getOrUndefined(Option.filter(decoded, (wallet) => wallet.expires > now));
  });

  const readStoredWallet = () =>
    readStoredWalletStrict().pipe(Effect.orElseSucceed(() => undefined));

  /**
   * Shared strict signer preservation used by BOTH reconnect and disconnect so no open
   * `opening:*` channel can ever lose its signer key. Fails loudly on list/read/write errors.
   */
  const preserveNeededSignersStrict = Effect.fnUntraced(function* (options: {
    readonly clearThreadScopedKeys: boolean;
    readonly nextAccount?: Address;
    readonly nextChainId?: number;
  }) {
    const priorMain = yield* readStoredWalletStrict();
    yield* loadPersistedThreadKeysStrict();
    const storedMeta = yield* ledger.channelStore.list().pipe(
      Effect.mapError(
        (cause) =>
          new TempoWalletError({
            message: `Could not verify open Tempo channels: ${cause.message}`,
          }),
      ),
    );
    const neededSigners = new Set<string>();
    for (const row of storedMeta) {
      if (!row.key.startsWith("opening:")) continue;
      const parsed = decodeOpeningRecord(row.value);
      if (Option.isSome(parsed) && parsed.value.signerAddress) {
        neededSigners.add(parsed.value.signerAddress.toLowerCase());
      }
    }
    const nextByThread = new Map(threadScopedKeys);
    const nextBySigner = new Map(signerKeys);
    if (priorMain) {
      const mainSigner = privateKeyToAccount(priorMain.key as Hex).address.toLowerCase();
      if (neededSigners.has(mainSigner)) {
        nextBySigner.set(mainSigner, priorMain);
      }
    }
    if (options.clearThreadScopedKeys) {
      nextByThread.clear();
      for (const signer of nextBySigner.keys()) {
        if (!neededSigners.has(signer)) {
          nextBySigner.delete(signer);
        }
      }
    } else if (options.nextAccount !== undefined || options.nextChainId !== undefined) {
      // On reconnect to a different account or chain, drop stale active thread bindings while keeping recovery signers!
      for (const [tid, entry] of nextByThread.entries()) {
        const acctMismatch =
          options.nextAccount !== undefined &&
          entry.account.toLowerCase() !== options.nextAccount.toLowerCase();
        const chainMismatch =
          options.nextChainId !== undefined && entry.chainId !== options.nextChainId;
        if (acctMismatch || chainMismatch) {
          nextByThread.delete(tid);
        }
      }
    }
    yield* persistThreadMapsStrict(nextByThread, nextBySigner);
  });

  const findEnvFallbackConfig = Effect.fnUntraced(function* () {
    const fromProcess = extractEnvTempoConfig(hostEnvironment);
    if (fromProcess) return fromProcess;
    const settings = yield* settingsService.getSettings.pipe(Effect.orElseSucceed(() => undefined));
    if (!settings) return undefined;
    for (const instance of Object.values(settings.providerInstances)) {
      if (!instance.enabled) continue;
      const envMap: NodeJS.ProcessEnv = {};
      for (const variable of instance.environment ?? []) {
        if (typeof variable.value === "string") {
          envMap[variable.name] = variable.value;
        }
      }
      const extracted = extractEnvTempoConfig(envMap);
      if (extracted) return extracted;
    }
    return undefined;
  });

  const storedToSigningConfig = (stored: StoredTempoWallet): TempoSigningConfig => {
    const url = parseHttpUrl(hostEnvironment.T3_TEMPO_URL) ?? DEFAULT_TEMPO_OPENROUTER_URL;
    const rpcUrl = parseHttpUrl(hostEnvironment.T3_TEMPO_RPC_URL);
    const expectedRecipients = parseExpectedRecipients(
      hostEnvironment.T3_TEMPO_EXPECTED_RECIPIENTS,
    );
    return {
      url,
      payerKey: stored.key as Hex,
      rootAccount: stored.account as Address,
      ...(stored.authorization ? { authorization: stored.authorization as Hex } : {}),
      chainId: stored.chainId,
      limitMicro: stored.dailyMicro,
      ...(expectedRecipients ? { expectedRecipients } : {}),
      ...(rpcUrl ? { rpcUrl } : {}),
    };
  };

  const flushPendingRevocationsUnlocked = Effect.fnUntraced(function* () {
    if (pendingRevocations.size === 0) return;
    for (const tid of Array.from(pendingRevocations)) {
      yield* revokeThreadKeyDurable(tid).pipe(Effect.ignore);
    }
  });

  const getSigningConfig: TempoWalletShape["getSigningConfig"] = Effect.fn(
    "TempoWallet.getSigningConfig",
  )(function* (rootThreadId) {
    // Serialize cold load + read under walletLock so an overlapping read can never restore a just-revoked thread key!
    const resolved = yield* walletLock.withPermits(1)(
      Effect.gen(function* () {
        yield* flushPendingRevocationsUnlocked();
        yield* loadPersistedThreadKeys();
        const now = yield* Clock.currentTimeMillis;
        const stored = yield* readStoredWallet();
        if (rootThreadId !== undefined && !pendingRevocations.has(rootThreadId)) {
          const scoped = threadScopedKeys.get(rootThreadId);
          const matchesConnected =
            scoped !== undefined &&
            scoped.expires > now &&
            stored !== undefined &&
            scoped.account.toLowerCase() === stored.account.toLowerCase() &&
            scoped.chainId === stored.chainId;
          if (matchesConnected) {
            return storedToSigningConfig(scoped);
          }
          if (scoped && scoped.expires <= now) {
            const nextByThread = new Map(threadScopedKeys);
            if (nextByThread.delete(rootThreadId)) {
              yield* persistThreadMapsStrict(nextByThread, signerKeys).pipe(Effect.ignore);
            }
          }
        }
        if (stored) {
          return storedToSigningConfig(stored);
        }
        return undefined;
      }),
    );
    if (resolved) return resolved;
    return yield* findEnvFallbackConfig();
  });

  const getSigningConfigBySigner: TempoWalletShape["getSigningConfigBySigner"] = Effect.fn(
    "TempoWallet.getSigningConfigBySigner",
  )(function* (signerAddress) {
    const resolved = yield* walletLock.withPermits(1)(
      Effect.gen(function* () {
        yield* flushPendingRevocationsUnlocked();
        yield* loadPersistedThreadKeys();
        const needle = signerAddress.toLowerCase();
        const now = yield* Clock.currentTimeMillis;
        const fromScoped = signerKeys.get(needle);
        if (fromScoped && fromScoped.expires > now) {
          return storedToSigningConfig(fromScoped);
        }
        const stored = yield* readStoredWallet();
        if (stored) {
          const storedSigner = privateKeyToAccount(stored.key as Hex).address.toLowerCase();
          if (storedSigner === needle || stored.account.toLowerCase() === needle) {
            return storedToSigningConfig(stored);
          }
        }
        return undefined;
      }),
    );
    if (resolved) return resolved;
    const envCfg = yield* findEnvFallbackConfig();
    if (envCfg) {
      const envSigner = privateKeyToAccount(envCfg.payerKey).address.toLowerCase();
      const needle = signerAddress.toLowerCase();
      if (envSigner === needle || envCfg.rootAccount?.toLowerCase() === needle) {
        return envCfg;
      }
    }
    return undefined;
  });

  const getOpenRouterApiKey: TempoWalletShape["getOpenRouterApiKey"] = Effect.fn(
    "TempoWallet.getOpenRouterApiKey",
  )(function* () {
    const fromProcess = hostEnvironment.OPENROUTER_API_KEY?.trim();
    if (fromProcess) return fromProcess;
    const settings = yield* settingsService.getSettings.pipe(Effect.orElseSucceed(() => undefined));
    if (!settings) return undefined;
    for (const instance of Object.values(settings.providerInstances)) {
      if (!instance.enabled) continue;
      const match = (instance.environment ?? []).find(
        (variable) =>
          variable.name === "OPENROUTER_API_KEY" &&
          typeof variable.value === "string" &&
          variable.value.trim().length > 0,
      );
      if (match && typeof match.value === "string") return match.value.trim();
    }
    return undefined;
  });

  const isConnected: TempoWalletShape["isConnected"] = () =>
    getSigningConfig().pipe(Effect.map((config) => config !== undefined));

  const getPendingConnect: TempoWalletShape["getPendingConnect"] = () =>
    Effect.sync(() => {
      if (activePasskeyFlow?.pending) return activePasskeyFlow.pending;
      for (const flow of activeThreadFlows.values()) {
        if (flow.pending) return flow.pending;
      }
      return undefined;
    });

  const getLastConnectError: TempoWalletShape["getLastConnectError"] = () =>
    Effect.sync(() => lastConnectError);

  const readBalance: TempoWalletShape["readBalance"] = Effect.fn("TempoWallet.readBalance")(
    function* () {
      const now = yield* Clock.currentTimeMillis;
      if (balanceCache && now - balanceCache.fetchedAt < BALANCE_CACHE_TTL_MS) {
        return balanceCache.value;
      }
      const stored = yield* readStoredWallet();
      let value: SpendWalletBalance | null = null;
      if (stored) {
        const accessKeyAddress = privateKeyToAccount(stored.key as Hex).address;
        value = yield* Effect.promise(() =>
          readOnChainTempoBalance({
            account: stored.account as Address,
            accessKeyAddress,
            chainId: stored.chainId,
            dailyMicro: stored.dailyMicro,
            expires: stored.expires,
          }),
        );
      } else {
        const envConfig = yield* findEnvFallbackConfig();
        if (envConfig) {
          const account = envConfig.rootAccount ?? privateKeyToAccount(envConfig.payerKey).address;
          const accessKeyAddress = envConfig.rootAccount
            ? privateKeyToAccount(envConfig.payerKey).address
            : undefined;
          value = yield* Effect.promise(() =>
            readOnChainTempoBalance({
              account,
              ...(accessKeyAddress ? { accessKeyAddress } : {}),
              chainId: envConfig.chainId,
              dailyMicro: DEFAULT_MONTHLY_LIMIT_USD * 1_000_000,
              ...(envConfig.rpcUrl ? { rpcUrl: envConfig.rpcUrl } : {}),
            }),
          );
        }
      }
      balanceCache = { fetchedAt: now, value };
      return value;
    },
  );

  const cancelConnect: TempoWalletShape["cancelConnect"] = Effect.fn("TempoWallet.cancelConnect")(
    function* () {
      const changed = yield* walletLock.withPermits(1)(
        Effect.sync(() => {
          const hadFlow = activePasskeyFlow !== null;
          const hadError = lastConnectError !== undefined;
          lastConnectError = undefined;
          if (activePasskeyFlow) {
            walletEpoch += 1;
            activePasskeyFlow.abort.abort();
            activePasskeyFlow = null;
          }
          return hadFlow || hadError;
        }),
      );
      if (changed) {
        yield* ledger.notifyChanged();
      }
    },
  );

  const startConnect: TempoWalletShape["startConnect"] = Effect.fn("TempoWallet.startConnect")(
    function* (input) {
      const flowEpoch = yield* walletLock.withPermits(1)(
        Effect.sync(() => {
          lastConnectError = undefined;
          if (activePasskeyFlow) {
            activePasskeyFlow.abort.abort();
            activePasskeyFlow = null;
          }
          for (const threadFlow of activeThreadFlows.values()) {
            threadFlow.abort.abort();
          }
          activeThreadFlows.clear();
          walletEpoch += 1;
          return walletEpoch;
        }),
      );
      const chainId = input?.chainId ?? Chain.mainnet.id;
      const settingsAllowanceUsd = yield* settingsService.getSettings.pipe(
        Effect.map((s) => s.monthlySpendAllowanceUsd),
        Effect.orElseSucceed(() => DEFAULT_MONTHLY_LIMIT_USD),
      );
      const allowanceUsd = input?.allowanceUsd ?? Math.max(1, settingsAllowanceUsd);
      const grantMicro = Math.round(allowanceUsd * 1_000_000);
      const requestedLimitMicro = grantMicro + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO;
      const { address: token } = tempoTokenForChain(chainId);
      const limits = [
        { token, limit: BigInt(requestedLimitMicro), period: MONTHLY_PERIOD_SECONDS },
      ] as const;

      const abort = makeAbortController();
      const flow: {
        readonly epoch: number;
        readonly abort: AbortController;
        pending: SpendTempoPendingConnect | undefined;
      } = { epoch: flowEpoch, abort, pending: undefined };
      activePasskeyFlow = flow;

      let resolveCode!: (code: SpendTempoPendingConnect) => void;
      let rejectCode!: (error: unknown) => void;
      const firstCode = new Promise<SpendTempoPendingConnect>((resolve, reject) => {
        resolveCode = resolve;
        rejectCode = reject;
      });
      let deliveredCode = false;

      const startedAtMs = yield* Clock.currentTimeMillis;
      const challenge = `t3-wallet-connect:${chainId}:${startedAtMs}`;

      const accounts = Accounts.create({
        chain: chainId,
        clientId: TEMPO_CLIENT_ID,
        store: Store.memory(),
        plugins: [
          device({
            onCode: (code) => {
              const normalized = normalizeDeviceCode(code, "connect");
              flow.pending = normalized;
              if (!deliveredCode) {
                deliveredCode = true;
                resolveCode(normalized);
              }
            },
          }),
        ],
      });

      const signInPromise = accounts.device.signIn({
        signal: abort.signal,
        device: "T3 Code · Tempo Wallet",
        challenge,
        ...(chainId === Chain.mainnet.id
          ? {
              funding: {
                amount: String(Math.min(5, Math.max(1, Math.round(allowanceUsd)))),
                token: "OUSD",
              },
            }
          : {}),
        accessKey: {
          expiry: `${DEFAULT_EXPIRY_DAYS}d`,
          limits,
          scopes: accessKeyScopes(chainId),
        },
      });

      void signInPromise
        .then(async (session) => {
          const verified = await verifyBudgetAuthorizationSession({
            session: session as never,
            chainId,
            challenge,
            grantMicro,
            expectedPeriodSeconds: MONTHLY_PERIOD_SECONDS,
            nowMs: startedAtMs,
            maxExpirySeconds: DEFAULT_EXPIRY_DAYS * 86_400,
          });
          // Serialize commit under walletLock and verify no disconnect/cancel/newer connect superseded us!
          await run(
            walletLock.withPermits(1)(
              Effect.gen(function* () {
                if (
                  activePasskeyFlow !== flow ||
                  walletEpoch !== flowEpoch ||
                  abort.signal.aborted
                ) {
                  return;
                }
                yield* preserveNeededSignersStrict({
                  clearThreadScopedKeys: false,
                  nextAccount: verified.stored.account as Address,
                  nextChainId: verified.stored.chainId,
                });
                const encoded = new TextEncoder().encode(encodeStoredTempoWallet(verified.stored));
                yield* secrets
                  .set(TEMPO_WALLET_SECRET_KEY, encoded)
                  .pipe(Effect.mapError(mapSecretError("save Tempo wallet secret")));
                balanceCache = null;
                lastConnectError = undefined;
              }),
            ),
          );
        })
        .catch((error) => {
          if (!deliveredCode) {
            deliveredCode = true;
            rejectCode(error);
          } else if (
            activePasskeyFlow === flow &&
            walletEpoch === flowEpoch &&
            !abort.signal.aborted
          ) {
            lastConnectError =
              error instanceof Error && error.message.trim().length > 0
                ? error.message.trim()
                : "Tempo wallet sign-in could not be verified. Please try connecting again.";
          }
        })
        .finally(() => {
          if (activePasskeyFlow === flow) {
            activePasskeyFlow = null;
          }
          void run(ledger.notifyChanged().pipe(Effect.ignore));
        });

      const pending = yield* Effect.tryPromise({
        try: () => firstCode,
        catch: (cause) =>
          new TempoWalletError({
            message:
              cause instanceof Error ? cause.message : `Failed to start Tempo passkey sign-in.`,
          }),
      });
      yield* ledger.notifyChanged();
      return pending;
    },
  );

  const disconnect: TempoWalletShape["disconnect"] = Effect.fn("TempoWallet.disconnect")(
    function* () {
      // Phase 1 (under walletLock): invalidate in-flight connect/thread passkey flows and clear cache.
      yield* walletLock.withPermits(1)(
        Effect.sync(() => {
          walletEpoch += 1;
          lastConnectError = undefined;
          if (activePasskeyFlow) {
            activePasskeyFlow.abort.abort();
            activePasskeyFlow = null;
          }
          for (const threadFlow of activeThreadFlows.values()) {
            threadFlow.abort.abort();
          }
          activeThreadFlows.clear();
          balanceCache = null;
        }),
      );
      // Phase 2 (OUTSIDE walletLock): notify ledger & close/settle open Tempo channels while signer
      // keys remain available, without deadlocking against our own onPauseOrRevoke handler.
      yield* ledger.notifyWalletDisconnected();
      // Phase 3 (re-acquire walletLock): preserve any signer still needed by unsettled opening:*
      // records, clear active thread bindings, and delete the main Tempo wallet secret.
      yield* walletLock.withPermits(1)(
        Effect.gen(function* () {
          yield* preserveNeededSignersStrict({ clearThreadScopedKeys: true });
          yield* secrets
            .remove(TEMPO_WALLET_SECRET_KEY)
            .pipe(Effect.mapError(mapSecretError("remove Tempo wallet secret")));
        }),
      );
      yield* ledger.notifyChanged();
    },
  );

  const revokeThreadKeyDurable = Effect.fnUntraced(function* (rootThreadId: string) {
    const wasPending = pendingRevocations.has(rootThreadId);
    const loadedOk = yield* loadPersistedThreadKeysStrict().pipe(
      Effect.as(true),
      Effect.catch(() =>
        Effect.sync(() => {
          threadScopedKeys.clear();
          threadKeysLoaded = false;
          return false;
        }),
      ),
    );
    const existing = threadScopedKeys.get(rootThreadId);
    // Avoid writing orphan `*` tombstones when we confirmed no thread key exists and no prior revoke failed.
    if (loadedOk && !existing && !wasPending) return;

    // Track pending revocation until a durable write succeeds so retries never falsely succeed.
    pendingRevocations.add(rootThreadId);
    threadScopedKeys.delete(rootThreadId);

    // If cold load failed, NEVER overwrite the keychain with an empty/incomplete map (protects unrelated keys & recovery signers).
    if (!loadedOk) {
      const tombstoneOk = yield* ledger.channelStore
        .set(`${REVOKED_THREAD_KEY_PREFIX}${rootThreadId}`, "*")
        .pipe(
          Effect.as(true),
          Effect.orElseSucceed(() => false),
        );
      if (!tombstoneOk) {
        return yield* new TempoWalletError({
          message: "Failed to durably revoke Tempo thread spending key.",
        });
      }
      pendingRevocations.delete(rootThreadId);
      return;
    }

    const marker = existing ? privateKeyToAccount(existing.key as Hex).address.toLowerCase() : "*";
    const tombstoneOk = yield* ledger.channelStore
      .set(`${REVOKED_THREAD_KEY_PREFIX}${rootThreadId}`, marker)
      .pipe(
        Effect.as(true),
        Effect.orElseSucceed(() => false),
      );
    const nextByThread = new Map(threadScopedKeys);
    nextByThread.delete(rootThreadId);

    const keychainOk = yield* persistThreadMapsStrict(nextByThread, signerKeys).pipe(
      Effect.as(true),
      Effect.catch((error) =>
        Effect.logWarning("tempo-wallet.revoke-thread-key.persist-failed", {
          rootThreadId,
          error,
        }).pipe(Effect.as(false)),
      ),
    );
    if (keychainOk) {
      pendingRevocations.delete(rootThreadId);
      yield* ledger.channelStore
        .delete(`${REVOKED_THREAD_KEY_PREFIX}${rootThreadId}`)
        .pipe(Effect.ignore);
      return;
    }
    if (!tombstoneOk) {
      return yield* new TempoWalletError({
        message: "Failed to durably revoke Tempo thread spending key.",
      });
    }
    pendingRevocations.delete(rootThreadId);
  });

  const clearThreadKey: TempoWalletShape["clearThreadKey"] = Effect.fn(
    "TempoWallet.clearThreadKey",
  )(function* (rootThreadId) {
    yield* walletLock.withPermits(1)(revokeThreadKeyDurable(rootThreadId));
  });

  const authorizeThreadBudgetPasskey: TempoWalletShape["authorizeThreadBudgetPasskey"] = Effect.fn(
    "TempoWallet.authorizeThreadBudgetPasskey",
  )(function* ({ rootThreadId, grantMicro, challenge, onCode }) {
    const abort = makeAbortController();
    const threadFlow: {
      readonly abort: AbortController;
      pending: SpendTempoPendingConnect | undefined;
    } = { abort, pending: undefined };

    // Read current wallet config AND capture walletEpoch atomically inside walletLock BEFORE passkey I/O!
    const { config, flowEpoch, expectedAccount } = yield* walletLock.withPermits(1)(
      Effect.gen(function* () {
        yield* loadPersistedThreadKeysStrict();
        const stored = yield* readStoredWalletStrict();
        const resolvedConfig = stored
          ? storedToSigningConfig(stored)
          : yield* findEnvFallbackConfig();
        if (!resolvedConfig) {
          return yield* new TempoWalletError({
            message: "Connect your Tempo wallet before confirming passkey-protected budgets.",
          });
        }
        const prior = activeThreadFlows.get(rootThreadId);
        if (prior) prior.abort.abort();
        activeThreadFlows.set(rootThreadId, threadFlow);
        const acct = (resolvedConfig.rootAccount ??
          privateKeyToAccount(resolvedConfig.payerKey).address) as Address;
        return { config: resolvedConfig, flowEpoch: walletEpoch, expectedAccount: acct };
      }),
    );

    const { address: token } = tempoTokenForChain(config.chainId);
    const requestedLimitMicro =
      Math.max(1, Math.round(grantMicro)) + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO;

    const startedAtMs = yield* Clock.currentTimeMillis;
    const verified = yield* Effect.tryPromise({
      try: async (signal) => {
        signal.addEventListener("abort", () => abort.abort(), { once: true });
        const accounts = Accounts.create({
          chain: config.chainId,
          clientId: TEMPO_CLIENT_ID,
          store: Store.memory(),
          plugins: [
            device({
              onCode: (code) => {
                const normalized = normalizeDeviceCode(code, "budget");
                threadFlow.pending = normalized;
                onCode(normalized);
              },
            }),
          ],
        });
        const session = await accounts.device.signIn({
          signal: abort.signal,
          device: "T3 Code · Thread Budget",
          challenge,
          accessKey: {
            expiry: "1d",
            limits: [
              { token, limit: BigInt(requestedLimitMicro), period: THREAD_KEY_EXPIRY_SECONDS },
            ],
            scopes: accessKeyScopes(config.chainId),
          },
        });
        return await verifyBudgetAuthorizationSession({
          session,
          expectedAccount,
          chainId: config.chainId,
          challenge,
          grantMicro,
          expectedPeriodSeconds: THREAD_KEY_EXPIRY_SECONDS,
          nowMs: startedAtMs,
          maxExpirySeconds: THREAD_KEY_EXPIRY_SECONDS,
          ...(config.rpcUrl ? { rpcUrl: config.rpcUrl } : {}),
        });
      },
      catch: (cause) =>
        new TempoWalletError({
          message:
            cause instanceof Error
              ? cause.message
              : `Passkey confirmation failed: ${String(cause)}`,
        }),
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (activeThreadFlows.get(rootThreadId) === threadFlow) {
            activeThreadFlows.delete(rootThreadId);
          }
        }).pipe(Effect.andThen(ledger.notifyChanged().pipe(Effect.ignore))),
      ),
    );

    if (verified.kind === "scoped_key") {
      const committed = yield* walletLock.withPermits(1)(
        Effect.gen(function* () {
          if (walletEpoch !== flowEpoch || abort.signal.aborted) {
            return false;
          }
          yield* loadPersistedThreadKeysStrict();
          const currentMain = yield* readStoredWalletStrict();
          if (
            currentMain &&
            (currentMain.account.toLowerCase() !== expectedAccount.toLowerCase() ||
              currentMain.chainId !== config.chainId)
          ) {
            return false;
          }
          const signerAddr = privateKeyToAccount(verified.stored.key as Hex).address.toLowerCase();
          const nextByThread = new Map(threadScopedKeys);
          const nextBySigner = new Map(signerKeys);
          nextByThread.set(rootThreadId, verified.stored);
          nextBySigner.set(signerAddr, verified.stored);
          yield* persistThreadMapsStrict(nextByThread, nextBySigner);
          pendingRevocations.delete(rootThreadId);
          yield* ledger.channelStore
            .delete(`${REVOKED_THREAD_KEY_PREFIX}${rootThreadId}`)
            .pipe(Effect.ignore);
          return true;
        }),
      );
      if (!committed) {
        return yield* new TempoWalletError({
          message: "Wallet state changed before passkey authorization completed.",
        });
      }
    }
    return true;
  });

  // On thread revoke, load & durably unbind the active thread key under walletLock while keeping `signerKeys` for recovery.
  yield* ledger.onPauseOrRevoke((target) =>
    walletLock.withPermits(1)(
      Effect.gen(function* () {
        balanceCache = null;
        if (target !== "all") {
          yield* revokeThreadKeyDurable(target).pipe(
            Effect.mapError(
              (cause) => new SpendLedger.SpendLedgerError({ message: cause.message, cause }),
            ),
          );
        }
      }),
    ),
  );

  return TempoWallet.of({
    isConnected,
    getPendingConnect,
    getLastConnectError,
    getSigningConfig,
    getSigningConfigBySigner,
    getOpenRouterApiKey,
    readBalance,
    startConnect,
    cancelConnect,
    disconnect,
    clearThreadKey,
    authorizeThreadBudgetPasskey,
  });
});

export const layer = Layer.effect(TempoWallet, make);

export const layerNoop = Layer.succeed(
  TempoWallet,
  TempoWallet.of({
    isConnected: Effect.fn("TempoWallet.noopIsConnected")(() => Effect.succeed(false)),
    getPendingConnect: Effect.fn("TempoWallet.noopGetPendingConnect")(() => Effect.undefined),
    getLastConnectError: Effect.fn("TempoWallet.noopGetLastConnectError")(() => Effect.undefined),
    getSigningConfig: Effect.fn("TempoWallet.noopGetSigningConfig")(() => Effect.undefined),
    getSigningConfigBySigner: Effect.fn("TempoWallet.noopGetSigningConfigBySigner")(
      () => Effect.undefined,
    ),
    getOpenRouterApiKey: Effect.fn("TempoWallet.noopGetOpenRouterApiKey")(() => Effect.undefined),
    readBalance: Effect.fn("TempoWallet.noopReadBalance")(() => Effect.succeed(null)),
    startConnect: Effect.fn("TempoWallet.noopStartConnect")(() =>
      Effect.fail(new TempoWalletError({ message: "Tempo wallet is unavailable." })),
    ),
    cancelConnect: Effect.fn("TempoWallet.noopCancelConnect")(() => Effect.void),
    disconnect: Effect.fn("TempoWallet.noopDisconnect")(() => Effect.void),
    clearThreadKey: Effect.fn("TempoWallet.noopClearThreadKey")(() => Effect.void),
    authorizeThreadBudgetPasskey: Effect.fn("TempoWallet.noopAuthorizeThreadBudgetPasskey")(() =>
      Effect.fail(
        new TempoWalletError({ message: "Tempo wallet is unavailable for passkey confirmation." }),
      ),
    ),
  }),
);
