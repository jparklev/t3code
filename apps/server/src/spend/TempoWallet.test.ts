import { describe, expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { privateKeyToAccount } from "viem/accounts";
import { Chain } from "viem/tempo";
import { ousd, pathusd } from "viem/tokens";
import { KeyAuthorization } from "ox/tempo";
import type { Address, Hex } from "viem";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as SpendLedger from "./SpendLedger.ts";
import {
  TEMPO_ESCROW,
  TEMPO_RPC_UNAVAILABLE_MESSAGE,
  TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO,
  TempoWallet,
  channelEscrowScopes,
  layer as tempoWalletLayer,
  readScopedKeyStatus,
  recordScopedKeyDeposit,
  verifyBudgetAuthorizationSession,
  withUnsponsoredFeeToken,
} from "./TempoWallet.ts";
import { toFunctionSelector } from "viem";

const OWNER_PK = "0xac0974bec39a17e36ba6a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80" as Hex;
const OTHER_PK = "0x59c6995e998f97a5a0044966f094538a009d74290f5811cfba6a6b4d238ff944" as Hex;
const ACCESS_PK = "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a" as Hex;
const OWNER = privateKeyToAccount(OWNER_PK);
const OTHER = privateKeyToAccount(OTHER_PK);
const ACCESS = privateKeyToAccount(ACCESS_PK);
const CHAIN_ID = Chain.testnet.id;
const TOKEN = pathusd(CHAIN_ID).address;

class TestKeychainError extends Schema.TaggedError<TestKeychainError>()("TestKeychainError", {
  message: Schema.String,
}) {}
const NOW_MS = 1_800_000_000_000;
const VALID_EXPIRY = Math.floor(NOW_MS / 1000) + 86_400;

function makeRpcAuth(overrides?: {
  readonly keyId?: Address;
  readonly limits?: ReadonlyArray<{ readonly token: Address; readonly limit: string }>;
  readonly allowedCalls?: ReadonlyArray<{
    readonly target: Address;
    readonly selectorRules?: ReadonlyArray<{ readonly selector: Hex }>;
  }>;
  readonly expiry?: number;
}) {
  return {
    keyId: overrides?.keyId ?? ACCESS.address,
    keyType: "secp256k1",
    chainId: `0x${CHAIN_ID.toString(16)}`,
    expiry: `0x${(overrides?.expiry ?? VALID_EXPIRY).toString(16)}`,
    limits: overrides?.limits ?? [
      {
        token: TOKEN,
        limit: `0x${BigInt(2_000_000 + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO).toString(16)}`,
      },
    ],
    allowedCalls: overrides?.allowedCalls ?? [
      {
        target: TEMPO_ESCROW,
        selectorRules: channelEscrowScopes().map((s) => ({ selector: s.selector })),
      },
    ],
    signature: {
      type: "secp256k1",
      r: "0x0000000000000000000000000000000000000000000000000000000000000001",
      s: "0x0000000000000000000000000000000000000000000000000000000000000001",
      yParity: "0x0",
    },
  } as Parameters<typeof KeyAuthorization.fromRpc>[0];
}

const stubVerify = {
  nowMs: NOW_MS,
  expectedPeriodSeconds: 0,
  verifyAccessToken: async () => ({ accessKeys: [], accounts: [OWNER.address] }) as never,
  verifyChallenge: async () => ({
    account: OWNER.address as Address,
    accessKey: ACCESS.address as Address,
  }),
};

describe("TempoWallet.verifyBudgetAuthorizationSession", () => {
  it("accepts a valid TIP-1053 + TIP-1011 scoped key with exact limit, escrow scopes, and expiry", async () => {
    const challenge = "t3-budget:thread-1:2:1800000000";
    const scopes = channelEscrowScopes();
    expect(scopes).toHaveLength(4);

    let challengeVerifyCalled = false;
    const res = await verifyBudgetAuthorizationSession({
      session: {
        address: OWNER.address,
        accessToken: "jwt-ok",
        accessKey: {
          account: OWNER.address,
          privateKey: ACCESS_PK,
          chainId: CHAIN_ID,
          keyAuthorization: makeRpcAuth(),
        },
      },
      expectedAccount: OWNER.address,
      chainId: CHAIN_ID,
      challenge,
      grantMicro: 2_000_000,
      ...stubVerify,
      verifyChallenge: async () => {
        challengeVerifyCalled = true;
        return { account: OWNER.address as Address, accessKey: ACCESS.address as Address };
      },
    });

    expect(challengeVerifyCalled).toBe(true);
    expect(res.kind).toBe("scoped_key");
    expect(res.stored.dailyMicro).toBe(2_000_000 + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO);
  });

  it("rejects missing access key, uncapped/over-capped/wrong-token limits, missing scopes, and bad expiry", async () => {
    const challenge = "t3-budget:thread-2:2:1800000000";

    // Missing accessKey rejected (no signature_only bypass)
    await expect(
      verifyBudgetAuthorizationSession({
        session: { address: OWNER.address, accessToken: "jwt-ok" },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/scoped access key/i);

    // Wrong signer account rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OTHER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OTHER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth(),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/does not match/i);

    // Uncapped key (empty limits) rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({ limits: [] }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/exactly one token spending limit/i);

    // Wrong token limit rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({
              limits: [
                {
                  token: ousd(Chain.mainnet.id).address,
                  limit: `0x${BigInt(2_025_000).toString(16)}`,
                },
              ],
            }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/token does not match/i);

    // Over-capped $1M key for $2 budget rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({
              limits: [{ token: TOKEN, limit: `0x${BigInt(1_000_000_000_000).toString(16)}` }],
            }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/does not match the requested budget/i);

    // Missing scopes rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({ allowedCalls: [] }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/restrict allowed contract calls/i);

    // Subset of scopes (open-only, missing topUp/requestClose/withdraw) rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({
              allowedCalls: [
                {
                  target: TEMPO_ESCROW,
                  selectorRules: [{ selector: channelEscrowScopes()[0]!.selector }],
                },
              ],
            }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/all four TIP-1034 escrow call scopes/i);

    // Mismatched renewal period (e.g. 1-second renewal on one-time key) rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({
              limits: [
                {
                  token: TOKEN,
                  limit: `0x${BigInt(2_000_000 + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO).toString(16)}`,
                  period: "0x1",
                } as never,
              ],
            }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/period does not match/i);

    // Refresh key with exact 86_400s daily period passes when expectedPeriodSeconds: 86_400
    const refreshRes = await verifyBudgetAuthorizationSession({
      session: {
        address: OWNER.address,
        accessToken: "jwt-ok",
        accessKey: {
          account: OWNER.address,
          privateKey: ACCESS_PK,
          chainId: CHAIN_ID,
          keyAuthorization: makeRpcAuth({
            limits: [
              {
                token: TOKEN,
                limit: `0x${BigInt(2_000_000 + TEMPO_SCOPED_KEY_FEE_HEADROOM_MICRO).toString(16)}`,
                period: `0x${(86_400).toString(16)}`,
              } as never,
            ],
          }),
        },
      },
      expectedAccount: OWNER.address,
      chainId: CHAIN_ID,
      challenge,
      grantMicro: 2_000_000,
      ...stubVerify,
      expectedPeriodSeconds: 86_400,
    });
    expect(refreshRes.kind).toBe("scoped_key");

    // Far-future expiry rejected
    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({ expiry: Math.floor(NOW_MS / 1000) + 86_400 * 365 }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge,
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/expiry is outside/i);
  });

  it.effect(
    "disconnect fails without deleting the main wallet key when channelStore.list fails",
    () => {
      const store = new Map<string, Uint8Array>([
        [
          "t3-spend-tempo-wallet",
          new TextEncoder().encode(
            JSON.stringify({
              account: OWNER.address,
              key: ACCESS_PK,
              expires: 4_000_000_000_000,
              dailyMicro: 20_025_000,
              chainId: CHAIN_ID,
            }),
          ),
        ],
      ]);
      const fakeSecrets = Layer.succeed(ServerSecretStore.ServerSecretStore, {
        get: (key: string) => Effect.succeed(Option.fromUndefinedOr(store.get(key))),
        set: (key: string, value: Uint8Array) =>
          Effect.sync(() => {
            store.set(key, value);
          }),
        remove: (key: string) =>
          Effect.sync(() => {
            store.delete(key);
          }),
      } as unknown as ServerSecretStore.ServerSecretStore["Service"]);
      const failingLedger = Layer.succeed(SpendLedger.SpendLedger, {
        notifyWalletDisconnected: () => Effect.void,
        notifyChanged: () => Effect.void,
        onPauseOrRevoke: () => Effect.void,
        channelStore: {
          get: () => Effect.succeed(null),
          set: () => Effect.void,
          delete: () => Effect.void,
          list: () => Effect.fail(new SpendLedger.SpendLedgerError({ message: "sqlite busy" })),
        },
      } as unknown as SpendLedger.SpendLedgerShape);
      const layer = tempoWalletLayer.pipe(
        Layer.provide(fakeSecrets),
        Layer.provide(ServerSettingsService.layerTest()),
        Layer.provide(failingLedger),
        Layer.provide(Layer.succeed(HostProcess.Environment, {})),
      );

      return Effect.gen(function* () {
        const wallet = yield* TempoWallet;
        const err = yield* Effect.flip(wallet.disconnect());
        expect(err._tag).toBe("TempoWalletError");
        expect(err.message).toContain("sqlite busy");
        // Main wallet key MUST remain intact so open channels cannot be stranded!
        expect(store.has("t3-spend-tempo-wallet")).toBe(true);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "disconnect propagates secret-store read and remove failures without falsely succeeding",
    () => {
      const store = new Map<string, Uint8Array>([
        [
          "t3-spend-tempo-wallet",
          new TextEncoder().encode(
            JSON.stringify({
              account: OWNER.address,
              key: ACCESS_PK,
              expires: 4_000_000_000_000,
              dailyMicro: 20_025_000,
              chainId: CHAIN_ID,
            }),
          ),
        ],
      ]);
      let failGet = true;
      let failRemove = false;
      const flakySecrets = Layer.succeed(ServerSecretStore.ServerSecretStore, {
        get: (key: string) =>
          failGet
            ? Effect.fail(new TestKeychainError({ message: "keychain read failed" }))
            : Effect.succeed(Option.fromUndefinedOr(store.get(key))),
        set: (key: string, value: Uint8Array) =>
          Effect.sync(() => {
            store.set(key, value);
          }),
        remove: (key: string) =>
          failRemove
            ? Effect.fail(new TestKeychainError({ message: "keychain remove failed" }))
            : Effect.sync(() => {
                store.delete(key);
              }),
      } as unknown as ServerSecretStore.ServerSecretStore["Service"]);
      const okLedger = Layer.succeed(SpendLedger.SpendLedger, {
        notifyWalletDisconnected: () => Effect.void,
        notifyChanged: () => Effect.void,
        onPauseOrRevoke: () => Effect.void,
        channelStore: {
          get: () => Effect.succeed(null),
          set: () => Effect.void,
          delete: () => Effect.void,
          list: () => Effect.succeed([]),
        },
      } as unknown as SpendLedger.SpendLedgerShape);
      const layer = tempoWalletLayer.pipe(
        Layer.provide(flakySecrets),
        Layer.provide(ServerSettingsService.layerTest()),
        Layer.provide(okLedger),
        Layer.provide(Layer.succeed(HostProcess.Environment, {})),
      );

      return Effect.gen(function* () {
        const wallet = yield* TempoWallet;
        const readErr = yield* Effect.flip(wallet.disconnect());
        expect(readErr.message).toContain("keychain read failed");
        expect(store.has("t3-spend-tempo-wallet")).toBe(true);

        failGet = false;
        failRemove = true;
        const removeErr = yield* Effect.flip(wallet.disconnect());
        expect(removeErr.message).toContain("keychain remove failed");
        expect(store.has("t3-spend-tempo-wallet")).toBe(true);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "disconnect does not deadlock when ledger invokes onPauseOrRevoke handlers during notifyWalletDisconnected",
    () => {
      const store = new Map<string, Uint8Array>([
        [
          "t3-spend-tempo-wallet",
          new TextEncoder().encode(
            JSON.stringify({
              account: OWNER.address,
              key: ACCESS_PK,
              expires: 4_000_000_000_000,
              dailyMicro: 20_025_000,
              chainId: CHAIN_ID,
            }),
          ),
        ],
      ]);
      const memSecrets = Layer.succeed(ServerSecretStore.ServerSecretStore, {
        get: (key: string) => Effect.succeed(Option.fromUndefinedOr(store.get(key))),
        set: (key: string, value: Uint8Array) =>
          Effect.sync(() => {
            store.set(key, value);
          }),
        remove: (key: string) =>
          Effect.sync(() => {
            store.delete(key);
          }),
      } as unknown as ServerSecretStore.ServerSecretStore["Service"]);
      const handlers: Array<(target: string) => Effect.Effect<void>> = [];
      let handlerRan = 0;
      const wiredLedger = Layer.succeed(SpendLedger.SpendLedger, {
        notifyWalletDisconnected: () =>
          Effect.forEach(handlers, (h) => h("all"), { discard: true }),
        notifyChanged: () => Effect.void,
        onPauseOrRevoke: (h: (target: string) => Effect.Effect<void>) =>
          Effect.sync(() => {
            handlers.push((target) =>
              Effect.sync(() => {
                handlerRan += 1;
              }).pipe(Effect.andThen(h(target))),
            );
          }),
        channelStore: {
          get: () => Effect.succeed(null),
          set: () => Effect.void,
          delete: () => Effect.void,
          list: () => Effect.succeed([]),
        },
      } as unknown as SpendLedger.SpendLedgerShape);
      const layer = tempoWalletLayer.pipe(
        Layer.provide(memSecrets),
        Layer.provide(ServerSettingsService.layerTest()),
        Layer.provide(wiredLedger),
        Layer.provide(Layer.succeed(HostProcess.Environment, {})),
      );

      return Effect.gen(function* () {
        const wallet = yield* TempoWallet;
        expect(yield* wallet.isConnected()).toBe(true);
        yield* wallet.disconnect();
        expect(handlerRan).toBe(1);
        expect(store.has("t3-spend-tempo-wallet")).toBe(false);
        expect(yield* wallet.isConnected()).toBe(false);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "revoking a thread key before loading persisted keys stays durable even when keychain write fails",
    () => {
      const threadId = ThreadId.make("thread:revoke-before-load");
      const mainKey = {
        account: OWNER.address,
        key: ACCESS_PK,
        expires: 4_000_000_000_000,
        dailyMicro: 20_025_000,
        chainId: CHAIN_ID,
      };
      const threadKey = {
        account: OWNER.address,
        key: OTHER_PK,
        expires: 4_000_000_000_000,
        dailyMicro: 2_025_000,
        chainId: CHAIN_ID,
      };
      const store = new Map<string, Uint8Array>([
        ["t3-spend-tempo-wallet", new TextEncoder().encode(JSON.stringify(mainKey))],
        [
          "t3-spend-tempo-thread-keys",
          new TextEncoder().encode(
            JSON.stringify({
              byThread: { [threadId]: threadKey },
              bySigner: { [OTHER.address.toLowerCase()]: threadKey },
            }),
          ),
        ],
      ]);
      const channelKv = new Map<string, string>();
      const flakySecrets = Layer.succeed(ServerSecretStore.ServerSecretStore, {
        get: (key: string) => Effect.succeed(Option.fromUndefinedOr(store.get(key))),
        set: () => Effect.fail(new TestKeychainError({ message: "keychain locked" })),
        remove: () => Effect.fail(new TestKeychainError({ message: "keychain locked" })),
      } as unknown as ServerSecretStore.ServerSecretStore["Service"]);
      const handlers: Array<(target: string) => Effect.Effect<void>> = [];
      const ledgerLayer = Layer.succeed(SpendLedger.SpendLedger, {
        notifyWalletDisconnected: () => Effect.void,
        notifyChanged: () => Effect.void,
        onPauseOrRevoke: (h: (target: string) => Effect.Effect<void>) =>
          Effect.sync(() => {
            handlers.push(h);
          }),
        channelStore: {
          get: (k: string) => Effect.succeed(channelKv.get(k) ?? null),
          set: (k: string, v: string) =>
            Effect.sync(() => {
              channelKv.set(k, v);
            }),
          delete: (k: string) =>
            Effect.sync(() => {
              channelKv.delete(k);
            }),
          list: () =>
            Effect.succeed([...channelKv.entries()].map(([key, value]) => ({ key, value }))),
        },
      } as unknown as SpendLedger.SpendLedgerShape);

      const makeLayer = () =>
        tempoWalletLayer.pipe(
          Layer.provide(flakySecrets),
          Layer.provide(ServerSettingsService.layerTest()),
          Layer.provide(ledgerLayer),
          Layer.provide(Layer.succeed(HostProcess.Environment, {})),
        );

      return Effect.gen(function* () {
        // Instance 1: revoke BEFORE ever calling getSigningConfig!
        yield* Effect.gen(function* () {
          yield* TempoWallet;
          for (const h of handlers) yield* h(threadId);
        }).pipe(Effect.provide(makeLayer()));

        // Instance 2 (simulated restart with stale keychain): revoked thread key MUST NOT resurrect!
        const resolved = yield* Effect.gen(function* () {
          const wallet = yield* TempoWallet;
          return yield* wallet.getSigningConfig(threadId);
        }).pipe(Effect.provide(makeLayer()));
        expect(resolved?.payerKey).toBe(ACCESS_PK);
      });
    },
  );

  it.effect(
    "fails closed when revocation tombstones are unreadable and avoids orphan tombstones when revoking an unknown thread",
    () => {
      const threadId = ThreadId.make("thread:tombstone-fail-closed");
      const unknownThreadId = ThreadId.make("thread:no-key-here");
      const mainKey = {
        account: OWNER.address,
        key: ACCESS_PK,
        expires: 4_000_000_000_000,
        dailyMicro: 20_025_000,
        chainId: CHAIN_ID,
      };
      const threadKey = {
        account: OWNER.address,
        key: OTHER_PK,
        expires: 4_000_000_000_000,
        dailyMicro: 2_025_000,
        chainId: CHAIN_ID,
      };
      const store = new Map<string, Uint8Array>([
        ["t3-spend-tempo-wallet", new TextEncoder().encode(JSON.stringify(mainKey))],
        [
          "t3-spend-tempo-thread-keys",
          new TextEncoder().encode(
            JSON.stringify({
              byThread: { [threadId]: threadKey },
              bySigner: { [OTHER.address.toLowerCase()]: threadKey },
            }),
          ),
        ],
      ]);
      const channelKv = new Map<string, string>();
      let failList = true;
      const memSecrets = Layer.succeed(ServerSecretStore.ServerSecretStore, {
        get: (key: string) => Effect.succeed(Option.fromUndefinedOr(store.get(key))),
        set: (key: string, value: Uint8Array) =>
          Effect.sync(() => {
            store.set(key, value);
          }),
        remove: (key: string) =>
          Effect.sync(() => {
            store.delete(key);
          }),
      } as unknown as ServerSecretStore.ServerSecretStore["Service"]);
      const ledgerLayer = Layer.succeed(SpendLedger.SpendLedger, {
        notifyWalletDisconnected: () => Effect.void,
        notifyChanged: () => Effect.void,
        onPauseOrRevoke: () => Effect.void,
        channelStore: {
          get: (k: string) => Effect.succeed(channelKv.get(k) ?? null),
          set: (k: string, v: string) =>
            Effect.sync(() => {
              channelKv.set(k, v);
            }),
          delete: (k: string) =>
            Effect.sync(() => {
              channelKv.delete(k);
            }),
          list: () =>
            failList
              ? Effect.fail(new SpendLedger.SpendLedgerError({ message: "sqlite read error" }))
              : Effect.succeed([...channelKv.entries()].map(([key, value]) => ({ key, value }))),
        },
      } as unknown as SpendLedger.SpendLedgerShape);

      const layer = tempoWalletLayer.pipe(
        Layer.provide(memSecrets),
        Layer.provide(ServerSettingsService.layerTest()),
        Layer.provide(ledgerLayer),
        Layer.provide(Layer.succeed(HostProcess.Environment, {})),
      );

      return Effect.gen(function* () {
        const wallet = yield* TempoWallet;
        // When tombstone list fails, getSigningConfig MUST fail closed (falls back to main key, never caches thread key).
        const cfgWhileUnreadable = yield* wallet.getSigningConfig(threadId);
        expect(cfgWhileUnreadable?.payerKey).toBe(ACCESS_PK);

        // Once readable, revoking a thread with no key MUST NOT write an orphan "*" tombstone.
        failList = false;
        yield* wallet.clearThreadKey(unknownThreadId);
        expect([...channelKv.keys()].some((k) => k.includes(unknownThreadId))).toBe(false);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "preserves unrelated recovery signers when revoking after a failed cold load, and retries pending revocations cleanly after double-write failure",
    () => {
      const threadA = ThreadId.make("thread:keep-me");
      const threadB = ThreadId.make("thread:revoke-me");
      const mainKey = {
        account: OWNER.address,
        key: ACCESS_PK,
        expires: 4_000_000_000_000,
        dailyMicro: 20_025_000,
        chainId: CHAIN_ID,
      };
      const scopedKey = {
        account: OWNER.address,
        key: OTHER_PK,
        expires: 4_000_000_000_000,
        dailyMicro: 2_025_000,
        chainId: CHAIN_ID,
      };
      const store = new Map<string, Uint8Array>([
        ["t3-spend-tempo-wallet", new TextEncoder().encode(JSON.stringify(mainKey))],
        [
          "t3-spend-tempo-thread-keys",
          new TextEncoder().encode(
            JSON.stringify({
              byThread: { [threadA]: scopedKey, [threadB]: scopedKey },
              bySigner: { [OTHER.address.toLowerCase()]: scopedKey },
            }),
          ),
        ],
      ]);
      const channelKv = new Map<string, string>();
      let failList = true;
      let failKvSet = false;
      let failSecretWrite = false;
      const secretsLayer = Layer.succeed(ServerSecretStore.ServerSecretStore, {
        get: (key: string) => Effect.succeed(Option.fromUndefinedOr(store.get(key))),
        set: (key: string, value: Uint8Array) =>
          failSecretWrite
            ? Effect.fail(new TestKeychainError({ message: "keychain locked" }))
            : Effect.sync(() => {
                store.set(key, value);
              }),
        remove: (key: string) =>
          failSecretWrite
            ? Effect.fail(new TestKeychainError({ message: "keychain locked" }))
            : Effect.sync(() => {
                store.delete(key);
              }),
      } as unknown as ServerSecretStore.ServerSecretStore["Service"]);
      const ledgerLayer = Layer.succeed(SpendLedger.SpendLedger, {
        notifyWalletDisconnected: () => Effect.void,
        notifyChanged: () => Effect.void,
        onPauseOrRevoke: () => Effect.void,
        channelStore: {
          get: (k: string) => Effect.succeed(channelKv.get(k) ?? null),
          set: (k: string, v: string) =>
            failKvSet
              ? Effect.fail(new SpendLedger.SpendLedgerError({ message: "sqlite readonly" }))
              : Effect.sync(() => {
                  channelKv.set(k, v);
                }),
          delete: (k: string) =>
            Effect.sync(() => {
              channelKv.delete(k);
            }),
          list: () =>
            failList
              ? Effect.fail(new SpendLedger.SpendLedgerError({ message: "sqlite busy" }))
              : Effect.succeed([...channelKv.entries()].map(([key, value]) => ({ key, value }))),
        },
      } as unknown as SpendLedger.SpendLedgerShape);

      const makeLayer = () =>
        tempoWalletLayer.pipe(
          Layer.provide(secretsLayer),
          Layer.provide(ServerSettingsService.layerTest()),
          Layer.provide(ledgerLayer),
          Layer.provide(Layer.succeed(HostProcess.Environment, {})),
        );

      return Effect.gen(function* () {
        // 1. Revoking threadB while cold load fails MUST NOT delete threadA or recovery signer from keychain!
        yield* Effect.gen(function* () {
          const wallet = yield* TempoWallet;
          yield* wallet.clearThreadKey(threadB);
        }).pipe(Effect.provide(makeLayer()));

        expect(store.has("t3-spend-tempo-thread-keys")).toBe(true);
        failList = false;
        yield* Effect.gen(function* () {
          const wallet = yield* TempoWallet;
          expect((yield* wallet.getSigningConfig(threadA))?.payerKey).toBe(OTHER_PK);
          expect((yield* wallet.getSigningConfigBySigner(OTHER.address))?.payerKey).toBe(OTHER_PK);
          expect((yield* wallet.getSigningConfig(threadB))?.payerKey).toBe(ACCESS_PK);
        }).pipe(Effect.provide(makeLayer()));

        // 2. When BOTH SQLite and keychain fail on threadA revoke, first call fails AND retry persists removal!
        yield* Effect.gen(function* () {
          const wallet = yield* TempoWallet;
          failKvSet = true;
          failSecretWrite = true;
          const err = yield* Effect.flip(wallet.clearThreadKey(threadA));
          expect(err._tag).toBe("TempoWalletError");

          // Storage recovers -> retry MUST persist the pending removal so restart never resurrects threadA!
          failKvSet = false;
          failSecretWrite = false;
          yield* wallet.clearThreadKey(threadA);
        }).pipe(Effect.provide(makeLayer()));

        const afterRestart = yield* Effect.gen(function* () {
          const wallet = yield* TempoWallet;
          return yield* wallet.getSigningConfig(threadA);
        }).pipe(Effect.provide(makeLayer()));
        expect(afterRestart?.payerKey).toBe(ACCESS_PK);
      });
    },
  );

  it("prevents stale in-flight RPC responses from overwriting landed deposits in the scoped key cache", async () => {
    const stalePk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000001" as Hex;
    const staleAccess = privateKeyToAccount(stalePk);
    const config = {
      url: "https://tempo.example",
      payerKey: stalePk,
      rootAccount: OWNER.address,
      chainId: CHAIN_ID,
      limitMicro: 275_000,
    };

    let releaseStaleRead!: () => void;
    const staleReadGate = new Promise<void>((resolve) => {
      releaseStaleRead = resolve;
    });
    let markStaleReadStarted!: () => void;
    const staleReadStarted = new Promise<void>((resolve) => {
      markStaleReadStarted = resolve;
    });

    const { Abis } = await import("viem/tempo");
    const { decodeFunctionData, encodeFunctionResult } = await import("viem");
    let limitCalls = 0;
    const fakeClient = {
      request: async ({ method, params }: { method: string; params: ReadonlyArray<unknown> }) => {
        if (method !== "eth_call") throw new Error("unexpected");
        const raw = params[0] as {
          readonly data?: Hex;
          readonly calls?: ReadonlyArray<{ readonly data?: Hex }>;
        };
        const data = raw?.calls?.[0]?.data ?? raw?.data ?? "0x";
        const fn = decodeFunctionData({ abi: Abis.accountKeychain, data }) as {
          functionName: string;
        };
        if (fn.functionName === "getKey") {
          return encodeFunctionResult({
            abi: Abis.accountKeychain,
            functionName: "getKey",
            result: {
              signatureType: 0,
              keyId: staleAccess.address,
              expiry: BigInt(VALID_EXPIRY),
              enforceLimits: true,
              isRevoked: false,
            },
          } as never);
        }
        limitCalls += 1;
        if (limitCalls === 1) {
          markStaleReadStarted();
          await staleReadGate;
          return encodeFunctionResult({
            abi: Abis.accountKeychain,
            functionName: fn.functionName as "getRemainingLimit",
            result: fn.functionName === "getRemainingLimitWithPeriod" ? [275_000n, 0n] : 275_000n,
          } as never);
        }
        throw new Error("rpc-down-with-secret-url");
      },
    } as never;

    const inFlight = readScopedKeyStatus(fakeClient, config);
    await staleReadStarted;
    // Another thread deposits 250k while the first read is paused with stale 275k!
    recordScopedKeyDeposit(config, 250_000);
    releaseStaleRead();

    // Stale 275k MUST be discarded, retry fails RPC, and fallback cache MUST report 25_000 (NOT 275_000)!
    const status = await inFlight;
    expect(status).toEqual({
      ok: true,
      remainingMicro: 25_000,
      registered: true,
      cached: true,
    });

    // Cold key RPC failure returns concise retry guidance without leaking raw RPC diagnostics.
    const coldPk = "0x388c684ca8859c77426512fe0d92cf091ddb8c7a8412f4603b6b78690a000002" as Hex;
    const coldFail = await readScopedKeyStatus(
      {
        request: async () => {
          throw new Error("HTTP request failed. URL: https://secret-rpc.example/key123");
        },
      } as never,
      { ...config, payerKey: coldPk },
    );
    expect(coldFail).toEqual({ ok: false, reason: TEMPO_RPC_UNAVAILABLE_MESSAGE });
  });

  it("rewrites unsponsored feeToken to OUSD while leaving sponsored transactions untouched", async () => {
    const ousdAddr = ousd(Chain.mainnet.id).address;
    const usdceAddr = "0x20c000000000000000000000b9537d11c60e8b50" as Address;
    const signed: Array<Record<string, unknown>> = [];
    const requested: Array<{ method: string; feeToken?: unknown; feePayer?: unknown }> = [];
    const rawAccount = {
      address: OWNER.address,
      signTransaction: async (tx: Record<string, unknown>) => {
        signed.push(tx);
        return "0xdeadbeef" as Hex;
      },
    };
    const rawClient = {
      account: rawAccount,
      request: async (args: { method: string; params?: Array<Record<string, unknown>> }) => {
        const first = args.params?.[0];
        requested.push({
          method: args.method,
          feeToken: first?.feeToken,
          feePayer: first?.feePayer,
        });
        return {};
      },
    };

    const { account, client } = withUnsponsoredFeeToken(
      rawAccount as never,
      rawClient as never,
      ousdAddr,
    );

    await client.request({
      method: "eth_fillTransaction",
      params: [{ feeToken: usdceAddr }],
    } as never);
    await client.request({
      method: "eth_fillTransaction",
      params: [{}],
    } as never);
    await client.request({
      method: "eth_fillTransaction",
      params: [{ feeToken: usdceAddr, feePayer: true }],
    } as never);
    await account.signTransaction!({ feeToken: usdceAddr } as never);
    await account.signTransaction!({} as never);
    await account.signTransaction!({ feeToken: usdceAddr, feePayer: true } as never);

    expect(requested).toEqual([
      { method: "eth_fillTransaction", feeToken: ousdAddr, feePayer: undefined },
      { method: "eth_fillTransaction", feeToken: ousdAddr, feePayer: undefined },
      { method: "eth_fillTransaction", feeToken: usdceAddr, feePayer: true },
    ]);
    expect(signed).toEqual([
      { feeToken: ousdAddr },
      { feeToken: ousdAddr },
      { feeToken: usdceAddr, feePayer: true },
    ]);
  });

  it("accepts the 4 escrow scopes plus token transfer for on-chain key registration and rejects other token scopes", async () => {
    const transferSel = toFunctionSelector("transfer(address,uint256)");
    const approveSel = toFunctionSelector("approve(address,uint256)");
    const valid = await verifyBudgetAuthorizationSession({
      session: {
        address: OWNER.address,
        accessToken: "jwt-ok",
        accessKey: {
          account: OWNER.address,
          privateKey: ACCESS_PK,
          chainId: CHAIN_ID,
          keyAuthorization: makeRpcAuth({
            allowedCalls: [
              {
                target: TEMPO_ESCROW,
                selectorRules: channelEscrowScopes().map((s) => ({ selector: s.selector })),
              },
              {
                target: TOKEN,
                selectorRules: [{ selector: transferSel }],
              },
            ],
          }),
        },
      },
      expectedAccount: OWNER.address,
      chainId: CHAIN_ID,
      challenge: "t3-budget:thread-reg:2:1800000000",
      grantMicro: 2_000_000,
      ...stubVerify,
    });
    expect(valid.kind).toBe("scoped_key");

    await expect(
      verifyBudgetAuthorizationSession({
        session: {
          address: OWNER.address,
          accessToken: "jwt-ok",
          accessKey: {
            account: OWNER.address,
            privateKey: ACCESS_PK,
            chainId: CHAIN_ID,
            keyAuthorization: makeRpcAuth({
              allowedCalls: [
                {
                  target: TEMPO_ESCROW,
                  selectorRules: channelEscrowScopes().map((s) => ({ selector: s.selector })),
                },
                {
                  target: TOKEN,
                  selectorRules: [{ selector: approveSel }],
                },
              ],
            }),
          },
        },
        expectedAccount: OWNER.address,
        chainId: CHAIN_ID,
        challenge: "t3-budget:thread-reg-bad:2:1800000000",
        grantMicro: 2_000_000,
        ...stubVerify,
      }),
    ).rejects.toThrow(/unexpected call scope/i);
  });
});
