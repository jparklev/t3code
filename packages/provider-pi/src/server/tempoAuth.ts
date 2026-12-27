import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import { TEMPO_DAILY_LIMIT_CODE, TEMPO_MACH } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import { ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type { ProviderCredentials } from "@t3tools/provider-core/server/ProviderHost";
import * as ProviderAuthFlow from "@t3tools/provider-core/server/providerAuthFlow";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

export const mach = TEMPO_MACH;
const wallet = Schema.fromJsonString(
  Schema.Struct({
    account: Schema.TemplateLiteral(["0x", Schema.String]),
    key: Schema.TemplateLiteral(["0x", Schema.String]),
    expires: Schema.Number,
    daily: Schema.optional(Schema.Number),
    authorization: Schema.optionalKey(Schema.TemplateLiteral(["0x", Schema.String])),
    fee: Schema.optionalKey(Schema.Number),
    registration: Schema.optionalKey(Schema.TemplateLiteral(["0x", Schema.String])),
  }),
);
export type TempoWallet = typeof wallet.Type;

export function tempoDepositHistory() {
  const deposits: number[] = [];
  return (window: ServerProviderUsageWindow, deposit = 0) => {
    if (!window.tempo) return window;
    if (!window.tempo.registered) deposits.length = 0;
    if (deposit > 0) deposits.push(deposit);
    if (deposits.length > 5) deposits.shift();
    if (deposits.length < 3) return window;
    const typicalDeposit = deposits.toSorted((a, b) => a - b)[Math.floor(deposits.length / 2)]!;
    return { ...window, tempo: { ...window.tempo, typicalDeposit } };
  };
}

export function tempoDailyWindow(
  daily: number,
  { remaining, periodEnd }: { remaining: bigint; periodEnd?: bigint | undefined },
  registered = true,
  balance?: bigint,
): ServerProviderUsageWindow {
  const left = Number(remaining);
  return {
    id: TEMPO_DAILY_LIMIT_CODE,
    tempo: {
      registered,
      remaining: left,
      ...(balance !== undefined ? { balance: Number(balance) } : {}),
    },
    kind: "other",
    label: "Tempo daily deposits",
    windowDurationMins: 1440,
    usedPercent: Math.max(0, ((daily - left) * 100) / daily),
    ...(periodEnd
      ? { resetsAt: DateTime.formatIso(DateTime.makeUnsafe(Number(periodEnd) * 1000)) }
      : {}),
  };
}

export const readTempoWallet = (credentials: ProviderCredentials) =>
  credentials.get.pipe(
    Effect.map(
      Option.flatMap((bytes) => Schema.decodeOption(wallet)(new TextDecoder().decode(bytes))),
    ),
    Effect.zipWith(Clock.currentTimeMillis, (result, now) =>
      Option.getOrUndefined(Option.filter(result, (value) => value.expires > now)),
    ),
    Effect.orElseSucceed(() => undefined),
  );

const limits = [1000, 10000, 100000];
const defaultDailyLimit = "10000";
const signIns = limits.map((daily) => ({
  id: String(daily),
  name: `Tempo · ${daily / 1e6} MACH per day`,
  type: "agent" as const,
  description: "30 days across all threads. Refunded deposits count toward the daily limit.",
}));

export const makeTempoAuth = (
  instanceId: ProviderInstanceId,
  credentials: ProviderCredentials,
  onChanged: Effect.Effect<void>,
) =>
  ProviderAuthFlow.make({
    instanceId,
    credentialBinding: credentials.binding,
    defaultMethodId: defaultDailyLimit,
    sameCredentialMethodId: "register",
    refreshMethodsAfterAuth: true,
    methods: Effect.gen(function* () {
      const current = yield* readTempoWallet(credentials);
      if (!current) return signIns;
      const replacements = signIns.map((method) => ({
        ...method,
        description:
          "New 30-day key. Changing keys stops active threads on this account. Registration may cost up to 0.006 pathUSD once.",
      }));
      if (!current.authorization) return replacements;
      const pending = yield* Effect.tryPromise({
        try: async () => {
          const { connect } = await import("./tempoWallet.ts");
          return (await connect(current)).pending;
        },
        catch: () =>
          new ProviderSetupError({
            instanceId,
            operation: "authenticate",
            detail: "Could not check Tempo registration.",
          }),
      }).pipe(Effect.orElseSucceed(() => false));
      if (!pending) return replacements;
      return [
        ...replacements,
        {
          id: "register",
          name: "Pay up to 0.006 pathUSD once",
          description:
            "Register the current key if OpenRouter declined sponsorship. No new key or prompt.",
          type: "agent" as const,
        },
      ];
    }),
    authenticate: Effect.fn("PiTempo.authenticate")(function* (method, context) {
      const run = Effect.runPromiseWith(yield* Effect.context<never>());
      const current = yield* readTempoWallet(credentials);
      const paid = method === "register";
      const session = yield* Effect.tryPromise({
        try: async (signal) => {
          const { connect, signIn, register } = await import("./tempoWallet.ts");
          if (paid) {
            if (!current) throw new Error("Missing Tempo wallet");
            await run(context.verifying);
            if (!current.authorization) {
              await connect(current);
              return current;
            }
            return register(current, signal);
          }
          return signIn(Number(method), signal, ({ verificationUri, userCode }) =>
            run(
              context.setInteraction({
                id: "tempo",
                type: "deviceCode",
                url: verificationUri,
                userCode,
              }),
            ),
          );
        },
        catch: () =>
          new ProviderSetupError({
            instanceId,
            operation: "authenticate",
            detail: paid
              ? "Could not verify key registration within 0.006 pathUSD. Check your Tempo activity and balance before retrying."
              : "Tempo sign-in failed or expired. Check your device approval.",
          }),
      }).pipe(Effect.tapError(() => (paid ? onChanged.pipe(Effect.ignore) : Effect.void)));
      const now = yield* Clock.currentTimeMillis;
      if (!(session.expires > now && session.expires <= now + 30 * 86400000 + 10000))
        return yield* new ProviderSetupError({
          instanceId,
          operation: "authenticate",
          detail: "Tempo returned an unexpected key expiry.",
        });
      const encoded = yield* Schema.encodeEffect(wallet)(session).pipe(Effect.orDie);
      yield* credentials.set(new TextEncoder().encode(encoded)).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderSetupError({
              cause,
              instanceId,
              operation: "authenticate",
              detail: "T3 could not save the Tempo key. Check your wallet before retrying.",
            }),
        ),
      );
      yield* onChanged;
    }),
    logout: credentials.remove.pipe(
      Effect.andThen(onChanged),
      Effect.mapError(
        (cause) =>
          new ProviderSetupError({
            cause,
            instanceId,
            operation: "logout",
            detail: "Could not remove the Tempo key.",
          }),
      ),
      Effect.as("Tempo key removed from T3. You can also revoke it in Tempo ID."),
    ),
  });
