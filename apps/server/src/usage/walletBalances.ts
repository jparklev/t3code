import type { UsageBalance, UsageQuotaAccount } from "@t3tools/contracts/providerUsageLimits";
import { OPENROUTER_CREDITS_URL as OPENROUTER_MANAGE_URL } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

export const MERCATOR_MCP_URL = "https://mercator.sh/mcp/auth";
export const MERCATOR_STATUS_URL = "https://mercator.sh/v1/connection/status";
const MERCATOR_MANAGE_URL = "https://mercator.sh/account";

export const OPENROUTER_ORIGIN = "https://openrouter.ai";
export const OPENROUTER_CREDITS_URL = "https://openrouter.ai/api/v1/credits";
export const OPENROUTER_KEY_URL = "https://openrouter.ai/api/v1/key";

const NumericString = Schema.Union([Schema.Number, Schema.String]);

const MercatorToken = Schema.Struct({
  symbol: Schema.String,
  balance: Schema.optional(
    Schema.Struct({
      status: Schema.String,
      amount: Schema.optional(Schema.NullOr(NumericString)),
    }),
  ),
  authorization: Schema.optional(
    Schema.Struct({
      status: Schema.String,
      grantLimit: Schema.optional(Schema.NullOr(NumericString)),
      remainingLimit: Schema.optional(Schema.NullOr(NumericString)),
      periodEndsAt: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  ),
});

const MercatorConnectionStatusResponse = Schema.Struct({
  account: Schema.optional(
    Schema.Struct({
      walletAddress: Schema.optional(Schema.NullOr(Schema.String)),
      accessKey: Schema.optional(
        Schema.Struct({
          status: Schema.optional(Schema.NullOr(Schema.String)),
          spendPolicy: Schema.optional(Schema.NullOr(Schema.String)),
          expiresAt: Schema.optional(Schema.NullOr(Schema.String)),
        }),
      ),
      tokens: Schema.optional(Schema.Array(MercatorToken)),
    }),
  ),
});

const decodeMercatorStatus = Schema.decodeUnknownOption(
  Schema.fromJsonString(MercatorConnectionStatusResponse),
);

const OpenRouterCreditsResponse = Schema.Struct({
  data: Schema.Struct({
    total_credits: Schema.Number,
    total_usage: Schema.Number,
  }),
});

const OpenRouterKeyResponse = Schema.Struct({
  data: Schema.Struct({
    limit: Schema.optional(Schema.NullOr(Schema.Number)),
    limit_remaining: Schema.optional(Schema.NullOr(Schema.Number)),
    effective_budget: Schema.optional(
      Schema.NullOr(
        Schema.Struct({
          limit_usd: Schema.optional(Schema.NullOr(Schema.Number)),
          remaining_usd: Schema.optional(Schema.NullOr(Schema.Number)),
          resets_at: Schema.optional(Schema.NullOr(Schema.String)),
        }),
      ),
    ),
  }),
});

const decodeOpenRouterCredits = Schema.decodeUnknownOption(
  Schema.fromJsonString(OpenRouterCreditsResponse),
);
const decodeOpenRouterKey = Schema.decodeUnknownOption(
  Schema.fromJsonString(OpenRouterKeyResponse),
);

function parseNumber(value: number | string | null | undefined): number | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (trimmed.length === 0) return undefined;
  const parsed = Number(trimmed);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function validIsoDate(value: string | null | undefined): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (trimmed.length === 0) return undefined;
  const parsed = DateTime.make(trimmed);
  return Option.isSome(parsed) ? DateTime.formatIso(parsed.value) : undefined;
}

function clampPercent(value: number): number {
  if (!Number.isFinite(value)) return 0;
  return Math.max(0, Math.min(100, Math.round(value * 100) / 100));
}

function shortenWalletAddress(address: string | null | undefined): string {
  const trimmed = address?.trim() ?? "";
  if (/^0x[0-9a-fA-F]{12,}$/.test(trimmed)) {
    return `${trimmed.slice(0, 6)}…${trimmed.slice(-4)}`;
  }
  return "Wallet";
}

function formatLimitLabel(limit: number, unit: string): string {
  const formatted = Number.isInteger(limit)
    ? String(limit)
    : Math.abs(limit) < 1
      ? String(Number(limit.toPrecision(3)))
      : String(Number(limit.toFixed(2)));
  return unit === "USD" ? `$${formatted} limit` : `${formatted} ${unit} limit`;
}

export interface MappedWalletResult {
  readonly account?: UsageQuotaAccount;
  readonly error?: string;
}

export function mapMercatorStatusResponse(body: string): MappedWalletResult {
  const decoded = decodeMercatorStatus(body);
  if (Option.isNone(decoded)) {
    return { error: "Could not read Mercator wallet status." };
  }
  const account = decoded.value.account;
  if (!account) {
    return { error: "Could not read Mercator wallet status." };
  }

  const accessKeyStatus = account.accessKey?.status?.toLowerCase();
  const spendPolicy = account.accessKey?.spendPolicy?.toLowerCase();
  const revoked = accessKeyStatus === "revoked";
  const accessEnded = accessKeyStatus === "expired" || revoked;
  const expiresAt = revoked ? undefined : validIsoDate(account.accessKey?.expiresAt);

  const balances: Array<UsageBalance> = [];
  const windows: Array<UsageQuotaAccount["windows"][number]> = [];
  const seenWindowSymbols = new Map<string, number>();

  for (const token of account.tokens ?? []) {
    const symbol = token.symbol.trim();
    if (symbol.length === 0 || symbol.length > 32) continue;

    const authStatus = token.authorization?.status.toLowerCase();
    const balanceStatus = token.balance?.status.toLowerCase();
    const amount =
      balanceStatus === "available" ? (parseNumber(token.balance?.amount) ?? null) : null;

    if (amount === 0 && authStatus === "not_authorized") {
      continue;
    }
    balances.push({ unit: symbol, amount });

    if (accessEnded || spendPolicy === "unlimited" || authStatus !== "available") {
      continue;
    }
    const grantLimit = parseNumber(token.authorization?.grantLimit);
    if (grantLimit === undefined || grantLimit < 0) continue;

    let usedPercent: number;
    if (grantLimit === 0) {
      usedPercent = 100;
    } else {
      const rawRemaining = parseNumber(token.authorization?.remainingLimit);
      // A ready key hasn't settled on chain yet, so remainingLimit may read 0 until first spend.
      const remaining =
        accessKeyStatus === "ready" && (rawRemaining === undefined || rawRemaining === 0)
          ? grantLimit
          : (rawRemaining ?? grantLimit);
      usedPercent = clampPercent(((grantLimit - remaining) / grantLimit) * 100);
    }

    const resetsAt = validIsoDate(token.authorization?.periodEndsAt);
    const symbolKey = symbol.toLowerCase();
    const occurrence = (seenWindowSymbols.get(symbolKey) ?? 0) + 1;
    seenWindowSymbols.set(symbolKey, occurrence);
    windows.push({
      id: occurrence === 1 ? `mercator:${symbolKey}` : `mercator:${symbolKey}:${occurrence}`,
      kind: "other",
      label: formatLimitLabel(grantLimit, symbol),
      usedPercent,
      ...(resetsAt === undefined ? {} : { resetsAt }),
    });
  }

  return {
    account: {
      id: "wallet",
      label: shortenWalletAddress(account.walletAddress),
      windows,
      ...(balances.length > 0 ? { balances } : {}),
      manageUrl: MERCATOR_MANAGE_URL,
      ...(expiresAt === undefined ? {} : { expiresAt }),
    },
    ...(accessEnded ? { error: "Mercator access ended. Sign in again." } : {}),
  };
}

export function mapOpenRouterResponses(input: {
  readonly keyBody: string | undefined;
  readonly creditsBody: string | undefined;
  readonly creditsForbidden: boolean;
  readonly creditsFailed?: boolean;
}): MappedWalletResult {
  const balances: Array<UsageBalance> = [];
  const windows: Array<UsageQuotaAccount["windows"][number]> = [];

  if (input.creditsBody !== undefined) {
    const credits = decodeOpenRouterCredits(input.creditsBody);
    if (Option.isSome(credits)) {
      const remaining = credits.value.data.total_credits - credits.value.data.total_usage;
      if (Number.isFinite(remaining)) {
        balances.push({ unit: "USD", amount: Math.round(remaining * 1e6) / 1e6 });
      }
    }
  }

  if (input.keyBody !== undefined) {
    const key = decodeOpenRouterKey(input.keyBody);
    if (Option.isSome(key)) {
      const data = key.value.data;
      const budget = data.effective_budget;
      const budgetLimit = parseNumber(budget?.limit_usd);
      const limit = budgetLimit ?? parseNumber(data.limit);
      const remaining =
        budgetLimit !== undefined
          ? parseNumber(budget?.remaining_usd)
          : parseNumber(data.limit_remaining);
      const resetsAt = budgetLimit !== undefined ? validIsoDate(budget?.resets_at) : undefined;
      if (limit !== undefined && limit >= 0) {
        const usedPercent =
          limit === 0 ? 100 : clampPercent(((limit - (remaining ?? limit)) / limit) * 100);
        windows.push({
          id: "openrouter:limit",
          kind: "other",
          label: formatLimitLabel(limit, "USD"),
          usedPercent,
          ...(resetsAt === undefined ? {} : { resetsAt }),
        });
      }
    }
  }

  if (balances.length === 0 && windows.length === 0) {
    return {
      error: input.creditsForbidden
        ? "This key can't read the account's credits."
        : "Could not read OpenRouter credits.",
    };
  }

  const partialCreditsError =
    balances.length === 0 && input.creditsFailed && !input.creditsForbidden
      ? "Could not read OpenRouter credits."
      : undefined;

  return {
    account: {
      id: "openrouter",
      label: "Credits",
      windows,
      ...(balances.length > 0 ? { balances } : {}),
      manageUrl: OPENROUTER_MANAGE_URL,
    },
    ...(partialCreditsError !== undefined ? { error: partialCreditsError } : {}),
  };
}
