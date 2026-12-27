import type {
  UsageBalance,
  UsageLimitSourceSnapshot,
  UsageQuotaAccount,
} from "@t3tools/contracts/providerUsageLimits";
import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { formatMach } from "@t3tools/shared/usageFormat";
import { type M, msg } from "gt-i18n";

const currencyFormatters = new Map<string, Intl.NumberFormat>();
const decimalFormatters = new Map<string, Intl.NumberFormat>();
const dateFormatters = new Map<string, Intl.DateTimeFormat>();
const yearFormatters = new Map<string, Intl.DateTimeFormat>();

function resolveLocale(locale: string | undefined): string {
  return locale === undefined || locale === "en" ? "en-US" : locale;
}

function usdFormatter(locale: string): Intl.NumberFormat {
  let formatter = currencyFormatters.get(locale);
  if (formatter === undefined) {
    formatter = new Intl.NumberFormat(locale, {
      style: "currency",
      currency: "USD",
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    });
    currencyFormatters.set(locale, formatter);
  }
  return formatter;
}

function tokenFormatter(locale: string): Intl.NumberFormat {
  let formatter = decimalFormatters.get(locale);
  if (formatter === undefined) {
    formatter = new Intl.NumberFormat(locale, {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    });
    decimalFormatters.set(locale, formatter);
  }
  return formatter;
}

function expiryDateFormatter(locale: string, includeYear: boolean): Intl.DateTimeFormat {
  const key = `${locale}:${includeYear ? "y" : "n"}`;
  let formatter = dateFormatters.get(key);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat(locale, {
      month: "short",
      day: "numeric",
      ...(includeYear ? { year: "numeric" } : {}),
    });
    dateFormatters.set(key, formatter);
  }
  return formatter;
}

function expiryYearFormatter(locale: string): Intl.DateTimeFormat {
  let formatter = yearFormatters.get(locale);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat(locale, { year: "numeric" });
    yearFormatters.set(locale, formatter);
  }
  return formatter;
}

/** Formats a single wallet or credit balance without ever converting units. */
function formatUsageBalance(balance: UsageBalance, locale?: string): string {
  if (balance.amount === null || !Number.isFinite(balance.amount)) {
    return `- ${balance.unit}`;
  }
  const resolved = resolveLocale(locale);
  const abs = Math.abs(balance.amount);
  if (balance.unit === "USD") {
    if (abs > 0 && abs < 0.01) {
      const tiny = usdFormatter(resolved).format(0.01);
      return balance.amount < 0 ? `-<${tiny}` : `<${tiny}`;
    }
    return usdFormatter(resolved).format(balance.amount);
  }
  if (balance.unit === "MACH") {
    return formatMach(balance.amount, resolved);
  }
  if (abs > 0 && abs < 0.01) {
    const tiny = tokenFormatter(resolved).format(0.01);
    return `${balance.amount < 0 ? `-<${tiny}` : `<${tiny}`} ${balance.unit}`;
  }
  return `${tokenFormatter(resolved).format(balance.amount)} ${balance.unit}`;
}

export function formatUsageBalances(
  balances: ReadonlyArray<UsageBalance>,
  locale?: string,
): string {
  return balances.map((balance) => formatUsageBalance(balance, locale)).join(" · ");
}

export interface UsageBalanceAccountEntry {
  readonly key: string;
  readonly sourceId: UsageLimitSourceId;
  readonly name: string;
  readonly account: UsageQuotaAccount;
  readonly error?: string;
}

/** Collects balance-bearing quota accounts for one environment. Never totals across units. */
export function balanceAccounts(
  sources: ReadonlyArray<UsageLimitSourceSnapshot>,
): ReadonlyArray<UsageBalanceAccountEntry> {
  const entries: Array<UsageBalanceAccountEntry> = [];
  for (const source of sources) {
    if (source.kind !== "http") continue;
    for (const account of source.quotaAccounts ?? []) {
      if ((account.balances?.length ?? 0) === 0) continue;
      entries.push({
        key: `${source.id}:${account.id}`,
        sourceId: source.id,
        name: source.label,
        account,
        ...(source.error !== undefined ? { error: source.error } : {}),
      });
    }
  }
  return entries;
}

const EXPIRY_SOON_MS = 7 * 24 * 60 * 60 * 1000;

export interface AccessExpiryInfo {
  readonly atMs: number;
  readonly soon: boolean;
  readonly expired: boolean;
}

export function accessExpiry(
  account: Pick<UsageQuotaAccount, "expiresAt">,
  now: number,
): AccessExpiryInfo | null {
  if (!account.expiresAt) return null;
  const ms = Date.parse(account.expiresAt);
  if (!Number.isFinite(ms)) return null;
  return {
    atMs: ms,
    soon: ms - now < EXPIRY_SOON_MS,
    expired: ms <= now,
  };
}

export function formatAccessExpiryText(
  expiry: AccessExpiryInfo,
  resolve: M,
  locale: string | undefined,
  now: number,
): string {
  const resolved = resolveLocale(locale);
  const yearFmt = expiryYearFormatter(resolved);
  const includeYear = yearFmt.format(expiry.atMs) !== yearFmt.format(now);
  const date = expiryDateFormatter(resolved, includeYear).format(expiry.atMs);
  return expiry.expired
    ? resolve(msg`Access expired ${{ date }}`)
    : resolve(msg`Access expires ${{ date }}`);
}

export const usageBalanceCopy = {
  manage: msg("Manage"),
} as const;
