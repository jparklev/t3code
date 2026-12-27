import type {
  OrchestrationV2PaymentReceipt,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider, ServerProviderModel } from "@t3tools/contracts/server";
import { TEMPO_DAILY_LIMIT_CODE } from "@t3tools/shared/usageLimits";
import { formatCostUsd } from "@t3tools/shared/usageFormat";
import { msg } from "gt-i18n";
import type { EnvironmentThreadShell } from "./state/shell.ts";

export interface TurnSpendCost {
  readonly usd: number;
  readonly source: "billed" | "estimated";
}

export interface TurnSpendSummary {
  readonly cost: TurnSpendCost | null;
  readonly receipts: ReadonlyArray<OrchestrationV2PaymentReceipt>;
  readonly receiptsUsd: number;
}

export function summarizeTurnSpend(
  turns: ReadonlyArray<Pick<OrchestrationV2ProviderTurn, "turnTokenUsage" | "paymentReceipts">>,
): TurnSpendSummary {
  let totalUsd = 0;
  let costedTurns = 0;
  let allBilled = true;
  let unpricedUsageTurn = false;
  const receiptsByUrl = new Map<string, OrchestrationV2PaymentReceipt>();

  for (const turn of turns) {
    const usage = turn.turnTokenUsage;
    const cost = usage?.cost;
    const hasModelUsage =
      usage !== undefined &&
      usage.localCommand !== true &&
      ((usage.inputTokens ?? 0) > 0 ||
        (usage.outputTokens ?? 0) > 0 ||
        usage.usageStatus === "partial");
    if (cost !== undefined && Number.isFinite(cost.usd) && cost.usd > 0) {
      totalUsd += cost.usd;
      costedTurns += 1;
      if (cost.source !== "billed" || usage?.usageStatus === "partial") {
        allBilled = false;
      }
    } else if (hasModelUsage) {
      unpricedUsageTurn = true;
    }
    if (turn.paymentReceipts) {
      for (const receipt of turn.paymentReceipts) {
        receiptsByUrl.set(receipt.url, receipt);
      }
    }
  }

  const receipts = [...receiptsByUrl.values()];
  let receiptsUsd = 0;
  for (const receipt of receipts) {
    receiptsUsd += receipt.usd;
  }

  return {
    cost:
      costedTurns > 0 && !unpricedUsageTurn
        ? { usd: totalUsd, source: allBilled ? "billed" : "estimated" }
        : null,
    receipts,
    receiptsUsd,
  };
}

const rateFormatters = new Map<string, Intl.NumberFormat>();

function rateFormatter(locale: string, minDigits: number, maxDigits: number): Intl.NumberFormat {
  const key = `${locale}:${minDigits}:${maxDigits}`;
  let formatter = rateFormatters.get(key);
  if (formatter === undefined) {
    formatter = new Intl.NumberFormat(locale, {
      style: "currency",
      currency: "USD",
      minimumFractionDigits: minDigits,
      maximumFractionDigits: maxDigits,
    });
    rateFormatters.set(key, formatter);
  }
  return formatter;
}

function formatRateUsd(value: number, locale?: string): string {
  const resolvedLocale = locale === undefined || locale === "en" ? "en-US" : locale;
  if (value === 0) return rateFormatter(resolvedLocale, 0, 0).format(0);
  if (value > 0 && value < 0.0001) {
    return `<${rateFormatter(resolvedLocale, 4, 4).format(0.0001)}`;
  }
  if (Number.isInteger(value)) {
    return rateFormatter(resolvedLocale, 0, 0).format(value);
  }
  if (value < 1) {
    return rateFormatter(resolvedLocale, 2, 4).format(value);
  }
  return rateFormatter(resolvedLocale, 2, 2).format(value);
}

export function formatModelPricing(
  pricing: NonNullable<ServerProviderModel["pricing"]>,
  locale?: string,
): string {
  return `${formatRateUsd(pricing.input, locale)} / ${formatRateUsd(pricing.output, locale)}`;
}

export function formatTurnSpendCost(cost: TurnSpendCost, locale?: string): string {
  return `${cost.source === "estimated" ? "≈" : ""}${formatCostUsd(cost.usd, locale)}`;
}

export function formatReceiptTotal(spend: TurnSpendSummary, locale?: string) {
  return spend.receipts.every((receipt) => receipt.tempo)
    ? `${spend.receiptsUsd.toFixed(6)} MACH`
    : formatCostUsd(spend.receiptsUsd, locale);
}

export function formatReceiptAmount(receipt: OrchestrationV2PaymentReceipt, locale?: string) {
  return receipt.tempo ? `${receipt.usd.toFixed(6)} MACH` : formatCostUsd(receipt.usd, locale);
}

export function tempoDetails(receipt: OrchestrationV2PaymentReceipt) {
  if (!receipt.tempo) return [];
  const { deposit, remaining, allowance } = receipt.tempo;
  return [
    { label: msg("Initial deposit"), amount: deposit },
    { label: msg("Refunded"), amount: deposit - Math.round(receipt.usd * 1e6) },
    { label: msg("Thread budget left"), amount: remaining },
    ...(allowance === undefined ? [] : [{ label: msg("Key allowance left"), amount: allowance }]),
  ].map(({ label, amount }) => ({ label, value: `${(amount / 1e6).toFixed(6)} MACH` }));
}

export function tempoDepositReset(
  provider: Pick<ServerProvider, "usageLimits"> | null | undefined,
) {
  const reset = provider?.usageLimits?.windows.find(
    (window) => window.id === TEMPO_DAILY_LIMIT_CODE && window.usedPercent >= 100,
  )?.resetsAt;
  return reset ? Date.parse(reset) : null;
}

export function tempoDepositRecovery(
  runtime:
    | Pick<NonNullable<EnvironmentThreadShell["runtime"]>, "status" | "lastErrorCode" | "lastError">
    | null
    | undefined,
) {
  return runtime?.status === "failed" && runtime.lastErrorCode === TEMPO_DAILY_LIMIT_CODE
    ? runtime.lastError
    : null;
}

export const formatResetDate = (date: string | number) =>
  new Intl.DateTimeFormat(undefined, {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  }).format(typeof date === "number" ? date : Date.parse(date));

export const tempoLimitCopy = {
  reached: msg("Tempo daily deposit limit reached"),
  explanation: msg("Refunds return to your wallet but still count toward the daily limit."),
  switchModel: msg("Switch model"),
  manage: msg("Manage limit"),
  resets: (time: string) => msg`Resets ${{ time }}`,
};

export const turnSpendCopy = {
  billedLabel: msg("Billed by provider"),
  estimatedLabel: msg("Estimated from list price"),
  pricingPerMillion: msg("USD per million tokens (input / output)"),
  receiptsLabel: msg("Payment receipts"),
  viewReceipt: msg("View Mercator receipt"),
  viewTransaction: msg("View Tempo transaction"),
} as const;
