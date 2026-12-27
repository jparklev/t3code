import type {
  OrchestrationV2PaymentReceipt,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider, ServerProviderModel } from "@t3tools/contracts/server";
import type { ProviderAuthState } from "@t3tools/contracts/providerSetup";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import { errorDisplayMessage } from "./errors/index.ts";
import {
  isAtomCommandOutcomeUnknown,
  squashAtomCommandFailure,
  type AtomCommandResult,
} from "./state/runtime.ts";
import { TEMPO_DAILY_LIMIT_CODE } from "@t3tools/shared/usageLimits";
import { formatCostUsd, formatMach } from "@t3tools/shared/usageFormat";
import { mSource, msg, type M } from "gt-i18n";
import type { EnvironmentThreadShell } from "./state/shell.ts";

export interface TurnSpendCost {
  readonly usd: number;
  readonly source: "billed" | "estimated";
}

export interface TurnSpendSummary {
  readonly cost: TurnSpendCost | null;
  readonly receipts: ReadonlyArray<OrchestrationV2PaymentReceipt>;
  readonly receiptsUsd: number;
  readonly receiptsMach: number | null;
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
    for (const receipt of turn.paymentReceipts ?? []) receiptsByUrl.set(receipt.url, receipt);
    if (turn.paymentReceipts?.some((receipt) => receipt.tempo)) continue;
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
  }

  const receipts = [...receiptsByUrl.values()];
  let receiptsUsd = 0;
  let receiptsMach: number | null = null;
  for (const receipt of receipts) {
    if (receipt.tempo || receipt.unit === "MACH") receiptsMach = (receiptsMach ?? 0) + receipt.usd;
    else receiptsUsd += receipt.usd;
  }

  return {
    cost:
      costedTurns > 0 && !unpricedUsageTurn
        ? { usd: totalUsd, source: allBilled ? "billed" : "estimated" }
        : null,
    receipts,
    receiptsUsd,
    receiptsMach,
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
  if (spend.receiptsMach === null) return formatCostUsd(spend.receiptsUsd, locale);
  const mach = formatMach(spend.receiptsMach, locale);
  return spend.receiptsUsd ? `${mach} + ${formatCostUsd(spend.receiptsUsd, locale)}` : mach;
}

export function formatReceiptAmount(receipt: OrchestrationV2PaymentReceipt, locale?: string) {
  return receipt.tempo || receipt.unit === "MACH"
    ? formatMach(receipt.usd, locale)
    : formatCostUsd(receipt.usd, locale);
}

export function tempoDetails(receipt: OrchestrationV2PaymentReceipt, locale?: string) {
  if (!receipt.tempo) return [];
  const { deposit } = receipt.tempo;
  return [
    { label: msg("Deposit"), value: formatMach(deposit / 1e6, locale) },
    {
      label: msg("Refunded"),
      value: formatMach((deposit - Math.round(receipt.usd * 1e6)) / 1e6, locale),
    },
  ];
}

export function tempoThreadBudget(
  receipts: ReadonlyArray<OrchestrationV2PaymentReceipt>,
  locale?: string,
) {
  for (let index = receipts.length - 1; index >= 0; index -= 1) {
    const tempo = receipts[index]?.tempo;
    if (tempo !== undefined) {
      return {
        label: msg("Thread budget left"),
        value: formatMach(tempo.remaining / 1e6, locale),
      };
    }
  }
  return null;
}

export const tempoWindow = (provider: Pick<ServerProvider, "usageLimits"> | null | undefined) =>
  provider?.usageLimits?.windows.find((window) => window.id === TEMPO_DAILY_LIMIT_CODE);

export function tempoDepositReset(
  provider: Pick<ServerProvider, "usageLimits"> | null | undefined,
) {
  const window = tempoWindow(provider);
  const reset = window && window.usedPercent >= 100 ? window.resetsAt : undefined;
  return reset ? Date.parse(reset) : null;
}

export const tempoAllowance = (provider: Pick<ServerProvider, "usageLimits"> | null | undefined) =>
  tempoWindow(provider)?.tempo;

export function tempoForecast(
  window: Pick<ServerProviderUsageWindow, "tempo" | "resetsAt"> | undefined,
  now: number,
  resetText?: string | null,
  locale?: string,
) {
  const tempo = window?.tempo;
  if (
    !window ||
    !tempo?.typicalDeposit ||
    !tempo.remaining ||
    tempo.remaining > 2 * tempo.typicalDeposit
  ) {
    return null;
  }
  if (window.resetsAt && Date.parse(window.resetsAt) <= now) return null;
  const left = formatMach(tempo.remaining / 1e6, locale);
  return resetText
    ? msg`${{ left }} of Tempo deposits left today · Resets ${{ time: resetText }}`
    : msg`${{ left }} of Tempo deposits left today`;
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

const resetDateFormatters = new Map<string, Intl.DateTimeFormat>();

export const formatResetDate = (date: string | number, locale?: string) => {
  const resolvedLocale = locale === undefined || locale === "en" ? "en-US" : locale;
  let formatter = resetDateFormatters.get(resolvedLocale);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat(resolvedLocale, {
      month: "short",
      day: "numeric",
      hour: "numeric",
      minute: "2-digit",
    });
    resetDateFormatters.set(resolvedLocale, formatter);
  }
  return formatter.format(typeof date === "number" ? date : Date.parse(date));
};

export const tempoLimitCopy = {
  registration: msg("Tempo setup"),
  depositsTitle: msg("Tempo daily deposits"),
  fee: msg(
    "OpenRouter didn’t cover setup. Registration costs up to 0.006 pathUSD once per key. Messages are billed separately.",
  ),
  pay: msg("Pay and retry"),
  tryAgain: msg("Try again"),
  retry: msg("Retry message"),
  payOnly: msg("Register key"),
  paying: msg("Registering…"),
  ready: msg("Key registered. You can send your message again."),
  check: msg("Couldn’t confirm registration. Check your Tempo activity before retrying."),
  restricted: msg("Ask someone who manages providers to register this Tempo key."),
  reached: msg("Tempo daily deposit limit reached"),
  explanation: msg("Refunds return to your wallet but still count toward the daily limit."),
  switchModel: msg("Switch model"),
  manage: msg("Manage limit"),
  resets: (time: string) => msg`Resets ${{ time }}`,
};

export type TempoRegistrationState =
  | { readonly phase: "idle" | "pending" | "done" }
  | { readonly phase: "failed"; readonly error: string | null };

export const INITIAL_TEMPO_REGISTRATION_STATE: TempoRegistrationState = { phase: "idle" };

export function tempoRegistrationAction(
  allowed: boolean,
  state: TempoRegistrationState,
  setState: (state: TempoRegistrationState) => void,
  register: () => Promise<AtomCommandResult<ProviderAuthState, unknown>>,
  retry: (() => Promise<void>) | null,
  registered: boolean,
  resolve: M = mSource,
) {
  const copy = tempoLimitCopy;
  const ready = registered || state.phase === "done";
  const failedBase = state.phase === "failed" ? (state.error ?? resolve(copy.check)) : null;
  const failedDetail =
    failedBase === null
      ? null
      : failedBase.includes("0.006 pathUSD")
        ? failedBase
        : `${failedBase} ${resolve(copy.fee)}`;
  const detail = ready
    ? resolve(copy.ready)
    : !allowed
      ? resolve(copy.restricted)
      : failedDetail !== null
        ? failedDetail
        : resolve(copy.fee);
  const label =
    state.phase === "pending"
      ? resolve(copy.paying)
      : ready
        ? resolve(copy.retry)
        : state.phase === "failed"
          ? resolve(copy.tryAgain)
          : retry
            ? resolve(copy.pay)
            : resolve(copy.payOnly);
  return {
    detail,
    label,
    visible: ready ? !!retry : allowed,
    pending: state.phase === "pending",
    pay: async () => {
      if (state.phase === "pending") return;
      if (ready) return retry?.();
      if (!allowed || (state.phase !== "idle" && state.phase !== "failed")) return;
      setState({ phase: "pending" });
      const result = await register();
      if (result._tag !== "Success") {
        const message = isAtomCommandOutcomeUnknown(result)
          ? null
          : errorDisplayMessage(squashAtomCommandFailure(result), resolve);
        setState({ phase: "failed", error: message });
        return;
      }
      if (result.value.phase !== "succeeded") {
        setState({
          phase: "failed",
          error: result.value.phase === "failed" ? (result.value.message ?? null) : null,
        });
        return;
      }
      setState({ phase: "done" });
      await retry?.();
    },
  };
}

export const turnSpendCopy = {
  billedLabel: msg("Billed by provider"),
  estimatedLabel: msg("Estimated from list price"),
  pricingPerMillion: msg("USD per million tokens (input / output)"),
  receiptsLabel: msg("Payment receipts"),
  viewReceipt: msg("View Mercator receipt"),
  viewTransaction: msg("View Tempo transaction"),
} as const;
