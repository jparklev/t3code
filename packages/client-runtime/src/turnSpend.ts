import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES,
  type OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import type {
  SpendCharge,
  SpendSnapshot,
  SpendSource,
  SpendThreadBudget,
  SpendWalletBalance,
} from "@t3tools/contracts/spend";
import { formatCostUsd } from "@t3tools/shared/usageFormat";
import * as Atom from "effect/reactivity/Atom";
import { msg } from "gt-i18n";

const TEMPO_KEY_EXPIRY_WARN_MS = 5 * 24 * 60 * 60 * 1000;
const LOW_BALANCE_ADD_FUNDS_USD = 5;

export const RETRY_WITH_BOOST_PROMPT = "Try again, using paid tools where they help.";

export const SPEND_ALLOWANCE_PRESETS = [10, 20, 50, 100] as const;

export const SPEND_APPROVAL_MODES = ["included_first", "boost_only", "ask"] as const;

const wholeDollarFormatters = new Map<string, Intl.NumberFormat>();
const tokenAmountFormatters = new Map<string, Intl.NumberFormat>();

function wholeDollarFormatter(locale: string): Intl.NumberFormat {
  let formatter = wholeDollarFormatters.get(locale);
  if (!formatter) {
    formatter = new Intl.NumberFormat(locale, {
      style: "currency",
      currency: "USD",
      minimumFractionDigits: 0,
      maximumFractionDigits: 0,
    });
    wholeDollarFormatters.set(locale, formatter);
  }
  return formatter;
}

function tokenAmountFormatter(locale: string): Intl.NumberFormat {
  let formatter = tokenAmountFormatters.get(locale);
  if (!formatter) {
    formatter = new Intl.NumberFormat(locale, {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    });
    tokenAmountFormatters.set(locale, formatter);
  }
  return formatter;
}

/** Locale-aware compact USD display for allowance headers and presets ($0, $20, $1.42, $0.0015). */
export function formatShortUsd(usd: number, locale?: string): string {
  const resolvedLocale = locale === undefined || locale === "en" ? "en-US" : locale;
  if (usd === 0 || (usd >= 1 && Number.isInteger(usd))) {
    return wholeDollarFormatter(resolvedLocale).format(usd);
  }
  return formatCostUsd(usd, locale);
}

/** Formats wallet balances without duplicating currency symbols (e.g. `$16.92` vs `12.50 OUSD`). */
export function formatBalanceAmount(availableUsd: number, unit?: string, locale?: string): string {
  const trimmedUnit = unit?.trim();
  if (!trimmedUnit || trimmedUnit.toUpperCase() === "USD") {
    return formatCostUsd(availableUsd, locale);
  }
  const resolvedLocale = locale === undefined || locale === "en" ? "en-US" : locale;
  return `${tokenAmountFormatter(resolvedLocale).format(availableUsd)} ${trimmedUnit}`;
}

/** Shared Boost availability check across Web, Mobile, and Nitro. */
export function canUseBoost(snapshot: SpendSnapshot | null | undefined): boolean {
  if (!snapshot) return false;
  if (snapshot.paused || snapshot.monthlyAllowanceUsd <= 0) return false;
  if (snapshot.currentThreadIncludedOnly === true) return false;
  return snapshot.tempoWalletConnected || snapshot.balances.length > 0;
}

/** Quietly surfaces an "Add funds" top-up link when a connected Tempo balance is low (< $5). */
export function shouldShowAddFunds(balance: SpendWalletBalance | undefined): boolean {
  if (!balance?.addFundsUrl) return false;
  return balance.availableUsd !== null && balance.availableUsd < LOW_BALANCE_ADD_FUNDS_USD;
}

export type RetryWithBoostState = "hidden" | "subtle" | "prominent";

const ACTIVE_RUN_STATUSES = new Set<string>(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES);

/** Summarizes thread runs for Retry with Boost eligibility across clients, skipping rolled-back runs. */
export function summarizeThreadRetryContext(
  runs: ReadonlyArray<{
    readonly id: string;
    readonly ordinal: number;
    readonly status?: string | undefined;
    readonly boost?: boolean | undefined;
  }>,
  runId: string | null | undefined,
): {
  readonly latestRunId: string | null;
  readonly runWasBoosted: boolean;
  readonly isWorking: boolean;
} {
  let latestRun: (typeof runs)[number] | undefined;
  let runWasBoosted = false;
  let isWorking = false;
  for (const run of runs) {
    if (run.status === "rolled_back") continue;
    if (!latestRun || run.ordinal > latestRun.ordinal) latestRun = run;
    if (runId !== undefined && runId !== null && run.id === runId && run.boost === true) {
      runWasBoosted = true;
    }
    if (run.status !== undefined && ACTIVE_RUN_STATUSES.has(run.status)) {
      isWorking = true;
    }
  }
  return { latestRunId: latestRun?.id ?? null, runWasBoosted, isWorking };
}

/**
 * Shared visibility predicate for one-click "Retry with Boost":
 * - `prominent`: a paid tool on this latest unboosted run was explicitly blocked by `boost_only` mode.
 * - `subtle`: latest completed unboosted run when Boost is available (quiet hover icon for fallback answers).
 * - `hidden`: older runs, already-boosted runs, active work, read-only views, or Boost unavailable.
 */
export function resolveRetryWithBoostState(input: {
  readonly snapshot: SpendSnapshot | null | undefined;
  readonly runId: string | undefined;
  readonly latestRunId: string | null;
  readonly runWasBoosted: boolean;
  readonly canOperate: boolean;
  readonly isWorking: boolean;
}): RetryWithBoostState {
  if (
    !input.canOperate ||
    input.isWorking ||
    !input.runId ||
    input.runId !== input.latestRunId ||
    input.runWasBoosted ||
    !canUseBoost(input.snapshot)
  ) {
    return "hidden";
  }
  return input.snapshot?.boostBlockedRunId === input.runId ? "prominent" : "subtle";
}

const dismissal = Atom.family((_key: string) => Atom.make(false).pipe(Atom.keepAlive));

export function boostSuggestionDismissedAtom(environmentId: string, runId: string | undefined) {
  return dismissal(environmentId + "\0" + (runId ?? ""));
}

export function visibleBoostSuggestion(
  snapshot: SpendSnapshot | null | undefined,
  runs: Parameters<typeof summarizeThreadRetryContext>[0],
  enabled: boolean,
) {
  const suggestion = snapshot?.boostSuggestion;
  if (!enabled || !suggestion) return;
  const { runId } = suggestion;
  if (!runs.some((run) => run.id === runId && run.status === "completed")) return;
  if (
    resolveRetryWithBoostState({
      snapshot,
      runId,
      canOperate: enabled,
      ...summarizeThreadRetryContext(runs, runId),
    }) === "subtle"
  )
    return suggestion;
}

export function boostSuggestionLabel(
  suggestion: NonNullable<SpendSnapshot["boostSuggestion"]>,
  locale?: string,
) {
  const { label, estimatedUsd } = suggestion;
  return estimatedUsd === undefined
    ? label
    : label + " (~" + formatShortUsd(estimatedUsd, locale) + ")";
}

/** Shared visibility predicate for mobile/Nitro thread spend bars (never hides connection errors). */
export function shouldShowThreadSpendBar(
  snapshot: SpendSnapshot | null | undefined,
  options: { readonly boostArmed: boolean; readonly expiresSoon: boolean },
): boolean {
  if (!snapshot) return false;
  return Boolean(
    snapshot.paused ||
    snapshot.pendingTempoConnect ||
    snapshot.lastConnectError ||
    (snapshot.unsettledChannelCount ?? 0) > 0 ||
    options.expiresSoon ||
    options.boostArmed ||
    snapshot.currentThreadIncludedOnly === true ||
    snapshot.tempoWalletConnected ||
    snapshot.balances.length > 0,
  );
}

function selectActiveThreadBudget(
  snapshot: SpendSnapshot | null | undefined,
  threadId?: ThreadId,
): SpendThreadBudget | undefined {
  if (!snapshot) return undefined;
  return (
    snapshot.currentThreadBudget ??
    (threadId ? snapshot.budgets.find((budget) => budget.rootThreadId === threadId) : undefined)
  );
}

/**
 * Selects up to `limit` thread budgets for display, always pinning the active thread's budget first
 * so it is never pushed out of view by unrelated recent threads.
 */
export function selectVisibleThreadBudgets(
  snapshot: SpendSnapshot | null | undefined,
  threadId?: ThreadId,
  limit = 6,
): ReadonlyArray<SpendThreadBudget> {
  if (!snapshot) return [];
  const active = selectActiveThreadBudget(snapshot, threadId);
  if (!active) return snapshot.budgets.slice(0, limit);
  const rest = snapshot.budgets.filter((budget) => budget.rootThreadId !== active.rootThreadId);
  return [active, ...rest].slice(0, limit);
}

export function isTempoKeyExpiringSoon(
  balance: SpendWalletBalance | undefined,
  nowMs: number,
): boolean {
  if (balance?.expiresAt === undefined) return false;
  const expiresMs = Date.parse(balance.expiresAt);
  return Number.isFinite(expiresMs) && expiresMs - nowMs < TEMPO_KEY_EXPIRY_WARN_MS;
}

export interface UnifiedTurnSpendItem {
  readonly id: string;
  readonly label: string;
  readonly reason?: string;
  readonly source: SpendSource | "provider";
  readonly usd: number;
  readonly spentUsd: number;
  readonly heldUsd: number;
  readonly inputTokens?: number;
  readonly outputTokens?: number;
  readonly confirmed: boolean;
  readonly estimated?: boolean;
  readonly url?: string;
  readonly extraTransactionUrls: ReadonlyArray<string>;
}

const MODEL_SLUG_PATTERN = /^(?:~?[a-z0-9._-]+\/)+[a-z0-9._:-]+$/i;
const MODEL_BRAND_TOKENS: Readonly<Record<string, string>> = {
  claude: "Claude",
  deepseek: "DeepSeek",
  gemini: "Gemini",
  glm: "GLM",
  gpt: "GPT",
  grok: "Grok",
  kimi: "Kimi",
  llama: "Llama",
  mistral: "Mistral",
  o1: "O1",
  o3: "O3",
  o4: "O4",
  qwen: "Qwen",
  r1: "R1",
};

const SERVICE_TLD_PATTERN = /-(io|com|ai|sh|dev|org|net|co|app|pro|xyz|gg)$/i;
const SERVICE_WRAPPER_PREFIX_PATTERN = /^(?:x402-|orth-)+/i;
const SERVICE_HASH_SUFFIX_PATTERN = /-[0-9a-f]{8}$/i;
const ENDPOINT_VERB_PREFIX_PATTERN =
  /^(?:GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS)\s+\/?(?:(?:api|v\d+)\/)+/i;
const ENDPOINT_BARE_VERB_PATTERN = /^(?:GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS)\s+\/?/i;

function formatServiceSlug(raw: string): string {
  const stripped = raw
    .trim()
    .replace(SERVICE_HASH_SUFFIX_PATTERN, "")
    .replace(SERVICE_WRAPPER_PREFIX_PATTERN, "");
  if (!stripped) return raw.trim();
  if (SERVICE_TLD_PATTERN.test(stripped)) {
    return stripped.replace(/^api-/i, "").replace(SERVICE_TLD_PATTERN, ".$1");
  }
  return stripped;
}

function formatEndpointPart(raw: string): string {
  return raw
    .trim()
    .replace(ENDPOINT_VERB_PREFIX_PATTERN, "")
    .replace(ENDPOINT_BARE_VERB_PATTERN, "")
    .replace(/\(\+(\d+)\s+more\)$/i, "(+$1)");
}

/**
 * Formats raw provider/model slugs (e.g. `~deepseek/deepseek-flash-latest` -> `DeepSeek Flash`)
 * and Mercator service labels (e.g. `x402-x402-apidirect-io-0ed3742f · GET /v1/twitter/posts` ->
 * `apidirect.io · twitter/posts`) into concise, readable titles.
 */
export function formatChargeLabel(raw: string): string {
  const trimmed = raw.trim();
  if (!MODEL_SLUG_PATTERN.test(trimmed)) {
    const clean = trimmed.replace(/^~/, "");
    const sep = clean.indexOf("·");
    if (sep >= 0) {
      const service = formatServiceSlug(clean.slice(0, sep));
      const endpoint = formatEndpointPart(clean.slice(sep + 1));
      return endpoint ? `${service} · ${endpoint}` : service;
    }
    if (
      SERVICE_WRAPPER_PREFIX_PATTERN.test(clean) ||
      SERVICE_HASH_SUFFIX_PATTERN.test(clean) ||
      SERVICE_TLD_PATTERN.test(clean)
    ) {
      return formatServiceSlug(clean);
    }
    return clean;
  }
  const withoutTilde = trimmed.replace(/^~/, "");
  const modelPart = (withoutTilde.split("/").pop() ?? withoutTilde)
    .replace(/:(?:free|nitro|floor|online|exacto|thinking)$/i, "")
    .replace(/-latest$/i, "");
  const formatted = modelPart
    .split("-")
    .filter((token) => token.length > 0)
    .map((token) => {
      const lower = token.toLowerCase();
      const brand = MODEL_BRAND_TOKENS[lower];
      if (brand) return brand;
      if (/^v\d/i.test(token)) return token.toUpperCase();
      return token.charAt(0).toUpperCase() + token.slice(1);
    })
    .join(" ");
  return formatted || withoutTilde;
}

/**
 * Formats a charge row's amount/status without flickering conservative pre-settlement holds
 * (e.g. showing `Settling` instead of `$0.03 · Settling` while `spentUsd === 0 && heldUsd > 0`).
 */
export function formatChargeAmountLabel(
  charge: Pick<SpendCharge, "spentUsd" | "heldUsd" | "confirmed" | "estimated">,
  labels: { readonly settling: string; readonly estimated: string },
  locale?: string,
): string {
  if (!charge.confirmed && charge.spentUsd <= 0 && charge.heldUsd > 0) {
    return charge.estimated ? labels.estimated : labels.settling;
  }
  const amount = charge.spentUsd > 0 ? charge.spentUsd : charge.heldUsd;
  if (charge.confirmed) {
    return formatCostUsd(amount, locale);
  }
  return `${formatCostUsd(amount, locale)} · ${charge.estimated ? labels.estimated : labels.settling}`;
}

export function formatTurnSpendTotalLabel(
  spend: Pick<UnifiedTurnSpend, "totalUsd" | "isSettling" | "isEstimated">,
  settlingLabel: string,
  locale?: string,
): string {
  if (spend.isSettling) return settlingLabel;
  return `${spend.isEstimated ? "≈" : ""}${formatCostUsd(spend.totalUsd, locale)}`;
}

/**
 * Formats a quiet, non-monetary label describing what paid service was used on a turn
 * (e.g. "Used exa", "Used DeepSeek Flash", "Paid tools (2)"), keeping dollar figures inside the popover.
 */
export function formatQuietTurnSpendSubject(spend: UnifiedTurnSpend): {
  readonly kind: "single" | "multi";
  readonly name: string;
  readonly count: number;
} {
  const names: Array<string> = [];
  const seen = new Set<string>();
  for (const item of spend.items) {
    const raw = item.label.split("·")[0]?.trim() || item.source;
    const short = formatChargeLabel(raw);
    const key = short.toLowerCase();
    if (!seen.has(key)) {
      seen.add(key);
      names.push(short);
    }
  }
  if (names.length === 1) {
    return { kind: "single", name: names[0]!, count: 1 };
  }
  return { kind: "multi", name: names.join(", "), count: spend.items.length };
}

export interface UnifiedTurnSpend {
  readonly totalUsd: number;
  readonly isSettling: boolean;
  readonly isEstimated: boolean;
  readonly items: ReadonlyArray<UnifiedTurnSpendItem>;
}

/**
 * Collapses model cost and payment receipts for a turn into ONE authoritative total and item list.
 * Deduplicates per provider turn and receipt URL so mixed multi-turn bubbles (provider model cost +
 * Mercator jobs + `t3_run_model` tool calls + legacy receipts) never double-count or drop costs.
 */
export function summarizeUnifiedTurnSpend(
  turns: ReadonlyArray<
    Pick<OrchestrationV2ProviderTurn, "id" | "model" | "turnTokenUsage" | "paymentReceipts">
  >,
  ledgerCharges?: ReadonlyArray<SpendCharge>,
): UnifiedTurnSpend | null {
  const turnIds = new Set(turns.map((turn) => turn.id));
  const matchedLedger =
    ledgerCharges && ledgerCharges.length > 0
      ? ledgerCharges.filter(
          (charge) => charge.providerTurnId !== null && turnIds.has(charge.providerTurnId as never),
        )
      : [];

  const mainModelLedgerTurnIds = new Set<string>();
  const ledgerReceiptUrls = new Set<string>();
  const items: Array<UnifiedTurnSpendItem> = [];
  let isSettling = false;
  let isEstimated = false;

  for (const charge of matchedLedger) {
    if (
      charge.providerTurnId !== null &&
      charge.id.startsWith("model:") &&
      !charge.id.startsWith("model:tool:")
    ) {
      mainModelLedgerTurnIds.add(charge.providerTurnId);
    }
    if (charge.url) ledgerReceiptUrls.add(charge.url);
    const usd = charge.spentUsd > 0 ? charge.spentUsd : charge.heldUsd;
    if (usd <= 0) continue;
    if (charge.estimated) isEstimated = true;
    else if (!charge.confirmed) isSettling = true;
    items.push({
      id: charge.id,
      label: formatChargeLabel(charge.label),
      ...(charge.reason ? { reason: charge.reason } : {}),
      source: charge.source,
      usd,
      spentUsd: charge.spentUsd,
      heldUsd: charge.heldUsd,
      ...(charge.inputTokens !== undefined ? { inputTokens: charge.inputTokens } : {}),
      ...(charge.outputTokens !== undefined ? { outputTokens: charge.outputTokens } : {}),
      confirmed: charge.confirmed,
      ...(charge.estimated ? { estimated: true } : {}),
      ...(charge.url ? { url: charge.url } : {}),
      extraTransactionUrls: [],
    });
  }

  const seenLegacyUrls = new Set<string>();
  let providerCostUsd = 0;
  let providerCostEstimated = false;
  const providerCostModels = new Set<string>();

  for (const turn of turns) {
    const turnReceipts = turn.paymentReceipts ?? [];
    const hasTempoReceipt = turnReceipts.some((r) => isTempoTransactionUrl(r.url));
    const coveredByMainLedger = mainModelLedgerTurnIds.has(turn.id);
    const usage = turn.turnTokenUsage;
    const cost = usage?.cost;

    if (
      !coveredByMainLedger &&
      !hasTempoReceipt &&
      cost !== undefined &&
      cost.source === "billed" &&
      Number.isFinite(cost.usd) &&
      cost.usd > 0
    ) {
      providerCostUsd += cost.usd;
      if (usage?.usageStatus === "partial") {
        providerCostEstimated = true;
      }
      if (turn.model) providerCostModels.add(turn.model);
    }

    for (const receipt of turnReceipts) {
      if (ledgerReceiptUrls.has(receipt.url) || seenLegacyUrls.has(receipt.url)) continue;
      if (coveredByMainLedger && isTempoTransactionUrl(receipt.url)) continue;
      seenLegacyUrls.add(receipt.url);
      const tempo = isTempoTransactionUrl(receipt.url);
      items.push({
        id: receipt.url,
        label:
          receipt.services.length > 0
            ? receipt.services.join(", ")
            : tempo
              ? (turn.model ? formatChargeLabel(turn.model) : undefined) ||
                // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
                "Tempo"
              : // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
                "Mercator",
        source: tempo ? "tempo" : "mercator",
        usd: receipt.usd,
        spentUsd: receipt.usd,
        heldUsd: 0,
        confirmed: true,
        url: receipt.url,
        extraTransactionUrls: receipt.transactionUrls,
      });
    }
  }

  if (providerCostUsd > 0) {
    if (providerCostEstimated) isEstimated = true;
    items.unshift({
      id: "model-cost",
      label: [...providerCostModels].map(formatChargeLabel).join(", "),
      source: "provider",
      usd: providerCostUsd,
      spentUsd: providerCostUsd,
      heldUsd: 0,
      confirmed: !providerCostEstimated,
      ...(providerCostEstimated ? { estimated: true } : {}),
      extraTransactionUrls: [],
    });
  }

  const totalUsd = items.reduce((sum, item) => sum + item.usd, 0);
  if (totalUsd <= 0) return null;
  return {
    totalUsd,
    isSettling,
    isEstimated,
    items,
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

const TEMPO_TX_URL_PATTERN = /^https:\/\/explore(?:\.(?:testnet|moderato))?\.tempo\.xyz\/tx\//;

export function isTempoTransactionUrl(url: string): boolean {
  return TEMPO_TX_URL_PATTERN.test(url);
}

export const turnSpendCopy = {
  addFunds: msg("Add funds"),
  allowanceReachedNote: msg("Monthly allowance reached. Raise the cap or wait for reset."),
  billedLabel: msg("Billed by provider"),
  estimatedLabel: msg("Estimated spend"),
  estimatedShortLabel: msg("Est."),
  modeAskDesc: msg("Ask once per thread each month."),
  modeBoostOnlyDesc: msg("Paid tools run only when you press Boost."),
  modeIncludedFirstDesc: msg("Prefer default tools; pay when needed or Boosted."),
  pricingPerMillion: msg("USD per million tokens (input / output)"),
  receiptsLabel: msg("Payment receipts"),
  boostSuggestions: msg("Boost suggestions"),
  dismissBoostSuggestion: msg("Dismiss Boost suggestion"),
  boostSuggestionFailure: msg("Could not send Boost suggestion"),
  boostAction: msg("Send with Boost"),
  retryWithBoost: msg("Retry with Boost"),
  settlingLabel: msg("Settling"),
  unsettledChannelOne: msg("1 Tempo channel is still settling; retrying automatically."),
  unsettledChannelsMany: msg("Some Tempo channels are still settling; retrying automatically."),
  viewReceipt: msg("View Mercator receipt"),
  viewTransaction: msg("View Tempo transaction"),
} as const;
