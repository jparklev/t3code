import type {
  OrchestrationV2PaymentReceipt,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { readToolResultData } from "@t3tools/shared/toolOutput";
import { TEMPO_MACH } from "@t3tools/shared/usageLimits";
import * as Predicate from "effect/Predicate";

const MAX_RECEIPT_RESULT_BYTES = 512 * 1024;
const MAX_RECEIPTS_PER_TURN = 20;
const MAX_ITEMS_PER_RECEIPT = 20;
const MAX_SERVICE_ID_LENGTH = 100;
const RECEIPT_TOOL_PATTERN = /(?:^|[^a-z])(?:create_job|get_job)$/;
const CREATE_JOB_PATTERN = /(?:^|[^a-z])create_job$/;
const MERCATOR_SHARE_URL_PATTERN = /^https:\/\/mercator\.sh\/jobs\/shared\/[0-9a-f]{64}$/;
const TEMPO_TX_URL_PATTERN = /^https:\/\/explore\.tempo\.xyz\/tx\/0x[0-9a-fA-F]{64}$/;

function parsePositiveDecimal(value: unknown): number | undefined {
  if (typeof value === "number") {
    return Number.isFinite(value) && value > 0 ? value : undefined;
  }
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (trimmed.length === 0) return undefined;
  const parsed = Number(trimmed);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}

function readLegs(value: unknown): {
  readonly services: ReadonlyArray<string>;
  readonly transactionUrls: ReadonlyArray<string>;
} {
  if (!Array.isArray(value)) return { services: [], transactionUrls: [] };
  const services = new Set<string>();
  const transactionUrls = new Set<string>();
  for (const leg of value) {
    if (!Predicate.isObject(leg)) continue;
    const serviceId = typeof leg.serviceId === "string" ? leg.serviceId.trim() : "";
    if (
      serviceId.length > 0 &&
      serviceId.length <= MAX_SERVICE_ID_LENGTH &&
      services.size < MAX_ITEMS_PER_RECEIPT
    ) {
      services.add(serviceId);
    }
    const explorerUrl = typeof leg.explorerUrl === "string" ? leg.explorerUrl.trim() : "";
    if (TEMPO_TX_URL_PATTERN.test(explorerUrl) && transactionUrls.size < MAX_ITEMS_PER_RECEIPT) {
      transactionUrls.add(explorerUrl);
    }
  }
  return {
    services: [...services],
    transactionUrls: [...transactionUrls],
  };
}

function readJob(item: OrchestrationV2TurnItem, tool: RegExp) {
  if (item.type !== "dynamic_tool" || item.status !== "completed") return undefined;
  if (item.toolName === null || !tool.test(item.toolName.trim())) return undefined;
  const data = readToolResultData(item.output, MAX_RECEIPT_RESULT_BYTES);
  return Predicate.isObject(data?.job) ? data.job : data;
}

/** `get_job` also reads jobs paid for elsewhere, so its job must come from one of `items`. */
export function isJobCreatedBy(
  item: OrchestrationV2TurnItem,
  items: ReadonlyArray<OrchestrationV2TurnItem>,
): boolean {
  if (readJob(item, CREATE_JOB_PATTERN) !== undefined) return true;
  const jobId = readJob(item, RECEIPT_TOOL_PATTERN)?.jobId;
  return (
    typeof jobId === "string" &&
    items.some((candidate) => readJob(candidate, CREATE_JOB_PATTERN)?.jobId === jobId)
  );
}

export function paymentReceiptFromToolItem(
  item: OrchestrationV2TurnItem,
): OrchestrationV2PaymentReceipt | undefined {
  const job = readJob(item, RECEIPT_TOOL_PATTERN);
  if (job === undefined) return undefined;
  const shareCard = Predicate.isObject(job.shareCard) ? job.shareCard : undefined;
  const url = typeof shareCard?.url === "string" ? shareCard.url.trim() : "";
  if (!MERCATOR_SHARE_URL_PATTERN.test(url)) return undefined;
  const usage = Predicate.isObject(job.usage) ? job.usage : undefined;
  const usd = parsePositiveDecimal(usage?.netCharged);
  if (usd === undefined) return undefined;
  const payments = Predicate.isObject(job.payments) ? job.payments : undefined;
  const { services, transactionUrls } = readLegs(payments?.legs);
  const mach = typeof usage?.currency === "string" && usage.currency.toLowerCase() === TEMPO_MACH;
  return { url, usd, services, transactionUrls, ...(mach ? { unit: "MACH" as const } : {}) };
}

function sameStringArray(left: ReadonlyArray<string>, right: ReadonlyArray<string>): boolean {
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) return false;
  }
  return true;
}

function sameReceipt(
  left: OrchestrationV2PaymentReceipt,
  right: OrchestrationV2PaymentReceipt,
): boolean {
  return (
    left.url === right.url &&
    left.usd === right.usd &&
    left.unit === right.unit &&
    sameStringArray(left.services, right.services) &&
    sameStringArray(left.transactionUrls, right.transactionUrls)
  );
}

export function mergePaymentReceipts(
  existing: ReadonlyArray<OrchestrationV2PaymentReceipt> | undefined,
  incoming: OrchestrationV2PaymentReceipt,
): ReadonlyArray<OrchestrationV2PaymentReceipt> | undefined {
  const current = existing ?? [];
  const existingIndex = current.findIndex((receipt) => receipt.url === incoming.url);
  if (existingIndex !== -1) {
    const prior = current[existingIndex]!;
    if (sameReceipt(prior, incoming)) return undefined;
    const next = [...current];
    next[existingIndex] = incoming;
    return next;
  }
  if (current.length >= MAX_RECEIPTS_PER_TURN) return undefined;
  return [...current, incoming];
}
