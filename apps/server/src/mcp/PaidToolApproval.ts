// oxlint-disable-next-line effecttsgo/node-builtin-import -- Hash Mercator job IDs synchronously inside parseMercatorSettlement.
import * as NodeCrypto from "node:crypto";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import { readToolResultData } from "@t3tools/shared/toolOutput";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { resolveBudgetContext } from "../spend/budgetOwner.ts";
import * as SpendLedger from "../spend/SpendLedger.ts";

const MERCATOR_HOST = "mercator.sh";
const AMOUNT_PATTERN = /^\d+(?:\.\d{1,6})?$/;
const SERVICE_ID_PATTERN = /^[a-z0-9-]+$/;
const ALLOWED_HTTP_METHODS = new Set(["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]);
const MAX_PLAN_NODES = 10;
const MAX_PLAN_PATH_CHARS = 2_048;
const CONTROL_CHAR_PATTERN = /[\u0000-\u001f\u007f]/;
const MERCATOR_SHARE_URL_PATTERN = /^https:\/\/mercator\.sh\/jobs\/shared\/[0-9a-f]{64}$/;
const PENDING_JOB_STATUSES = new Set(["pending", "queued", "running", "in_progress", "processing"]);
const MAX_RESULT_BYTES = 512 * 1024;

/** Known free / non-charging Mercator tools. Any other tools/call must be explicitly gated. */
const FREE_MERCATOR_TOOLS = new Set([
  "build_recipe_plan",
  "claim_wallet",
  "create_job_review",
  "describe_service",
  "fund_wallet",
  "get_connection_status",
  "get_job",
  "get_job_details",
  "get_job_review",
  "get_suggested_queries",
  "list_jobs",
  "list_recipes",
  "open_mercator",
  "quote_plan",
  "search_services",
  "send_product_feedback",
]);

/** Free Mercator tools whose only purpose is preparing a paid `create_job` call. */
const MERCATOR_PLANNING_TOOLS = new Set([
  "build_recipe_plan",
  "describe_service",
  "get_suggested_queries",
  "list_recipes",
  "quote_plan",
  "search_services",
]);

const DECLINED_TOOL_ERROR =
  "The user declined this paid job. Nothing was charged. Continue with default tools instead. Do not retry it or submit it through REST, a CLI or a local wallet.";
const MISSING_PRICE_TOOL_ERROR = "Quote the plan first, or pass max_total.";
const MISSING_REASON_TOOL_ERROR =
  "Pass a concise 'reason' (1-200 chars) explaining why paying is needed beyond default tools.";
const UNKNOWN_TOOL_ERROR = "This Mercator tool is not allowlisted for unapproved execution.";
const MAX_REASON_CHARS = 200;

export const T3_MERCATOR_INSTRUCTIONS =
  "Mercator runs PAID external APIs billed against the user's monthly T3 Wallet allowance. Prefer default tools (such as native web search) by default. Use Mercator only when: (1) the user explicitly named a paid service or asked to pay, (2) no default tool can do the job (e.g. X/Twitter data or a paid-only API), or (3) Boost is enabled for this turn. For fast discovery, call search_services once with a concise query, follow its nextTool, and only describe_service the single chosen endpoint. On X topic searches, sort by top (latest only for breaking news or one account), keep keyword queries broad (at most two OR groups, searching standalone short words separately from multi-word phrases), favor posts with real engagement or primary authors over zero-like commentary, consider pairing keyword search with one semantic Grok X search on broad topics, and keep half of your keyword searches for names and accounts from the first hits. Always pass a concise 'reason' on create_job explaining why paying is needed. When default tools can answer first, answer with them and offer: 'Boost to go deeper?' If a paid call is blocked or declined, continue with default tools; never retry via REST, a CLI, or a local wallet.";

const T3_MERCATOR_CREATE_JOB_DESCRIPTION =
  "Paid. Submit a quoted Mercator job under the user's monthly T3 Wallet allowance. Prefer default tools first; use only when the user named a paid service, no default tool can do the job, or Boost is enabled. Pass a concise 'reason' explaining why paying is needed. If blocked or declined, continue with default tools; never retry via REST, a CLI, or a local wallet.";

export function validateSpendReason(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (
    trimmed.length === 0 ||
    trimmed.length > MAX_REASON_CHARS ||
    CONTROL_CHAR_PATTERN.test(trimmed)
  ) {
    return null;
  }
  return trimmed;
}

/**
 * Decodes complete SSE events (joining multi-line `data:` fields per the SSE spec) and optionally
 * transforms each JSON-RPC object payload while preserving non-data event metadata lines.
 */
function processSseOrJsonPayloads(
  responseText: string,
  transform?: (obj: Record<string, unknown>) => Record<string, unknown>,
): { readonly payloads: ReadonlyArray<Record<string, unknown>>; readonly text: string } {
  const trimmed = responseText.trim();
  if (trimmed.length === 0) return { payloads: [], text: responseText };
  const direct = decodeJsonUnknown(trimmed);
  if (Option.isSome(direct) && Predicate.isObject(direct.value) && !Array.isArray(direct.value)) {
    const next = transform ? transform(direct.value) : direct.value;
    return { payloads: [next], text: transform ? encodeJsonUnknown(next) : responseText };
  }

  const payloads: Array<Record<string, unknown>> = [];
  const rawEvents = responseText.split(/\r?\n\r?\n/);
  const rebuiltEvents = rawEvents.map((rawEvent) => {
    if (rawEvent.trim().length === 0) return rawEvent;
    const lines = rawEvent.split(/\r?\n/);
    const otherLines: Array<string> = [];
    const dataLines: Array<string> = [];
    for (const line of lines) {
      if (line.startsWith("data:")) {
        dataLines.push(line.startsWith("data: ") ? line.slice(6) : line.slice(5));
      } else {
        otherLines.push(line);
      }
    }
    if (dataLines.length === 0) return rawEvent;
    const joined = dataLines.join("\n").trim();
    if (!joined || joined === "[DONE]") return rawEvent;
    const decoded = decodeJsonUnknown(joined);
    if (
      Option.isNone(decoded) ||
      !Predicate.isObject(decoded.value) ||
      Array.isArray(decoded.value)
    ) {
      return rawEvent;
    }
    const next = transform ? transform(decoded.value) : decoded.value;
    payloads.push(next);
    if (!transform) return rawEvent;
    return [...otherLines, `data: ${encodeJsonUnknown(next)}`].join("\n");
  });

  return {
    payloads,
    text: transform ? rebuiltEvents.join("\n\n") : responseText,
  };
}

function rewriteJsonRpcPayloads(
  responseText: string,
  transform: (obj: Record<string, unknown>) => Record<string, unknown>,
): string {
  return processSseOrJsonPayloads(responseText, transform).text;
}

export function rewriteMercatorInitializeResponse(responseText: string): string {
  return rewriteJsonRpcPayloads(responseText, (obj) => {
    const result = Predicate.isObject(obj.result) ? obj.result : undefined;
    if (!result) return obj;
    return {
      ...obj,
      result: {
        ...result,
        instructions: T3_MERCATOR_INSTRUCTIONS,
      },
    };
  });
}

export function rewriteMercatorToolsListResponse(
  responseText: string,
  options: { readonly hidePaidTools: boolean },
): string {
  return rewriteJsonRpcPayloads(responseText, (obj) => {
    const result = Predicate.isObject(obj.result) ? obj.result : undefined;
    if (!result || !Array.isArray(result.tools)) return obj;
    const nextTools: Array<unknown> = [];
    for (const tool of result.tools) {
      if (!Predicate.isObject(tool)) {
        nextTools.push(tool);
        continue;
      }
      if (tool.name !== "create_job") {
        nextTools.push(tool);
        continue;
      }
      if (options.hidePaidTools) continue;
      const schema = Predicate.isObject(tool.inputSchema) ? tool.inputSchema : {};
      const props = Predicate.isObject(schema.properties) ? schema.properties : {};
      const required = Array.isArray(schema.required) ? [...schema.required] : [];
      if (!required.includes("reason")) required.push("reason");
      nextTools.push({
        ...tool,
        // Replace Mercator's upstream description completely so "do not ask" / REST-fallback prompts are stripped.
        description: T3_MERCATOR_CREATE_JOB_DESCRIPTION,
        inputSchema: {
          ...schema,
          properties: {
            ...props,
            reason: {
              type: "string",
              description: "Brief reason why paying is needed beyond default tools.",
            },
          },
          required,
        },
      });
    }
    return {
      ...obj,
      result: {
        ...result,
        tools: nextTools,
      },
    };
  });
}

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder();
const JsonUnknown = Schema.fromJsonString(Schema.Unknown);
const decodeJsonUnknown = Schema.decodeUnknownOption(JsonUnknown);
const encodeJsonUnknown = Schema.encodeSync(JsonUnknown);

export function isMercatorUrl(url: string): boolean {
  try {
    const host = new URL(url).hostname.toLowerCase().replace(/\.+$/, "");
    return host === MERCATOR_HOST || host.endsWith(`.${MERCATOR_HOST}`);
  } catch {
    return false;
  }
}

export interface PaidToolSettlement {
  readonly chargeId: string;
  readonly heldMicro: number;
  readonly rootThreadId: ThreadId;
  readonly originRunId?: string;
  readonly ownsSettlement: boolean;
}

export type MercatorSettlementOutcome =
  | { readonly status: "error" }
  | {
      readonly status: "completed";
      readonly actualMicro: number;
      readonly url?: string;
      readonly jobKey?: string;
    }
  | { readonly status: "pending"; readonly url?: string; readonly jobKey?: string }
  | { readonly status: "unknown"; readonly url?: string; readonly jobKey?: string };

/** Deterministic non-reversible 128-bit SHA-256 digest of a private Mercator job ID (never stored raw). */
function hashMercatorJobId(raw: unknown): string | undefined {
  if (typeof raw !== "string") return undefined;
  const trimmed = raw.trim();
  if (trimmed.length === 0) return undefined;
  return `mercator-job:${NodeCrypto.hash("sha256", trimmed, "hex").slice(0, 32)}`;
}

function extractJsonRpcPayloads(responseText: string): ReadonlyArray<Record<string, unknown>> {
  return processSseOrJsonPayloads(responseText).payloads;
}

function parseNonNegativeDecimal(value: unknown): number | undefined {
  if (typeof value === "number") {
    return Number.isFinite(value) && value >= 0 ? value : undefined;
  }
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (trimmed.length === 0) return undefined;
  const parsed = Number(trimmed);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
}

/**
 * Parses a Mercator `create_job` MCP response (plain JSON or SSE-framed) using the shared
 * `readToolResultData` parser from `@t3tools/shared/toolOutput` (same parser as `paymentReceipt.ts`).
 */
export function parseMercatorSettlement(responseText: string): MercatorSettlementOutcome {
  const payloads = extractJsonRpcPayloads(responseText);
  if (payloads.length === 0) return { status: "unknown" };

  let url: string | undefined;
  let jobKey: string | undefined;
  for (const obj of payloads) {
    if (obj.error !== undefined && obj.error !== null) {
      return { status: "error" };
    }
    const result = Predicate.isObject(obj.result) ? obj.result : undefined;
    if (!result) continue;
    if (result.isError === true) {
      return { status: "error" };
    }
    const data = readToolResultData(result, MAX_RESULT_BYTES);
    if (!data) continue;
    const job = Predicate.isObject(data.job) ? data.job : data;
    jobKey ??=
      hashMercatorJobId(job.id) ??
      hashMercatorJobId(job.jobId) ??
      hashMercatorJobId(data.jobId) ??
      hashMercatorJobId(data.id);
    const shareCard = Predicate.isObject(job.shareCard) ? job.shareCard : undefined;
    const candidateUrl = typeof shareCard?.url === "string" ? shareCard.url.trim() : "";
    if (MERCATOR_SHARE_URL_PATTERN.test(candidateUrl)) {
      url = candidateUrl;
    }
    const jobStatus = typeof job.status === "string" ? job.status.trim().toLowerCase() : undefined;
    if (jobStatus !== undefined && PENDING_JOB_STATUSES.has(jobStatus)) {
      return {
        status: "pending",
        ...(url ? { url } : {}),
        ...(jobKey ? { jobKey } : {}),
      };
    }
    const usage = Predicate.isObject(job.usage) ? job.usage : undefined;
    const netCharged = parseNonNegativeDecimal(usage?.netCharged);
    if (netCharged !== undefined) {
      return {
        status: "completed",
        actualMicro: SpendLedger.usdToMicro(netCharged),
        ...(url ? { url } : {}),
        ...(jobKey ? { jobKey } : {}),
      };
    }
  }
  return { status: "unknown", ...(url ? { url } : {}), ...(jobKey ? { jobKey } : {}) };
}

export type PaidToolGateResult =
  | {
      readonly kind: "forward";
      readonly body: Uint8Array;
      readonly mcpMethod: string | undefined;
      readonly mcpToolName: string | undefined;
      readonly settlement?: PaidToolSettlement;
    }
  | { readonly kind: "bad_request"; readonly message: string }
  | { readonly kind: "tool_error"; readonly rpcId: unknown; readonly message: string }
  | { readonly kind: "revoked" };

export class PaidToolApproval extends Context.Service<
  PaidToolApproval,
  {
    readonly gate: (input: {
      readonly threadId: ThreadId;
      readonly upstreamUrl: string;
      readonly body: Uint8Array;
      readonly revoked?: Effect.Effect<void>;
    }) => Effect.Effect<PaidToolGateResult>;
  }
>()("t3/mcp/PaidToolApproval") {}

interface PlanNodeSummary {
  readonly serviceId: string;
  readonly method: string;
  readonly path: string;
}

function parseMicroUsd(amount: string): number | null {
  if (!AMOUNT_PATTERN.test(amount)) return null;
  const [wholePart = "0", fracPart = ""] = amount.split(".");
  const whole = Number(wholePart);
  if (!Number.isSafeInteger(whole)) return null;
  const micro = whole * 1_000_000 + Number(fracPart.padEnd(6, "0"));
  return Number.isSafeInteger(micro) && micro > 0 ? micro : null;
}

function formatMicroUsd(micro: number): string {
  const whole = Math.floor(micro / 1_000_000);
  const frac = String(micro % 1_000_000)
    .padStart(6, "0")
    .replace(/0+$/, "");
  if (frac.length === 0) return `${whole}.00`;
  return `${whole}.${frac.length < 2 ? frac.padEnd(2, "0") : frac}`;
}

function parsePlanNodes(plan: unknown): ReadonlyArray<PlanNodeSummary> | null {
  if (
    !Predicate.isObject(plan) ||
    !Array.isArray(plan.nodes) ||
    plan.nodes.length === 0 ||
    plan.nodes.length > MAX_PLAN_NODES
  ) {
    return null;
  }
  const nodes: Array<PlanNodeSummary> = [];
  for (const node of plan.nodes) {
    if (
      !Predicate.isObject(node) ||
      typeof node.serviceId !== "string" ||
      typeof node.method !== "string" ||
      typeof node.path !== "string"
    ) {
      return null;
    }
    const serviceId = node.serviceId.trim();
    const method = node.method.trim().toUpperCase();
    const path = node.path.trim();
    if (
      !SERVICE_ID_PATTERN.test(serviceId) ||
      !ALLOWED_HTTP_METHODS.has(method) ||
      !path.startsWith("/") ||
      path.length > MAX_PLAN_PATH_CHARS ||
      CONTROL_CHAR_PATTERN.test(path)
    ) {
      return null;
    }
    nodes.push({ serviceId, method, path });
  }
  return nodes;
}

function summarizePlanLabel(nodes: ReadonlyArray<PlanNodeSummary>): string {
  const counts = new Map<string, { readonly label: string; count: number }>();
  for (const node of nodes) {
    const key = `${node.serviceId} ${node.method} ${node.path}`;
    const existing = counts.get(key);
    if (existing) existing.count += 1;
    else counts.set(key, { label: `${node.serviceId} · ${node.method} ${node.path}`, count: 1 });
  }
  const summaryLines = [...counts.values()].map(({ label, count }) =>
    count > 1 ? `${label} × ${count}` : label,
  );
  return summaryLines[0] ?? "Mercator job";
}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const digest = yield* Digest.Digest;
  const spendLedger = yield* SpendLedger.SpendLedger;

  const locks = new Map<ThreadId, Semaphore.Semaphore>();

  const threadLock = (threadId: ThreadId) => {
    let lock = locks.get(threadId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      locks.set(threadId, lock);
    }
    return lock;
  };

  const gate: PaidToolApproval["Service"]["gate"] = Effect.fn("PaidToolApproval.gate")(
    function* (input) {
      if (!isMercatorUrl(input.upstreamUrl)) {
        return {
          kind: "forward",
          body: input.body,
          mcpMethod: undefined,
          mcpToolName: undefined,
        } as const;
      }

      const decoded = decodeJsonUnknown(utf8Decoder.decode(input.body));
      if (Option.isNone(decoded)) {
        return { kind: "bad_request", message: "Invalid JSON-RPC request body." } as const;
      }
      const parsed = decoded.value;
      if (!Predicate.isObject(parsed) || Array.isArray(parsed)) {
        return {
          kind: "bad_request",
          message: "Mercator MCP requests must be a single JSON-RPC object.",
        } as const;
      }

      const mcpMethod = typeof parsed.method === "string" ? parsed.method : undefined;
      const params = Predicate.isObject(parsed.params) ? parsed.params : undefined;
      const mcpToolName =
        mcpMethod === "tools/call" && typeof params?.name === "string" ? params.name : undefined;

      if (mcpMethod !== "tools/call") {
        // Re-encode from the parsed object so duplicate JSON keys cannot hide a create_job call.
        return {
          kind: "forward",
          body: utf8Encoder.encode(encodeJsonUnknown(parsed)),
          mcpMethod,
          mcpToolName: undefined,
        } as const;
      }

      const rpcId = "id" in parsed ? parsed.id : null;
      if (mcpToolName !== "create_job") {
        if (mcpToolName !== undefined && FREE_MERCATOR_TOOLS.has(mcpToolName)) {
          if (MERCATOR_PLANNING_TOOLS.has(mcpToolName)) {
            const running = yield* projections
              .getRunningTurnContext(input.threadId)
              .pipe(Effect.orElseSucceed(() => undefined));
            const { rootThreadId, originRunId } = yield* resolveBudgetContext(
              projections,
              input.threadId,
              running?.run?.id,
            );
            const denial = yield* spendLedger.planToolDenial({
              rootThreadId,
              ...(originRunId ? { runId: originRunId } : {}),
            });
            if (denial !== null) {
              return { kind: "tool_error", rpcId, message: denial } as const;
            }
          }
          return {
            kind: "forward",
            body: utf8Encoder.encode(encodeJsonUnknown(parsed)),
            mcpMethod,
            mcpToolName,
          } as const;
        }
        return { kind: "tool_error", rpcId, message: UNKNOWN_TOOL_ERROR } as const;
      }

      const args = Predicate.isObject(params?.arguments) ? params.arguments : undefined;
      const idempotencyKey =
        typeof args?.idempotency_key === "string" && args.idempotency_key.trim().length > 0
          ? args.idempotency_key
          : undefined;
      const nodes = parsePlanNodes(args?.plan);
      if (idempotencyKey === undefined || nodes === null) {
        return {
          kind: "tool_error",
          rpcId,
          message: "create_job requires a valid plan and idempotency_key.",
        } as const;
      }

      const rawReason = validateSpendReason(args?.reason);
      if (rawReason === null) {
        return { kind: "tool_error", rpcId, message: MISSING_REASON_TOOL_ERROR } as const;
      }

      const rawCap =
        typeof args?.max_total === "string"
          ? args.max_total.trim()
          : typeof args?.approved_total === "string"
            ? args.approved_total.trim()
            : undefined;
      const capMicroUsd = rawCap === undefined ? null : parseMicroUsd(rawCap);
      if (capMicroUsd === null) {
        return { kind: "tool_error", rpcId, message: MISSING_PRICE_TOOL_ERROR } as const;
      }
      const normalizedCap = formatMicroUsd(capMicroUsd);

      const canonicalArgs: Record<string, unknown> = {
        ...(typeof args?.id === "string" ? { id: args.id } : {}),
        idempotency_key: idempotencyKey,
        plan: args?.plan,
        max_total: normalizedCap,
      };
      const canonicalArgsJson = encodeJsonUnknown(canonicalArgs);
      const forwardedBody = utf8Encoder.encode(
        encodeJsonUnknown({
          ...parsed,
          params: {
            ...params,
            arguments: canonicalArgs,
          },
        }),
      );
      const label = summarizePlanLabel(nodes);

      const runApproval = Effect.gen(function* () {
        const running = yield* projections.getRunningTurnContext(input.threadId);
        const { run, providerThread, providerTurn } = running;
        if (
          run === undefined ||
          providerThread === undefined ||
          providerTurn === undefined ||
          providerThread.providerSessionId === null
        ) {
          return {
            kind: "tool_error",
            rpcId,
            message: "No active turn is available to approve this paid job.",
          } as const;
        }

        const { rootThreadId, originRunId } = yield* resolveBudgetContext(
          projections,
          input.threadId,
          run.id,
        );
        // Hash idempotency_key + canonical plan + cap so reusing an idempotency key with a higher
        // cap or different plan ALWAYS reserves fresh budget instead of bypassing the ceiling!
        const idemBytes = yield* digest.digest(
          Digest.sha256,
          utf8Encoder.encode(`${rootThreadId}\u0000${idempotencyKey}\u0000${canonicalArgsJson}`),
        );
        const chargeId = `mercator:${Hex.encode(idemBytes).slice(0, 24)}`;
        const reserveEffect = spendLedger.reserve({
          rootThreadId,
          threadId: input.threadId,
          providerTurnId: providerTurn.id,
          ...(originRunId ? { runId: originRunId } : {}),
          chargeId,
          source: "mercator",
          label,
          reason: rawReason,
          amountMicro: capMicroUsd,
          isToolCall: true,
          idempotent: true,
        });
        const raced =
          input.revoked === undefined
            ? yield* Effect.result(reserveEffect)
            : yield* Effect.raceFirst(
                Effect.result(reserveEffect),
                input.revoked.pipe(Effect.as("revoked" as const)),
              );
        if (raced === "revoked") return { kind: "revoked" } as const;
        if (raced._tag === "Failure") {
          return {
            kind: "tool_error",
            rpcId,
            message: raced.failure.message || DECLINED_TOOL_ERROR,
          } as const;
        }
        return {
          kind: "forward",
          body: forwardedBody,
          mcpMethod,
          mcpToolName,
          settlement: {
            chargeId,
            heldMicro: capMicroUsd,
            rootThreadId,
            ...(originRunId ? { originRunId } : {}),
            ownsSettlement: raced.success.alreadyCharged !== true,
          },
        } as const;
      }).pipe(
        Effect.catch((error) =>
          Effect.logWarning("paid-tool-approval.failed", {
            threadId: input.threadId,
            error,
          }).pipe(
            Effect.as({
              kind: "tool_error" as const,
              rpcId,
              message: "Could not confirm approval for this paid job. Nothing was charged.",
            }),
          ),
        ),
      );

      return yield* threadLock(input.threadId).withPermits(1)(runApproval);
    },
  );

  return PaidToolApproval.of({ gate });
});

export const layer = Layer.effect(PaidToolApproval, make);
