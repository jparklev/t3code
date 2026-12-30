import { CommandId, RuntimeRequestId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ExecutionNode,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderApprovalOption } from "@t3tools/contracts/providerPolicy";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";

const MERCATOR_HOST = "mercator.sh";
const AMOUNT_PATTERN = /^\d+(?:\.\d{1,6})?$/;
const SERVICE_ID_PATTERN = /^[a-z0-9-]+$/;
const ALLOWED_HTTP_METHODS = new Set(["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]);
// Mercator caps plans at 10 nodes; paths reject ASCII control characters so card text cannot be forged.
const MAX_PLAN_NODES = 10;
const MAX_PLAN_PATH_CHARS = 2_048;
const CONTROL_CHAR_PATTERN = /[\u0000-\u001f\u007f]/;
const THREAD_ALLOWANCE_MICRO_USD = 2_000_000;
const MAX_PROMPT_PLAN_CHARS = 32_768;
const POLL_INTERVAL = "250 millis";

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

const DECLINED_TOOL_ERROR =
  "The user declined this paid job. Nothing was charged. Continue without it. Do not retry it or submit it through REST, a CLI or a local wallet.";
const MISSING_PRICE_TOOL_ERROR = "Quote the plan first, or pass max_total.";
const UNKNOWN_TOOL_ERROR = "This Mercator tool is not allowlisted for unapproved execution.";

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

export type PaidToolGateResult =
  | {
      readonly kind: "forward";
      readonly body: Uint8Array;
      readonly mcpMethod: string | undefined;
      readonly mcpToolName: string | undefined;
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

interface ThreadAllowance {
  leftMicroUsd: number;
  readonly endpoints: Set<string>;
  readonly grantedByRequests: Set<RuntimeRequestId>;
  readonly chargedRequests: Set<RuntimeRequestId>;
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

function summarizePlan(
  nodes: ReadonlyArray<PlanNodeSummary>,
  plan: unknown,
): {
  readonly endpointKeys: ReadonlySet<string>;
  readonly prompt: string;
} {
  const counts = new Map<string, { readonly label: string; count: number }>();
  const endpointKeys = new Set<string>();
  for (const node of nodes) {
    const key = `${node.serviceId} ${node.method} ${node.path}`;
    endpointKeys.add(key);
    const existing = counts.get(key);
    if (existing) existing.count += 1;
    else counts.set(key, { label: `${node.serviceId} · ${node.method} ${node.path}`, count: 1 });
  }
  const summaryLines = [...counts.values()].map(({ label, count }) =>
    count > 1 ? `${label} × ${count}` : label,
  );
  // Pretty-print outside Effect via standard formatter; fallback stays valid JSON.
  const rawPlan = JSON.stringify(plan, null, 2);
  const renderedPlan =
    rawPlan.length > MAX_PROMPT_PLAN_CHARS
      ? `${rawPlan.slice(0, MAX_PROMPT_PLAN_CHARS)}\n… (truncated)`
      : rawPlan;
  return {
    endpointKeys,
    prompt: `${summaryLines.join("\n")}\n\nRequest\n${renderedPlan}`,
  };
}

function isApprovedDecision(decision: OrchestrationV2RuntimeRequest["decision"]): boolean {
  return decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";
}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const digest = yield* Digest.Digest;

  const locks = new Map<ThreadId, Semaphore.Semaphore>();
  const allowances = new Map<ThreadId, ThreadAllowance>();

  const threadLock = (threadId: ThreadId) => {
    let lock = locks.get(threadId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      locks.set(threadId, lock);
    }
    return lock;
  };

  /** Records a thread-scoped allowance grant at most once per request ID. */
  const grantThreadAllowance = (
    threadId: ThreadId,
    requestId: RuntimeRequestId,
    capMicroUsd: number,
    endpointKeys: ReadonlySet<string>,
  ) => {
    const existing = allowances.get(threadId);
    if (existing !== undefined) {
      if (existing.grantedByRequests.has(requestId)) return;
      existing.grantedByRequests.add(requestId);
      existing.chargedRequests.add(requestId);
      existing.leftMicroUsd = Math.max(0, existing.leftMicroUsd - capMicroUsd);
      for (const endpoint of endpointKeys) existing.endpoints.add(endpoint);
      return;
    }
    allowances.set(threadId, {
      leftMicroUsd: Math.max(0, THREAD_ALLOWANCE_MICRO_USD - capMicroUsd),
      endpoints: new Set(endpointKeys),
      grantedByRequests: new Set([requestId]),
      chargedRequests: new Set([requestId]),
    });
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
      const { endpointKeys, prompt } = summarizePlan(nodes, args?.plan);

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

        const hashBytes = yield* digest.digest(
          Digest.sha256,
          utf8Encoder.encode(`${input.threadId}\u0000${providerTurn.id}\u0000${canonicalArgsJson}`),
        );
        const requestId = RuntimeRequestId.make(
          `runtime-request:paid:${Hex.encode(hashBytes).slice(0, 32)}`,
        );
        const existing = yield* projections.getRuntimeRequest(input.threadId, requestId);

        if (existing !== undefined && existing.status !== "pending") {
          if (existing.status === "resolved" && isApprovedDecision(existing.decision)) {
            if (existing.decision === "acceptForSession") {
              grantThreadAllowance(input.threadId, requestId, capMicroUsd, endpointKeys);
            }
            return {
              kind: "forward",
              body: forwardedBody,
              mcpMethod,
              mcpToolName,
            } as const;
          }
          return { kind: "tool_error", rpcId, message: DECLINED_TOOL_ERROR } as const;
        }

        let createdCard:
          | {
              readonly node: OrchestrationV2ExecutionNode;
              readonly runtimeRequest: OrchestrationV2RuntimeRequest;
              readonly turnItem: OrchestrationV2TurnItem;
            }
          | undefined;

        if (existing === undefined) {
          const allowance = allowances.get(input.threadId);
          if (allowance !== undefined) {
            if (allowance.chargedRequests.has(requestId)) {
              return {
                kind: "forward",
                body: forwardedBody,
                mcpMethod,
                mcpToolName,
              } as const;
            }
            if (
              allowance.leftMicroUsd >= capMicroUsd &&
              [...endpointKeys].every((endpoint) => allowance.endpoints.has(endpoint))
            ) {
              allowance.leftMicroUsd -= capMicroUsd;
              allowance.chargedRequests.add(requestId);
              return {
                kind: "forward",
                body: forwardedBody,
                mcpMethod,
                mcpToolName,
              } as const;
            }
          }

          const remainingThreadBudget =
            allowance === undefined ? THREAD_ALLOWANCE_MICRO_USD : allowance.leftMicroUsd;
          const now = yield* DateTime.now;
          const ordinal = yield* projections.getNextTurnItemOrdinal(input.threadId);
          const nodeId = ids.derive.approvalNode({ requestId });
          const turnItemId = ids.derive.approvalTurnItem({ requestId });
          const commandId = CommandId.make(`command:paid-tool-approval:${requestId}`);
          const options: ReadonlyArray<ProviderApprovalOption> = [
            { decision: "decline", label: "Decline" },
            ...(capMicroUsd <= remainingThreadBudget
              ? [
                  {
                    decision: "acceptForSession" as const,
                    label: "Allow up to $2 in this thread",
                    warning: "Later calls to these same tools can send other text without asking.",
                  },
                ]
              : []),
            { decision: "accept", label: `Approve · up to $${normalizedCap}` },
          ];
          const node: OrchestrationV2ExecutionNode = {
            id: nodeId,
            threadId: input.threadId,
            runId: run.id,
            parentNodeId: run.rootNodeId,
            rootNodeId: run.rootNodeId ?? nodeId,
            kind: "approval_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId: providerThread.id,
            providerTurnId: providerTurn.id,
            nativeItemRef: null,
            runtimeRequestId: requestId,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          };
          const runtimeRequest: OrchestrationV2RuntimeRequest = {
            id: requestId,
            nodeId,
            providerTurnId: providerTurn.id,
            nativeRequestRef: null,
            kind: "mcp-elicitation",
            status: "pending",
            responseCapability: {
              type: "live",
              providerSessionId: providerThread.providerSessionId,
            },
            createdAt: now,
            resolvedAt: null,
          };
          const turnItem: OrchestrationV2TurnItem = {
            id: turnItemId,
            threadId: input.threadId,
            runId: run.id,
            nodeId,
            providerThreadId: providerThread.id,
            providerTurnId: providerTurn.id,
            nativeItemRef: null,
            parentItemId: null,
            ordinal,
            status: "waiting",
            title: null,
            heading: `Paid tools · up to $${normalizedCap}`,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
            type: "approval_request",
            requestId,
            requestKind: "mcp-elicitation",
            appName: "Mercator",
            prompt,
            options,
          };
          createdCard = { node, runtimeRequest, turnItem };
          yield* eventSink.write({
            events: [
              {
                id: yield* ids.allocate.event({
                  threadId: input.threadId,
                  commandId: CommandId.make(`${commandId}:node`),
                }),
                type: "node.updated",
                threadId: input.threadId,
                runId: run.id,
                nodeId,
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: node,
              },
              {
                id: yield* ids.allocate.event({
                  threadId: input.threadId,
                  commandId: CommandId.make(`${commandId}:request`),
                }),
                type: "runtime-request.updated",
                threadId: input.threadId,
                runId: run.id,
                nodeId,
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: runtimeRequest,
              },
              {
                id: yield* ids.allocate.event({
                  threadId: input.threadId,
                  commandId: CommandId.make(`${commandId}:item`),
                }),
                type: "turn-item.updated",
                threadId: input.threadId,
                runId: run.id,
                nodeId,
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: turnItem,
              },
            ],
          });
        }

        const waitForDecision: Effect.Effect<
          PaidToolGateResult,
          ProjectionStore.ProjectionStoreV2Error
        > = Effect.gen(function* () {
          while (true) {
            const current = yield* projections.getRuntimeRequest(input.threadId, requestId);
            if (current === undefined) {
              return { kind: "tool_error", rpcId, message: DECLINED_TOOL_ERROR } as const;
            }
            if (current.status !== "pending") {
              if (current.status === "resolved" && isApprovedDecision(current.decision)) {
                if (current.decision === "acceptForSession") {
                  grantThreadAllowance(input.threadId, requestId, capMicroUsd, endpointKeys);
                }
                return {
                  kind: "forward",
                  body: forwardedBody,
                  mcpMethod,
                  mcpToolName,
                } as const;
              }
              return { kind: "tool_error", rpcId, message: DECLINED_TOOL_ERROR } as const;
            }
            yield* Effect.sleep(POLL_INTERVAL);
          }
        });

        const cancelPending = Effect.gen(function* () {
          const current = yield* projections.getRuntimeRequest(input.threadId, requestId);
          if (current === undefined || current.status !== "pending") return;
          const cancelledAt = yield* DateTime.now;
          const commandId = CommandId.make(`command:paid-tool-approval-cancel:${requestId}`);
          const cancelEvents = [
            {
              id: yield* ids.allocate.event({
                threadId: input.threadId,
                commandId: CommandId.make(`${commandId}:request`),
              }),
              type: "runtime-request.updated" as const,
              threadId: input.threadId,
              runId: run.id,
              nodeId: current.nodeId,
              providerInstanceId: run.providerInstanceId,
              occurredAt: cancelledAt,
              payload: {
                ...current,
                status: "cancelled" as const,
                resolvedAt: cancelledAt,
              },
            },
            ...(createdCard === undefined
              ? []
              : [
                  {
                    id: yield* ids.allocate.event({
                      threadId: input.threadId,
                      commandId: CommandId.make(`${commandId}:node`),
                    }),
                    type: "node.updated" as const,
                    threadId: input.threadId,
                    runId: run.id,
                    nodeId: createdCard.node.id,
                    providerInstanceId: run.providerInstanceId,
                    occurredAt: cancelledAt,
                    payload: {
                      ...createdCard.node,
                      status: "cancelled" as const,
                      completedAt: cancelledAt,
                    },
                  },
                  {
                    id: yield* ids.allocate.event({
                      threadId: input.threadId,
                      commandId: CommandId.make(`${commandId}:item`),
                    }),
                    type: "turn-item.updated" as const,
                    threadId: input.threadId,
                    runId: run.id,
                    nodeId: createdCard.node.id,
                    providerInstanceId: run.providerInstanceId,
                    occurredAt: cancelledAt,
                    payload: {
                      ...createdCard.turnItem,
                      status: "cancelled" as const,
                      completedAt: cancelledAt,
                      updatedAt: cancelledAt,
                    },
                  },
                ]),
          ];
          yield* eventSink.write({ events: cancelEvents });
        });

        if (input.revoked === undefined) {
          return yield* waitForDecision;
        }
        return yield* Effect.raceFirst(
          waitForDecision,
          input.revoked.pipe(
            Effect.andThen(cancelPending),
            Effect.as({ kind: "revoked" } as const),
          ),
        );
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
