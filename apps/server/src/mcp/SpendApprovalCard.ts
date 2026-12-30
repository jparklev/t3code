import { CommandId, type RuntimeRequestId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ExecutionNode,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderApprovalOption } from "@t3tools/contracts/providerPolicy";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";

const POLL_INTERVAL = "250 millis";

export type SpendApprovalCardResult =
  | {
      readonly kind: "approved";
      readonly decision: OrchestrationV2RuntimeRequest["decision"];
    }
  | { readonly kind: "declined" }
  | { readonly kind: "revoked" };

export interface SpendApprovalCardInput {
  readonly threadId: ThreadId;
  readonly run: OrchestrationV2Run;
  readonly providerThread: OrchestrationV2ProviderThread & {
    readonly providerSessionId: NonNullable<OrchestrationV2ProviderThread["providerSessionId"]>;
  };
  readonly providerTurn: OrchestrationV2ProviderTurn;
  readonly requestId: RuntimeRequestId;
  readonly heading: string;
  readonly appName: string;
  readonly prompt: string;
  readonly options: ReadonlyArray<ProviderApprovalOption>;
  readonly revoked?: Effect.Effect<void>;
}

function isApprovedDecision(decision: OrchestrationV2RuntimeRequest["decision"]): boolean {
  return decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";
}

export class SpendApprovalCard extends Context.Service<
  SpendApprovalCard,
  {
    readonly request: (
      input: SpendApprovalCardInput,
    ) => Effect.Effect<
      SpendApprovalCardResult,
      | ProjectionStore.ProjectionStoreV2Error
      | EventSink.EventSinkV2Error
      | IdAllocator.IdAllocatorV2AllocationError
    >;
  }
>()("t3/mcp/SpendApprovalCard") {}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;

  const request: SpendApprovalCard["Service"]["request"] = Effect.fn("SpendApprovalCard.request")(
    function* (input) {
      const existing = yield* projections.getRuntimeRequest(input.threadId, input.requestId);
      if (existing !== undefined && existing.status !== "pending") {
        if (existing.status === "resolved" && isApprovedDecision(existing.decision)) {
          return {
            kind: "approved",
            decision: existing.decision,
          } as const;
        }
        return { kind: "declined" } as const;
      }

      let createdCard:
        | {
            readonly node: OrchestrationV2ExecutionNode;
            readonly turnItem: OrchestrationV2TurnItem;
          }
        | undefined;

      if (existing === undefined) {
        const now = yield* DateTime.now;
        const ordinal = yield* projections.getNextTurnItemOrdinal(input.threadId);
        const nodeId = ids.derive.approvalNode({ requestId: input.requestId });
        const turnItemId = ids.derive.approvalTurnItem({ requestId: input.requestId });
        const commandId = CommandId.make(`command:spend-approval:${input.requestId}`);
        const node: OrchestrationV2ExecutionNode = {
          id: nodeId,
          threadId: input.threadId,
          runId: input.run.id,
          parentNodeId: input.run.rootNodeId,
          rootNodeId: input.run.rootNodeId ?? nodeId,
          kind: "approval_request",
          status: "waiting",
          countsForRun: false,
          providerThreadId: input.providerThread.id,
          providerTurnId: input.providerTurn.id,
          nativeItemRef: null,
          runtimeRequestId: input.requestId,
          checkpointScopeId: null,
          startedAt: now,
          completedAt: null,
        };
        const runtimeRequest: OrchestrationV2RuntimeRequest = {
          id: input.requestId,
          nodeId,
          providerTurnId: input.providerTurn.id,
          nativeRequestRef: null,
          kind: "mcp-elicitation",
          status: "pending",
          responseCapability: {
            type: "live",
            providerSessionId: input.providerThread.providerSessionId,
          },
          createdAt: now,
          resolvedAt: null,
        };
        const turnItem: OrchestrationV2TurnItem = {
          id: turnItemId,
          threadId: input.threadId,
          runId: input.run.id,
          nodeId,
          providerThreadId: input.providerThread.id,
          providerTurnId: input.providerTurn.id,
          nativeItemRef: null,
          parentItemId: null,
          ordinal,
          status: "waiting",
          title: null,
          heading: input.heading,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
          type: "approval_request",
          requestId: input.requestId,
          requestKind: "mcp-elicitation",
          appName: input.appName,
          prompt: input.prompt,
          options: input.options,
        };
        createdCard = { node, turnItem };
        yield* eventSink.write({
          events: [
            {
              id: yield* ids.allocate.event({
                threadId: input.threadId,
                commandId: CommandId.make(`${commandId}:node`),
              }),
              type: "node.updated",
              threadId: input.threadId,
              runId: input.run.id,
              nodeId,
              providerInstanceId: input.run.providerInstanceId,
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
              runId: input.run.id,
              nodeId,
              providerInstanceId: input.run.providerInstanceId,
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
              runId: input.run.id,
              nodeId,
              providerInstanceId: input.run.providerInstanceId,
              occurredAt: now,
              payload: turnItem,
            },
          ],
        });
      }

      const waitForDecision: Effect.Effect<
        SpendApprovalCardResult,
        ProjectionStore.ProjectionStoreV2Error
      > = Effect.gen(function* () {
        while (true) {
          const current = yield* projections.getRuntimeRequest(input.threadId, input.requestId);
          if (current === undefined) return { kind: "declined" } as const;
          if (current.status !== "pending") {
            if (current.status === "resolved" && isApprovedDecision(current.decision)) {
              return {
                kind: "approved",
                decision: current.decision,
              } as const;
            }
            return { kind: "declined" } as const;
          }
          yield* Effect.sleep(POLL_INTERVAL);
        }
      });

      const cancelPending = Effect.gen(function* () {
        const current = yield* projections.getRuntimeRequest(input.threadId, input.requestId);
        if (current === undefined || current.status !== "pending") return;
        const cancelledAt = yield* DateTime.now;
        const commandId = CommandId.make(`command:spend-approval-cancel:${input.requestId}`);
        yield* eventSink.write({
          events: [
            {
              id: yield* ids.allocate.event({
                threadId: input.threadId,
                commandId: CommandId.make(`${commandId}:request`),
              }),
              type: "runtime-request.updated",
              threadId: input.threadId,
              runId: input.run.id,
              nodeId: current.nodeId,
              providerInstanceId: input.run.providerInstanceId,
              occurredAt: cancelledAt,
              payload: {
                ...current,
                status: "cancelled",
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
                    runId: input.run.id,
                    nodeId: createdCard.node.id,
                    providerInstanceId: input.run.providerInstanceId,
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
                    runId: input.run.id,
                    nodeId: createdCard.node.id,
                    providerInstanceId: input.run.providerInstanceId,
                    occurredAt: cancelledAt,
                    payload: {
                      ...createdCard.turnItem,
                      status: "cancelled" as const,
                      completedAt: cancelledAt,
                      updatedAt: cancelledAt,
                    },
                  },
                ]),
          ],
        });
      });

      if (input.revoked === undefined) return yield* waitForDecision;
      return yield* Effect.raceFirst(
        waitForDecision,
        input.revoked.pipe(Effect.andThen(cancelPending), Effect.as({ kind: "revoked" } as const)),
      );
    },
  );

  return SpendApprovalCard.of({ request });
});

export const layer = Layer.effect(SpendApprovalCard, make);
