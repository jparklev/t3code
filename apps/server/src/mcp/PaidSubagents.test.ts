import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as PaidSubagents from "./PaidSubagents.ts";
import * as SpendApprovalCard from "./SpendApprovalCard.ts";

const ownerThreadId = ThreadId.make("thread-owner");
const childThreadId = ThreadId.make("thread-paid-child");
const freeChildThreadId = ThreadId.make("thread-free-child");
const forkThreadId = ThreadId.make("thread-fork");
const projectId = ProjectId.make("project:paid-agents");
const claude = ProviderInstanceId.make("claudeAgent");
const pi = ProviderInstanceId.make("pi");
const ownerSessionId = ProviderSessionId.make("session-owner");
const ownerProviderThreadId = ProviderThreadId.make("pthread-owner");
const ownerProviderTurnId = ProviderTurnId.make("pturn-owner");
const ownerRunId = RunId.make("run-owner");
const ownerAttemptId = RunAttemptId.make("attempt-owner");
const ownerRootNodeId = NodeId.make("node-owner");

const setupHarness = Effect.gen(function* () {
  const pendingQueue = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
  const stoppedThreads: Array<{
    readonly threadId: ThreadId;
    readonly commandId: string;
    readonly reason: string;
  }> = [];

  const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
  const layerStores = Layer.mergeAll(
    layerDatabase,
    EventStore.layer.pipe(Layer.provide(layerDatabase)),
    ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layer)),
  );
  const rawEventSinkLayer = EventSink.layer.pipe(Layer.provideMerge(layerStores));
  const observedEventSinkLayer = Layer.effect(
    EventSink.EventSinkV2,
    Effect.gen(function* () {
      const inner = yield* EventSink.EventSinkV2;
      return EventSink.EventSinkV2.of({
        ...inner,
        write: (input) =>
          inner
            .write(input)
            .pipe(
              Effect.tap(() =>
                Effect.forEach(
                  input.events,
                  (event) =>
                    event.type === "runtime-request.updated" && event.payload.status === "pending"
                      ? Queue.offer(pendingQueue, event.payload).pipe(Effect.asVoid)
                      : Effect.void,
                  { discard: true },
                ),
              ),
            ),
      });
    }),
  ).pipe(Layer.provideMerge(rawEventSinkLayer));

  const stubOrchestrator = Layer.succeed(Orchestrator.OrchestratorV2, {
    dispatch: (command: {
      readonly type: string;
      readonly commandId?: string;
      readonly threadId?: ThreadId;
      readonly reason?: string;
    }) => {
      if (command.type === "thread.stop" && command.threadId !== undefined) {
        stoppedThreads.push({
          threadId: command.threadId,
          commandId: command.commandId ?? "",
          reason: command.reason ?? "",
        });
      }
      return Effect.succeed({ sequence: 1 });
    },
  } as unknown as Orchestrator.OrchestratorV2["Service"]);

  const layerBase = Layer.mergeAll(
    observedEventSinkLayer,
    stubOrchestrator,
    ServerSettings.ServerSettingsService.layerTest({}),
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
    NodeCrypto.layer,
  );
  const layerAll = PaidSubagents.layer.pipe(
    Layer.provideMerge(SpendApprovalCard.layer.pipe(Layer.provide(layerBase))),
    Layer.provideMerge(layerBase),
  );
  const services = yield* Layer.build(layerAll);
  const now = yield* DateTime.now;

  // Seed owner thread (active Claude run), paid child subagent, free child subagent, and a forked thread.
  yield* Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const ownerModel = { instanceId: claude, model: "claude-opus-5-6" };
    const paidModel = { instanceId: pi, model: "openrouter/deepseek/deepseek-v4.1-flash" };
    yield* sink.write({
      commandId: CommandId.make("command:seed:paid-subagents"),
      events: [
        {
          id: EventId.make("event:owner:thread"),
          type: "thread.created",
          threadId: ownerThreadId,
          occurredAt: now,
          payload: {
            id: ownerThreadId,
            projectId,
            title: "Main research thread",
            providerInstanceId: claude,
            modelSelection: ownerModel,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
            activeProviderThreadId: ownerProviderThreadId,
            lineage: {
              rootThreadId: ownerThreadId,
              parentThreadId: null,
              relationshipToParent: null,
            },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
        {
          id: EventId.make("event:owner:run"),
          type: "run.updated",
          threadId: ownerThreadId,
          runId: ownerRunId,
          providerInstanceId: claude,
          driver: ProviderDriverKind.make("claudeAgent"),
          occurredAt: now,
          payload: {
            id: ownerRunId,
            threadId: ownerThreadId,
            ordinal: 1,
            providerInstanceId: claude,
            modelSelection: ownerModel,
            providerThreadId: ownerProviderThreadId,
            userMessageId: MessageId.make("message:owner"),
            rootNodeId: ownerRootNodeId,
            activeAttemptId: ownerAttemptId,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        {
          id: EventId.make("event:owner:pthread"),
          type: "provider-thread.updated",
          threadId: ownerThreadId,
          runId: ownerRunId,
          providerInstanceId: claude,
          occurredAt: now,
          payload: {
            id: ownerProviderThreadId,
            driver: ProviderDriverKind.make("claudeAgent"),
            providerInstanceId: claude,
            providerSessionId: ownerSessionId,
            appThreadId: ownerThreadId,
            ownerNodeId: null,
            nativeThreadRef: null,
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [],
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:owner:pturn"),
          type: "provider-turn.updated",
          threadId: ownerThreadId,
          runId: ownerRunId,
          nodeId: ownerRootNodeId,
          providerInstanceId: claude,
          occurredAt: now,
          payload: {
            id: ownerProviderTurnId,
            providerThreadId: ownerProviderThreadId,
            nodeId: ownerRootNodeId,
            runAttemptId: ownerAttemptId,
            nativeTurnRef: null,
            ordinal: 1,
            status: "running",
            startedAt: now,
            completedAt: null,
            model: "claude-opus-5-6",
          },
        },
        // Paid child thread + subagent link + running paid run
        {
          id: EventId.make("event:child:thread"),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            id: childThreadId,
            projectId,
            title: "DeepSeek worker 1",
            providerInstanceId: pi,
            modelSelection: paidModel,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "agent",
            creationSource: "mcp",
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: ownerThreadId,
              parentThreadId: ownerThreadId,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
        {
          id: EventId.make("event:child:subagent"),
          type: "subagent.updated",
          threadId: ownerThreadId,
          runId: ownerRunId,
          nodeId: ownerRootNodeId,
          providerInstanceId: claude,
          occurredAt: now,
          payload: {
            id: NodeId.make("subagent:paid:1"),
            threadId: ownerThreadId,
            runId: ownerRunId,
            parentNodeId: ownerRootNodeId,
            origin: "app_owned",
            createdBy: "agent",
            driver: ProviderDriverKind.make("pi"),
            providerInstanceId: pi,
            providerThreadId: null,
            childThreadId,
            nativeTaskRef: null,
            prompt: "Research Park Slope",
            title: "DeepSeek worker 1",
            model: paidModel.model,
            modelSelection: paidModel,
            status: "running",
            result: null,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:child:run"),
          type: "run.updated",
          threadId: childThreadId,
          runId: RunId.make("run-child-paid"),
          providerInstanceId: pi,
          driver: ProviderDriverKind.make("pi"),
          occurredAt: now,
          payload: {
            id: RunId.make("run-child-paid"),
            threadId: childThreadId,
            ordinal: 1,
            providerInstanceId: pi,
            modelSelection: paidModel,
            providerThreadId: ProviderThreadId.make("pthread-child-paid"),
            userMessageId: MessageId.make("message:child-paid"),
            rootNodeId: NodeId.make("node-child-paid"),
            activeAttemptId: RunAttemptId.make("attempt-child-paid"),
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        // Non-paid Claude child thread (must NOT be stopped when paid cap hits)
        {
          id: EventId.make("event:free-child:thread"),
          type: "thread.created",
          threadId: freeChildThreadId,
          occurredAt: now,
          payload: {
            id: freeChildThreadId,
            projectId,
            title: "Claude reviewer",
            providerInstanceId: claude,
            modelSelection: ownerModel,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "agent",
            creationSource: "mcp",
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: ownerThreadId,
              parentThreadId: ownerThreadId,
              relationshipToParent: "subagent",
            },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
        {
          id: EventId.make("event:free-child:subagent"),
          type: "subagent.updated",
          threadId: ownerThreadId,
          runId: ownerRunId,
          nodeId: ownerRootNodeId,
          providerInstanceId: claude,
          occurredAt: now,
          payload: {
            id: NodeId.make("subagent:free:1"),
            threadId: ownerThreadId,
            runId: ownerRunId,
            parentNodeId: ownerRootNodeId,
            origin: "app_owned",
            createdBy: "agent",
            driver: ProviderDriverKind.make("claudeAgent"),
            providerInstanceId: claude,
            providerThreadId: null,
            childThreadId: freeChildThreadId,
            nativeTaskRef: null,
            prompt: "Review findings",
            title: "Claude reviewer",
            model: ownerModel.model,
            modelSelection: ownerModel,
            status: "running",
            result: null,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:free-child:run"),
          type: "run.updated",
          threadId: freeChildThreadId,
          runId: RunId.make("run-child-free"),
          providerInstanceId: claude,
          driver: ProviderDriverKind.make("claudeAgent"),
          occurredAt: now,
          payload: {
            id: RunId.make("run-child-free"),
            threadId: freeChildThreadId,
            ordinal: 1,
            providerInstanceId: claude,
            modelSelection: ownerModel,
            providerThreadId: ProviderThreadId.make("pthread-child-free"),
            userMessageId: MessageId.make("message:child-free"),
            rootNodeId: NodeId.make("node-child-free"),
            activeAttemptId: RunAttemptId.make("attempt-child-free"),
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        // Forked thread sharing rootThreadId with ownerThreadId, but relationshipToParent = "fork"
        {
          id: EventId.make("event:fork:thread"),
          type: "thread.created",
          threadId: forkThreadId,
          occurredAt: now,
          payload: {
            id: forkThreadId,
            projectId,
            title: "Forked thread",
            providerInstanceId: claude,
            modelSelection: ownerModel,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
            activeProviderThreadId: null,
            lineage: {
              rootThreadId: ownerThreadId,
              parentThreadId: ownerThreadId,
              relationshipToParent: "fork",
            },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
      ],
    });
  }).pipe(Effect.provide(services));

  const resolveApproval = (
    request: OrchestrationV2RuntimeRequest,
    decision: "accept" | "acceptForSession" | "acceptAlways" | "decline",
  ) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const resolvedAt = yield* DateTime.now;
      yield* sink.write({
        commandId: CommandId.make(`command:resolve:${request.id}:${decision}`),
        events: [
          {
            id: EventId.make(`event:resolve:${request.id}:${decision}`),
            type: "runtime-request.updated",
            threadId: ownerThreadId,
            runId: ownerRunId,
            nodeId: request.nodeId,
            providerInstanceId: claude,
            occurredAt: resolvedAt,
            payload: { ...request, status: "resolved", resolvedAt, decision },
          },
        ],
      });
    }).pipe(Effect.provide(services));

  const recordChildSpend = (turnSuffix: string, usd: number) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const at = yield* DateTime.now;
      const event: OrchestrationV2DomainEvent = {
        id: EventId.make(`event:child:spend:${turnSuffix}`),
        type: "provider-turn.updated",
        threadId: childThreadId,
        runId: RunId.make("run-child-paid"),
        nodeId: NodeId.make("node-child-paid"),
        providerInstanceId: pi,
        occurredAt: at,
        payload: {
          id: ProviderTurnId.make(`pturn-child-${turnSuffix}`),
          providerThreadId: ProviderThreadId.make("pthread-child-paid"),
          nodeId: NodeId.make("node-child-paid"),
          runAttemptId: RunAttemptId.make("attempt-child-paid"),
          nativeTurnRef: null,
          ordinal: Number(turnSuffix),
          status: "running",
          startedAt: at,
          completedAt: null,
          model: "openrouter/deepseek/deepseek-v4.1-flash",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "partial",
            inputTokens: 1000,
            outputTokens: 500,
            hasSubagents: false,
            cost: { usd, source: "billed" },
          },
        },
      };
      yield* sink.write({ events: [event] });
      const paidSubagents = yield* PaidSubagents.PaidSubagents;
      yield* paidSubagents.handleEvent(event);
    }).pipe(Effect.provide(services));

  return {
    services,
    pendingQueue,
    stoppedThreads,
    resolveApproval,
    recordChildSpend,
  };
});

it.live(
  "skips subscription and :free models, and collapses 10 parallel paid launches into one card",
  () =>
    Effect.gen(function* () {
      const harness = yield* setupHarness;
      const paid = yield* PaidSubagents.PaidSubagents.pipe(Effect.provide(harness.services));

      // Subscription and free OpenRouter targets pass immediately with no card.
      yield* paid.gate({
        callerThreadId: ownerThreadId,
        target: { driver: "claudeAgent", model: "claude-opus-5-6" },
      });
      yield* paid.gate({
        callerThreadId: ownerThreadId,
        target: { driver: "pi", model: "openrouter/deepseek/deepseek-r1:free" },
      });
      yield* paid.gate({
        callerThreadId: ownerThreadId,
        target: { driver: "pi", model: "openrouter/openrouter/free" },
      });

      // With zero approved grants, pre-existing child spend does NOT auto-stop anything.
      yield* harness.recordChildSpend("1", 0.05);
      assert.strictEqual(harness.stoppedThreads.length, 0);

      // Ten parallel paid launches share one card with "Allow up to $2 in this thread" as primary button.
      const fibers = yield* Effect.forEach(
        Array.from({ length: 10 }, (_, index) => index),
        (index) =>
          paid
            .gate({
              callerThreadId: ownerThreadId,
              target: { driver: "pi", model: "openrouter/deepseek/deepseek-v4.1-flash" },
              title: `Worker ${index + 1}`,
            })
            .pipe(Effect.forkChild),
      );

      const card = yield* Queue.take(harness.pendingQueue);
      assert.isTrue(card.id.startsWith("runtime-request:paid:agents:"));
      assert.strictEqual(card.nativeRequestRef, null);

      const projections = yield* ProjectionStore.ProjectionStoreV2.pipe(
        Effect.provide(harness.services),
      );
      const pendingProjection = yield* projections.getThreadProjection(ownerThreadId);
      const pendingItem = pendingProjection.turnItems.find(
        (item) => item.type === "approval_request" && item.requestId === card.id,
      );
      assert.strictEqual(pendingItem?.type, "approval_request");
      if (pendingItem?.type === "approval_request") {
        assert.strictEqual(pendingItem.heading, "Paid sub-agents");
        assert.include(pendingItem.prompt ?? "", "DeepSeek V4.1 Flash");
      }

      yield* harness.resolveApproval(card, "accept");
      yield* Effect.forEach(fibers, Fiber.join, { discard: true });

      // Only one card was ever created across all 10 parallel calls.
      assert.strictEqual(yield* Queue.size(harness.pendingQueue), 0);

      // Nested child can launch within the owner's budget without asking again.
      yield* paid.gate({
        callerThreadId: childThreadId,
        target: { driver: "pi", model: "openrouter/deepseek/deepseek-v4.1-flash" },
      });

      // Spending $1.50 stays under cap ($2.05): no child is stopped.
      yield* harness.recordChildSpend("2", 1.5);
      assert.strictEqual(harness.stoppedThreads.length, 0);

      // Overshooting to $5.05 stops ONLY the running paid child, with a run-scoped commandId and no $ amount in reason.
      yield* harness.recordChildSpend("3", 3.5);
      assert.deepEqual(
        harness.stoppedThreads.map((entry) => entry.threadId),
        [childThreadId],
      );
      assert.include(harness.stoppedThreads[0]!.commandId, "run-child-paid");
      assert.notInclude(harness.stoppedThreads[0]!.reason, "$");

      // Nested child is refused when out of budget instead of popping a card on the child thread.
      const nestedResult = yield* paid
        .gate({
          callerThreadId: childThreadId,
          target: { driver: "pi", model: "openrouter/deepseek/deepseek-v4.1-flash" },
        })
        .pipe(Effect.result);
      assert.strictEqual(nestedResult._tag, "Failure");
      if (nestedResult._tag === "Failure") {
        assert.include(nestedResult.failure, "Return your findings to the main thread");
      }

      // Approving a second grant with acceptForSession (+$5) after a $5.05 overshoot raises the cap to $10.05!
      const secondFiber = yield* paid
        .gate({
          callerThreadId: ownerThreadId,
          target: { driver: "pi", model: "openrouter/deepseek/deepseek-v4.1-flash" },
        })
        .pipe(Effect.forkChild);
      const secondCard = yield* Queue.take(harness.pendingQueue);
      assert.notStrictEqual(secondCard.id, card.id);
      yield* harness.resolveApproval(secondCard, "acceptForSession");
      yield* Fiber.join(secondFiber);

      const afterSecond = yield* projections.getPaidSubagentBudgetState(ownerThreadId);
      assert.strictEqual(afterSecond.approvedGrants, 2);
      assert.isAbove(afterSecond.approvedCapUsd, afterSecond.spentUsd + 4.99);

      // Next paid call passes immediately under the new $10.05 cap without asking again.
      yield* paid.gate({
        callerThreadId: ownerThreadId,
        target: { driver: "pi", model: "openrouter/deepseek/deepseek-v4.1-flash" },
      });

      // Forked thread has its own independent budget (0 approved grants, not owner's grants).
      const forkBudget = yield* projections.getPaidSubagentBudgetState(forkThreadId);
      assert.strictEqual(forkBudget.approvedGrants, 0);
      assert.strictEqual(forkBudget.approvedCapUsd, 0);
      assert.strictEqual(forkBudget.spentUsd, 0);

      // Standing auto-approve budget lets the forked thread launch with zero approval cards.
      const settings = yield* ServerSettings.ServerSettingsService.pipe(
        Effect.provide(harness.services),
      );
      yield* settings.updateSettings({ paidSubagentAutoApproveUsd: 2 });
      yield* paid.gate({
        callerThreadId: forkThreadId,
        target: { driver: "pi", model: "openrouter/deepseek/deepseek-v4.1-flash" },
      });
      assert.strictEqual(yield* Queue.size(harness.pendingQueue), 0);
    }).pipe(Effect.scoped),
);
