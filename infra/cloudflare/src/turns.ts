import { directory, linked, threadInput, signatureOf, isPost, sameThread } from "./threads.ts";
import { threadShares } from "./resources.ts";
import { proposalEvents } from "./proposal.ts";
import {
  childEvents,
  childTask,
  cloud,
  cloudCodex,
  cloudNeon,
  type Delegation,
} from "./targets.ts";
import type { DurableObjectStorage } from "@cloudflare/workers-types";
import {
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  NodeId,
  CommandId,
  EventId,
  MessageId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  isListedThreadLineage,
  type OrchestrationV2AppThread,
  type OrchestrationV2Command,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2UserMessageInputIntent,
  type ThreadGroup,
  withMessageSenderNote,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as SqlClient from "effect/sql/SqlClient";
import { Contracts } from "nanocode-ts";
import { openProject, threadObject, type Progress, type Answer, type Job } from "./project.ts";
import type { Row } from "./timeline.ts";
import type { Env } from "./worker.ts";
import { EventSinkV2 } from "../../../apps/server/src/orchestration-v2/EventSink.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import { modelSelectionsEqual } from "../../../packages/shared/src/model.ts";

import { readSettings } from "./browser.ts";
import { makeSchedule, supported } from "./schedule.ts";
import type { FeedbackStore } from "./feedback.ts";
import type { Fleet } from "./fleet.ts";
import { generateThreadTitle, shouldGenerateTitle } from "./title.ts";

type Dispatch = Extract<OrchestrationV2Command, { type: "message.dispatch" }>;
type InterruptCmd = Extract<OrchestrationV2Command, { type: "run.interrupt" | "thread.stop" }>;
type QueueCmd = Extract<
  OrchestrationV2Command,
  {
    type:
      | "queue.resume"
      | "queued-run.start"
      | "queued-run.cancel"
      | "queued-run.edit"
      | "queued-message.promote-to-steer";
  }
>;
type ThreadCreated = Extract<OrchestrationV2DomainEvent, { type: "thread.created" }>;
const uuid = SecureRandom.uuidV4Unsafe;

const CLOUD_CAPABILITIES: OrchestrationV2ProviderCapabilities = {
  sessions: {
    supportsMultipleProviderThreadsPerSession: false,
    supportsModelSwitchInSession: true,
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: false,
    pendingRequestsSurviveRestart: true,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: true,
    canRollbackThread: false,
    canForkThread: true,
    canForkFromTurn: false,
    canForkFromSubagentThread: false,
    exposesNativeThreadId: false,
  },
  turns: {
    exposesNativeTurnId: false,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsActiveSteering: true,
    supportsSteeringByInterruptRestart: false,
    supportsQueuedMessages: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: true,
    streamsPlanText: false,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: true,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: true,
  },
  approvals: {
    supportsCommandApproval: false,
    supportsFileReadApproval: false,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: false,
    approvalsHaveNativeRequestIds: false,
    approvalCallbacksAreLiveOnly: false,
    approvalsCanOriginateFromSubagents: true,
  },
  planning: {
    emitsPlanUpdated: false,
    emitsTodoList: false,
    emitsProposedPlan: false,
    supportsStructuredQuestions: false,
    planDeltasHaveItemIds: false,
  },
  subagents: {
    supportsSubagents: true,
    exposesSubagentThreadIds: true,
    emitsSubagentLifecycle: true,
    canWaitForSubagents: true,
    canCloseSubagents: true,
    canForkSubagentThread: false,
  },
  context: {
    acceptsSystemContext: false,
    acceptsDeveloperContext: false,
    acceptsSyntheticUserContext: false,
    canGenerateSummaries: false,
    canConsumeHandoffSummaries: false,
    supportsDeltaHandoff: false,
    supportsFullThreadHandoff: false,
    maxRecommendedHandoffChars: null,
  },
  checkpointing: {
    appCanCheckpointFilesystem: false,
    supportsNestedCheckpointScopes: false,
    providerCanRollbackConversation: false,
    providerRollbackReturnsSnapshot: false,
    providerCanReadConversationSnapshot: false,
  },
  identity: {
    nativeThreadIds: "none",
    nativeTurnIds: "none",
    nativeItemIds: "none",
    nativeRequestIds: "none",
  },
  runtimePolicy: { enforcement: "client-boundary" },
};

const groupName = (title: string) => {
  const clean = title.replace(/[\p{Cc}\s]+/gu, " ").trim();
  let out = "";
  for (const { segment } of new Intl.Segmenter(undefined, { granularity: "grapheme" }).segment(
    clean,
  )) {
    if (out.length + segment.length > 80) break;
    out += segment;
  }
  return out.trim() || "Thread group";
};

export const threadCreated = (
  cmd: Pick<
    Extract<OrchestrationV2Command, { type: "thread.create" }>,
    | "threadId"
    | "projectId"
    | "title"
    | "titleRenamed"
    | "modelSelection"
    | "runtimeMode"
    | "interactionMode"
    | "branch"
    | "createdBy"
    | "creationSource"
    | "group"
  >,
  now: DateTime.Utc,
): ThreadCreated => ({
  id: EventId.make(uuid()),
  type: "thread.created",
  threadId: cmd.threadId,
  occurredAt: now,
  payload: {
    id: cmd.threadId,
    projectId: cmd.projectId,
    title: cmd.title,
    ...(cmd.titleRenamed === undefined ? {} : { titleRenamed: cmd.titleRenamed }),
    createdBy: cmd.createdBy,
    creationSource: cmd.creationSource,
    providerInstanceId: cmd.modelSelection.instanceId,
    modelSelection: cmd.modelSelection,
    runtimeMode: cmd.runtimeMode,
    interactionMode: cmd.interactionMode,
    branch: cmd.branch,
    worktreePath: null,
    ...(cmd.group === undefined ? {} : { group: cmd.group }),
    activeProviderThreadId: null,
    lineage: {
      rootThreadId: cmd.threadId,
      parentThreadId: null,
      relationshipToParent: null,
    },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
  },
});

// T3 clients let a started thread change provider only if its active provider thread
// matches the selected instance. Each thread has one, which follows the selection.
export const selectionEvents = (
  thread: ThreadCreated["payload"],
  selection: OrchestrationV2Run["modelSelection"],
  now: DateTime.Utc,
) => {
  const { id: threadId, createdAt } = thread;
  const { instanceId } = selection;
  const sessionId = ProviderSessionId.make(threadId + ":" + instanceId);
  const event = { threadId, occurredAt: now };
  return [
    {
      ...event,
      id: EventId.make(uuid()),
      type:
        thread.providerInstanceId === instanceId
          ? "thread.model-selection-updated"
          : "thread.provider-switched",
      payload: {
        ...thread,
        providerInstanceId: instanceId,
        modelSelection: selection,
        updatedAt: now,
      },
    },
    {
      ...event,
      id: EventId.make(uuid()),
      type: "provider-session.attached",
      payload: {
        id: sessionId,
        driver: ProviderDriverKind.make(instanceId),
        providerInstanceId: instanceId,
        status: "ready",
        cwd: "/workspace",
        model: selection.model,
        capabilities: CLOUD_CAPABILITIES,
        extensionStatuses: [],
        createdAt,
        updatedAt: now,
        lastError: null,
      },
    },
    {
      ...event,
      id: EventId.make(uuid()),
      type: "provider-thread.updated",
      payload: {
        id: ProviderThreadId.make(threadId),
        driver: ProviderDriverKind.make(instanceId),
        providerInstanceId: instanceId,
        providerSessionId: sessionId,
        appThreadId: threadId,
        ownerNodeId: null,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: null,
        lastRunOrdinal: null,
        handoffIds: [],
        forkedFrom: null,
        pendingBackgroundTasks: [],
        contextUsage: null,
        nativeMetadata: null,
        goal: null,
        createdAt,
        updatedAt: now,
      },
    },
  ] as const satisfies OrchestrationV2DomainEvent[];
};

function newRun(
  threadId: ThreadId,
  runId: RunId,
  userMessageId: MessageId,
  selection: OrchestrationV2Run["modelSelection"],
  now: DateTime.Utc,
  ordinal = 1,
  options?: {
    status?: "running" | "queued";
    queuePosition?: number;
    queueHeld?: boolean;
    explicitQueue?: true;
  },
): OrchestrationV2Run {
  const status = options?.status ?? "running";
  return {
    id: runId,
    threadId,
    ordinal,
    providerInstanceId: selection.instanceId,
    modelSelection: selection,
    providerThreadId: null,
    userMessageId,
    rootNodeId: NodeId.make(runId),
    activeAttemptId: status === "queued" ? null : RunAttemptId.make(runId),
    status,
    ...(options?.queuePosition === undefined ? {} : { queuePosition: options.queuePosition }),
    ...(options?.queueHeld === undefined ? {} : { queueHeld: options.queueHeld }),
    ...(options?.explicitQueue ? { explicitQueue: true as const } : {}),
    requestedAt: now,
    startedAt: status === "queued" ? null : now,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };
}

function providerEvents(
  run: OrchestrationV2Run,
  at: DateTime.Utc,
  status: "running" | "completed" | "failed" | "interrupted",
): OrchestrationV2DomainEvent[] {
  const { threadId } = run;
  const providerTurnId = ProviderTurnId.make(run.id);
  const providerThreadId = ProviderThreadId.make(threadId);
  const rootNodeId = NodeId.make(run.id);
  const runAttemptId = RunAttemptId.make(run.id);
  const timing = {
    startedAt: run.startedAt,
    completedAt: status === "running" ? null : at,
    status,
  };
  return [
    {
      id: EventId.make(uuid()),
      threadId,
      occurredAt: at,
      type: "run-attempt.updated",
      payload: {
        id: runAttemptId,
        runId: run.id,
        attemptOrdinal: 1,
        rootNodeId,
        providerInstanceId: run.providerInstanceId,
        providerThreadId,
        providerTurnId,
        reason: "initial",
        ...timing,
      },
    },
    {
      id: EventId.make(uuid()),
      threadId,
      occurredAt: at,
      type: "provider-turn.updated",
      payload: {
        id: providerTurnId,
        providerThreadId,
        runAttemptId,
        nodeId: rootNodeId,
        ordinal: run.ordinal,
        nativeTurnRef: null,
        model: run.modelSelection.model,
        ...timing,
      },
    },
  ];
}

async function expandMessagePrompt(text: string, context?: Dispatch["context"]): Promise<string> {
  if (
    !context?.records.length &&
    !text.includes("t3-context://") &&
    !text.includes("t3-citation://")
  )
    return text;
  const { projectComposerContextForProvider } =
    await import("../../../packages/shared/src/composerContextReferences.ts");
  return projectComposerContextForProvider({ text, records: context?.records ?? [] });
}

function messageEvents(
  run: OrchestrationV2Run,
  text: string,
  at: DateTime.Utc,
  input?: Pick<
    Dispatch,
    "messageId" | "createdBy" | "creationSource" | "scheduledTaskId" | "senderThreadId" | "context"
  > &
    Partial<Pick<Dispatch, "attachments">>,
  reply: {
    messageId?: MessageId;
    startedAt?: DateTime.Utc | null;
    phase?: Extract<OrchestrationV2TurnItem, { type: "assistant_message" }>["phase"];
    status?: OrchestrationV2TurnItem["status"];
    inputIntent?: OrchestrationV2UserMessageInputIntent;
  } = {},
): OrchestrationV2DomainEvent[] {
  const { threadId, id: runId } = run;
  const messageId = input?.messageId ?? reply.messageId ?? MessageId.make("answer:" + runId);
  const { phase, status = "completed", inputIntent = "turn_start" } = reply;
  const startedAt = reply.startedAt ?? at;
  const streaming = status === "running";
  const author = input
    ? {
        createdBy: input.createdBy,
        creationSource: input.creationSource,
        ...(input.senderThreadId ? { senderThreadId: input.senderThreadId } : {}),
        ...(input.scheduledTaskId ? { scheduledTaskId: input.scheduledTaskId } : {}),
      }
    : { createdBy: "agent" as const, creationSource: "provider" as const };
  const context = input?.context ? { context: input.context } : {};
  const message = { threadId, runId, nodeId: null, text, updatedAt: at };
  const event = { threadId, occurredAt: at };
  return [
    {
      ...event,
      id: EventId.make(uuid()),
      type: "message.updated",
      payload: {
        ...message,
        ...author,
        ...context,
        id: messageId,
        role: input ? "user" : "assistant",
        attachments: input?.attachments ?? [],
        streaming,
        createdAt: startedAt,
      },
    },
    {
      ...event,
      id: EventId.make(uuid()),
      type: "turn-item.updated",
      payload: {
        ...message,
        id: TurnItemId.make("item:" + messageId),
        messageId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 0, // T3 assigns the position when the event is committed.
        status,
        title: null,
        startedAt,
        completedAt: streaming ? null : at,
        ...(input
          ? {
              type: "user_message" as const,
              inputIntent,
              attachments: input.attachments ?? [],
              ...author,
              ...context,
            }
          : { type: "assistant_message" as const, streaming, ...(phase ? { phase } : {}) }),
      },
    },
  ];
}

function closeOpenItems(
  turnItems: readonly OrchestrationV2TurnItem[],
  run: OrchestrationV2Run,
  now: DateTime.Utc,
  skipId?: TurnItemId,
): OrchestrationV2DomainEvent[] {
  return turnItems.flatMap((item): OrchestrationV2DomainEvent[] => {
    if (item.status !== "running" || item.id === skipId) return [];
    if (item.type === "assistant_message")
      return messageEvents(run, item.text, now, undefined, { ...item, status: "interrupted" });
    if (
      item.type !== "reasoning" &&
      item.type !== "command_execution" &&
      item.type !== "dynamic_tool"
    )
      return [];
    return [
      {
        id: EventId.make(uuid()),
        type: "turn-item.updated",
        threadId: run.threadId,
        occurredAt: now,
        payload: {
          ...item,
          ...(item.type === "reasoning" ? { streaming: false } : {}),
          status: "interrupted",
          completedAt: now,
          updatedAt: now,
        },
      },
    ];
  });
}

function rowEvents(
  run: OrchestrationV2Run,
  row: Row,
  now: DateTime.Utc,
): OrchestrationV2DomainEvent[] {
  const { status } = row;
  const id = run.id + ":" + row.id;
  const startedAt = DateTime.makeUnsafe(row.started);
  if (row.type === "text")
    return messageEvents(run, row.text, now, undefined, {
      messageId: MessageId.make(id),
      startedAt,
      phase: row.phase,
      status,
    });
  const base = {
    id: TurnItemId.make(id),
    runId: run.id,
    threadId: run.threadId,
    nodeId: null,
    providerThreadId: ProviderThreadId.make(run.threadId),
    providerTurnId: ProviderTurnId.make(run.id),
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 0,
    title: null,
    status,
    startedAt,
    completedAt: row.ended === undefined ? null : DateTime.makeUnsafe(row.ended),
    updatedAt: now,
  };
  const output =
    row.type === "reasoning" || row.type === "subagent" || row.output === undefined
      ? {}
      : { output: row.output };
  const payload: OrchestrationV2TurnItem =
    row.type === "reasoning"
      ? { ...base, type: "reasoning", text: row.text, streaming: status === "running" }
      : row.type === "subagent"
        ? {
            ...base,
            type: "subagent",
            subagentId: NodeId.make(id),
            origin: "provider_native",
            driver: ProviderDriverKind.make(run.modelSelection.instanceId),
            providerInstanceId: run.modelSelection.instanceId,
            childThreadId: null,
            title: row.title || null,
            prompt: row.prompt,
            result: row.result ?? null,
          }
        : row.type === "command"
          ? {
              ...base,
              ...output,
              type: "command_execution",
              title: row.title || null,
              input: row.input,
              ...(row.exit === undefined ? {} : { exitCode: row.exit }),
            }
          : {
              ...base,
              ...output,
              type: "dynamic_tool",
              toolName: row.name,
              title: row.title || null,
              input: row.name === "js" ? { code: row.input } : { input: row.input },
            };
  const events: OrchestrationV2DomainEvent[] = [
    {
      id: EventId.make(uuid()),
      type: "turn-item.updated",
      threadId: run.threadId,
      occurredAt: now,
      payload,
    },
  ];
  return events;
}

const make = Effect.fn("Turns.make")(function* (
  storage: DurableObjectStorage,
  env: Env,
  instances: readonly string[],
  kick?: () => void,
  scheduleTitle?: (threadId: ThreadId, message: string, force?: boolean) => void,
  feedback?: FeedbackStore,
  fleet?: Fleet,
) {
  const sink = yield* EventSinkV2;
  const claimAttachments = (attachments: Dispatch["attachments"]) => {
    for (const file of attachments) storage.kv.delete("pending-upload:" + file.id);
  };
  const projections = yield* ProjectionStoreV2;
  const db = yield* SqlClient.SqlClient;
  const revision = yield* SubscriptionRef.make(0);
  const details = yield* SubscriptionRef.make<{ threadId: ThreadId } | null>(null);
  const changed = SubscriptionRef.update(revision, (n) => n + 1);
  const serial = (yield* Semaphore.make(1)).withPermit;
  const open = (id: string) => openProject(storage, env, id);
  const objectName = (id: string) => storage.kv.get<string>("thread-object:" + id);
  const objectOf = (id: string) => threadObject(env, id, objectName(id));
  // Hands a new thread the object made ahead for it, and makes the next one.
  const takeSpare = (id: string) => {
    const spare = storage.kv.get<string>("spare-object");
    if (spare) storage.kv.put("thread-object:" + id, spare);
    storage.kv.delete("spare-object");
    const next = "spare:" + uuid();
    void threadObject(env, id, next)
      .create()
      .then(() => storage.kv.put("spare-object", next))
      .catch(() => {});
  };
  // The T3 log owns ordering. Only one active turn per thread. Project merges check touched files.
  const running = () =>
    storage.sql
      .exec<{ thread_id: string; run_id: string; project_id: string }>(
        "SELECT r.thread_id,r.run_id,t.project_id FROM orchestration_v2_projection_runs r JOIN orchestration_v2_projection_threads t USING(thread_id) WHERE r.status='running' AND json_extract(t.payload_json,'$.lineage.relationshipToParent') IS NOT 'subagent'",
      )
      .toArray();
  const cloudTargetFor = (model: string) =>
    model === cloudCodex.modelSelection.model && instances.includes("codex")
      ? cloudCodex
      : (model === cloud.modelSelection.model ||
            model === "claude-sonnet-5-6" ||
            model === "claude-opus-5-5") &&
          instances.includes(cloud.modelSelection.instanceId)
        ? { ...cloud, modelSelection: { ...cloud.modelSelection, model } }
        : model === cloudNeon.modelSelection.model && instances.includes("antigravity")
          ? cloudNeon
          : undefined;
  const active = (id: string) => running().some((row) => row.project_id === id);
  const activeThread = (id: ThreadId) => running().some((row) => row.thread_id === id);
  const pending = () => running().filter((row) => !storage.kv.get("dispatched:" + row.run_id));
  const promoteQueuedEvents = Effect.fn("Turns.promoteQueued")(function* (
    threadId: ThreadId,
    now: DateTime.Utc,
    options: { unhold?: boolean; runId?: RunId; ignoreRunId?: RunId } = {},
  ) {
    const thread = yield* projections.findThread(threadId);
    if (!thread) return [] as OrchestrationV2DomainEvent[];
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
    if (runs.some((r) => r.status === "running" && r.id !== options.ignoreRunId))
      return [] as OrchestrationV2DomainEvent[];
    const queued = runs
      .filter((r) => r.status === "queued")
      .toSorted((a, b) => (a.queuePosition ?? a.ordinal) - (b.queuePosition ?? b.ordinal));
    if (!queued.length) return [] as OrchestrationV2DomainEvent[];
    const target = options.runId ? queued.find((r) => r.id === options.runId) : queued[0];
    if (!target || (target.queueHeld && !options.unhold)) return [] as OrchestrationV2DomainEvent[];
    const events: OrchestrationV2DomainEvent[] = [];
    if (options.unhold) {
      for (const q of queued) {
        if (q.id !== target.id && q.queueHeld)
          events.push({
            id: EventId.make(uuid()),
            threadId,
            occurredAt: now,
            type: "run.updated",
            payload: { ...q, queueHeld: false },
          });
      }
    }
    if (
      !thread.activeProviderThreadId ||
      !modelSelectionsEqual(thread.modelSelection, target.modelSelection)
    )
      events.push(...selectionEvents(thread, target.modelSelection, now));
    events.push({
      id: EventId.make(uuid()),
      threadId,
      occurredAt: now,
      type: "run.updated",
      payload: {
        ...target,
        status: "running",
        startedAt: now,
        activeAttemptId: RunAttemptId.make(target.id),
        queuePosition: null,
        queueHeld: false,
      },
    });
    // Arm crash-recovery fallback; callers invoke kick() right after committing events.
    yield* Effect.promise(() => storage.setAlarm(DateTime.toEpochMillis(now) + (kick ? 5_000 : 0)));
    return events;
  });
  const dispatch = Effect.fn("Turns.dispatch")(function* (
    cmd: Dispatch,
    creation?: ThreadCreated,
    internal = false,
  ) {
    if (!instances.length) return yield* Effect.fail("No model connection configured.");
    if (
      (cmd.dispatchMode.type !== "start_immediately" &&
        cmd.dispatchMode.type !== "queue_after_active" &&
        cmd.dispatchMode.type !== "steer_active") ||
      (!cmd.text.trim() && !cmd.attachments.length) ||
      (!internal && (cmd.createdBy !== "user" || cmd.senderThreadId)) ||
      cmd.outputSchema ||
      cmd.guestMessageId ||
      cmd.notification ||
      cmd.sourcePlanRef
    )
      return yield* Effect.fail("Unsupported message options.");
    const { threadId, commandId } = cmd;
    const thread = creation?.payload ?? (yield* projections.findThread(threadId));
    if (!thread) return yield* Effect.fail("Unknown thread.");
    if (thread.lineage.relationshipToParent === "subagent")
      return yield* Effect.fail("Send follow-ups to the parent thread.");
    if (!internal) yield* forgetRestart(threadId);
    const selection = cmd.modelSelection ?? thread.modelSelection;
    if (!supported(instances, { ...thread, modelSelection: selection }))
      return yield* Effect.fail("Select an available model in full-access, default mode.");
    if (
      storage.sql
        .exec(
          "SELECT 1 FROM orchestration_v2_projection_messages WHERE message_id = ?",
          cmd.messageId,
        )
        .toArray().length
    )
      return yield* Effect.fail("Message ID already used.");
    const now = yield* DateTime.now;
    const { runs } = creation
      ? { runs: [] as OrchestrationV2Run[] }
      : yield* projections.getThreadRecords(threadId, ["runs"]);
    const activeRun = runs.findLast((r) => r.status === "running");
    if (
      activeRun &&
      cmd.dispatchMode.type === "start_immediately" &&
      !cmd.deliveryIntent &&
      !cmd.explicitQueue
    )
      return yield* Effect.fail("This thread already has an active turn.");
    const wantsSteer =
      cmd.dispatchMode.type === "steer_active" ||
      (cmd.deliveryIntent === "steer" && !cmd.explicitQueue && Boolean(activeRun));
    if (
      wantsSteer &&
      activeRun &&
      (cmd.dispatchMode.type !== "steer_active" || cmd.dispatchMode.targetRunId === activeRun.id)
    ) {
      const { receipt } = yield* sink.commitCommand({
        threadId,
        commandId,
        commandType: cmd.type,
        acceptedAt: now,
        effects: [],
        events: messageEvents(activeRun, cmd.text, now, cmd, { inputIntent: "steer" }),
      });
      claimAttachments(cmd.attachments);
      const steerText = yield* Effect.promise(() => expandMessagePrompt(cmd.text, cmd.context));
      yield* Effect.promise(() =>
        objectOf(threadId).steer(activeRun.id, cmd.messageId, steerText),
      ).pipe(Effect.ignore);
      yield* changed;
      return { sequence: receipt.resultSequence };
    }
    const queueBehind = Boolean(activeRun);
    const queuedRuns = runs.filter((r) => r.status === "queued");
    const runId = RunId.make(uuid());
    const run = newRun(
      threadId,
      runId,
      cmd.messageId,
      selection,
      now,
      creation ? 1 : (yield* projections.getRunCount(threadId)) + 1,
      queueBehind
        ? {
            status: "queued",
            queuePosition: queuedRuns.length + 1,
            queueHeld: false,
            ...(cmd.explicitQueue ? { explicitQueue: true as const } : {}),
          }
        : undefined,
    );
    const unholdEvents: OrchestrationV2DomainEvent[] =
      cmd.createdBy === "user" && !cmd.scheduledTaskId
        ? queuedRuns
            .filter((q) => q.queueHeld)
            .map((q) => ({
              id: EventId.make(uuid()),
              threadId,
              occurredAt: now,
              type: "run.updated" as const,
              payload: { ...q, queueHeld: false },
            }))
        : [];
    const selected =
      queueBehind ||
      (thread.activeProviderThreadId && modelSelectionsEqual(thread.modelSelection, selection))
        ? []
        : selectionEvents(thread, selection, now);
    const opening: OrchestrationV2DomainEvent[] = [
      ...(creation ? [creation] : []),
      ...unholdEvents,
      ...selected,
    ];
    if (!queueBehind && thread.settledOverride !== null)
      opening.push({
        id: EventId.make(uuid()),
        threadId,
        occurredAt: now,
        type: "thread.unsettled",
        payload: {
          ...(selected[0]?.payload ?? thread),
          activeProviderThreadId: ProviderThreadId.make(threadId),
          settledOverride: null,
          settledAt: null,
          unsettledAt: thread.settledOverride === "active" ? (thread.unsettledAt ?? null) : now,
          updatedAt: now,
        },
      });
    // Arm crash-recovery fallback before accepting work; kick() launches immediately after commit.
    if (!queueBehind)
      yield* Effect.promise(() =>
        storage.setAlarm(DateTime.toEpochMillis(now) + (kick ? 5_000 : 0)),
      );
    const { receipt } = yield* sink.commitCommand({
      threadId,
      commandId,
      commandType: creation ? "thread.create" : cmd.type,
      acceptedAt: now,
      effects: [],
      events: [
        ...opening,
        {
          id: EventId.make(uuid()),
          threadId,
          occurredAt: now,
          type: "run.created",
          payload: run,
        },
        ...messageEvents(run, cmd.text, now, cmd, {
          inputIntent: queueBehind ? "queued_turn" : "turn_start",
        }),
      ],
    });
    claimAttachments(cmd.attachments);
    if (cmd.freshContext) storage.kv.put("fresh:" + runId, true);
    yield* changed;
    if (
      runs.length === 0 &&
      cmd.createdBy === "user" &&
      cmd.text.trim() &&
      shouldGenerateTitle(thread.title, cmd.text, thread.titleRenamed)
    )
      scheduleTitle?.(threadId, cmd.text, false);
    if (!queueBehind) kick?.();
    return { sequence: receipt.resultSequence };
  });
  const interrupt = Effect.fn("Turns.interrupt")(function* (cmd: InterruptCmd) {
    const { threadId, commandId } = cmd;
    const thread = yield* projections.findThread(threadId);
    if (!thread) return yield* Effect.fail("Unknown thread.");
    yield* forgetRestart(threadId);
    const now = yield* DateTime.now;
    const { runs, turnItems, subagents } = yield* projections.getThreadRecords(threadId, [
      "runs",
      "turnItems",
      "subagents",
    ]);
    const target =
      cmd.type === "run.interrupt"
        ? runs.find((r) => r.id === cmd.runId && r.status === "running")
        : runs.findLast((r) => r.status === "running");
    const hold = cmd.type === "thread.stop" || cmd.holdQueue === true;
    const events: OrchestrationV2DomainEvent[] = [];
    if (hold) {
      for (const q of runs) {
        if (q.status === "queued" && !q.queueHeld)
          events.push({
            id: EventId.make(uuid()),
            threadId,
            occurredAt: now,
            type: "run.updated",
            payload: { ...q, queueHeld: true },
          });
      }
    }
    if (target) {
      const items = turnItems.filter((i) => i.runId === target.id);
      events.push(
        ...providerEvents(target, now, "interrupted"),
        ...closeOpenItems(items, target, now),
        {
          id: EventId.make(uuid()),
          threadId,
          occurredAt: now,
          type: "run.updated",
          payload: { ...target, status: "interrupted", completedAt: now },
        },
      );
      if (!hold)
        events.push(...(yield* promoteQueuedEvents(threadId, now, { ignoreRunId: target.id })));
    }
    const { receipt } = yield* sink.commitCommand({
      threadId,
      commandId,
      commandType: cmd.type,
      acceptedAt: now,
      effects: [],
      events,
    });
    if (target) {
      storage.kv.delete("dispatched:" + target.id);
      storage.kv.delete("launchSeq:" + target.id);
      for (const [key] of storage.kv.list({ prefix: "outgoing:" + target.id + ":" }))
        storage.kv.delete(key);
      yield* Effect.promise(() =>
        Promise.allSettled([
          objectOf(threadId).cancel(target.id),
          env.PROJECT.getByName(thread.projectId).release(target.id),
        ]),
      );
      const message = yield* projections.getRunMessage(threadId, target.id);
      if (message?.scheduledTaskId) {
        schedule.finish(message.scheduledTaskId, "Stopped.");
        yield* schedule.arm;
      }
    }
    if (cmd.type === "thread.stop" && cmd.stopDelegatedTasks !== false) {
      for (const task of subagents) {
        if (!task.completedAt) yield* stop(task).pipe(Effect.ignore);
      }
    }
    const promoted = events.some((e) => e.type === "run.updated" && e.payload.status === "running");
    yield* changed;
    if (promoted) kick?.();
    return { sequence: receipt.resultSequence };
  });
  const queueControl = Effect.fn("Turns.queueControl")(function* (cmd: QueueCmd) {
    const { threadId, commandId } = cmd;
    const thread = yield* projections.findThread(threadId);
    if (!thread) return yield* Effect.fail("Unknown thread.");
    const now = yield* DateTime.now;
    const { runs, messages } = yield* projections.getThreadRecords(threadId, ["runs", "messages"]);
    const events: OrchestrationV2DomainEvent[] = [];
    let steerTarget: { runId: RunId; messageId: MessageId; text: string } | undefined;
    if (cmd.type === "queue.resume" || cmd.type === "queued-run.start") {
      events.push(
        ...(yield* promoteQueuedEvents(threadId, now, {
          unhold: true,
          ...(cmd.type === "queued-run.start" ? { runId: cmd.runId } : {}),
        })),
      );
    } else if (cmd.type === "queued-run.cancel") {
      const target = runs.find((r) => r.id === cmd.runId && r.status === "queued");
      if (!target) return yield* Effect.fail("Queued message is no longer pending.");
      events.push({
        id: EventId.make(uuid()),
        threadId,
        occurredAt: now,
        type: "run.updated",
        payload: { ...target, status: "cancelled", completedAt: now },
      });
    } else if (cmd.type === "queued-run.edit") {
      const target = runs.find((r) => r.id === cmd.runId && r.status === "queued");
      const msg = target && messages.find((m) => m.id === target.userMessageId);
      if (!target || !msg) return yield* Effect.fail("Queued message is no longer pending.");
      const selection = cmd.modelSelection ?? target.modelSelection;
      if (!supported(instances, { ...thread, modelSelection: selection }))
        return yield* Effect.fail("Select an available model in full-access, default mode.");
      const editedContext = cmd.context ?? msg.context;
      const editedAttachments = cmd.attachments ?? msg.attachments;
      events.push(
        ...messageEvents(
          target,
          cmd.text,
          now,
          {
            messageId: msg.id,
            createdBy: msg.createdBy,
            creationSource: msg.creationSource,
            attachments: editedAttachments,
            ...(editedContext ? { context: editedContext } : {}),
          },
          { startedAt: msg.createdAt, inputIntent: "queued_turn" },
        ),
      );
      if (cmd.modelSelection)
        events.push({
          id: EventId.make(uuid()),
          threadId,
          occurredAt: now,
          type: "run.updated",
          payload: {
            ...target,
            modelSelection: selection,
            providerInstanceId: selection.instanceId,
          },
        });
    } else {
      const queued = runs.find((r) => r.id === cmd.queuedRunId && r.status === "queued");
      const msg = queued && messages.find((m) => m.id === queued.userMessageId);
      if (!queued || !msg) return yield* Effect.fail("Queued message is no longer pending.");
      const activeRun = runs.find((r) => r.id === cmd.targetRunId && r.status === "running");
      if (activeRun) {
        const steerId = MessageId.make(uuid());
        events.push(
          {
            id: EventId.make(uuid()),
            threadId,
            occurredAt: now,
            type: "run.updated",
            payload: { ...queued, status: "cancelled", completedAt: now },
          },
          ...messageEvents(
            activeRun,
            msg.text,
            now,
            {
              messageId: steerId,
              createdBy: msg.createdBy,
              creationSource: msg.creationSource,
              attachments: msg.attachments,
              ...(msg.context ? { context: msg.context } : {}),
            },
            { inputIntent: "promoted_queued_to_steer" },
          ),
        );
        steerTarget = {
          runId: activeRun.id,
          messageId: steerId,
          text: yield* Effect.promise(() => expandMessagePrompt(msg.text, msg.context)),
        };
      } else {
        events.push(
          ...(yield* promoteQueuedEvents(threadId, now, { unhold: true, runId: queued.id })),
        );
      }
    }
    const { receipt } = yield* sink.commitCommand({
      threadId,
      commandId,
      commandType: cmd.type,
      acceptedAt: now,
      effects: [],
      events,
    });
    if (cmd.type === "queued-run.edit" && cmd.attachments) claimAttachments(cmd.attachments);
    if (steerTarget)
      yield* Effect.promise(() =>
        objectOf(threadId).steer(steerTarget.runId, steerTarget.messageId, steerTarget.text),
      ).pipe(Effect.ignore);
    const promoted = events.some((e) => e.type === "run.updated" && e.payload.status === "running");
    yield* changed;
    if (promoted) kick?.();
    return { sequence: receipt.resultSequence };
  });
  const schedule = yield* makeSchedule(storage, instances, {
    active,
    activeThread,
    pending: () => pending().some((row) => !launching.has(row.run_id)),
    launching: () => launching.size > 0,
    changed,
    serial,
    runGate: (projectId, script) =>
      Effect.promise(async () => {
        const trimmed = script.trim();
        if (trimmed === "@board:fleet-feedback" && feedback) {
          const count = await feedback.readyCount();
          return { ok: count > 0, exitCode: count > 0 ? 0 : 1 };
        }
        const watched = /^@offline:([\w.-]+)$/.exec(trimmed);
        if (watched) {
          const output = (await fleet?.wentSilent(watched[1]!)) ?? "";
          return { ok: output !== "", exitCode: output ? 0 : 1, output };
        }
        const handGate = trimmed.match(/^@hand:([\w.-]+):([\s\S]+)$/);
        if (handGate && env.HANDS) {
          const [, handName, command] = handGate;
          return env.HANDS.getByName(handName!).runGate(command!.trim());
        }
        return (await open(projectId)).runGate(script);
      }),
    start: Effect.fn("Turns.startScheduled")(function* (
      task: ScheduledTask,
      promptOverride?: string,
    ) {
      const threadId = task.threadId ?? ThreadId.make(uuid());
      const author = { createdBy: task.createdBy, creationSource: task.creationSource };
      yield* dispatch(
        {
          ...author,
          type: "message.dispatch",
          threadId,
          scheduledTaskId: task.id,
          modelSelection: task.modelSelection,
          commandId: CommandId.make(uuid()),
          messageId: MessageId.make(uuid()),
          text: promptOverride ?? task.prompt,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
        },
        task.threadId
          ? undefined
          : threadCreated({ ...task, ...author, threadId, branch: null }, yield* DateTime.now),
        true,
      );
      if (task.threadMode === "fresh_session") {
        storage.kv.delete("session:" + threadId);
        storage.kv.delete("thread-session:" + threadId);
        storage.kv.delete("project-session:" + threadId);
      }
      return threadId;
    }),
  });
  const launching = new Set<string>();
  const prepareLaunch = Effect.fn("Turns.prepareLaunch")(function* (
    work: ReturnType<typeof running>[number],
  ) {
    const threadId = ThreadId.make(work.thread_id);
    const runId = RunId.make(work.run_id);
    if (launching.has(runId)) return null;
    const run = yield* projections.getRun(threadId, runId);
    const message = yield* projections.getRunMessage(threadId, runId);
    const thread = yield* projections.findThread(threadId);
    if (!run || !message || !thread) return yield* Effect.die("Missing turn records");
    if (storage.kv.get("fresh:" + runId)) {
      storage.kv.delete("fresh:" + runId);
      storage.kv.delete("session:" + threadId);
      storage.kv.delete("thread-session:" + threadId);
      storage.kv.delete("project-session:" + threadId);
    }
    const slot = "thread-session:" + threadId;
    const key = run.modelSelection.model;
    type Session = { id: string; key: string; since: number; handoff?: string };
    const current = storage.kv.get<Session>(slot);
    const legacy =
      storage.kv.get<{ since?: number }>("project-session:" + threadId) ??
      storage.kv.get<{ since?: number }>("session:" + threadId);
    const session: Session =
      current && (current.key === key || current.key.startsWith(key + "/"))
        ? current
        : {
            id: Contracts.sessionUuid(),
            key,
            since: current?.since ?? (legacy ? (legacy.since ?? 1) : run.ordinal),
            ...(current || legacy ? { handoff: runId } : {}),
          };
    storage.kv.put(slot, session);
    let prompt = withMessageSenderNote(
      message,
      yield* Effect.promise(() => expandMessagePrompt(message.text, message.context)),
    );
    const recentHistory = Effect.fn("Turns.recentHistory")(function* (
      sourceId: ThreadId,
      minOrdinal: number,
      includeRunningUser = false,
    ) {
      const projection = yield* projections.getThreadRecords(sourceId, ["runs", "messages"]);
      const completed = new Set(
        projection.runs
          .filter((r) => r.ordinal >= minOrdinal && r.status === "completed")
          .map((r) => r.id),
      );
      const runningIds = includeRunningUser
        ? new Set(projection.runs.filter((r) => r.status === "running").map((r) => r.id))
        : undefined;
      let history = "";
      for (const m of projection.messages.toReversed()) {
        if (!m.runId) continue;
        const ok =
          completed.has(m.runId) || (m.role === "user" && Boolean(runningIds?.has(m.runId)));
        if (!ok) continue;
        const body =
          m.role === "user"
            ? yield* Effect.promise(() => expandMessagePrompt(m.text, m.context))
            : m.text;
        const line = m.role + ": " + body + "\n";
        if (line.length + history.length > 32000) break;
        history = line + history;
      }
      return history;
    });
    if (
      run.ordinal === 1 &&
      thread.lineage.relationshipToParent === "fork" &&
      thread.lineage.parentThreadId
    ) {
      const parentHistory = yield* recentHistory(thread.lineage.parentThreadId, 1, true);
      if (parentHistory)
        prompt =
          (thread.lineage.sideChat
            ? "Parent thread conversation (side chat context — answer the user's question directly):\n" +
              parentHistory +
              "\nSide chat message:\n"
            : "Parent thread conversation (forked thread context):\n" +
              parentHistory +
              "\nCurrent message:\n") + prompt;
    } else if (session.handoff === runId) {
      const history = yield* recentHistory(threadId, session.since);
      if (history)
        prompt =
          "Recent conversation before a model switch (for context):\n" +
          history +
          "\nCurrent message:\n" +
          prompt;
    }
    const seqKey = "launchSeq:" + runId;
    let launchSeq = storage.kv.get<number>(seqKey);
    if (launchSeq === undefined) {
      launchSeq = (storage.kv.get<number>("threadLaunchSeq:" + threadId) ?? 0) + 1;
      storage.kv.put("threadLaunchSeq:" + threadId, launchSeq);
      storage.kv.put(seqKey, launchSeq);
    }
    if (launchSeq === 1 && run.ordinal === 1 && !objectName(threadId)) takeSpare(threadId);
    const object = objectName(threadId);
    launching.add(runId);
    return {
      projectId: thread.projectId,
      threadId,
      requestId: runId,
      ...(object ? { object } : {}),
      launchSeq,
      session: session.id,
      prompt,
      ...(message.attachments.length ? { attachments: message.attachments } : {}),
      fromAgent: message.createdBy === "agent",
      selection: run.modelSelection,
    } satisfies Job;
  });
  const alarm = Effect.gen(function* () {
    const { gated, jobs } = yield* serial(
      Effect.gen(function* () {
        const gated = yield* schedule.tick;
        const ready: Job[] = [];
        for (const work of pending()) {
          const job = yield* prepareLaunch(work);
          if (job) ready.push(job);
        }
        yield* schedule.arm;
        return { gated, jobs: ready };
      }),
    );
    // Try every job before failing the alarm, so one bad launch can't leave the rest reserved.
    const launches = yield* Effect.forEach(
      jobs,
      (job) =>
        Effect.promise(async () => {
          try {
            await open(job.projectId);
            await objectOf(job.threadId).start(job);
            storage.kv.put("dispatched:" + job.requestId, true);
          } finally {
            launching.delete(job.requestId);
          }
        }).pipe(Effect.exit),
      { concurrency: 4 },
    );
    // A slow gate must not hold up the launches above or other tasks.
    yield* Effect.all(gated, { concurrency: "unbounded", discard: true });
    yield* launches.find(Exit.isFailure) ?? Effect.void;
  });
  const progress = (id: string, requestId: string, update: Progress) =>
    serial(
      Effect.gen(function* () {
        const threadId = ThreadId.make(id);
        const runId = RunId.make(requestId);
        const run = yield* projections.getRun(threadId, runId);
        if (run?.status !== "running") return;
        const now = yield* DateTime.now;
        const events: OrchestrationV2DomainEvent[] =
          update.type === "ready"
            ? providerEvents(run, now, "running")
            : update.rows.flatMap((row) => rowEvents(run, row, now));
        yield* sink.write({ events });
        yield* SubscriptionRef.set(details, { threadId });
      }),
    );
  // A turn that failed continues by itself, at most twice in a row, as a scheduled message.
  const restarts = env.T3_ADMIN ? [60, 600] : [1, 1]; // seconds
  const restartId = (threadId: ThreadId) => ScheduledTaskId.make("restart:" + threadId);
  const forgetRestart = (threadId: ThreadId): Effect.Effect<unknown> =>
    Effect.suspend(() =>
      schedule.find(restartId(threadId))
        ? schedule.remove(restartId(threadId), true).pipe(Effect.ignore)
        : Effect.void,
    );
  const restart = Effect.fn("Turns.restart")(function* (
    thread: Pick<OrchestrationV2AppThread, "id" | "projectId" | "title" | "modelSelection">,
    reason: string,
    delay: number,
    now: DateTime.Utc,
  ) {
    // A watch can fail before the pending retry fires. Keep its original deadline.
    if (schedule.find(restartId(thread.id))?.nextRunAt) return;
    yield* schedule.upsert({
      id: restartId(thread.id),
      projectId: thread.projectId,
      threadId: thread.id,
      threadMode: "continue",
      title: `Continue ${thread.title}`.slice(0, 120),
      prompt: `The last turn failed before it finished: ${reason}\n\nCheck what already finished before you repeat a step, avoid what failed, and continue the work.`,
      enabled: true,
      schedule: { type: "once", runAt: DateTime.formatIso(DateTime.add(now, { seconds: delay })) },
      workspaceStrategy: { type: "root" },
      modelSelection: thread.modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      createdBy: "agent",
      creationSource: "server",
    });
  });
  const finish = (
    id: string,
    requestId: string,
    answer: Answer,
    extra: OrchestrationV2DomainEvent[] = [],
  ) =>
    serial(
      Effect.gen(function* () {
        const threadId = ThreadId.make(id);
        const runId = RunId.make(requestId);
        const run = yield* projections.getRun(threadId, runId);
        if (run?.status !== "running") return;
        const message = yield* projections.getRunMessage(threadId, runId);
        const now = yield* DateTime.now;
        const { turnItems } = yield* projections.getThreadRecords(threadId, ["turnItems"], {
          runIds: [runId],
        });
        // The answer usually finished streaming already. Complete that message instead of repeating it.
        const last = turnItems
          .filter((item) => item.type === "assistant_message")
          .toSorted((a, b) => b.ordinal - a.ordinal)[0];
        const streamed = answer.ok && last && answer.text.startsWith(last.text) ? last : undefined;
        const messageId = streamed?.messageId ?? MessageId.make("answer:" + runId);
        const thread = yield* projections.findThread(threadId);
        const restarting = schedule.find(restartId(threadId))?.runCount ?? 0;
        const failed =
          !answer.ok && !answer.conflict && thread?.lineage.relationshipToParent !== "subagent"
            ? thread
            : undefined;
        const billing =
          failed &&
          /credit balance is too low|insufficient_quota|billing_hard_limit_reached|insufficient credits/i.test(
            answer.text,
          );
        const delay = failed && !billing && restarts[restarting];
        const alerts: OrchestrationV2DomainEvent[] = [];
        if (billing) {
          const watches = schedule
            .list()
            .filter(
              (t) =>
                t.enabled &&
                t.threadId === threadId &&
                t.id.startsWith(`scheduled-task:watch:${threadId}:`),
            );
          for (const watch of watches) yield* schedule.setEnabled(watch.id, false);
          const notice =
            "Provider billing blocked this turn. Restore credit or switch models." +
            (watches.length ? " Re-enable paused watches after recovery." : "");
          alerts.push({
            id: EventId.make(uuid()),
            type: "turn-item.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("billing:" + runId),
              threadId,
              runId,
              nodeId: run.rootNodeId,
              providerThreadId: ProviderThreadId.make(threadId),
              providerTurnId: ProviderTurnId.make(runId),
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              type: "error",
              status: "failed",
              title: "Billing action required",
              failure: {
                class: "usage_limit",
                code: "billing_required",
                retryable: false,
                message: notice,
              },
            },
          });
        }
        const nextQueued = answer.ok
          ? yield* promoteQueuedEvents(threadId, now, { ignoreRunId: runId })
          : delay
            ? []
            : (yield* projections.getThreadRecords(threadId, ["runs"])).runs
                .filter((r) => r.status === "queued" && !r.queueHeld)
                .map((q): OrchestrationV2DomainEvent => ({
                  id: EventId.make(uuid()),
                  threadId,
                  occurredAt: now,
                  type: "run.updated",
                  payload: { ...q, queueHeld: true },
                }));
        yield* sink
          .write({
            moveTurnItemToEnd: TurnItemId.make("item:" + messageId),
            events: [
              ...extra,
              ...proposalEvents(
                {
                  id: NodeId.make(runId),
                  threadId,
                  runId,
                  updatedAt: now,
                  title: "Unmerged thread changes",
                },
                answer.conflict ?? [],
              ),
              ...providerEvents(run, now, answer.ok ? "completed" : "failed"),
              // A retried model call or a lost runner can leave rows open.
              ...closeOpenItems(turnItems, run, now, streamed?.id),
              ...alerts,
              ...messageEvents(run, answer.text, now, undefined, {
                messageId,
                ...(streamed ? { startedAt: streamed.startedAt } : {}),
                phase: "final_answer",
              }),
              {
                id: EventId.make(uuid()),
                threadId,
                occurredAt: now,
                type: "run.updated",
                payload: { ...run, status: answer.ok ? "completed" : "failed", completedAt: now },
              },
              ...nextQueued,
            ],
          })
          .pipe(
            Effect.andThen(
              Effect.sync(() => {
                storage.kv.delete("dispatched:" + runId);
                storage.kv.delete("launchSeq:" + runId);
                for (const [key] of storage.kv.list({ prefix: "outgoing:" + runId + ":" }))
                  storage.kv.delete(key);
                if (message?.scheduledTaskId)
                  schedule.finish(message.scheduledTaskId, answer.ok ? null : answer.text);
              }),
            ),
            db.withTransaction,
            Effect.andThen(
              delay
                ? restart(failed, answer.text, delay, now).pipe(Effect.ignore)
                : forgetRestart(threadId),
            ),
            Effect.andThen(schedule.arm),
            Effect.andThen(changed),
            Effect.andThen(
              Effect.sync(() => {
                if (failed && !delay)
                  void feedback
                    ?.submit({
                      title: billing
                        ? `Billing action required: ${failed.title}`
                        : `A turn failed ${restarts.length + 1} times: ${failed.title}`,
                      intent: "Continue a failed turn automatically.",
                      details: answer.text,
                      workaround: null,
                      kind: "bug",
                      host: "t3-nanocode",
                      provider: run.providerInstanceId,
                      model: run.modelSelection.model,
                      project: failed.projectId,
                      thread_id: threadId,
                    })
                    .catch(() => {});
                if (
                  nextQueued.some((e) => e.type === "run.updated" && e.payload.status === "running")
                )
                  kick?.();
              }),
            ),
          );
      }),
    );
  const describe = (text: string | null, edits: { path: string }[]) =>
    edits.length
      ? (text ?? "") + "\n\nProposed for review: " + edits.map((e) => e.path).join(", ")
      : undefined;
  const stop = (task: { childThreadId: ThreadId | null }) =>
    task.childThreadId
      ? Effect.tryPromise({
          try: async () => env.PROJECT.getByName("child:" + task.childThreadId).stopChild(),
          catch: () => "Cannot stop the cloud child.",
        })
      : Effect.fail("Unknown child thread.");
  const conversation = Effect.fn("Turns.conversation")(function* (
    id: string,
    requestId: string,
    name: string,
    raw: unknown,
  ) {
    const input = threadInput(name, raw);
    if (!input) return yield* Effect.fail("Invalid thread arguments.");
    const source = ThreadId.make(id);
    const runId = RunId.make(requestId);
    const thread = yield* projections.findThread(source);
    const run = yield* projections.getRun(source, runId);
    const readOnly =
      name === "t3_thread_search" || name === "t3_thread_list" || name === "t3_thread_read";
    if (
      !thread ||
      run?.status !== "running" ||
      (!readOnly && thread.lineage.relationshipToParent === "subagent")
    )
      return yield* Effect.fail("Inactive root turn.");
    const { projectId } = thread;
    const dir = directory(
      storage,
      projectId,
      threadShares(storage, projectId, env.T3_THREAD_SHARES),
    );
    if ("query" in input)
      return name === "t3_thread_search"
        ? { matches: dir.search(input.query) }
        : { threads: dir.list(input.query, source) };
    const { environmentId } = input;
    const denied = "Thread unavailable in this project.";
    const message = yield* projections.getRunMessage(source, runId);
    // Any thread the user attached in this conversation is allowed.
    const attached =
      "threadId" in input
        ? (yield* projections.getThreadRecords(source, ["messages"])).messages
            .toReversed()
            .flatMap((m) =>
              m.role === "user" && m.createdBy === "user" ? (m.context?.records ?? []) : [],
            )
            .find((r) => "threadId" in r && sameThread(r, input))
        : undefined;
    if (environmentId !== cloud.environmentId) {
      if (!attached && !("threadId" in input && dir.shared(input)))
        return yield* Effect.fail(denied);
      return yield* Effect.fail("Linked T3 machines are not enabled on Cloudflare.");
    }
    if ("threadId" in input) {
      if (input.threadId === source) return yield* Effect.fail("Choose another thread.");
      const target = yield* projections.findThread(input.threadId);
      const own = target?.projectId === projectId || !!attached;
      if (!own && !dir.shared(input)) return yield* Effect.fail(denied);
      if (
        !target ||
        target.deletedAt ||
        target.archivedAt ||
        (isPost(input) && target.lineage.relationshipToParent === "subagent")
      )
        return yield* Effect.fail(denied);
      if (!isPost(input)) {
        return name === "t3_thread_wait"
          ? yield* dir.wait(input.threadId)
          : yield* Effect.fail("Invalid thread arguments.");
      }
      if (!own || !cloudTargetFor(target.modelSelection.model))
        return yield* Effect.fail("Send only to supported project threads.");
    }
    if (message?.createdBy !== "user")
      return yield* Effect.fail("Agent messages cannot start further turns.");
    const { kv, sql } = storage;
    const prefix = "outgoing:" + runId + ":";
    const key = prefix + input.clientRequestId;
    const signature = signatureOf(input);
    const previous = kv.get<string>(key);
    if (previous && previous !== signature)
      return yield* Effect.fail("clientRequestId was reused with different arguments.");
    if (!previous && Array.from(kv.list({ prefix })).length >= 10)
      return yield* Effect.fail("At most ten messages or launches per turn.");
    kv.put(key, signature);
    // The message and run commit together. Replaying after a lost reply reuses both.
    return yield* serial(
      Effect.gen(function* () {
        const prior = sql
          .exec<{ threadId: string; runId: string; title: string }>(
            "SELECT m.thread_id AS threadId,m.run_id AS runId,t.title FROM orchestration_v2_projection_messages m JOIN orchestration_v2_projection_threads t USING(thread_id) WHERE m.message_id=?",
            key,
          )
          .toArray()[0];
        if (prior)
          return {
            ...linked({
              environmentId,
              threadId: ThreadId.make(prior.threadId),
              title: prior.title,
            }),
            runId: prior.runId,
          };
        const author = { createdBy: "agent", creationSource: "mcp" } as const;
        const threadId = "title" in input ? ThreadId.make(uuid()) : input.threadId;
        const target = "title" in input ? null : yield* projections.findThread(threadId);
        const launchTarget = "title" in input ? cloudTargetFor(input.model) : undefined;
        if (
          "title" in input
            ? !launchTarget
            : target?.projectId !== projectId ||
              !cloudTargetFor(target.modelSelection.model) ||
              target.deletedAt ||
              target.archivedAt
        )
          return yield* Effect.fail(denied);
        let group: ThreadGroup | undefined;
        let groupParent: ThreadCreated["payload"] | null = null;
        if ("title" in input && readSettings(storage).threadGroupsEnabled) {
          const parent = yield* projections.findThread(source);
          if (
            parent &&
            isListedThreadLineage(parent.lineage) &&
            parent.delegatedFrom == null &&
            parent.workflowRun == null
          ) {
            group = parent.group ?? { id: uuid(), name: groupName(parent.title) };
            if (!parent.group) groupParent = parent;
          }
        }
        const creation =
          "title" in input
            ? threadCreated(
                {
                  ...author,
                  threadId,
                  projectId,
                  title: input.title,
                  modelSelection: launchTarget!.modelSelection,
                  runtimeMode: "full-access",
                  interactionMode: "default",
                  branch: null,
                  ...(group ? { group } : {}),
                },
                yield* DateTime.now,
              )
            : undefined;
        yield* dispatch(
          {
            ...author,
            type: "message.dispatch",
            senderThreadId: source,
            threadId,
            commandId: CommandId.make(key),
            messageId: MessageId.make(key),
            text: input.message,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          },
          creation,
          true,
        );
        if (group && groupParent) {
          const now = yield* DateTime.now;
          yield* sink.commitCommand({
            threadId: source,
            commandId: CommandId.make("spawn-group:parent:" + key),
            commandType: "thread.group.set",
            acceptedAt: now,
            effects: [],
            events: [
              {
                id: EventId.make(uuid()),
                threadId: source,
                occurredAt: now,
                type: "thread.tags-updated",
                payload: { ...groupParent, group },
              },
            ],
          });
          yield* changed;
        }
        return {
          ...linked({
            environmentId,
            threadId,
            title: "title" in input ? input.title : target!.title,
          }),
          ...dir.latest(threadId),
        };
      }),
    );
  });
  const delegate = Effect.fn("CloudAgent.delegate")(function* (
    id: string,
    requestId: string,
    callId: string,
    input: Delegation,
    dependencies: string[] | null,
  ) {
    const threadId = ThreadId.make(id);
    const run = yield* serial(projections.getRun(threadId, RunId.make(requestId)));
    if (run?.status !== "running") return { error: "Inactive parent turn." };
    const { thread, subagents } = yield* serial(
      projections.getThreadRecords(threadId, ["subagents"]),
    );
    const previous = subagents.find((t) => t.id === callId);
    if (
      previous &&
      (previous.runId !== run.id ||
        previous.prompt !== input.task ||
        (previous.remoteChild?.environmentId ?? cloud.environmentId) !== input.machine ||
        previous.model !== input.model)
    )
      return { error: "Delegation ID reused." };
    const project = env.PROJECT.getByName(thread.projectId);
    if (previous?.completedAt) return { status: previous.status, result: previous.result };
    if (input.machine === cloud.environmentId) {
      const cloudTarget = cloudTargetFor(input.model);
      if (!cloudTarget) return { error: `Cloud ${input.model} is unavailable.` };
      const childId = previous?.childThreadId ?? ThreadId.make(uuid());
      const now = yield* DateTime.now;
      const task = previous ?? childTask(run, callId, input, cloudTarget, now, childId, undefined);
      if (!previous) {
        const author = { createdBy: "agent", creationSource: "provider" } as const;
        const create = threadCreated(
          {
            ...author,
            threadId: childId,
            projectId: thread.projectId,
            title: input.title,
            modelSelection: cloudTarget.modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
          },
          now,
        );
        const messageId = MessageId.make(uuid());
        const child = newRun(
          childId,
          RunId.make(childId),
          messageId,
          cloudTarget.modelSelection,
          now,
        );
        yield* serial(
          sink
            .write({
              events: [
                {
                  ...create,
                  payload: {
                    ...create.payload,
                    lineage: {
                      rootThreadId: thread.lineage.rootThreadId,
                      parentThreadId: threadId,
                      relationshipToParent: "subagent",
                    },
                  },
                },
                {
                  id: EventId.make(uuid()),
                  threadId: childId,
                  occurredAt: now,
                  type: "run.created",
                  payload: child,
                },
                ...messageEvents(child, input.task, now, { ...author, messageId }),
                ...childEvents(task),
              ],
            })
            .pipe(Effect.andThen(changed)),
        );
      }
      const outcome = yield* Effect.tryPromise({
        try: async () =>
          env.PROJECT.getByName("child:" + childId).runChild({
            threadId: childId,
            projectId: thread.projectId,
            parentRun: requestId,
            id: callId,
            prompt: input.task,
            needs: dependencies,
            selection: cloudTarget.modelSelection,
          }),
        catch: () => "Cloud child could not finish.",
      }).pipe(
        Effect.retry({ times: 1 }),
        Effect.orElseSucceed(() => ({
          status: "failed" as const,
          result: "Could not complete the cloud child. Check the snapshot and model connection.",
          edits: [],
        })),
      );
      let { status, result, edits } = outcome;
      if (edits.length) {
        const saved = yield* Effect.promise(async () =>
          project.saveChildEdits(requestId, callId, edits).then(
            () => true,
            () => false,
          ),
        );
        if (!saved) {
          status = "failed";
          edits = [];
          result = "Parent changed while the child was working. Request a fresh proposal.";
        }
      }
      const at = yield* DateTime.now;
      const summary = describe(result, edits) ?? result;
      const closed = { ...task, status, result: summary, updatedAt: at, completedAt: at };
      yield* finish(childId, childId, { ok: status === "completed", text: result }, [
        ...childEvents(closed),
        ...proposalEvents(closed, edits),
      ]);
      return { status, result: summary };
    }
    return { error: "Only Cloudflare targets are supported for delegation." };
  });
  const retitle = Effect.fn("Turns.retitle")(function* (
    threadId: ThreadId,
    message: string,
    force = false,
  ) {
    const title = yield* Effect.promise(() => generateThreadTitle(env, message));
    if (!title) return;
    yield* serial(
      Effect.gen(function* () {
        const thread = yield* projections.findThread(threadId);
        if (!thread || thread.deletedAt) return;
        if (!force && thread.titleRenamed === true) return;
        if (thread.title === title) return;
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make(uuid()),
              type: "thread.metadata-updated",
              threadId,
              occurredAt: now,
              payload: { ...thread, title, titleRenamed: false, updatedAt: now },
            },
          ],
        });
        yield* changed;
      }),
    );
  });
  const watch = Effect.fn("Turns.watch")(function* (
    id: string,
    requestId: string,
    rawInput: unknown,
  ) {
    const source = ThreadId.make(id);
    const runId = RunId.make(requestId);
    const thread = yield* projections.findThread(source);
    const run = yield* projections.getRun(source, runId);
    if (!thread || run?.status !== "running" || thread.lineage.relationshipToParent === "subagent")
      return { error: "Inactive root turn." };
    const input = (rawInput ?? {}) as Record<string, unknown>;
    const action = typeof input.action === "string" ? input.action : "set";
    const watchPrefix = `scheduled-task:watch:${source}:`;
    if (action === "list") {
      const watches = schedule
        .list()
        .filter((t) => t.id.startsWith(watchPrefix))
        .map((t) => ({
          id: t.id.slice(watchPrefix.length),
          title: t.title,
          enabled: t.enabled,
          schedule: t.schedule,
          gateScript: t.gateScript ?? null,
          nextRunAt: t.nextRunAt,
          lastRunStatus: t.lastRunStatus,
        }));
      return { ok: true, watches };
    }
    const key = typeof input.id === "string" ? input.id.trim() : "";
    if (!/^[\w.-]{1,64}$/.test(key))
      return { error: "id must be 1-64 letters, digits, dot, underscore, or dash." };
    const taskId = ScheduledTaskId.make(watchPrefix + key);
    if (action === "remove") {
      return yield* serial(schedule.remove(taskId, true)).pipe(
        Effect.as({ ok: true, id: key, removed: true }),
        Effect.catch((e) => Effect.succeed({ error: typeof e === "string" ? e : String(e) })),
      );
    }
    if (action !== "set") return { error: "Unknown action. Use set, remove, or list." };
    const prompt = typeof input.prompt === "string" ? input.prompt.trim().slice(0, 8000) : "";
    if (!prompt) return { error: "prompt is required." };
    const runAt = typeof input.runAt === "string" && input.runAt.trim() ? input.runAt.trim() : null;
    const everyMs = typeof input.everyMs === "number" ? Math.floor(input.everyMs) : null;
    if (!runAt && (!everyMs || everyMs < 60_000))
      return { error: "Provide everyMs (>= 60000) or runAt (ISO-8601)." };
    const title =
      typeof input.title === "string" && input.title.trim()
        ? input.title.trim().slice(0, 120)
        : `Watch ${key}`;
    const gateScript =
      typeof input.gateScript === "string" && input.gateScript.trim()
        ? input.gateScript.trim().slice(0, 4000)
        : undefined;
    return yield* serial(
      schedule.upsert({
        id: taskId,
        projectId: thread.projectId,
        threadId: source,
        threadMode: "continue",
        title,
        prompt,
        enabled: true,
        schedule: runAt ? { type: "once", runAt } : { type: "interval", everyMs: everyMs! },
        workspaceStrategy: { type: "root" },
        modelSelection: thread.modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
        ...(gateScript ? { gateScript } : {}),
      }),
    ).pipe(
      Effect.map(({ task }) => ({
        ok: true,
        id: key,
        nextRunAt: task.nextRunAt,
        gateScript: task.gateScript ?? null,
      })),
      Effect.catch((e) => Effect.succeed({ error: typeof e === "string" ? e : String(e) })),
    );
  });
  return {
    stop,
    delegate,
    conversation,
    watch,
    serial,
    revision,
    details,
    changed,
    open,
    active,
    dispatch,
    interrupt,
    queueControl,
    alarm,
    schedule,
    progress,
    finish,
    retitle,
    scheduleTitle,
  };
});

export class Turns extends Context.Service<Turns, Effect.Success<ReturnType<typeof make>>>()(
  "@t3tools/cloudflare/turns",
) {}
export const turnsLayer = (
  storage: DurableObjectStorage,
  env: Env,
  instances: readonly string[],
  kick?: () => void,
  scheduleTitle?: (threadId: ThreadId, message: string, force?: boolean) => void,
  feedback?: FeedbackStore,
  fleet?: Fleet,
) => Layer.effect(Turns, make(storage, env, instances, kick, scheduleTitle, feedback, fleet));
