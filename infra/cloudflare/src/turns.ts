import type { DurableObjectStorage } from "@cloudflare/workers-types";
import {
  CommandId,
  EventId,
  MessageId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2Command,
  type OrchestrationV2Run,
  type OrchestrationV2DomainEvent,
  type ScheduledTask,
  withMessageSenderNote,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as SqlClient from "effect/sql/SqlClient";
import { Contracts } from "nanocode-ts";
import { Bash, SqlFileSystem } from "nanocode-ts/bash";
import { Sql } from "nanocode-ts/cloudflare";
import psh from "nanocode-ts/psh.wasm";
import { EventSinkV2 } from "../../../apps/server/src/orchestration-v2/EventSink.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import { reasoning } from "./models.ts";
import { runAgent, type Inference } from "./agent.ts";
import { makeSchedule, supported } from "./schedule.ts";

type Dispatch = Extract<OrchestrationV2Command, { type: "message.dispatch" }>;
type ThreadCreated = Extract<OrchestrationV2DomainEvent, { type: "thread.created" }>;
const uuid = SecureRandom.uuidV4Unsafe;

export const threadCreated = (
  cmd: Pick<
    Extract<OrchestrationV2Command, { type: "thread.create" }>,
    | "threadId"
    | "projectId"
    | "title"
    | "modelSelection"
    | "runtimeMode"
    | "interactionMode"
    | "branch"
    | "createdBy"
    | "creationSource"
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
    createdBy: cmd.createdBy,
    creationSource: cmd.creationSource,
    providerInstanceId: cmd.modelSelection.instanceId,
    modelSelection: cmd.modelSelection,
    runtimeMode: cmd.runtimeMode,
    interactionMode: cmd.interactionMode,
    branch: cmd.branch,
    worktreePath: null,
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

function messageEvents(
  run: OrchestrationV2Run,
  text: string,
  at: DateTime.Utc,
  input?: Dispatch,
): OrchestrationV2DomainEvent[] {
  const { threadId, id: runId } = run;
  const messageId = input?.messageId ?? MessageId.make(uuid());
  const author = input
    ? {
        createdBy: input.createdBy,
        creationSource: input.creationSource,
        ...(input.scheduledTaskId ? { scheduledTaskId: input.scheduledTaskId } : {}),
      }
    : { createdBy: "agent" as const, creationSource: "provider" as const };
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
        id: messageId,
        role: input ? "user" : "assistant",
        attachments: [],
        streaming: false,
        createdAt: at,
      },
    },
    {
      ...event,
      id: EventId.make(uuid()),
      type: "turn-item.updated",
      payload: {
        ...message,
        id: TurnItemId.make(uuid()),
        messageId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: input ? 1 : 2,
        status: "completed",
        title: null,
        startedAt: at,
        completedAt: at,
        ...(input
          ? {
              type: "user_message" as const,
              inputIntent: "turn_start" as const,
              attachments: [],
              ...author,
            }
          : { type: "assistant_message" as const, streaming: false }),
      },
    },
  ];
}

const make = Effect.fn("Turns.make")(function* (
  storage: DurableObjectStorage,
  inference: Inference | undefined,
) {
  const sink = yield* EventSinkV2;
  const projections = yield* ProjectionStoreV2;
  const db = yield* SqlClient.SqlClient;
  const revision = yield* SubscriptionRef.make(0);
  const changed = SubscriptionRef.update(revision, (n) => n + 1);
  const serial = (yield* Semaphore.make(1)).withPermit;
  const sql = Sql.create(storage);
  const open = (scope: string) =>
    Bash.create({ fs: SqlFileSystem.create(sql, { scope }), cwd: "/workspace", psh });

  // The persisted T3 run is the work queue. One writer owns the virtual checkout at a time.
  const active = () =>
    storage.sql
      .exec<{ run_id: string; thread_id: string }>(
        "SELECT run_id, thread_id FROM orchestration_v2_projection_runs WHERE status = 'running' LIMIT 1",
      )
      .toArray()[0];
  const dispatch = Effect.fn("Turns.dispatch")(function* (cmd: Dispatch, creation?: ThreadCreated) {
    if (!inference) return yield* Effect.fail("No Codex connection configured.");
    if (
      cmd.dispatchMode.type !== "start_immediately" ||
      cmd.attachments.length ||
      !cmd.text.trim() ||
      cmd.createdBy !== "user" ||
      cmd.freshContext ||
      cmd.context ||
      cmd.outputSchema ||
      cmd.guestMessageId ||
      cmd.notification ||
      cmd.sourcePlanRef ||
      cmd.explicitQueue
    )
      return yield* Effect.fail("Only immediate plain text messages are supported.");
    const { threadId, commandId } = cmd;
    const thread = creation?.payload ?? (yield* projections.findThread(threadId));
    if (!thread) return yield* Effect.fail("Unknown thread.");
    const selection = cmd.modelSelection ?? thread.modelSelection;
    if (!supported({ ...thread, modelSelection: selection }))
      return yield* Effect.fail("Select Nanocode Codex in full-access, default mode.");
    if (active()) return yield* Effect.fail("This environment already has an active turn.");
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
    const run: OrchestrationV2Run = {
      id: RunId.make(uuid()),
      threadId,
      ordinal: creation ? 1 : (yield* projections.getRunCount(threadId)) + 1,
      providerInstanceId: selection.instanceId,
      modelSelection: selection,
      providerThreadId: null,
      userMessageId: cmd.messageId,
      rootNodeId: null,
      activeAttemptId: null,
      status: "running",
      requestedAt: now,
      startedAt: now,
      completedAt: null,
      checkpointId: null,
      contextHandoffId: null,
    };
    // Arm before accepting work. The alarm takes the same permit before looking up the run.
    yield* Effect.promise(() => storage.setAlarm(DateTime.toEpochMillis(now)));
    const { receipt } = yield* sink.commitCommand({
      threadId,
      commandId,
      commandType: creation ? "thread.create" : cmd.type,
      acceptedAt: now,
      effects: [],
      events: [
        ...(creation ? [creation] : []),
        {
          id: EventId.make(uuid()),
          threadId,
          occurredAt: now,
          type: "run.created",
          payload: run,
        },
        ...messageEvents(run, cmd.text, now, cmd),
      ],
    });
    yield* changed;
    return { sequence: receipt.resultSequence };
  });
  const schedule = yield* makeSchedule(storage, {
    active,
    changed,
    start: Effect.fn("Turns.startScheduled")(function* (task: ScheduledTask) {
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
          text: task.prompt,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
        },
        task.threadId
          ? undefined
          : threadCreated({ ...task, ...author, threadId, branch: null }, yield* DateTime.now),
      );
      if (task.threadMode === "fresh_session") storage.kv.delete("session:" + threadId);
      return threadId;
    }),
  });
  const alarm = Effect.gen(function* () {
    const work = yield* serial(Effect.andThen(schedule.tick, Effect.sync(active)));
    if (!work) return yield* serial(schedule.arm);
    const threadId = ThreadId.make(work.thread_id);
    const runId = RunId.make(work.run_id);
    const run = yield* projections.getRun(threadId, runId);
    const message = yield* projections.getRunMessage(threadId, runId);
    const thread = yield* projections.findThread(threadId);
    if (!run || !message || !thread) return yield* Effect.die("Missing turn records");
    const slot = "session:" + threadId;
    // Nanocode binds the model and effort when creating a session. Keep the T3
    // thread and checkout on a switch, carrying recent dialogue across the boundary.
    const key = run.modelSelection.model + "/" + reasoning(run.modelSelection);
    type Session = { id: string; key: string; since: number; handoff?: string };
    const prior = storage.kv.get<Session | string>(slot);
    const current =
      typeof prior === "string" ? { id: prior, key: "gpt-6-luna/medium", since: 1 } : prior;
    const session: Session =
      current?.key === key
        ? current
        : {
            id: Contracts.sessionUuid(),
            key,
            since: current?.since ?? run.ordinal,
            ...(current ? { handoff: runId } : {}),
          };
    storage.kv.put(slot, session);
    let prompt = withMessageSenderNote(message, message.text);
    if (session.handoff === runId) {
      const { projection } = yield* projections.getThreadSnapshot(threadId);
      const completed = new Set(
        projection.runs
          .filter((r) => r.ordinal >= session.since && r.status === "completed")
          .map((r) => r.id),
      );
      const history = projection.messages
        .filter((m) => m.runId && completed.has(m.runId))
        .map((m) => JSON.stringify([m.role, m.text]))
        .join("\n")
        .slice(-32000);
      if (history)
        prompt =
          "Recent conversation before a model switch (for context):\n" +
          history +
          "\nCurrent message:\n" +
          prompt;
    }
    const answer = yield* Effect.tryPromise({
      try: async () => {
        if (!inference) throw new Error("Missing inference credentials");
        const shell = await open(thread.projectId);
        return runAgent({
          sql,
          workspace:
            "machine" in inference
              ? inference.machine.workspace(shell.workspace(), shell.fs)
              : shell.workspace(),
          selection: run.modelSelection,
          session: session.id,
          requestId: runId,
          prompt,
          inference,
        });
      },
      catch: () => "Nanocode could not complete the turn. Check the model connection.",
    }).pipe(
      Effect.match({
        onSuccess: (text) => ({ ok: true, text }),
        onFailure: (text) => ({ ok: false, text }),
      }),
    );
    const now = yield* DateTime.now;
    yield* serial(
      sink
        .write({
          events: [
            ...messageEvents(run, answer.text, now),
            {
              id: EventId.make(uuid()),
              threadId,
              occurredAt: now,
              type: "run.updated",
              payload: { ...run, status: answer.ok ? "completed" : "failed", completedAt: now },
            },
          ],
        })
        .pipe(
          Effect.andThen(
            Effect.sync(() => {
              if (message.scheduledTaskId)
                schedule.finish(message.scheduledTaskId, answer.ok ? null : answer.text);
            }),
          ),
          db.withTransaction,
          Effect.andThen(schedule.arm),
          Effect.andThen(changed),
        ),
    );
  });
  return { serial, revision, changed, open, active, dispatch, alarm, schedule };
});

export class Turns extends Context.Service<Turns, Effect.Success<ReturnType<typeof make>>>()(
  "@t3tools/cloudflare/turns",
) {}
export const turnsLayer = (storage: DurableObjectStorage, inference: Inference | undefined) =>
  Layer.effect(Turns, make(storage, inference));
