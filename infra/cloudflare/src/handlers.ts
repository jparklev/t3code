import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { callConnector, projectServers } from "./connectors.ts";
import {
  artifactHtmlKey,
  ArtifactQueryRunner,
  chatAttachmentKey,
  getAssetSigningSecret,
  isChatAttachmentId,
  normalizeWorkspaceAssetPath,
  parseArtifactAttachmentId,
  previewMimeType,
  signArtifactAssetUrl,
  signAttachmentUploadUrl,
  signChatAttachmentUrl,
  signWorkspaceAssetUrl,
} from "./artifacts.ts";
import { disabledTools, makeResources, projectRevisions } from "./resources.ts";
import type { Fleet } from "./fleet.ts";
import type { Env } from "./worker.ts";
import { proposalKey } from "./proposal.ts";
import { hasRpcBytes, readRpcBytes } from "./rpcStream.ts";
import {
  AssetAttachmentNotFoundError,
  AssetPreviewTypeValidationError,
  AssetWorkspaceAssetInspectionError,
  AssetWorkspaceAssetNotFoundError,
  AssetWorkspaceContextNotFoundError,
  AssetWorkspaceContextResolutionError,
  AssetWorkspacePathValidationError,
  AttachmentUploadSigningKeyError,
} from "@t3tools/contracts/assets";
import { MessageId, CommandId, EventId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { CloudProjectError, type CloudProjectRevisions } from "@t3tools/contracts/cloudProject";
import { GitCommandError, type GitActionProgressEvent } from "@t3tools/contracts/git";
import { OrchestrationDispatchCommandError } from "@t3tools/contracts/orchestrationDispatch";
import {
  OrchestrationV2ThreadLaunchError,
  OrchestrationV2DispatchCommandError,
  OrchestrationV2GetThreadProjectionError,
  OrchestrationV2GetShellSnapshotError,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2ThreadProjection,
  OrchestrationV2TurnItemJson,
  isListedThreadLineage,
  sameThreadGroup,
} from "@t3tools/contracts/orchestrationV2";
import { PeerLinkThreadReadError } from "@t3tools/contracts/peerLink";
import {
  ProjectListEntriesError,
  ProjectReadFileError,
  ProjectWriteFileError,
  type ProjectMutation,
  ProjectMutationError,
} from "@t3tools/contracts/project";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { CloudflareWsRpcGroup as group } from "@t3tools/contracts/rpc";
import { ScheduledTaskError } from "@t3tools/contracts/scheduledTask";
import type { ServerConfig } from "@t3tools/contracts/server";
import {
  DEFAULT_SERVER_SETTINGS,
  SERVER_SETTINGS_DEFAULTS_DIGEST,
  ServerSettings,
  ServerSettingsError,
} from "@t3tools/contracts/settings";
import { VcsUnsupportedOperationError } from "@t3tools/contracts/vcs";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import { recordThreadOpen } from "../../../packages/shared/src/paletteSearch.ts";
import { createOrchestrationV2TurnItemVisibility } from "../../../packages/shared/src/orchestrationV2Timeline.ts";
import { applyServerSettingsPatch } from "../../../packages/shared/src/serverSettings.ts";
import { auth, readSettings } from "./browser.ts";
import { environment } from "./environment.ts";
import { discoverHomeSkills, mergeSkills, readHome, toAgentToolsSkills } from "./instructions.ts";
import { selectionEvents, threadCreated, Turns } from "./turns.ts";
import { provider, reasoning } from "./models.ts";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { EventSinkV2 } from "../../../apps/server/src/orchestration-v2/EventSink.ts";
import { EventStoreV2 } from "../../../apps/server/src/orchestration-v2/EventStore.ts";
import { ProjectStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import { CommandReceiptStoreV2 } from "../../../apps/server/src/orchestration-v2/CommandReceiptStore.ts";
import { planProjectCommand } from "../../../apps/server/src/orchestration-v2/ProjectCommands.ts";
import { encodeThreadHistoryCursor } from "../../../apps/server/src/orchestration-v2/threadHistoryPaging.ts";
import { buildBoundedThreadStreamSnapshot } from "../../../apps/server/src/orchestration-v2/ThreadStream.ts";
import {
  compactThreadStreamItemForWire,
  projectThreadProjectionForWire,
  threadStreamEventItem,
} from "../../../apps/server/src/orchestration-v2/WireProjection.ts";

// Each RPC maps filesystem and shell failures to its own contract error.
class WorkspaceError extends Schema.TaggedError<WorkspaceError>()("WorkspaceError", {
  cause: Schema.Defect(),
}) {}
const virtualIO = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => new WorkspaceError({ cause }) });

function branchArg(name: string) {
  if (!/^[a-zA-Z0-9_][a-zA-Z0-9_./-]*$/.test(name) || name.includes(".."))
    throw new Error("Invalid local branch");
  return name;
}

// The web client only considers a snapshot live after the completion marker.
const synchronized =
  (requested?: boolean) =>
  <A, E>(stream: Stream.Stream<A, E>) =>
    stream.pipe(
      Stream.map((item, i) =>
        requested && !i ? [item, { kind: "synchronized" as const }] : [item],
      ),
      Stream.flattenIterable,
    );

// Opening a thread sends its latest items; scrolling up loads the rest in larger pages.
const CF_SNAPSHOT_ITEM_LIMIT = 100;
const CF_HISTORY_ITEM_LIMIT = 400;
const decodeTurnItemJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2TurnItemJson),
);

// Bound turn_items in SQLite without compound UNION queries (which exceed Cloudflare DO SQLite's
// compound SELECT limit) so very large threads never OOM the 128 MB Environment Durable Object.
export const readWindowedSnapshot = Effect.fn("Cloudflare.readWindowedSnapshot")(function* (
  storage: DurableObjectStorage,
  projections: ProjectionStoreV2["Service"],
  threadId: ThreadId,
) {
  const count =
    storage.sql
      .exec<{ c: number }>(
        "SELECT count(*) AS c FROM orchestration_v2_projection_turn_items WHERE thread_id = ?",
        threadId,
      )
      .toArray()[0]?.c ?? 0;
  if (count <= CF_SNAPSHOT_ITEM_LIMIT) {
    return {
      ...(yield* projections.getThreadSnapshot(threadId)),
      historyCursor: null,
      hasMoreHistory: false,
    };
  }
  const records = yield* projections.getThreadRecords(threadId, [
    "runs",
    "attempts",
    "nodes",
    "providerSessions",
    "providerThreads",
    "providerTurns",
    "runtimeRequests",
    "messages",
    "plans",
    "checkpointScopes",
    "checkpoints",
    "contextHandoffs",
    "contextTransfers",
    "subagents",
  ]);
  if (records.thread.deletedAt !== null) {
    return yield* Effect.fail("Thread not found.");
  }
  const rawRows = storage.sql
    .exec<{ payload_json: string }>(
      "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE thread_id = ? ORDER BY ordinal DESC, turn_item_id DESC LIMIT ?",
      threadId,
      CF_SNAPSHOT_ITEM_LIMIT,
    )
    .toArray()
    .toReversed();
  const turnItems = yield* Effect.forEach(rawRows, (row) => decodeTurnItemJson(row.payload_json));
  const oldest = turnItems[0]!;
  const pendingReqIds = records.runtimeRequests
    .filter((r) => r.status === "pending")
    .map((r) => r.id);
  if (pendingReqIds.length) {
    const seen = new Set(turnItems.map((item) => item.id));
    const pending = yield* projections.getThreadRecords(threadId, ["turnItems"], {
      turnItemRequestIds: pendingReqIds,
    });
    for (const item of pending.turnItems) {
      if (!seen.has(item.id)) turnItems.push(item);
    }
    turnItems.sort((a, b) => a.ordinal - b.ordinal || a.id.localeCompare(b.id));
  }
  const isVisible = createOrchestrationV2TurnItemVisibility({
    runs: records.runs,
    attempts: records.attempts,
    items: turnItems,
  });
  const visibleTurnItems: OrchestrationV2ProjectedTurnItem[] = turnItems
    .filter(isVisible)
    .map((item, position) => ({
      position,
      visibility: "local" as const,
      sourceThreadId: item.threadId,
      sourceItemId: item.id,
      item,
    }));
  const snapshotSequence =
    storage.sql
      .exec<{ s: number | null }>(
        "SELECT MAX(sequence) AS s FROM orchestration_events WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?",
        threadId,
      )
      .toArray()[0]?.s ?? 0;
  const historyCursor = encodeThreadHistoryCursor({
    snapshotSequence,
    sourceThreadId: threadId,
    sourceItemId: oldest.id,
    position: 0,
    ordinal: oldest.ordinal,
  });
  const projection: OrchestrationV2ThreadProjection = {
    ...records,
    turnItems,
    visibleTurnItems,
    updatedAt: records.thread.updatedAt,
  };
  return {
    schemaVersion: 2,
    snapshotSequence,
    projection,
    historyCursor,
    hasMoreHistory: true,
  };
});

export const readWindowedHistorySlice = Effect.fn("Cloudflare.readWindowedHistorySlice")(function* (
  storage: DurableObjectStorage,
  projections: ProjectionStoreV2["Service"],
  threadId: ThreadId,
  anchorOrdinal: number | undefined,
) {
  const records = yield* projections.getThreadRecords(threadId, [
    "runs",
    "attempts",
    "messages",
    "subagents",
  ]);
  const rawRows = (
    anchorOrdinal === undefined
      ? storage.sql.exec<{ payload_json: string; ordinal: number }>(
          "SELECT payload_json, ordinal FROM orchestration_v2_projection_turn_items WHERE thread_id = ? ORDER BY ordinal DESC, turn_item_id DESC LIMIT ?",
          threadId,
          CF_HISTORY_ITEM_LIMIT,
        )
      : storage.sql.exec<{ payload_json: string; ordinal: number }>(
          "SELECT payload_json, ordinal FROM orchestration_v2_projection_turn_items WHERE thread_id = ? AND ordinal <= ? ORDER BY ordinal DESC, turn_item_id DESC LIMIT ?",
          threadId,
          anchorOrdinal,
          CF_HISTORY_ITEM_LIMIT,
        )
  )
    .toArray()
    .toReversed();
  const turnItems = yield* Effect.forEach(rawRows, (row) => decodeTurnItemJson(row.payload_json));
  const oldestOrdinal = rawRows[0]?.ordinal;
  const hasOlder =
    oldestOrdinal !== undefined &&
    storage.sql
      .exec<{ x: number }>(
        "SELECT 1 AS x FROM orchestration_v2_projection_turn_items WHERE thread_id = ? AND ordinal < ? LIMIT 1",
        threadId,
        oldestOrdinal,
      )
      .toArray().length > 0;
  const isVisible = createOrchestrationV2TurnItemVisibility({
    runs: records.runs,
    attempts: records.attempts,
    items: turnItems,
  });
  const visibleTurnItems: OrchestrationV2ProjectedTurnItem[] = turnItems
    .filter(isVisible)
    .map((item, position) => ({
      position,
      visibility: "local" as const,
      sourceThreadId: item.threadId,
      sourceItemId: item.id,
      item,
    }));
  const snapshotSequence =
    storage.sql
      .exec<{ s: number | null }>(
        "SELECT MAX(sequence) AS s FROM orchestration_events WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?",
        threadId,
      )
      .toArray()[0]?.s ?? 0;
  return {
    snapshotSequence,
    visibleTurnItems,
    messages: records.messages,
    subagents: records.subagents,
    hasOlder,
  };
});

export const makeShellReader = Effect.gen(function* () {
  const projections = yield* ProjectionStoreV2;
  const projects = yield* ProjectStoreV2;
  const events = yield* EventStoreV2;
  return Effect.fn("CloudProject.snapshot")(function* (location: "active" | "archive" = "active") {
    return {
      ...(yield* projections.getShellSnapshot({ location })),
      projects: yield* projects.listShells(),
      snapshotSequence: yield* events.latestApplicationSequence,
    };
  });
});

export const handlers = (
  instances: readonly string[],
  remote: boolean,
  storage: DurableObjectStorage,
  env: Env,
  fleet: Fleet,
) =>
  group.toLayer(
    Effect.gen(function* () {
      const sink = yield* EventSinkV2;
      const events = yield* EventStoreV2;
      const projects = yield* ProjectStoreV2;
      const projections = yield* ProjectionStoreV2;
      const receipts = yield* CommandReceiptStoreV2;
      const turns = yield* Turns;
      const { revision, changed, serial, schedule } = turns;
      const resources = yield* makeResources(storage, env, () => fleet.machines.hands());
      const artifactQueries = new ArtifactQueryRunner();
      const revisions = Effect.fn("CloudProject.revisions")(function* (
        projectId: ProjectId,
        restore?: { revision: string; expected: string },
      ) {
        if (Option.isNone(yield* projects.get(projectId).pipe(Effect.orDie)))
          return yield* new CloudProjectError({ message: "Unknown project." });
        const result = yield* projectRevisions(turns, projectId, restore);
        if (!("current" in result) || !result.current)
          return yield* new CloudProjectError({
            message: result.error ?? "Could not read this project's history.",
          });
        const { current, revisions } = result;
        return { current, revisions } satisfies CloudProjectRevisions;
      });
      const scheduleError = <A, E extends { message: string }>(
        effect: Effect.Effect<A, E | string>,
      ) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new ScheduledTaskError({
                cause,
                message: typeof cause === "string" ? cause : cause.message,
              }),
          ),
        );
      const scheduled = <A, E extends { message: string }>(effect: Effect.Effect<A, E | string>) =>
        scheduleError(serial(effect));
      const create = Effect.fn("CloudProject.create")(function* (name: string, scratch = false) {
        const now = yield* DateTime.now;
        const projectId = ProjectId.make(SecureRandom.uuidV4Unsafe());
        const workspaceRoot = scratch ? "/projects/scratch" : "/projects/" + projectId;
        if (scratch) {
          const prior = yield* projects.findActiveByWorkspaceRoot(workspaceRoot);
          if (Option.isSome(prior)) return { projectId: prior.value.projectId, workspaceRoot };
        }
        const commandId = CommandId.make(SecureRandom.uuidV4Unsafe());
        const planned = planProjectCommand({
          command: {
            type: "project.create",
            commandId,
            projectId,
            title: name,
            workspaceRoot,
          },
          state: { project: undefined, workspaceOwner: undefined },
          now,
          eventId: EventId.make(SecureRandom.uuidV4Unsafe()),
        });
        if (Result.isFailure(planned)) return yield* planned.failure;
        yield* virtualIO(async () => {
          const sh = await turns.open(projectId);
          if ((await sh.exec("git init")).exitCode !== 0)
            throw new Error("Git initialization failed.");
        }).pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationDispatchCommandError({
                cause,
                message: "Unable to initialize virtual Git.",
              }),
          ),
        );
        yield* sink.commitProjectCommand({
          commandId,
          projectId,
          commandType: "project.create",
          acceptedAt: now,
          event: planned.success,
        });
        yield* changed;
        return { projectId, workspaceRoot };
      });
      // Rename, pin, archive and set the default model. The other settings describe local checkouts.
      const update = Effect.fn("CloudProject.update")(function* (mutation: ProjectMutation) {
        const { type, commandId, projectId } = mutation;
        if (type !== "project.update") return yield* Effect.fail(`${type} isn't supported here.`);
        const { title, pinned, archived, defaultModelSelection, ...rest } = mutation;
        const [unsupported] = Object.keys(rest).filter(
          (key) => !["type", "commandId", "projectId"].includes(key),
        );
        if (unsupported) return yield* Effect.fail(`${unsupported} isn't supported here.`);
        const now = yield* DateTime.now;
        const planned = planProjectCommand({
          command: {
            type: "project.meta.update",
            commandId,
            projectId,
            ...(title === undefined ? {} : { title }),
            ...(pinned === undefined ? {} : { pinned }),
            ...(archived === undefined ? {} : { archived }),
            ...(defaultModelSelection === undefined ? {} : { defaultModelSelection }),
          },
          state: {
            project: Option.getOrUndefined(yield* projects.get(projectId)),
            workspaceOwner: undefined,
          },
          now,
          eventId: EventId.make(SecureRandom.uuidV4Unsafe()),
        });
        if (Result.isFailure(planned)) return yield* planned.failure;
        yield* sink.commitProjectCommand({
          commandId,
          projectId,
          commandType: type,
          acceptedAt: now,
          event: planned.success,
        });
        yield* changed;
        const { projectId: id, ...row } = Option.getOrThrow(yield* projects.get(projectId));
        return { id, ...row };
      });
      const dispatch = Effect.fn("CloudThread.dispatch")(function* (cmd: OrchestrationV2Command) {
        if (cmd.type === "subagent.stop") {
          const { subagents } = yield* projections.getThreadRecords(cmd.threadId, ["subagents"], {
            subagentIds: [cmd.subagentId],
          });
          const task = subagents[0];
          if (!task || task.runId !== cmd.runId) return yield* Effect.fail("Unknown child.");
          if (!task.completedAt) yield* turns.stop(task);
          return { sequence: yield* events.latestApplicationSequence };
        }
        if (
          cmd.type !== "thread.create" &&
          cmd.type !== "thread.fork" &&
          cmd.type !== "thread.delete" &&
          cmd.type !== "message.dispatch" &&
          cmd.type !== "run.interrupt" &&
          cmd.type !== "thread.stop" &&
          cmd.type !== "queue.resume" &&
          cmd.type !== "queued-run.start" &&
          cmd.type !== "queued-run.cancel" &&
          cmd.type !== "queued-run.edit" &&
          cmd.type !== "queued-message.promote-to-steer" &&
          cmd.type !== "thread.model-selection.set" &&
          cmd.type !== "thread.metadata.update" &&
          cmd.type !== "thread.archive" &&
          cmd.type !== "thread.unarchive" &&
          cmd.type !== "thread.pin" &&
          cmd.type !== "thread.unpin" &&
          cmd.type !== "thread.pin.reorder" &&
          cmd.type !== "thread.active.reorder" &&
          cmd.type !== "thread.snooze" &&
          cmd.type !== "thread.unsnooze" &&
          cmd.type !== "thread.auto-settle.set" &&
          cmd.type !== "thread.mark-unread" &&
          cmd.type !== "thread.tag.set" &&
          cmd.type !== "thread.group.set" &&
          cmd.type !== "thread.settle" &&
          cmd.type !== "thread.unsettle" &&
          cmd.type !== "runtime-request.respond" &&
          cmd.type !== "thread.visit"
        )
          return yield* Effect.fail("Unsupported command.");
        if (cmd.type === "message.dispatch" && cmd.scheduledTaskId)
          return yield* Effect.fail("Use the scheduled task to start a scheduled turn.");
        const cmdThreadId = cmd.type === "thread.fork" ? cmd.targetThreadId : cmd.threadId;
        const prior = yield* receipts.getByCommandId(cmd.commandId);
        if (Option.isSome(prior)) {
          if (prior.value.threadId !== cmdThreadId || prior.value.commandType !== cmd.type)
            return yield* Effect.fail("Command ID already used.");
          return { sequence: prior.value.resultSequence };
        }
        if (cmd.type === "thread.fork") {
          const isSideChat = cmd.sideChat === true;
          const source = yield* projections.findThread(cmd.sourceThreadId);
          if (!source || source.deletedAt !== null) return yield* Effect.fail("Unknown thread.");
          if (isSideChat && source.lineage.sideChat === true)
            return yield* Effect.fail("Cannot open a side chat from another side chat.");
          if (yield* projections.findThread(cmd.targetThreadId))
            return yield* Effect.fail("Thread already exists.");
          const { runs: sourceRuns } = yield* projections.getThreadRecords(source.id, ["runs"]);
          const sourceRun = sourceRuns.at(-1) ?? null;
          const now = cmd.createdAt ?? (yield* DateTime.now);
          const group =
            !isSideChat && readSettings(storage).threadGroupsEnabled ? source.group : undefined;
          const created = threadCreated(
            {
              threadId: cmd.targetThreadId,
              projectId: source.projectId,
              title: cmd.title ?? (isSideChat ? "Side chat" : `${source.title} fork`),
              titleRenamed: false,
              modelSelection: source.modelSelection,
              runtimeMode: source.runtimeMode,
              interactionMode: source.interactionMode,
              branch: source.branch,
              createdBy: cmd.createdBy,
              creationSource: cmd.creationSource,
              ...(group ? { group } : {}),
            },
            now,
          );
          const { receipt } = yield* sink.commitCommand({
            threadId: cmd.targetThreadId,
            commandId: cmd.commandId,
            commandType: cmd.type,
            acceptedAt: now,
            effects: [],
            events: [
              {
                ...created,
                payload: {
                  ...created.payload,
                  lineage: {
                    parentThreadId: source.id,
                    relationshipToParent: "fork",
                    rootThreadId: source.lineage.rootThreadId,
                    ...(isSideChat ? { sideChat: true } : {}),
                  },
                  forkedFrom: sourceRun
                    ? { type: "run", threadId: source.id, runId: sourceRun.id }
                    : null,
                },
              },
            ],
          });
          yield* changed;
          return { sequence: receipt.resultSequence };
        }
        if (cmd.type === "thread.delete") {
          const now = yield* DateTime.now;
          const thread = yield* projections.findThread(cmd.threadId);
          if (!thread || thread.deletedAt !== null)
            return { sequence: yield* events.latestApplicationSequence };
          const usage = yield* projections.getThreadRecords(cmd.threadId, ["runs", "messages"]);
          if (cmd.onlyIfUnused === true && (usage.runs.length > 0 || usage.messages.length > 0))
            return { sequence: yield* events.latestApplicationSequence };
          if (usage.runs.some((r) => r.status === "running"))
            return yield* Effect.fail("Wait for the active run before deleting this thread.");
          const { receipt } = yield* sink.commitCommand({
            threadId: cmd.threadId,
            commandId: cmd.commandId,
            commandType: cmd.type,
            acceptedAt: now,
            effects: [],
            events: [
              {
                id: EventId.make(SecureRandom.uuidV4Unsafe()),
                type: "thread.deleted",
                threadId: cmd.threadId,
                occurredAt: now,
                payload: { ...thread, deletedAt: now, updatedAt: now },
              },
            ],
          });
          yield* changed;
          return { sequence: receipt.resultSequence };
        }
        if (cmd.type === "run.interrupt" || cmd.type === "thread.stop")
          return yield* turns.interrupt(cmd);
        if (
          cmd.type === "queue.resume" ||
          cmd.type === "queued-run.start" ||
          cmd.type === "queued-run.cancel" ||
          cmd.type === "queued-run.edit" ||
          cmd.type === "queued-message.promote-to-steer"
        )
          return yield* turns.queueControl(cmd);
        if (cmd.type !== "thread.create" && cmd.type !== "message.dispatch") {
          const { threadId, commandId } = cmd;
          const thread = yield* projections.findThread(threadId);
          if (!thread) return yield* Effect.fail("Unknown thread.");
          const now = yield* DateTime.now;
          const event = {
            id: EventId.make(SecureRandom.uuidV4Unsafe()),
            threadId,
            occurredAt: now,
          };
          let update: OrchestrationV2DomainEvent;
          const extra: OrchestrationV2DomainEvent[] = [];
          let regenerateMessage: string | null = null;
          if (cmd.type === "runtime-request.respond") {
            const { decision, requestId } = cmd;
            const { runtimeRequests, turnItems } = yield* projections.getThreadRecords(threadId, [
              "runtimeRequests",
              "turnItems",
            ]);
            const request = runtimeRequests.find((r) => r.id === requestId);
            const item = turnItems.find(
              (i) => i.type === "approval_request" && i.requestId === requestId,
            );
            if (
              !request ||
              !item ||
              request.status !== "pending" ||
              request.kind !== "file-change" ||
              requestId !== proposalKey(request.nodeId)
            )
              return yield* Effect.fail("Unknown or resolved proposal.");
            if (decision !== "accept" && decision !== "decline" && decision !== "cancel")
              return yield* Effect.fail("Apply or discard this proposal.");
            if (decision === "accept" && turns.active(thread.projectId))
              return yield* Effect.fail(
                "Wait for this project’s turn to finish before applying changes.",
              );
            const error = yield* Effect.tryPromise({
              try: async () =>
                (await turns.open(thread.projectId)).decide(requestId, decision === "accept"),
              catch: () => "Could not resolve this proposal.",
            });
            if (error) return yield* Effect.fail(error);
            update = {
              ...event,
              type: "runtime-request.updated",
              payload: { ...request, status: "resolved", decision, resolvedAt: now },
            };
            extra.push({
              ...event,
              id: EventId.make(SecureRandom.uuidV4Unsafe()),
              type: "turn-item.updated",
              payload: { ...item, status: "completed", updatedAt: now, completedAt: now },
            });
          } else if (cmd.type === "thread.archive") {
            update = {
              ...event,
              type: "thread.archived",
              payload: { ...thread, archivedAt: now, titleRegeneration: null, updatedAt: now },
            };
          } else if (cmd.type === "thread.unarchive") {
            update = {
              ...event,
              type: "thread.unarchived",
              payload: { ...thread, archivedAt: null, updatedAt: now },
            };
          } else if (cmd.type === "thread.pin") {
            const alreadyPinned = thread.pinnedAt != null;
            const promotes = thread.settledOverride === "settled" || thread.snoozedUntil != null;
            update = {
              ...event,
              type: "thread.pinned",
              payload: {
                ...thread,
                pinnedAt: alreadyPinned ? thread.pinnedAt : now,
                ...(alreadyPinned || cmd.orderKey === undefined
                  ? {}
                  : { pinOrderKey: cmd.orderKey }),
                settledOverride:
                  thread.settledOverride === "settled" ? "active" : thread.settledOverride,
                settledAt: thread.settledOverride === "settled" ? null : thread.settledAt,
                ...(thread.settledOverride === "settled" ? { unsettledAt: now } : {}),
                snoozedUntil: null,
                snoozedAt: null,
                lastSnoozeWakeAt: thread.snoozedUntil == null ? thread.lastSnoozeWakeAt : now,
                updatedAt: alreadyPinned && !promotes ? thread.updatedAt : now,
              },
            };
          } else if (cmd.type === "thread.unpin") {
            update = {
              ...event,
              type: "thread.unpinned",
              payload: {
                ...thread,
                pinnedAt: null,
                pinOrderKey: null,
                updatedAt: thread.pinnedAt == null ? thread.updatedAt : now,
              },
            };
          } else if (cmd.type === "thread.pin.reorder") {
            update = {
              ...event,
              type: "thread.pin-reordered",
              payload: {
                ...thread,
                pinOrderKey: cmd.orderKey,
                updatedAt: thread.pinOrderKey === cmd.orderKey ? thread.updatedAt : now,
              },
            };
          } else if (cmd.type === "thread.active.reorder") {
            update = {
              ...event,
              type: "thread.active-reordered",
              payload: { ...thread, activeOrderKey: cmd.orderKey, activeOrderAt: now },
            };
          } else if (cmd.type === "thread.snooze") {
            const snoozedUntil = DateTime.makeUnsafe(cmd.snoozedUntil);
            update = {
              ...event,
              type: "thread.snoozed",
              payload: { ...thread, snoozedUntil, snoozedAt: now, updatedAt: now },
            };
          } else if (cmd.type === "thread.unsnooze") {
            const alreadyAwake = thread.snoozedUntil == null;
            update = {
              ...event,
              type: "thread.unsnoozed",
              payload: {
                ...thread,
                snoozedUntil: null,
                snoozedAt: null,
                lastSnoozeWakeAt: alreadyAwake ? thread.lastSnoozeWakeAt : now,
                updatedAt: alreadyAwake ? thread.updatedAt : now,
              },
            };
          } else if (cmd.type === "thread.auto-settle.set") {
            const unchanged = cmd.enabled === (thread.autoSettleDisabledAt == null);
            update = {
              ...event,
              type: "thread.auto-settle-set",
              payload: {
                ...thread,
                autoSettleDisabledAt: cmd.enabled ? null : (thread.autoSettleDisabledAt ?? now),
                updatedAt: unchanged ? thread.updatedAt : now,
              },
            };
          } else if (cmd.type === "thread.mark-unread") {
            const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
            const completedAt = runs.findLast((r) => r.completedAt !== null)?.completedAt ?? null;
            if (!completedAt)
              return yield* Effect.fail("Thread has no completed run to mark unread.");
            update = {
              ...event,
              type: "thread.marked-unread",
              payload: {
                ...thread,
                lastVisitedAt: DateTime.subtract(completedAt, { milliseconds: 1 }),
              },
            };
          } else if (cmd.type === "thread.tag.set") {
            const current = thread.tags ?? [];
            update = {
              ...event,
              type: "thread.tags-updated",
              payload: {
                ...thread,
                tags: cmd.tagged
                  ? current.includes(cmd.tag)
                    ? current
                    : [...current, cmd.tag]
                  : current.filter((t) => t !== cmd.tag),
              },
            };
          } else if (cmd.type === "thread.settle") {
            const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
            if (
              cmd.expectedLatestRunId !== undefined &&
              runs.at(-1)?.id !== cmd.expectedLatestRunId
            )
              return yield* Effect.fail("The thread received another run before settlement.");
            if (runs.some((r) => r.status === "running" || r.status === "waiting"))
              return yield* Effect.fail("Wait for this thread to finish before settling.");
            update = {
              ...event,
              type: "thread.settled",
              payload: {
                ...thread,
                settledOverride: "settled",
                settledAt: thread.settledAt ?? cmd.settledAt ?? now,
                updatedAt: now,
                activeOrderKey: null,
                activeOrderAt: null,
                pinnedAt: null,
                pinOrderKey: null,
                snoozedAt: null,
                snoozedUntil: null,
              },
            };
          } else if (cmd.type === "thread.unsettle") {
            const restored =
              cmd.restoreUnsettledAt === undefined
                ? now
                : cmd.restoreUnsettledAt === null
                  ? null
                  : DateTime.makeUnsafe(cmd.restoreUnsettledAt);
            update = {
              ...event,
              type: "thread.unsettled",
              payload: {
                ...thread,
                settledOverride: "active",
                settledAt: null,
                unsettledAt: restored,
                updatedAt: now,
              },
            };
          } else if (cmd.type === "thread.group.set") {
            if (!readSettings(storage).threadGroupsEnabled)
              return yield* Effect.fail(
                "Thread groups is off on this machine. Turn it on in its Settings → Labs.",
              );
            if (
              cmd.expectedGroup !== undefined &&
              (cmd.expectedGroup?.id !== thread.group?.id ||
                cmd.expectedGroup?.name !== thread.group?.name)
            )
              return yield* Effect.fail(
                "The thread group changed. Review its membership and try again.",
              );
            if (
              cmd.group !== null &&
              (!isListedThreadLineage(thread.lineage) ||
                thread.delegatedFrom != null ||
                thread.workflowRun != null)
            )
              return yield* Effect.fail("This thread cannot join a group.");
            if (
              cmd.group?.icon?.kind === "monogram" &&
              [
                ...new Intl.Segmenter(undefined, { granularity: "grapheme" }).segment(
                  cmd.group.icon.text.trim(),
                ),
              ].length > 2
            )
              return yield* Effect.fail("Group monograms must contain at most two characters.");
            if (sameThreadGroup(cmd.group, thread.group))
              return { sequence: yield* events.latestApplicationSequence };
            update = {
              ...event,
              type: "thread.tags-updated",
              payload: { ...thread, group: cmd.group },
            };
          } else if (cmd.type === "thread.model-selection.set") {
            if (
              !instances.includes(cmd.modelSelection.instanceId) ||
              !reasoning(cmd.modelSelection)
            )
              return yield* Effect.fail("Unsupported model or reasoning level.");
            const [selected, ...rest] = selectionEvents(thread, cmd.modelSelection, now);
            update = selected;
            extra.push(...rest);
          } else if (cmd.type === "thread.metadata.update") {
            if (
              cmd.branch !== undefined ||
              cmd.worktreePath !== undefined ||
              cmd.expectedWorktreePath !== undefined ||
              cmd.expectedBranch !== undefined ||
              cmd.continuation !== undefined ||
              cmd.expectedEmpty !== undefined ||
              cmd.limitRecovery !== undefined ||
              cmd.linkedPullRequest !== undefined
            )
              return yield* Effect.fail("Only thread title updates are supported.");
            if (cmd.title === undefined && cmd.regenerateTitle !== true)
              return yield* Effect.fail("Provide a title or set regenerateTitle.");
            if (cmd.regenerateTitle === true && cmd.title === undefined) {
              const { messages } = yield* projections.getThreadRecords(threadId, ["messages"]);
              const firstUser = messages.find((m) => m.role === "user")?.text.trim();
              if (!firstUser) return yield* Effect.fail("Send a message before regenerating.");
              regenerateMessage = firstUser;
            }
            update = {
              ...event,
              type: "thread.metadata-updated",
              payload: {
                ...thread,
                ...(cmd.title === undefined
                  ? { titleRenamed: false }
                  : { title: cmd.title, titleRenamed: true }),
                updatedAt: now,
              },
            };
          } else {
            const visited = DateTime.makeUnsafe(cmd.visitedAt);
            const lastVisitedAt =
              thread.lastVisitedAt &&
              DateTime.toEpochMillis(thread.lastVisitedAt) > DateTime.toEpochMillis(visited)
                ? thread.lastVisitedAt
                : visited;
            const opens = cmd.opened
              ? recordThreadOpen(thread.opens ?? null, DateTime.toEpochMillis(now), cmd.searchQuery)
              : null;
            update = {
              ...event,
              type: "thread.visit-recorded",
              payload: { lastVisitedAt, ...(opens ? { opens } : {}) },
            };
          }
          const { receipt } = yield* sink.commitCommand({
            threadId,
            commandId,
            commandType: cmd.type,
            acceptedAt: now,
            effects: [],
            events: [update, ...extra],
          });
          yield* changed;
          if (regenerateMessage) turns.scheduleTitle?.(threadId, regenerateMessage, true);
          return { sequence: receipt.resultSequence };
        }
        if (cmd.type === "message.dispatch") return yield* turns.dispatch(cmd);
        if (
          cmd.worktreePath ||
          cmd.initialMessage?.workspaceStrategy ||
          cmd.toolOverrides ||
          cmd.linkOrigin ||
          cmd.importedNativeThread ||
          cmd.workflowRun ||
          cmd.delegatedFrom
        )
          return yield* Effect.fail("Only root workspace threads are supported.");
        const { threadId, commandId, projectId, createdBy, creationSource } = cmd;
        if (Option.isNone(yield* projects.get(projectId)))
          return yield* Effect.fail("Unknown project.");
        if (yield* projections.findThread(threadId))
          return yield* Effect.fail("Thread already exists.");
        const now = yield* DateTime.now;
        if (
          (instances.length && !instances.includes(cmd.modelSelection.instanceId)) ||
          !reasoning(cmd.modelSelection)
        )
          return yield* Effect.fail("Unsupported model or reasoning level.");
        const creation = threadCreated(
          {
            ...cmd,
            group:
              cmd.group !== undefined && readSettings(storage).threadGroupsEnabled
                ? cmd.group
                : undefined,
          },
          now,
        );
        if (cmd.initialMessage)
          return yield* turns.dispatch(
            {
              ...cmd.initialMessage,
              type: "message.dispatch",
              threadId,
              commandId,
              createdBy,
              creationSource,
              dispatchMode: { type: "start_immediately" },
            },
            creation,
          );
        const { receipt } = yield* sink.commitCommand({
          threadId,
          commandId,
          commandType: cmd.type,
          acceptedAt: now,
          effects: [],
          events: [creation],
        });
        yield* changed;
        return { sequence: receipt.resultSequence };
      });
      const snapshot = (threadId: ThreadId) =>
        readWindowedSnapshot(storage, projections, threadId).pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2GetThreadProjectionError({
                cause,
                threadId,
                message: "Could not load thread.",
              }),
          ),
        );
      const readShell = yield* makeShellReader;
      const shell = (location: "active" | "archive") =>
        readShell(location).pipe(
          Effect.map((snapshot) => ({ kind: "snapshot" as const, snapshot })),
          serial,
          Effect.mapError(
            (cause) =>
              new OrchestrationV2GetShellSnapshotError({
                cause,
                message: "Could not load workspace.",
              }),
          ),
        );
      const workspace = Effect.fn("CloudProject.workspace")(function* (
        cwd: string,
        relativePath?: string,
      ) {
        const project = yield* projects.findActiveByWorkspaceRoot(cwd);
        if (
          Option.isNone(project) ||
          relativePath
            ?.split("/")
            .some((p) => !p || p === "." || p === ".." || p === ".git" || p.includes("\0"))
        )
          return yield* Effect.fail("Invalid workspace or file path.");
        if (turns.active(project.value.projectId))
          return yield* Effect.fail("Workspace busy with a turn.");
        return yield* virtualIO(() => turns.open(project.value.projectId));
      });
      const git = <A>(
        cwd: string,
        operation: string,
        run: (exec: (command: string) => Promise<string>) => Promise<A>,
      ) =>
        workspace(cwd).pipe(
          Effect.flatMap((sh) =>
            virtualIO(() =>
              run(async (command) => {
                const result = await sh.exec("git " + command);
                if (result.exitCode !== 0) throw new Error("Git command failed");
                return result.stdout.trimEnd();
              }),
            ),
          ),
          Effect.tap(() =>
            operation === "status" || operation === "listRefs" ? Effect.void : changed,
          ),
          (effect) =>
            operation === "status" || operation === "listRefs" ? effect : serial(effect),
          Effect.mapError(
            (cause) =>
              new GitCommandError({
                cause,
                cwd,
                operation,
                command: "git",
                detail: "Virtual Git operation failed or is unsupported.",
              }),
          ),
        );
      // Virtual Git reports porcelain status, but has no numstat or remote tracking.
      const status = (cwd: string) =>
        git(cwd, "status", async (exec) => {
          const refName = await exec("branch --show-current");
          const files = (await exec("status --porcelain")).split("\n").filter(Boolean);
          return {
            isRepo: true,
            refName: refName || null,
            isDefaultRef: refName === "main",
            hasPrimaryRemote: false,
            hasWorkingTreeChanges: files.length > 0,
            workingTree: {
              rootPath: cwd,
              files: [],
              fileCount: files.length,
              filesOmitted: true,
              insertions: 0,
              deletions: 0,
            },
          };
        });
      const checkedAt = DateTime.formatIso(yield* DateTime.now);
      const config: ServerConfig = {
        environment,
        auth: remote
          ? { ...auth, policy: "remote-reachable", sessionMethods: ["bearer-access-token"] }
          : auth,
        cwd: "/projects",
        newProjectsRoot: "/projects",
        scratchWorkspaceRoot: "/projects/scratch",
        keybindingsConfigPath: "/keybindings.json",
        keybindings: [],
        issues: [],
        providers: instances.map((instance) => ({
          ...provider(instance),
          instanceId: ProviderInstanceId.make(instance),
          driver: ProviderDriverKind.make(instance),
          enabled: true,
          installed: true,
          version: null,
          status: "ready",
          auth: { status: "unknown" },
          checkedAt,
          supportedRuntimeModes: ["full-access"],
          supportsTextGeneration: false,
          slashCommands: [],
          skills: [],
        })),
        availableEditors: [],
        observability: {
          logsDirectoryPath: "/logs",
          localTracingEnabled: false,
          otlpTracesEnabled: false,
          otlpMetricsEnabled: false,
          otlpLogsEnabled: false,
        },
        settings: DEFAULT_SERVER_SETTINGS,
      };
      const encodeSettings = Schema.encodeEffect(ServerSettings);
      const currentSettings = () => {
        const stored = readSettings(storage);
        if (
          !instances.includes("antigravity") ||
          Object.hasOwn(stored.providerInstances, "antigravity")
        )
          return stored;
        return {
          ...stored,
          providerInstances: {
            ...stored.providerInstances,
            [ProviderInstanceId.make("antigravity")]: {
              driver: ProviderDriverKind.make("antigravity"),
              enabled: true,
            },
          },
        };
      };
      const currentConfig = () => {
        const homeSkills = discoverHomeSkills(readHome(storage));
        return {
          ...config,
          settings: currentSettings(),
          providers: config.providers.map((entry) => ({ ...entry, skills: homeSkills })),
        };
      };
      const noPeer = () =>
        new PeerLinkThreadReadError({
          reason: "unreachable",
          label: null,
          message: "Peer links are not enabled on Cloudflare.",
        });
      return group.of({
        "peerLinks.list": () => Effect.succeed({ links: [] }),
        "peerLinks.names": () => Effect.succeed({ links: [] }),
        "peerLinks.subscribeThread": () => Stream.fail(noPeer()),
        "peerLinks.threadHistoryPage": () => Effect.fail(noPeer()),
        "peerLinks.threadItem": () => Effect.fail(noPeer()),
        "attachments.createUploadUrl": Effect.fn("CloudProject.attachmentsCreateUploadUrl")(
          function* (input) {
            const upload = yield* Effect.tryPromise({
              try: () => signAttachmentUploadUrl(getAssetSigningSecret(storage), input),
              catch: (cause) => new AttachmentUploadSigningKeyError({ cause }),
            });
            storage.kv.put("pending-upload:" + upload.attachmentId, true);
            return upload;
          },
        ),
        "attachments.delete": Effect.fn("CloudProject.attachmentsDelete")(function* ({
          attachmentId,
        }) {
          // Draft cleanup owns only uploads that no accepted message has claimed.
          if (
            !isChatAttachmentId(attachmentId) ||
            !storage.kv.get("pending-upload:" + attachmentId)
          )
            return;
          storage.kv.delete("pending-upload:" + attachmentId);
          yield* Effect.promise(() => env.REVISIONS.delete(chatAttachmentKey(attachmentId))).pipe(
            Effect.ignore,
          );
        }),
        "assets.createUrl": Effect.fn("CloudProject.assetsCreateUrl")(function* ({ resource }) {
          if (resource._tag === "attachment") {
            const parsed = parseArtifactAttachmentId(resource.attachmentId);
            if (parsed) {
              const head = yield* Effect.tryPromise({
                try: () => env.REVISIONS.head(artifactHtmlKey(parsed.projectId, parsed.artifactId)),
                catch: () => new AssetAttachmentNotFoundError({ resource }),
              });
              if (!head) {
                return yield* new AssetAttachmentNotFoundError({ resource });
              }
              return yield* Effect.tryPromise({
                try: () =>
                  signArtifactAssetUrl(
                    getAssetSigningSecret(storage),
                    parsed.projectId,
                    parsed.artifactId,
                    resource.fileName,
                  ),
                catch: () => new AssetAttachmentNotFoundError({ resource }),
              });
            }
            if (!isChatAttachmentId(resource.attachmentId)) {
              return yield* new AssetAttachmentNotFoundError({ resource });
            }
            const head = yield* Effect.tryPromise({
              try: () => env.REVISIONS.head(chatAttachmentKey(resource.attachmentId)),
              catch: () => new AssetAttachmentNotFoundError({ resource }),
            });
            if (!head) {
              return yield* new AssetAttachmentNotFoundError({ resource });
            }
            const fileName = resource.fileName ?? head.customMetadata?.name;
            const mimeType =
              resource.mimeType ?? head.httpMetadata?.contentType ?? head.customMetadata?.mimeType;
            return yield* Effect.tryPromise({
              try: () =>
                signChatAttachmentUrl(getAssetSigningSecret(storage), resource.attachmentId, {
                  ...(fileName ? { fileName } : {}),
                  ...(mimeType ? { mimeType } : {}),
                  ...(resource.disposition ? { disposition: resource.disposition } : {}),
                }),
              catch: () => new AssetAttachmentNotFoundError({ resource }),
            });
          }
          if (
            resource._tag !== "workspace-file" &&
            resource._tag !== "media-file" &&
            resource._tag !== "draft-workspace-file"
          ) {
            return yield* new AssetWorkspaceAssetNotFoundError({ resource });
          }
          let projectId: ProjectId;
          if (resource._tag === "draft-workspace-file") {
            const project = yield* projects
              .findActiveByWorkspaceRoot(resource.cwd)
              .pipe(
                Effect.mapError(
                  (cause) => new AssetWorkspaceContextResolutionError({ resource, cause }),
                ),
              );
            if (Option.isNone(project)) {
              return yield* new AssetWorkspaceContextNotFoundError({ resource });
            }
            projectId = project.value.projectId;
          } else {
            const thread = yield* projections
              .findThread(resource.threadId)
              .pipe(
                Effect.mapError(
                  (cause) => new AssetWorkspaceContextResolutionError({ resource, cause }),
                ),
              );
            if (!thread) {
              return yield* new AssetWorkspaceContextNotFoundError({ resource });
            }
            projectId = thread.projectId;
          }
          const normalized = normalizeWorkspaceAssetPath(projectId, resource.path);
          if (!normalized.ok) {
            if (normalized.kind === "outside") {
              return yield* new AssetWorkspaceAssetNotFoundError({
                resource,
                checkedPath: normalized.checkedPath,
              });
            }
            return yield* new AssetWorkspacePathValidationError({
              resource,
              cause: "Invalid workspace file path.",
            });
          }
          if (!previewMimeType(normalized.relativePath)) {
            return yield* new AssetPreviewTypeValidationError({ resource });
          }
          const sh = yield* virtualIO(() => turns.open(projectId)).pipe(
            Effect.mapError((cause) => new AssetWorkspaceAssetInspectionError({ resource, cause })),
          );
          const fullPath = `/workspace/${normalized.relativePath}`;
          const exists = yield* virtualIO(async () =>
            hasRpcBytes(await sh.read(fullPath, true)),
          ).pipe(
            Effect.mapError((cause) => new AssetWorkspaceAssetInspectionError({ resource, cause })),
          );
          if (!exists) {
            return yield* new AssetWorkspaceAssetNotFoundError({
              resource,
              checkedPath: fullPath,
            });
          }
          return yield* Effect.tryPromise({
            try: () =>
              signWorkspaceAssetUrl(
                getAssetSigningSecret(storage),
                projectId,
                normalized.relativePath,
                resource._tag === "workspace-file" ? undefined : resource.disposition,
              ),
            catch: (cause) => new AssetWorkspaceAssetInspectionError({ resource, cause }),
          });
        }),
        "tools.list": Effect.fn("CloudProject.tools")(function* ({ threadId, projectId }) {
          const thread = threadId ? yield* projections.findThread(threadId) : null;
          if (threadId && (!thread || thread.lineage.relationshipToParent === "subagent"))
            return { skills: [], mcpServers: [] };
          const id = thread?.projectId ?? projectId ?? "";
          const { mcpServers } = yield* projectServers(
            id,
            env.T3_CONNECTORS,
            disabledTools(storage, id),
          );
          const projectSkills = id
            ? yield* virtualIO(() => env.PROJECT.getByName(id).skills()).pipe(
                Effect.orElseSucceed(() => []),
              )
            : [];
          const merged = mergeSkills(projectSkills, discoverHomeSkills(readHome(storage)));
          return {
            skills: toAgentToolsSkills(
              merged,
              instances.map((instance) => ProviderInstanceId.make(instance)),
            ),
            mcpServers,
          };
        }, Effect.orDie),
        "cloudProject.resources": ({ projectId }) => resources.read(projectId),
        "cloudProject.updateResources": ({ projectId, change }) =>
          resources.apply(projectId, change),
        "cloudProject.revisions": ({ projectId }) => revisions(projectId),
        "cloudProject.restoreRevision": ({ projectId, ...restore }) =>
          revisions(projectId, restore),
        "cloudProject.queryArtifact": Effect.fn("CloudProject.queryArtifact")(function* ({
          projectId,
          artifactId,
          name,
          params,
        }) {
          if (Option.isNone(yield* projects.get(projectId).pipe(Effect.orDie))) {
            return yield* new CloudProjectError({ message: "Unknown project." });
          }
          return yield* Effect.tryPromise({
            try: () =>
              artifactQueries.run(projectId, artifactId, name, params, {
                bucket: env.REVISIONS,
                cloudTest: env.CLOUD_TEST,
                callConnector: (pid, tool, input) =>
                  callConnector(pid, env.T3_CONNECTORS, disabledTools(storage, pid), tool, input),
                fleet: (tool, input) => fleet.call(tool, input),
                runOnHand: (hand, cmd) => fleet.machines.run(hand, cmd, 30_000),
                currentRevision: async (pid) => env.PROJECT.getByName(pid).headRevision(),
              }),
            catch: (cause) =>
              new CloudProjectError({
                message: cause instanceof Error ? cause.message : "Artifact query failed.",
              }),
          });
        }),
        "orchestration.getArchivedShellSnapshot": () =>
          shell("archive").pipe(
            Effect.map(({ snapshot }) => ({ ...snapshot, threads: snapshot.archivedThreads })),
          ),
        "orchestration.subscribePromptSuggestion": () =>
          Stream.concat(Stream.succeed(null), Stream.never),
        "scheduledTasks.subscribe": () =>
          SubscriptionRef.changes(revision).pipe(
            Stream.map(() => ({ tasks: schedule.list(), timeZone: "UTC" })),
          ),
        "scheduledTasks.upsert": (input) => scheduled(schedule.upsert(input)),
        "scheduledTasks.setEnabled": ({ id, enabled }) =>
          scheduled(schedule.setEnabled(id, enabled)),
        "scheduledTasks.delete": ({ id }) => scheduled(schedule.remove(id)),
        "scheduledTasks.runNow": ({ id }) => scheduleError(schedule.runNow(id)),
        subscribeDiscoveredLocalServers: () =>
          Stream.concat(
            Stream.succeed({ servers: [], scannedAt: DateTime.formatIso(DateTime.nowUnsafe()) }),
            Stream.never,
          ),
        "server.getProviderRuntimeModeLimits": () => Effect.succeed({ limits: [] }),
        subscribeVcsStatus: ({ cwd }) =>
          SubscriptionRef.changes(revision).pipe(
            Stream.filterEffect(() =>
              projects.findActiveByWorkspaceRoot(cwd).pipe(
                Effect.orDie,
                Effect.map((p) => Option.isSome(p) && !turns.active(p.value.projectId)),
              ),
            ),
            Stream.mapEffect(() => status(cwd)),
            Stream.map((local) => ({ _tag: "snapshot" as const, local, remote: null })),
          ),
        "vcs.refreshStatus": ({ cwd }) =>
          status(cwd).pipe(
            Effect.map((local) => ({
              ...local,
              hasUpstream: false,
              aheadCount: 0,
              behindCount: 0,
              pr: null,
            })),
          ),
        "server.refreshProviders": () => Effect.succeed({ providers: config.providers }),
        subscribeProjectClones: () => Stream.concat(Stream.succeed([]), Stream.never),
        "server.discoverSourceControl": () =>
          Effect.succeed({
            versionControlSystems: [
              {
                kind: "git",
                label: "Git",
                implemented: true,
                status: "available",
                version: Option.none(),
                detail: Option.some("Virtual Git"),
                installHint: "Bundled with Nanocode",
              },
            ],
            sourceControlProviders: [],
          }),
        "server.reportClientActivity": () => Effect.void,
        subscribeServerLifecycle: () =>
          Stream.concat(
            Stream.fromIterable([
              {
                version: 1,
                sequence: 1,
                type: "welcome",
                payload: {
                  environment,
                  cwd: config.cwd,
                  projectName: environment.label,
                  bootstrapStatus: "complete",
                },
              },
              {
                version: 1,
                sequence: 2,
                type: "ready",
                payload: { environment, at: DateTime.formatIso(DateTime.nowUnsafe()) },
              },
            ] as const),
            Stream.never,
          ),
        "projects.ensureScratch": () =>
          create("Scratch", true).pipe(
            serial,
            Effect.map(({ projectId }) => ({ projectId })),
            Effect.mapError(
              (cause) => new OrchestrationDispatchCommandError({ cause, message: cause.message }),
            ),
          ),
        "orchestration.launchThread": Effect.fn("CloudThread.launch")(
          function* (input) {
            if (input.workspaceStrategy.type !== "root" || input.reuseExistingThread)
              return yield* Effect.fail("Only new root workspace threads are supported.");
            const {
              projectId,
              commandId,
              title,
              modelSelection,
              runtimeMode,
              interactionMode,
              initialMessage,
            } = input;
            const threadId = input.threadId ?? ThreadId.make(commandId);
            const { sequence } = yield* dispatch({
              type: "thread.create",
              threadId,
              projectId,
              commandId,
              title,
              modelSelection,
              runtimeMode,
              interactionMode,
              createdBy: "user",
              creationSource: input.creationSource ?? "web",
              branch: input.workspaceStrategy.branch ?? null,
              worktreePath: null,
              ...(input.group === undefined ? {} : { group: input.group }),
              ...(initialMessage
                ? {
                    initialMessage: {
                      ...initialMessage,
                      messageId:
                        initialMessage.messageId ?? MessageId.make(SecureRandom.uuidV4Unsafe()),
                    },
                  }
                : {}),
            });
            const { projection } = yield* snapshot(threadId);
            return { threadId, projection, sequence, resumed: false };
          },
          (effect, input) =>
            effect.pipe(
              serial,
              Effect.mapError(
                (cause) =>
                  new OrchestrationV2ThreadLaunchError({
                    cause,
                    commandId: input.commandId,
                    projectId: input.projectId,
                    message: typeof cause === "string" ? cause : cause.message,
                  }),
              ),
            ),
        ),
        "server.probe": () =>
          Effect.map(DateTime.now, (now) => ({ serverTime: DateTime.formatIso(now) })),
        "server.getConfig": () => Effect.sync(currentConfig),
        "server.getSettings": () => Effect.sync(currentSettings),
        "server.updateSettings": Effect.fn("CloudProject.updateSettings")(
          function* ({ patch, sparseResult, settingsDefaultsDigest }) {
            const next = applyServerSettingsPatch(readSettings(storage), patch);
            storage.kv.put("settings", yield* encodeSettings(next));
            yield* changed;
            return sparseResult === true &&
              settingsDefaultsDigest === SERVER_SETTINGS_DEFAULTS_DIGEST
              ? { ...next, sparseWire: true as const }
              : next;
          },
          serial,
          Effect.mapError(
            (cause) =>
              new ServerSettingsError({
                settingsPath: "kv:settings",
                operation: "write-file",
                cause,
              }),
          ),
        ),
        subscribeServerConfig: () =>
          SubscriptionRef.changes(revision).pipe(
            Stream.map(currentConfig),
            Stream.changesWith((a, b) => JSON.stringify(a.settings) === JSON.stringify(b.settings)),
            Stream.map((config) => ({ type: "snapshot" as const, version: 1 as const, config })),
          ),
        "projects.listEntries": ({ cwd, directoryPath }) =>
          workspace(cwd, directoryPath || undefined).pipe(
            Effect.flatMap((sh) =>
              virtualIO(async () => {
                const prefix = directoryPath ? directoryPath + "/" : "";
                return sh.entries(prefix);
              }),
            ),
            Effect.mapError(
              (cause) =>
                new ProjectListEntriesError({ cause, cwd, failure: "directory_list_failed" }),
            ),
          ),
        "projects.createNew": ({ name }) =>
          create(name).pipe(
            serial,
            Effect.mapError(
              (e) => new OrchestrationDispatchCommandError({ cause: e, message: e.message }),
            ),
          ),
        "projects.mutate": (mutation) =>
          update(mutation).pipe(
            serial,
            Effect.mapError(
              (e) =>
                new ProjectMutationError({
                  commandId: mutation.commandId,
                  message: typeof e === "string" ? e : e.message,
                }),
            ),
          ),
        "orchestration.dispatchCommand": (cmd) =>
          dispatch(cmd).pipe(
            serial,
            Effect.mapError(
              (e) =>
                new OrchestrationV2DispatchCommandError({
                  cause: e,
                  commandId: cmd.commandId,
                  commandType: cmd.type,
                  message: typeof e === "string" ? e : e.message,
                }),
            ),
          ),
        "orchestration.getTurnItem": ({ threadId, itemId }) =>
          projections.getTurnItem({ threadId, itemId }).pipe(
            serial,
            Effect.map((item) => ({ item })),
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetThreadProjectionError({
                  cause,
                  threadId,
                  message: "Could not load item.",
                }),
            ),
          ),
        "orchestration.getThreadProjection": ({ threadId }) =>
          snapshot(threadId).pipe(
            serial,
            Effect.map((x) => x.projection),
          ),
        "orchestration.subscribeShell": ({ requestCompletionMarker }) =>
          SubscriptionRef.changes(revision).pipe(
            Stream.mapEffect(() => shell("active")),
            synchronized(requestCompletionMarker),
          ),
        "orchestration.subscribeThread": (input) => {
          const threadDetailTriggers = SubscriptionRef.changes(turns.details).pipe(
            Stream.drop(1),
            Stream.filter((event) => event?.threadId === input.threadId),
          );
          if (input.acceptBoundedSnapshot !== true) {
            const triggers = SubscriptionRef.changes(revision).pipe(
              Stream.merge(threadDetailTriggers),
            );
            return triggers.pipe(
              Stream.mapEffect(() =>
                serial(
                  snapshot(input.threadId).pipe(
                    Effect.map(({ projection, schemaVersion: _, ...rest }) => ({
                      kind: "snapshot" as const,
                      ...rest,
                      projection: projectThreadProjectionForWire(projection, {
                        compactItemBodies: input.acceptCompactItemBodies === true,
                      }),
                    })),
                  ),
                ),
              ),
              synchronized(input.requestCompletionMarker),
            );
          }
          const loadBounded = () => {
            const pruneOffWindowMessages = input.acceptPrunedOffWindowMessages === true;
            return snapshot(input.threadId).pipe(
              Effect.map((snap) => ({
                snapshotSequence: snap.snapshotSequence,
                item: buildBoundedThreadStreamSnapshot({
                  ...snap,
                  compactTurnItems: input.acceptCompactTurnItems === true,
                  dedupeBodies: input.acceptDedupedBodies === true,
                  compactIds: input.acceptCompactIds === true,
                  compactItemBodies: input.acceptCompactItemBodies === true,
                  pruneOffWindowMessages,
                }),
              })),
            );
          };
          const toWireEvent = (stored: Parameters<typeof threadStreamEventItem>[0]) => {
            const item = threadStreamEventItem(stored);
            return input.acceptCompactItemBodies === true
              ? compactThreadStreamItemForWire(item)
              : item;
          };
          const readIncremental = (afterSequence: number) =>
            events.read({ threadId: input.threadId, afterSequence }).pipe(
              Stream.runCollect,
              Effect.map((chunk) => [...chunk]),
              Effect.mapError(
                (cause) =>
                  new OrchestrationV2GetThreadProjectionError({
                    cause,
                    threadId: input.threadId,
                    message: "Could not read thread events.",
                  }),
              ),
            );
          return Stream.unwrap(
            Effect.gen(function* () {
              let lastSeq = 0;
              let initial: ReadonlyArray<
                | ReturnType<typeof buildBoundedThreadStreamSnapshot>
                | ReturnType<typeof toWireEvent>
                | { readonly kind: "synchronized" }
              >;
              if (input.afterSequence !== undefined) {
                const replay = yield* serial(readIncremental(input.afterSequence));
                if (replay.length <= 128) {
                  lastSeq = replay.at(-1)?.sequence ?? input.afterSequence;
                  initial = replay.map(toWireEvent);
                } else {
                  const snap = yield* serial(loadBounded());
                  lastSeq = snap.snapshotSequence;
                  initial = [snap.item];
                }
              } else {
                const snap = yield* serial(loadBounded());
                lastSeq = snap.snapshotSequence;
                initial = [snap.item];
              }
              if (input.requestCompletionMarker === true) {
                initial = [...initial, { kind: "synchronized" as const }];
              }
              const liveTriggers = SubscriptionRef.changes(revision).pipe(
                Stream.merge(threadDetailTriggers),
              );
              const live = liveTriggers.pipe(
                Stream.mapEffect(() =>
                  serial(
                    readIncremental(lastSeq).pipe(
                      Effect.map((batch) => {
                        if (batch.length) lastSeq = batch.at(-1)!.sequence;
                        return batch.map(toWireEvent);
                      }),
                    ),
                  ),
                ),
                Stream.flatMap((batch) => Stream.fromIterable(batch)),
              );
              return Stream.fromIterable(initial).pipe(Stream.concat(live));
            }),
          );
        },
        "projects.readFile": ({ cwd, relativePath, allowMissing }) =>
          workspace(cwd, relativePath).pipe(
            Effect.flatMap((sh) =>
              virtualIO(async () => {
                const path = "/workspace/" + relativePath;
                const bytes = await readRpcBytes(await sh.read(path, !!allowMissing));
                if (!bytes)
                  return {
                    relativePath,
                    contents: "",
                    byteLength: 0,
                    truncated: false,
                    exists: false,
                  };

                return {
                  relativePath,
                  contents: new TextDecoder("utf-8", { fatal: true }).decode(bytes),
                  byteLength: bytes.length,
                  truncated: false,
                };
              }),
            ),
            Effect.mapError(
              (cause) =>
                new ProjectReadFileError({ cause, cwd, relativePath, failure: "operation_failed" }),
            ),
          ),
        "projects.writeFile": ({ cwd, relativePath, contents }) =>
          workspace(cwd, relativePath).pipe(
            Effect.flatMap((sh) =>
              virtualIO(() => sh.writeFile("/workspace/" + relativePath, contents)),
            ),
            Effect.tap(() => changed),
            serial,
            Effect.as({ relativePath }),
            Effect.mapError(
              (cause) =>
                new ProjectWriteFileError({
                  cause,
                  cwd,
                  relativePath,
                  failure: "operation_failed",
                }),
            ),
          ),
        "vcs.listRefs": ({ cwd, query, cursor = 0, limit = 100, refKind }) =>
          git(cwd, "listRefs", async (exec) => {
            const refs = (await exec("branch"))
              .split("\n")
              .filter(Boolean)
              .map((line) => ({
                name: line.slice(2),
                current: line.startsWith("*"),
                isDefault: line.slice(2) === "main",
                worktreePath: null,
              }))
              .filter((ref) => refKind !== "remote" && ref.name.includes(query ?? ""));
            return {
              refs: refs.slice(cursor, cursor + limit),
              isRepo: true,
              hasPrimaryRemote: false,
              nextCursor: cursor + limit < refs.length ? cursor + limit : null,
              totalCount: refs.length,
            };
          }),
        "vcs.createRef": ({ cwd, refName, switchRef }) =>
          git(cwd, "createRef", async (exec) => {
            await exec((switchRef ? "checkout -b " : "branch ") + branchArg(refName));
            return { refName };
          }),
        "vcs.switchRef": ({ cwd, refName }) =>
          git(cwd, "switchRef", async (exec) => {
            await exec("switch " + branchArg(refName));
            return { refName };
          }),
        "git.runStackedAction": ({
          cwd,
          action,
          actionId,
          commitMessage,
          filePaths,
          featureBranch,
          expectedBranch,
        }) =>
          Stream.fromEffect(
            git<GitActionProgressEvent>(cwd, "commit", async (exec) => {
              if (
                action !== "commit" ||
                !commitMessage ||
                filePaths ||
                featureBranch ||
                commitMessage.includes("\0")
              )
                throw new Error("Expected a local all-files commit");
              if (expectedBranch && (await exec("branch --show-current")) !== expectedBranch)
                throw new Error("Branch moved");
              await exec("add -A");
              await exec("commit -m '" + commitMessage.replaceAll("'", "'\\''") + "'");
              const skipped = { status: "skipped_not_requested" as const };
              return {
                kind: "action_finished",
                actionId,
                cwd,
                action,
                result: {
                  action,
                  branch: skipped,
                  push: skipped,
                  pr: skipped,
                  commit: { status: "created", commitSha: await exec("rev-parse HEAD") },
                  toast: { title: "Committed locally", cta: { kind: "none" } },
                },
              };
            }),
          ),
        "vcs.init": ({ cwd, kind }) =>
          workspace(cwd).pipe(
            Effect.flatMap((sh) =>
              virtualIO(async () => {
                if ((kind && kind !== "git") || (await sh.exec("git init")).exitCode !== 0)
                  throw new Error("Git initialization failed.");
              }),
            ),
            serial,
            Effect.tapError(Effect.logError),
            Effect.mapError(
              () =>
                new VcsUnsupportedOperationError({
                  kind: kind ?? "git",
                  operation: "init",
                  detail: "Unable to initialize virtual Git repository.",
                }),
            ),
          ),
      });
    }),
  );
