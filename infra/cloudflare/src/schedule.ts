import type { DurableObjectStorage } from "@cloudflare/workers-types";
import {
  ScheduledTaskId,
  scheduledTaskThreadMode,
  type ScheduledTask,
  type ScheduledTaskUpsertInput,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as SqlClient from "effect/sql/SqlClient";
import { ProjectStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import {
  currentFixedTimeSlot,
  isMissedFixedTimeRun,
  isSameSchedule,
  nextScheduledRunAt,
} from "../../../apps/server/src/scheduledTasks/Schedule.ts";
import { reasoning } from "./models.ts";

const prefix = "scheduled-task:";
const maxInterval = 366 * 24 * 60 * 60 * 1000;

export const supported = (
  instances: readonly string[],
  target: Pick<ScheduledTask, "modelSelection" | "runtimeMode" | "interactionMode">,
) =>
  instances.includes(target.modelSelection.instanceId) &&
  !!reasoning(target.modelSelection) &&
  target.runtimeMode === "full-access" &&
  target.interactionMode === "default";

// Workers run in UTC, so fixed times are UTC. Clients show the zone beside them.
function nextRunAt(
  task: Pick<ScheduledTask, "enabled" | "schedule">,
  now: DateTime.Utc,
  due?: string | null,
) {
  const next = task.enabled
    ? nextScheduledRunAt(task.schedule, now, due ? DateTime.makeUnsafe(due) : undefined)
    : null;
  return next && DateTime.formatIso(next);
}

// Callers hold the environment permit, so no turn starts or ends during these operations.
export const makeSchedule = Effect.fn("Schedule.make")(function* <E extends { message: string }, R>(
  storage: DurableObjectStorage,
  instances: readonly string[],
  turns: {
    active: (projectId: string) => boolean;
    pending: () => boolean;
    changed: Effect.Effect<void>;
    start: (task: ScheduledTask) => Effect.Effect<ThreadId, E | string, R>;
  },
) {
  const sql = yield* SqlClient.SqlClient;
  const projects = yield* ProjectStoreV2;
  const projections = yield* ProjectionStoreV2;
  const find = (id: ScheduledTaskId) => storage.kv.get<ScheduledTask>(prefix + id);
  const put = (task: ScheduledTask) => {
    storage.kv.put(prefix + task.id, task);
    return task;
  };
  const list = () =>
    Array.from(storage.kv.list<ScheduledTask>({ prefix }), ([, task]) => task).toSorted((a, b) =>
      b.createdAt.localeCompare(a.createdAt),
    );
  const load = Effect.fn("Schedule.load")(function* (id: ScheduledTaskId) {
    return find(id) ?? (yield* Effect.fail("Scheduled task not found."));
  });
  // Active projects wake their blocked schedules when they finish.
  const arm = Effect.promise(async () => {
    if (turns.pending()) return storage.setAlarm(DateTime.toEpochMillis(DateTime.nowUnsafe()));
    const next = list()
      .flatMap((task) => (turns.active(task.projectId) ? [] : (task.nextRunAt ?? [])))
      .toSorted()[0];
    await (next
      ? storage.setAlarm(DateTime.toEpochMillis(DateTime.makeUnsafe(next)))
      : storage.deleteAlarm());
  });
  const rearm = Effect.andThen(arm, turns.changed);
  const requireFuture = (task: Pick<ScheduledTask, "enabled" | "schedule">, now: DateTime.Utc) =>
    task.enabled && task.schedule.type === "once" && !nextRunAt(task, now)
      ? Effect.fail("The run time has passed. Pick a time in the future.")
      : Effect.void;

  const upsert = Effect.fn("Schedule.upsert")(function* (input: ScheduledTaskUpsertInput) {
    if (input.schedule.type === "webhook")
      return yield* Effect.fail("Webhook schedules are not supported.");
    if (input.schedule.type === "interval" && input.schedule.everyMs > maxInterval)
      return yield* Effect.fail("Choose an interval of at most 366 days.");
    if (
      input.workspaceStrategy.type !== "root" ||
      input.workspaceStrategy.branch ||
      input.gateScript ||
      input.sendMode === "auto" ||
      (input.createdBy && input.createdBy !== "user")
    )
      return yield* Effect.fail(
        "Scheduled tasks here run in the current checkout, and wait for the active turn. Gate scripts are not supported.",
      );
    if (!supported(instances, input))
      return yield* Effect.fail("Select an available model in full-access, default mode.");
    if (Option.isNone(yield* projects.get(input.projectId)))
      return yield* Effect.fail("Unknown project.");
    const now = yield* DateTime.now;
    const at = DateTime.formatIso(now);
    const id =
      input.id ?? ScheduledTaskId.make(prefix + (input.commandId ?? SecureRandom.uuidV4Unsafe()));
    const prior = find(id);
    if (prior?.lastRunStatus === "running" && prior.projectId !== input.projectId)
      return yield* Effect.fail("Wait for the active run before moving this task.");
    if (!prior && input.requireExisting) return yield* Effect.fail("Scheduled task not found.");
    const priorThread =
      input.unbindThread || prior?.projectId !== input.projectId ? null : prior.threadId;
    const bound = input.threadId ?? priorThread;
    const stored = prior ? scheduledTaskThreadMode(prior) : "new_thread";
    const threadMode =
      input.threadMode ?? (stored === "new_thread" && input.threadId ? "continue" : stored);
    const threadId = threadMode === "new_thread" ? null : bound;
    if (threadId && (yield* projections.findThread(threadId))?.projectId !== input.projectId)
      return yield* Effect.fail("Choose a thread in this project.");
    const { title, prompt, enabled, projectId, modelSelection, runtimeMode, interactionMode } =
      input;
    const schedule =
      input.schedule.type === "once"
        ? {
            type: "once" as const,
            runAt: DateTime.formatIso(DateTime.makeUnsafe(input.schedule.runAt)),
          }
        : input.schedule;
    // Editing a title or prompt must not postpone or repeat a run.
    const kept =
      prior?.enabled === enabled && isSameSchedule(prior.schedule, schedule) ? prior : undefined;
    if (!kept) yield* requireFuture({ enabled, schedule }, now);
    const task = put({
      lastRunAt: null,
      lastRunStatus: "never",
      lastRunError: null,
      runCount: 0,
      createdAt: at,
      createdBy: "user",
      ...prior,
      id,
      title,
      prompt,
      enabled,
      schedule,
      projectId,
      threadId,
      threadMode,
      sendMode: "queue",
      workspaceStrategy: { type: "root" },
      modelSelection,
      runtimeMode,
      interactionMode,
      creationSource: input.creationSource ?? "web",
      updatedAt: at,
      nextRunAt: kept ? kept.nextRunAt : nextRunAt({ enabled, schedule }, now),
    });
    yield* rearm;
    return { task };
  });

  const setEnabled = Effect.fn("Schedule.setEnabled")(function* (
    id: ScheduledTaskId,
    enabled: boolean,
  ) {
    const prior = yield* load(id);
    if (prior.enabled === enabled) return { task: prior };
    const now = yield* DateTime.now;
    const next = { ...prior, enabled, updatedAt: DateTime.formatIso(now) };
    yield* requireFuture(next, now);
    const task = put({ ...next, nextRunAt: nextRunAt(next, now) });
    yield* rearm;
    return { task };
  });

  const remove = Effect.fn("Schedule.remove")(function* (id: ScheduledTaskId) {
    if (find(id)?.lastRunStatus === "running")
      return yield* Effect.fail("Wait for the active run before deleting this task.");
    storage.kv.delete(prefix + id);
    yield* rearm;
    return { id };
  });

  const run = Effect.fn("Schedule.run")(function* (task: ScheduledTask, now: DateTime.Utc) {
    const at = DateTime.formatIso(now);
    const attempt = {
      ...task,
      updatedAt: at,
      lastRunAt: at,
      runCount: task.runCount + 1,
      nextRunAt:
        task.nextRunAt && task.nextRunAt <= at
          ? nextRunAt(task, now, task.nextRunAt)
          : task.nextRunAt,
    };
    // One commit holds the run and the advanced schedule, so a crash cannot repeat a slot.
    const saved = yield* turns.start(task).pipe(
      Effect.map((threadId) =>
        put({
          ...attempt,
          threadId: scheduledTaskThreadMode(task) === "new_thread" ? null : threadId,
          lastRunStatus: "running",
          lastRunError: null,
        }),
      ),
      sql.withTransaction,
      Effect.catch((cause) =>
        Effect.sync(() =>
          put({
            ...attempt,
            lastRunStatus: "failed",
            lastRunError: typeof cause === "string" ? cause : cause.message,
          }),
        ),
      ),
    );
    yield* turns.changed;
    return { task: saved };
  });

  const runNow = Effect.fn("Schedule.runNow")(function* (id: ScheduledTaskId) {
    const task = yield* load(id);
    if (turns.active(task.projectId))
      return yield* Effect.fail("This project already has an active turn.");
    const result = yield* run(task, yield* DateTime.now);
    yield* arm;
    return result;
  });

  // Start the oldest due task per free project.
  const tick = Effect.gen(function* () {
    const now = yield* DateTime.now;
    const at = DateTime.formatIso(now);
    const due = list()
      .filter((task) => task.nextRunAt && task.nextRunAt <= at)
      .toSorted((a, b) => (a.nextRunAt ?? "").localeCompare(b.nextRunAt ?? ""));
    for (const task of due) {
      if (turns.active(task.projectId)) continue;
      if (
        task.nextRunAt &&
        isMissedFixedTimeRun(task.schedule, DateTime.makeUnsafe(task.nextRunAt), now) &&
        !currentFixedTimeSlot(task.schedule, now)
      ) {
        put({
          ...task,
          updatedAt: at,
          nextRunAt: nextRunAt(task, now),
          lastRunStatus: "failed",
          lastRunError: "Missed a scheduled run because the environment was busy or unavailable.",
        });
        yield* turns.changed;
      } else yield* run(task, now);
    }
  });

  const finish = (id: ScheduledTaskId, error: string | null) => {
    const task = find(id);
    if (task?.lastRunStatus !== "running") return;
    if (
      !error &&
      task.schedule.type === "once" &&
      task.lastRunAt &&
      task.lastRunAt >= task.schedule.runAt
    )
      storage.kv.delete(prefix + id);
    else put({ ...task, lastRunStatus: error ? "failed" : "succeeded", lastRunError: error });
  };
  return { list, upsert, setEnabled, remove, runNow, tick, arm, finish };
});
