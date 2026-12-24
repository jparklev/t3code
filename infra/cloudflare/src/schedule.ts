import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { ScheduledTaskId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  scheduledTaskThreadMode,
  type ScheduledTask,
  type ScheduledTaskUpsertInput,
} from "@t3tools/contracts/scheduledTask";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as SqlClient from "effect/sql/SqlClient";
import { Board, type Contracts } from "nanocode-ts";
import { Sql } from "nanocode-ts/cloudflare";
import boardModule from "nanocode-ts/nanocode_board.wasm";
import { ProjectStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import {
  currentFixedTimeSlot,
  isMissedFixedTimeRun,
  isSameSchedule,
  nextScheduledRunAt,
} from "../../../apps/server/src/scheduledTasks/Schedule.ts";
import {
  describeFailedWebhookFilter,
  findFailedWebhookFilter,
} from "../../../apps/server/src/scheduledTasks/webhookFilter.ts";
import {
  renderWebhookPrompt,
  type WebhookRequest,
} from "../../../apps/server/src/scheduledTasks/webhookTemplate.ts";
import {
  constantTimeEquals,
  verifyWebhookSignature,
} from "../../../apps/server/src/scheduledTasks/webhookVerification.ts";
import { reasoning } from "./models.ts";
import { digest } from "./revisions.ts";

export const watchSetTool: Contracts.HostTool = {
  name: "watch_set",
  effect: "idempotent",
  description:
    "Arm, update, list, or remove a persistent background watch bound to this thread so you can end your turn instead of polling in a loop. " +
    "To arm: action 'set' (the default) with id, prompt, and everyMs (>= 60000) or runAt; 'remove' takes id. " +
    "On each tick, gateScript runs at 0 LLM tokens (in project WASM, '@board:fleet-feedback', or '@hand:<name>:<shell cmd>'). " +
    "Non-zero exit skips the wake; exit 0 wakes this thread with stdout appended to prompt. " +
    "Watches wait while a turn runs in this thread (not sibling threads in the same project), so a past nextRunAt and lastRunStatus 'never' mean the first check runs after this turn ends. Remove the watch once handled.",
  parameters: {
    type: "object",
    additionalProperties: false,
    properties: {
      action: { type: "string", enum: ["set", "remove", "list"], description: "Default 'set'." },
      id: {
        type: "string",
        description: "Short key unique within this thread (1-64 chars: letters, digits, ., _, -).",
      },
      everyMs: {
        type: "integer",
        minimum: 60000,
        description: "Interval in ms (min 60000, e.g. 120000 for 2m). Use instead of runAt.",
      },
      runAt: {
        type: "string",
        description: "ISO-8601 timestamp for a one-shot wake instead of an interval.",
      },
      gateScript: {
        type: "string",
        description:
          "Optional 0-token gate: WASM shell, '@board:fleet-feedback', or '@hand:<name>:<cmd>'. Exit 0 wakes this thread with stdout.",
      },
      prompt: {
        type: "string",
        description: "Wake message sent to this thread when the watch fires (required for set).",
      },
      title: { type: "string", description: "Optional short title (default: 'Watch <id>')." },
    },
  },
};

const prefix = "scheduled-task:";
const maxInterval = 366 * 24 * 60 * 60 * 1000;
const settledPrefix = "schedule-settled:";
const leaseMs = 60 * 60 * 1000;
const uuid = () => SecureRandom.uuidV4Unsafe().replace(/-/g, "");

export const supported = (
  instances: readonly string[],
  target: Pick<ScheduledTask, "modelSelection" | "runtimeMode" | "interactionMode">,
) =>
  instances.includes(target.modelSelection.instanceId) &&
  !!reasoning(target.modelSelection) &&
  target.runtimeMode === "full-access" &&
  target.interactionMode === "default";

function nextRunAt(
  task: Pick<ScheduledTask, "enabled" | "schedule">,
  now: DateTime.Utc,
  due?: string | null,
) {
  if (task.schedule.type === "webhook") return null;
  const next = task.enabled
    ? nextScheduledRunAt(task.schedule, now, due ? DateTime.makeUnsafe(due) : undefined)
    : null;
  return next && DateTime.formatIso(next);
}

type Override = { readonly prompt: string; readonly boardTaskId: string };
type Gate = { readonly ok: boolean; readonly exitCode: number; readonly output?: string };
type Settled = { readonly claim: string; readonly outcome: Board.Outcome };

// Callers hold the environment permit, so no turn starts or ends during these operations.
// runNow and the effects tick returns take the permit themselves, because gates run without it.
export const makeSchedule = Effect.fn("Schedule.make")(function* <E extends { message: string }, R>(
  storage: DurableObjectStorage,
  instances: readonly string[],
  turns: {
    active: (projectId: string) => boolean;
    activeThread: (threadId: ThreadId) => boolean;
    pending: () => boolean;
    launching: () => boolean;
    changed: Effect.Effect<void>;
    start: (task: ScheduledTask, promptOverride?: string) => Effect.Effect<ThreadId, E | string, R>;
    runGate: (projectId: string, script: string) => Effect.Effect<Gate>;
    serial: <A, F, S>(effect: Effect.Effect<A, F, S>) => Effect.Effect<A, F, S>;
  },
) {
  const sql = yield* SqlClient.SqlClient;
  const projects = yield* ProjectStoreV2;
  const projections = yield* ProjectionStoreV2;
  const digestService = yield* Digest.Digest;
  const macService = yield* Mac.Mac;

  let boardPromise: Promise<Board.Board> | undefined;
  const openBoard = () =>
    (boardPromise ??= Board.open({
      module: boardModule,
      sql: Sql.create(storage),
      scope: "schedules",
      actor: "agent:scheduler",
    }).then(async (board) => {
      await board.setTextLimit(null, { key: "schedules-text-limit" }).catch(() => {});
      return board;
    }));

  const kv = storage.kv;
  const find = (id: ScheduledTaskId) => kv.get<ScheduledTask>(prefix + id);
  const put = (task: ScheduledTask) => (kv.put(prefix + task.id, task), task);
  const list = () =>
    Array.from(kv.list<ScheduledTask>({ prefix }), ([, task]) => task).toSorted((a, b) =>
      b.createdAt.localeCompare(a.createdAt),
    );
  const load = Effect.fn("Schedule.load")(function* (id: ScheduledTaskId) {
    return find(id) ?? (yield* Effect.fail("Scheduled task not found."));
  });

  const isBusy = (task: Pick<ScheduledTask, "projectId" | "threadId">) =>
    task.threadId ? turns.activeThread(task.threadId) : turns.active(task.projectId);

  const gating = new Set<ScheduledTaskId>();

  // Finished runs are stored with the turn, then settled here. A restart in between can't lose the
  // outcome, which would run the same webhook delivery again when its lease lapsed.
  const settle = async () => {
    try {
      const board = await openBoard();
      for (const [key, { claim, outcome }] of Array.from(
        kv.list<Settled>({ prefix: settledPrefix }),
      )) {
        await board.finish(key.slice(settledPrefix.length), claim, outcome);
        kv.delete(key);
      }
    } catch {
      // The rest stay stored for the next alarm.
    }
  };

  const arm = Effect.promise(async () => {
    await settle();
    const readyWebhook =
      !turns.pending() &&
      (await (await openBoard()).ready({ label: ["kind", "webhook"] })).some((entry) => {
        const task = entry.labels.task_id
          ? find(ScheduledTaskId.make(entry.labels.task_id))
          : undefined;
        if (task) return !isBusy(task) && !gating.has(task.id);
        return Boolean(entry.labels.project_id && !turns.active(entry.labels.project_id));
      });
    if (turns.pending() || readyWebhook)
      return storage.setAlarm(DateTime.toEpochMillis(DateTime.nowUnsafe()));
    const next = list()
      .flatMap((task) => (isBusy(task) || gating.has(task.id) ? [] : (task.nextRunAt ?? [])))
      // If a restart interrupts a gate or a launch, this alarm runs it again.
      .concat(
        turns.launching()
          ? DateTime.formatIso(DateTime.add(DateTime.nowUnsafe(), { seconds: 5 }))
          : [],
        gating.size ? DateTime.formatIso(DateTime.add(DateTime.nowUnsafe(), { minutes: 1 })) : [],
      )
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
    if (input.schedule.type === "interval" && input.schedule.everyMs > maxInterval)
      return yield* Effect.fail("Choose an interval of at most 366 days.");
    if (
      input.workspaceStrategy.type !== "root" ||
      input.workspaceStrategy.branch ||
      input.sendMode === "auto" ||
      (input.createdBy && input.createdBy !== "user" && input.createdBy !== "agent")
    )
      return yield* Effect.fail(
        "Scheduled tasks here run in the current checkout and wait for the active turn.",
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
    const stored = prior ? scheduledTaskThreadMode(prior) : "new_thread";
    const threadMode =
      input.threadMode ?? (stored === "new_thread" && input.threadId ? "continue" : stored);
    const threadId = threadMode === "new_thread" ? null : (input.threadId ?? priorThread);
    if (threadId && (yield* projections.findThread(threadId))?.projectId !== input.projectId)
      return yield* Effect.fail("Choose a thread in this project.");

    let schedule: ScheduledTask["schedule"];
    let webhook: ScheduledTask["webhook"] | undefined;
    if (input.schedule.type === "webhook") {
      const token = kv.get<string>("webhook-token:" + id) ?? uuid();
      kv.put("webhook-token:" + id, token);
      const sig = input.schedule.signature;
      let signature =
        sig === null
          ? null
          : sig
            ? { header: sig.header, prefix: sig.prefix, encoding: sig.encoding }
            : prior?.schedule.type === "webhook"
              ? prior.schedule.signature
              : null;
      if (sig === null) kv.delete("webhook-secret:" + id);
      else if (sig?.secret) kv.put("webhook-secret:" + id, sig.secret);
      const hasSecret = Boolean(signature && kv.get<string>("webhook-secret:" + id));
      if (sig && !hasSecret)
        return yield* Effect.fail("Webhook signature verification requires a secret.");
      if (!hasSecret) signature = null;
      schedule = {
        type: "webhook",
        signature,
        ...(input.schedule.maxDeliveryAgeMinutes !== undefined
          ? { maxDeliveryAgeMinutes: input.schedule.maxDeliveryAgeMinutes }
          : {}),
        ...(input.schedule.dedupe !== undefined ? { dedupe: input.schedule.dedupe } : {}),
        ...(input.schedule.filters !== undefined ? { filters: input.schedule.filters } : {}),
      };
      webhook = { path: `/api/hooks/${encodeURIComponent(id)}/${token}`, url: null, hasSecret };
    } else {
      kv.delete("webhook-token:" + id);
      kv.delete("webhook-secret:" + id);
      schedule =
        input.schedule.type === "once"
          ? { type: "once", runAt: DateTime.formatIso(DateTime.makeUnsafe(input.schedule.runAt)) }
          : input.schedule;
    }

    const gateScript =
      input.gateScript === null ? undefined : (input.gateScript ?? prior?.gateScript);
    const kept =
      prior?.enabled === input.enabled && isSameSchedule(prior.schedule, schedule)
        ? prior
        : undefined;
    if (!kept) yield* requireFuture({ enabled: input.enabled, schedule }, now);

    const { gateScript: _g, webhook: _w, ...rest } = prior ?? ({} as Partial<ScheduledTask>);
    const task = put({
      lastRunAt: null,
      lastRunStatus: "never",
      lastRunError: null,
      runCount: 0,
      createdAt: at,
      createdBy: input.createdBy ?? "user",
      ...rest,
      id,
      title: input.title,
      prompt: input.prompt,
      enabled: input.enabled,
      schedule,
      projectId: input.projectId,
      threadId,
      threadMode,
      sendMode: "queue",
      workspaceStrategy: { type: "root" },
      modelSelection: input.modelSelection,
      runtimeMode: input.runtimeMode,
      interactionMode: input.interactionMode,
      creationSource: input.creationSource ?? "web",
      updatedAt: at,
      nextRunAt: kept ? kept.nextRunAt : nextRunAt({ enabled: input.enabled, schedule }, now),
      ...(gateScript ? { gateScript } : {}),
      ...(webhook ? { webhook } : {}),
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

  const remove = Effect.fn("Schedule.remove")(function* (
    id: ScheduledTaskId,
    allowRunning = false,
  ) {
    if (!allowRunning && find(id)?.lastRunStatus === "running")
      return yield* Effect.fail("Wait for the active run before deleting this task.");
    const active = kv.get<{ boardTaskId: string; claim: string }>("schedule-board:" + id);
    if (active) yield* finishBoard(active.boardTaskId, active.claim, { done: "removed" });
    for (const p of [prefix, "webhook-token:", "webhook-secret:", "schedule-board:"])
      kv.delete(p + id);
    yield* rearm;
    return { id };
  });

  const finishBoard = (boardTaskId: string, claim: string, outcome: Board.Outcome) =>
    Effect.promise(() =>
      openBoard()
        .then((board) => board.finish(boardTaskId, claim, outcome))
        .catch(() => {}),
    );

  const run = Effect.fn("Schedule.run")(function* (
    task: ScheduledTask,
    now: DateTime.Utc,
    override?: Override,
    gate?: Gate,
  ) {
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
    const boardTaskId =
      override?.boardTaskId ?? `${task.id}:${DateTime.toEpochMillis(now)}:${attempt.runCount}`;
    const claim = yield* Effect.promise(async () => {
      const board = await openBoard();
      if (!override?.boardTaskId) {
        await board.post(
          {
            id: boardTaskId,
            spec: override?.prompt ?? task.prompt,
            labels: { task_id: task.id, project_id: task.projectId, kind: task.schedule.type },
          },
          { key: boardTaskId },
        );
      }
      const claimed = await board.claim(boardTaskId, { leaseMs });
      return claimed.ok ? claimed.claim : undefined;
    });

    if (!claim) {
      if (override) return { task };
      const lastRunError = "Could not claim this run.";
      const saved = put({ ...attempt, lastRunStatus: "failed", lastRunError });
      yield* turns.changed;
      return { task: saved };
    }
    if (gate && !gate.ok) {
      yield* finishBoard(boardTaskId, claim, { done: `gate-skipped (exit ${gate.exitCode})` });
      const saved = put({ ...attempt, lastRunStatus: "succeeded", lastRunError: null });
      yield* turns.changed;
      return { task: saved };
    }

    const gateOutput = gate?.output?.trim();
    const basePrompt = override?.prompt ?? task.prompt;
    const prompt = gateOutput ? `${basePrompt}\n\nGate output:\n${gateOutput}` : basePrompt;
    kv.put("schedule-board:" + task.id, { boardTaskId, claim });
    const saved = yield* turns.start(task, prompt).pipe(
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
        Effect.gen(function* () {
          const message = typeof cause === "string" ? cause : cause.message;
          kv.delete("schedule-board:" + task.id);
          yield* finishBoard(boardTaskId, claim, { failed: message });
          return put({ ...attempt, lastRunStatus: "failed", lastRunError: message });
        }),
      ),
    );
    yield* turns.changed;
    return { task: saved };
  });

  const requireIdle = (id: ScheduledTaskId) =>
    Effect.flatMap(load(id), (task) =>
      gating.has(id)
        ? Effect.fail("This task is already checking its gate.")
        : isBusy(task)
          ? Effect.fail(
              task.threadId
                ? "This thread already has an active turn."
                : "This project already has an active turn.",
            )
          : Effect.succeed(task),
    );

  // Runs the gate without the permit, then `next` with it. The task stays marked until `next` holds
  // the permit, so nothing else can start it in between.
  const withGate = <A, F, S>(
    task: ScheduledTask,
    next: (gate?: Gate) => Effect.Effect<A, F, S>,
  ) => {
    const unmark = Effect.sync(() => gating.delete(task.id));
    return Effect.gen(function* () {
      const gate = task.gateScript
        ? yield* turns.runGate(task.projectId, task.gateScript)
        : undefined;
      return yield* turns.serial(
        unmark.pipe(
          Effect.andThen(next(gate)),
          Effect.tap(() => arm),
        ),
      );
    }).pipe(Effect.ensuring(unmark));
  };

  const runNow = Effect.fn("Schedule.runNow")(function* (id: ScheduledTaskId) {
    const task = yield* turns.serial(
      requireIdle(id).pipe(Effect.tap(() => Effect.sync(() => gating.add(id)))),
    );
    return yield* withGate(task, (gate) =>
      Effect.gen(function* () {
        return yield* run(yield* requireIdle(id), yield* DateTime.now, undefined, gate);
      }),
    );
  });

  // The task can change while its gate runs, so check again that it's due.
  const runGated = (task: ScheduledTask, override?: Override) =>
    withGate(task, (gate) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const current = find(task.id);
        const due =
          override || (current?.nextRunAt && current.nextRunAt <= DateTime.formatIso(now));
        if (current?.enabled && due && current.gateScript === task.gateScript && !isBusy(current))
          yield* run(current, now, override, gate);
      }),
    );

  const handleWebhook = Effect.fn("Schedule.handleWebhook")(function* (
    rawTaskId: string,
    token: string,
    request: WebhookRequest,
    rawBody: Uint8Array,
  ) {
    const id = ScheduledTaskId.make(rawTaskId);
    const task = find(id);
    const expected = kv.get<string>("webhook-token:" + id);
    if (!task || task.schedule.type !== "webhook" || !expected)
      return { status: 404, body: { error: "Unknown webhook." } };
    if (
      !(yield* constantTimeEquals(token, expected).pipe(
        Effect.provideService(Digest.Digest, digestService),
      ))
    )
      return { status: 401, body: { error: "Invalid webhook token." } };
    if (!task.enabled) return { status: 409, body: { error: "Webhook task is disabled." } };
    if (task.schedule.signature) {
      const secret = kv.get<string>("webhook-secret:" + id);
      const ok =
        Boolean(secret) &&
        (yield* verifyWebhookSignature({
          signature: task.schedule.signature,
          secret: secret!,
          headers: request.headers,
          body: rawBody,
        }).pipe(Effect.provideService(Mac.Mac, macService)));
      if (!ok) return { status: 401, body: { error: "Invalid webhook signature." } };
    }
    const failed = task.schedule.filters?.length
      ? findFailedWebhookFilter(task.schedule.filters, request)
      : null;
    if (failed)
      return {
        status: 202,
        body: { status: "filtered", reason: describeFailedWebhookFilter(failed) },
      };

    const rendered = renderWebhookPrompt(task.prompt, request, uuid().slice(0, 12));
    const deliveryId = `webhook:${id}:${uuid()}`;
    const replayRendered = task.schedule.dedupe?.replayKey
      ? renderWebhookPrompt(task.schedule.dedupe.replayKey, request, "", true)
      : undefined;
    const key =
      replayRendered && !replayRendered.missing.length && replayRendered.prompt
        ? `replay:${id}:${yield* Effect.promise(() => digest(new TextEncoder().encode(replayRendered.prompt)))}`
        : deliveryId;
    const posted = yield* Effect.promise(async () =>
      (await openBoard()).post(
        {
          id: deliveryId,
          spec: rendered.prompt,
          labels: { task_id: id, project_id: task.projectId, kind: "webhook" },
        },
        { key },
      ),
    );
    if (!posted.ok)
      return posted.rejection.kind === "Exists"
        ? { status: 202, body: { status: "duplicate" } }
        : { status: 500, body: { error: `Board rejected webhook: ${posted.rejection.kind}` } };
    if (posted.found) return { status: 202, body: { status: "duplicate" } };
    yield* arm;
    return { status: 202, body: { status: "accepted", deliveryId } };
  });

  // Starts what's due, and returns the runs whose gates must go first, outside the permit.
  const tick = Effect.gen(function* () {
    yield* Effect.promise(settle);
    const gated: Effect.Effect<void, never, R>[] = [];
    const start = (task: ScheduledTask, override?: Override) =>
      Effect.suspend(() => {
        if (!task.gateScript) return Effect.asVoid(run(task, now, override));
        gating.add(task.id);
        gated.push(runGated(task, override));
        return Effect.void;
      });
    const now = yield* DateTime.now;
    const at = DateTime.formatIso(now);
    const webhooks = yield* Effect.promise(async () =>
      (await openBoard()).ready({ label: ["kind", "webhook"] }),
    );
    for (const entry of webhooks) {
      const { task_id: taskId, project_id: projectId } = entry.labels;
      if (!taskId || !projectId) continue;
      const task = find(ScheduledTaskId.make(taskId));
      if (!task?.enabled) {
        yield* Effect.promise(async () => (await openBoard()).cancel(entry.id, "task-disabled"));
        continue;
      }
      if (isBusy(task) || gating.has(task.id)) continue;
      yield* start(task, { prompt: entry.spec, boardTaskId: entry.id });
    }
    const due = list()
      .filter((task) => task.nextRunAt && task.nextRunAt <= at)
      .toSorted((a, b) => (a.nextRunAt ?? "").localeCompare(b.nextRunAt ?? ""));
    for (const task of due) {
      if (isBusy(task) || gating.has(task.id)) continue;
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
      } else yield* start(task);
    }
    return gated;
  });

  const finish = (id: ScheduledTaskId, error: string | null) => {
    const active = kv.get<{ boardTaskId: string; claim: string }>("schedule-board:" + id);
    if (active) {
      kv.delete("schedule-board:" + id);
      kv.put<Settled>(settledPrefix + active.boardTaskId, {
        claim: active.claim,
        outcome: error ? { failed: error } : { done: "completed" },
      });
    }
    const task = find(id);
    if (task?.lastRunStatus !== "running") return;
    if (
      !error &&
      task.schedule.type === "once" &&
      task.lastRunAt &&
      task.lastRunAt >= task.schedule.runAt
    )
      kv.delete(prefix + id);
    else put({ ...task, lastRunStatus: error ? "failed" : "succeeded", lastRunError: error });
  };

  return { find, list, upsert, setEnabled, remove, runNow, handleWebhook, tick, arm, finish };
});
