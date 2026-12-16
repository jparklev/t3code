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
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as SqlClient from "effect/sql/SqlClient";
import { Board } from "nanocode-ts";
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

const prefix = "scheduled-task:";
const webhookTokenPrefix = "webhook-token:";
const webhookSecretPrefix = "webhook-secret:";
const activeBoardPrefix = "schedule-board:";
const maxInterval = 366 * 24 * 60 * 60 * 1000;
const leaseMs = 60 * 60 * 1000;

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
  if (task.schedule.type === "webhook") return null;
  const next = task.enabled
    ? nextScheduledRunAt(task.schedule, now, due ? DateTime.makeUnsafe(due) : undefined)
    : null;
  return next && DateTime.formatIso(next);
}

function randomUrlToken(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(24));
  return btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}

async function sha256Hex(text: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export type WebhookHttpResult = {
  readonly status: number;
  readonly body: Record<string, unknown>;
};

// Callers hold the environment permit, so no turn starts or ends during these operations.
export const makeSchedule = Effect.fn("Schedule.make")(function* <E extends { message: string }, R>(
  storage: DurableObjectStorage,
  instances: readonly string[],
  turns: {
    active: (projectId: string) => boolean;
    pending: () => boolean;
    changed: Effect.Effect<void>;
    start: (task: ScheduledTask, promptOverride?: string) => Effect.Effect<ThreadId, E | string, R>;
    runGate: (
      projectId: string,
      script: string,
    ) => Effect.Effect<{ ok: boolean; exitCode: number; output: string }>;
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

  const hasReadyWebhook = async () => {
    const board = await openBoard();
    const ready = await board.ready({ label: ["kind", "webhook"] });
    return ready.some((entry) => {
      const projectId = entry.labels.project_id;
      return Boolean(projectId) && !turns.active(projectId!);
    });
  };

  // Active projects wake their blocked schedules when they finish.
  const arm = Effect.promise(async () => {
    if (turns.pending() || (await hasReadyWebhook())) {
      await storage.setAlarm(DateTime.toEpochMillis(DateTime.nowUnsafe()));
      return;
    }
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
    const bound = input.threadId ?? priorThread;
    const stored = prior ? scheduledTaskThreadMode(prior) : "new_thread";
    const threadMode =
      input.threadMode ?? (stored === "new_thread" && input.threadId ? "continue" : stored);
    const threadId = threadMode === "new_thread" ? null : bound;
    if (threadId && (yield* projections.findThread(threadId))?.projectId !== input.projectId)
      return yield* Effect.fail("Choose a thread in this project.");
    const { title, prompt, enabled, projectId, modelSelection, runtimeMode, interactionMode } =
      input;

    let schedule: ScheduledTask["schedule"];
    let webhook: ScheduledTask["webhook"] | undefined;
    if (input.schedule.type === "webhook") {
      const existingToken = storage.kv.get<string>(webhookTokenPrefix + id);
      const token = existingToken ?? randomUrlToken();
      if (!existingToken) storage.kv.put(webhookTokenPrefix + id, token);
      const priorSecret = storage.kv.get<string>(webhookSecretPrefix + id);
      const sigInput = input.schedule.signature;
      let storedSignature: { header: string; prefix: string; encoding: "hex" | "base64" } | null =
        null;
      let hasSecret = false;
      if (sigInput === null) {
        storage.kv.delete(webhookSecretPrefix + id);
      } else if (sigInput) {
        const nextSecret = sigInput.secret ?? priorSecret;
        if (!nextSecret)
          return yield* Effect.fail("Webhook signature verification requires a secret.");
        storage.kv.put(webhookSecretPrefix + id, nextSecret);
        storedSignature = {
          header: sigInput.header,
          prefix: sigInput.prefix,
          encoding: sigInput.encoding,
        };
        hasSecret = true;
      } else if (prior?.schedule.type === "webhook" && prior.schedule.signature && priorSecret) {
        storedSignature = prior.schedule.signature;
        hasSecret = true;
      }
      schedule = {
        type: "webhook",
        signature: storedSignature,
        ...(input.schedule.maxDeliveryAgeMinutes !== undefined
          ? { maxDeliveryAgeMinutes: input.schedule.maxDeliveryAgeMinutes }
          : {}),
        ...(input.schedule.dedupe !== undefined ? { dedupe: input.schedule.dedupe } : {}),
        ...(input.schedule.filters !== undefined ? { filters: input.schedule.filters } : {}),
      };
      webhook = {
        path: `/api/hooks/${encodeURIComponent(id)}/${token}`,
        url: null,
        hasSecret,
      };
    } else {
      storage.kv.delete(webhookTokenPrefix + id);
      storage.kv.delete(webhookSecretPrefix + id);
      schedule =
        input.schedule.type === "once"
          ? {
              type: "once" as const,
              runAt: DateTime.formatIso(DateTime.makeUnsafe(input.schedule.runAt)),
            }
          : input.schedule;
    }

    const gateScript =
      input.gateScript === null ? undefined : (input.gateScript ?? prior?.gateScript);

    // Editing a title or prompt must not postpone or repeat a run.
    const kept =
      prior?.enabled === enabled && isSameSchedule(prior.schedule, schedule) ? prior : undefined;
    if (!kept) yield* requireFuture({ enabled, schedule }, now);
    const baseTask: ScheduledTask = {
      lastRunAt: null,
      lastRunStatus: "never",
      lastRunError: null,
      runCount: 0,
      createdAt: at,
      createdBy: input.createdBy ?? "user",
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
      ...(gateScript ? { gateScript } : {}),
      ...(webhook ? { webhook } : {}),
    };
    if (!gateScript) delete (baseTask as { gateScript?: string }).gateScript;
    if (!webhook) delete (baseTask as { webhook?: unknown }).webhook;
    const task = put(baseTask);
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
    storage.kv.delete(webhookTokenPrefix + id);
    storage.kv.delete(webhookSecretPrefix + id);
    storage.kv.delete(activeBoardPrefix + id);
    yield* rearm;
    return { id };
  });

  const run = Effect.fn("Schedule.run")(function* (
    task: ScheduledTask,
    now: DateTime.Utc,
    options?: {
      readonly promptOverride?: string | undefined;
      readonly existingBoardTaskId?: string | undefined;
    },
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
      options?.existingBoardTaskId ??
      `${task.id}:${DateTime.toEpochMillis(now)}:${attempt.runCount}`;
    const claim = yield* Effect.promise(async () => {
      const board = await openBoard();
      if (!options?.existingBoardTaskId) {
        await board.post(
          {
            id: boardTaskId,
            spec: options?.promptOverride ?? task.prompt,
            labels: {
              task_id: task.id,
              project_id: task.projectId,
              kind: task.schedule.type,
            },
          },
          { key: boardTaskId },
        );
      }
      const claimed = await board.claim(boardTaskId, { leaseMs });
      return claimed.ok ? claimed.claim : undefined;
    });

    if (task.gateScript) {
      const gate = yield* turns.runGate(task.projectId, task.gateScript);
      if (!gate.ok) {
        if (claim) {
          yield* Effect.promise(async () => {
            const board = await openBoard();
            await board.finish(boardTaskId, claim, {
              done: `gate-skipped (exit ${gate.exitCode})`,
            });
          });
        }
        const saved = put({
          ...attempt,
          lastRunStatus: "succeeded",
          lastRunError: null,
        });
        yield* turns.changed;
        return { task: saved };
      }
    }

    if (claim) storage.kv.put(activeBoardPrefix + task.id, { boardTaskId, claim });

    // One commit holds the run and the advanced schedule, so a crash cannot repeat a slot.
    const saved = yield* turns.start(task, options?.promptOverride).pipe(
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
          storage.kv.delete(activeBoardPrefix + task.id);
          if (claim) {
            yield* Effect.promise(async () => {
              const board = await openBoard();
              await board.finish(boardTaskId, claim, { failed: message });
            });
          }
          return put({
            ...attempt,
            lastRunStatus: "failed",
            lastRunError: message,
          });
        }),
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

  const handleWebhook = Effect.fn("Schedule.handleWebhook")(function* (
    rawTaskId: string,
    token: string,
    request: WebhookRequest,
    rawBody: Uint8Array,
  ) {
    const id = ScheduledTaskId.make(rawTaskId);
    const task = find(id);
    const expectedToken = storage.kv.get<string>(webhookTokenPrefix + id);
    if (!task || task.schedule.type !== "webhook" || !expectedToken) {
      return { status: 404, body: { error: "Unknown webhook." } } satisfies WebhookHttpResult;
    }
    const tokenOk = yield* constantTimeEquals(token, expectedToken).pipe(
      Effect.provideService(Digest.Digest, digestService),
    );
    if (!tokenOk) {
      return { status: 401, body: { error: "Invalid webhook token." } } satisfies WebhookHttpResult;
    }
    if (!task.enabled) {
      return {
        status: 409,
        body: { error: "Webhook task is disabled." },
      } satisfies WebhookHttpResult;
    }
    if (task.schedule.signature) {
      const secret = storage.kv.get<string>(webhookSecretPrefix + id);
      if (!secret) {
        return {
          status: 401,
          body: { error: "Webhook secret unavailable." },
        } satisfies WebhookHttpResult;
      }
      const verified = yield* verifyWebhookSignature({
        signature: task.schedule.signature,
        secret,
        headers: request.headers,
        body: rawBody,
      }).pipe(Effect.provideService(Mac.Mac, macService));
      if (!verified) {
        return {
          status: 401,
          body: { error: "Invalid webhook signature." },
        } satisfies WebhookHttpResult;
      }
    }
    if (task.schedule.filters?.length) {
      const failed = findFailedWebhookFilter(task.schedule.filters, request);
      if (failed) {
        return {
          status: 202,
          body: { status: "filtered", reason: describeFailedWebhookFilter(failed) },
        } satisfies WebhookHttpResult;
      }
    }
    const rendered = renderWebhookPrompt(task.prompt, request, randomUrlToken().slice(0, 12));
    const deliveryId = `webhook:${id}:${SecureRandom.uuidV4Unsafe()}`;
    let postKey = deliveryId;
    if (task.schedule.dedupe?.replayKey) {
      const keyRendered = renderWebhookPrompt(task.schedule.dedupe.replayKey, request, "", true);
      if (keyRendered.missing.length === 0 && keyRendered.prompt !== "") {
        const hash = yield* Effect.promise(() => sha256Hex(keyRendered.prompt));
        postKey = `replay:${id}:${hash}`;
      }
    }
    const posted = yield* Effect.promise(async () => {
      const board = await openBoard();
      return board.post(
        {
          id: deliveryId,
          spec: rendered.prompt,
          labels: { task_id: id, project_id: task.projectId, kind: "webhook" },
        },
        { key: postKey },
      );
    });
    if (!posted.ok) {
      if (posted.rejection.kind === "Exists") {
        return {
          status: 202,
          body: { status: "duplicate" },
        } satisfies WebhookHttpResult;
      }
      return {
        status: 500,
        body: { error: `Board rejected webhook: ${posted.rejection.kind}` },
      } satisfies WebhookHttpResult;
    }
    if (posted.found) {
      return {
        status: 202,
        body: { status: "duplicate" },
      } satisfies WebhookHttpResult;
    }
    yield* arm;
    return {
      status: 202,
      body: { status: "accepted", deliveryId },
    } satisfies WebhookHttpResult;
  });

  // Start the oldest due task or queued webhook per free project.
  const tick = Effect.gen(function* () {
    const now = yield* DateTime.now;
    const at = DateTime.formatIso(now);

    const readyWebhooks = yield* Effect.promise(async () => {
      const board = await openBoard();
      return board.ready({ label: ["kind", "webhook"] });
    });
    for (const entry of readyWebhooks) {
      const taskId = entry.labels.task_id;
      const projectId = entry.labels.project_id;
      if (!taskId || !projectId || turns.active(projectId)) continue;
      const task = find(ScheduledTaskId.make(taskId));
      if (!task || !task.enabled) {
        yield* Effect.promise(async () => {
          const board = await openBoard();
          await board.cancel(entry.id, "task-disabled-or-deleted");
        });
        continue;
      }
      yield* run(task, now, {
        promptOverride: entry.spec,
        existingBoardTaskId: entry.id,
      });
    }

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
    const activeBoard = storage.kv.get<{ boardTaskId: string; claim: string }>(
      activeBoardPrefix + id,
    );
    if (activeBoard) {
      storage.kv.delete(activeBoardPrefix + id);
      void openBoard()
        .then((board) =>
          board.finish(
            activeBoard.boardTaskId,
            activeBoard.claim,
            error ? { failed: error } : { done: "completed" },
          ),
        )
        .catch(() => {});
    }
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

  const boardTasks = (projectId?: string) =>
    Effect.promise(async () => {
      const board = await openBoard();
      const tasks = await board.tasks();
      return projectId ? tasks.filter((task) => task.labels.project_id === projectId) : tasks;
    });

  const steer = (boardTaskId: string, body: string) =>
    Effect.promise(async () => {
      const board = await openBoard();
      return board.steer(boardTaskId, body);
    });

  const steers = (boardTaskId: string) =>
    Effect.promise(async () => {
      const board = await openBoard();
      return board.steers(boardTaskId);
    });

  const heed = (boardTaskId: string, upto: number) =>
    Effect.promise(async () => {
      const board = await openBoard();
      const task = await board.task(boardTaskId);
      if (!task?.claim) return { ok: false as const, error: "Task is not claimed." };
      return board.heed(boardTaskId, task.claim, upto);
    });

  return {
    list,
    upsert,
    setEnabled,
    remove,
    runNow,
    handleWebhook,
    tick,
    arm,
    finish,
    boardTasks,
    steer,
    steers,
    heed,
  };
});
