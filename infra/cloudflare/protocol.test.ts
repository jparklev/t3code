import { unpack, validCommand } from "./cloud-test/commands.ts";
import { checkoutStream } from "./src/checkout.ts";
import { Machines } from "./src/machine.ts";
import { inventory } from "./src/resources.ts";
import { openRevision, publish } from "./src/revisions.ts";
import { fork, merge, listing } from "./src/fork.ts";
import { MemoryFileSystem, SqlFileSystem } from "nanocode-ts/bash";
import { Remote } from "nanocode-ts";
import { mountHome, PROJECT_DOC_SEPARATOR, resolveInstructions } from "./src/instructions.ts";
import { applyEdits } from "./src/proposal.ts";
import { Board, Sql } from "nanocode-ts/node";
import { coordinate } from "./src/delegate.ts";
import ddl from "./schema.json" with { type: "json" };
import * as NodeSqlite from "node:sqlite";
import * as NodeAssert from "node:assert/strict";
import * as NodeBuffer from "node:buffer";
import { it } from "@effect/vitest";
import { codexRelay } from "./codex.ts";
import { generate } from "./schema.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  AuthAccessTokenType,
  AuthEnvironmentBootstrapTokenType,
  AuthTokenExchangeGrantType,
} from "@t3tools/contracts/auth";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ScheduledTaskId,
  ThreadId,
  RunId,
} from "@t3tools/contracts/baseSchemas";
import {
  ChatAttachmentId,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
} from "@t3tools/contracts/chatAttachment";
import { ComposerContextId } from "@t3tools/contracts/composerContext";
import { ORCHESTRATION_PROTOCOL_VERSION } from "@t3tools/contracts/environment";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask, ScheduledTaskUpsertInput } from "@t3tools/contracts/scheduledTask";
import { resolveReportedProviderEnabled } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as DateTime from "effect/DateTime";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Option from "effect/Option";
import * as Socket from "effect/socket/Socket";
import { unstable_dev } from "wrangler";
import WebSocket, { WebSocketServer } from "ws";
import { PrimaryConnectionTarget } from "../../packages/client-runtime/src/connection/model.ts";
import * as Session from "../../packages/client-runtime/src/rpc/session.ts";

const connect = Effect.fn("test.connect")(function* (port: number, token: string) {
  const factory = yield* Session.make().pipe(
    Effect.provideService(
      Socket.WebSocketConstructor,
      (url, options) =>
        new WebSocket(
          url,
          typeof options === "object" && "headers" in options
            ? { headers: options.headers ?? {} }
            : {},
        ),
    ),
  );
  const httpBaseUrl = "http://127.0.0.1:" + port;
  const wsBaseUrl = "ws://127.0.0.1:" + port;
  const environmentId = EnvironmentId.make("cloudflare");
  const label = "Cloudflare";
  const session = yield* factory.connect({
    environmentId,
    label,
    httpBaseUrl,
    socketUrl: wsBaseUrl + "/ws",
    httpAuthorization: null,
    socketHeaders: { Authorization: "Bearer " + token },
    target: new PrimaryConnectionTarget({ environmentId, label, httpBaseUrl, wsBaseUrl }),
  });
  yield* session.ready;
  yield* session.probe;
  return session.client;
});

const prepare = Effect.fn("test.prepare")(function* (vars: Record<string, string>) {
  // Wrangler resolves build aliases from the process working directory.
  yield* Effect.acquireRelease(
    Effect.sync(() => {
      const previous = process.cwd();
      process.chdir(import.meta.dirname);
      return previous;
    }),
    (previous) => Effect.sync(() => process.chdir(previous)),
  );
  yield* generate;
  const fs = yield* FileSystem.FileSystem;
  const persistTo = yield* fs.makeTempDirectoryScoped();
  const token = SecureRandom.uuidV4Unsafe();
  const start = Effect.acquireRelease(
    Effect.promise(() =>
      unstable_dev("src/worker.ts", {
        config: "wrangler.jsonc",
        ip: "127.0.0.1",
        port: 0,
        inspectorPort: 0,
        local: true,
        logLevel: "error",
        persist: true,
        persistTo,
        vars: { T3_TOKEN: token, ...vars },
        envFiles: [],
        experimental: {
          disableDevRegistry: true,
          disableExperimentalWarning: true,
          watch: false,
          showInteractiveDevSession: false,
        },
      }),
    ),
    (worker) => Effect.promise(() => worker.stop()),
  );
  return { start, token };
});

const live = process.env.T3_TEST_CODEX === "1";
const send = (threadId: ThreadId, text: string) =>
  ({
    type: "message.dispatch",
    threadId,
    text,
    commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
    messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
    attachments: [],
    createdBy: "user",
    creationSource: "web",
    dispatchMode: { type: "start_immediately" },
  }) as const satisfies OrchestrationV2Command;

const answer = Effect.fn("test.answer")(function* (
  client: Effect.Success<ReturnType<typeof connect>>,
  threadId: ThreadId,
  ordinal: number,
) {
  const pull = yield* Stream.toPull(client["orchestration.subscribeThread"]({ threadId }));
  for (;;) {
    const update = (yield* pull)[0];
    NodeAssert.equal(update.kind, "snapshot");
    const { messages, runs } = update.projection;
    const run = runs.at(-1);
    if (!run || run.ordinal < ordinal || run.status === "running") continue;
    NodeAssert.equal(run.status, "completed");
    NodeAssert.equal(runs.length, ordinal);
    NodeAssert.equal(messages.at(-1)?.role, "assistant");
    return messages.at(-1)?.text ?? "";
  }
});

it.live(
  "re-pairing a named desktop preserves Nightly and revokes only the replaced grant and tickets",
  () =>
    Effect.gen(function* () {
      const admin = SecureRandom.uuidV4Unsafe();
      const { start } = yield* prepare({ T3_ADMIN: admin });
      const worker = yield* start;
      const post = (path: string, token: string) =>
        worker.fetch(path, { method: "POST", headers: { Authorization: "Bearer " + token } });
      const pair = (suffix: string) =>
        Effect.promise(async () => {
          const { token } = (await (await post("/admin/pair" + suffix, admin)).json()) as {
            token: string;
          };
          const body = new URLSearchParams({
            subject_token: token,
            subject_token_type: AuthEnvironmentBootstrapTokenType,
            grant_type: AuthTokenExchangeGrantType,
            requested_token_type: AuthAccessTokenType,
          }).toString();
          const exchange = () => worker.fetch("/oauth/token", { method: "POST", body });
          const result = await exchange();
          NodeAssert.equal(result.status, 200);
          NodeAssert.equal((await exchange()).status, 401);
          return ((await result.json()) as { access_token: string }).access_token;
        });
      const ticket = (token: string) =>
        Effect.promise(
          async () =>
            ((await (await post("/api/auth/websocket-ticket", token)).json()) as { ticket: string })
              .ticket,
        );
      const nightly = yield* pair("");
      const fork = yield* pair("?app=Fork");
      const kept = yield* ticket(nightly);
      const revoked = yield* ticket(fork);
      const replacement = yield* pair("?app=Fork");
      yield* connect(worker.port, nightly);
      yield* connect(worker.port, replacement);
      NodeAssert.equal(
        (yield* Effect.promise(() => post("/api/auth/websocket-ticket", fork))).status,
        401,
      );
      // A request without an upgrade reaches the WebSocket handler only after authentication.
      const check = (value: string) => Effect.promise(() => worker.fetch("/ws?wsTicket=" + value));
      NodeAssert.equal((yield* check(revoked)).status, 401);
      NodeAssert.equal((yield* check(kept)).status, 426);
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.live(
  live
    ? "Nanocode commits a program after dispatch and remembers it after workerd restarts"
    : "T3 streams changes and recovers a thread, receipt and Git workspace across workerd restarts",
  () =>
    Effect.gen(function* () {
      const pairing = SecureRandom.uuidV4Unsafe();
      const relay = live ? yield* codexRelay : {};
      const word = SecureRandom.uuidV4Unsafe().slice(0, 8);
      const { start, token } = yield* prepare({ T3_BROWSER_PAIRING: pairing, ...relay });
      const { cmd, cwd, sequence, proof } = yield* Effect.scoped(
        Effect.gen(function* () {
          const worker = yield* start;
          const { port } = worker;
          const denied = yield* Effect.promise(() => worker.fetch("/ws"));
          NodeAssert.equal(denied.status, 403);
          const origin = "http://127.0.0.1:" + port;
          const pair = (requestOrigin: string) =>
            Effect.promise(() =>
              worker.fetch(origin + "/api/auth/browser-session", {
                method: "POST",
                headers: { origin: requestOrigin, "Content-Type": "application/json" },
                body: JSON.stringify({ credential: pairing }),
              }),
            );
          NodeAssert.equal((yield* pair("https://example.org")).status, 403);
          const paired = yield* pair(origin);
          NodeAssert.equal(paired.status, 200);
          NodeAssert.equal((yield* pair(origin)).status, 403);
          const cookie = paired.headers.get("set-cookie")?.split(";")[0];
          NodeAssert.ok(cookie);
          const read = (path: string) =>
            Effect.promise(() => worker.fetch(origin + path, { headers: { cookie } }));
          NodeAssert.equal((yield* read("/ws")).status, 403);
          NodeAssert.equal((yield* read("/api/orchestration/shell")).status, 200);
          const client = yield* connect(port, token);
          const observer = yield* connect(port, token);
          const config = yield* client["server.getConfig"]({});
          NodeAssert.equal(config.environment.environmentId, "cloudflare");
          NodeAssert.equal(
            config.environment.orchestrationProtocolVersion,
            ORCHESTRATION_PROTOCOL_VERSION,
          );
          NodeAssert.equal(
            config.environment.capabilities.fileAttachments?.maxUploadBytes,
            PROVIDER_SEND_TURN_MAX_FILE_BYTES,
          );
          const initial = Option.getOrThrow(
            yield* Stream.runHead(observer.subscribeServerConfig({})),
          );
          NodeAssert.equal(initial.type, "snapshot");
          NodeAssert.deepEqual(initial.config, config);
          const { projectId, workspaceRoot: cwd } = yield* client["projects.createNew"]({
            name: "Demo",
          });
          const file = { cwd, relativePath: "hello.ts" };
          const status = Option.getOrThrow(
            yield* Stream.runHead(client.subscribeVcsStatus({ cwd })),
          );
          NodeAssert.equal(status._tag, "snapshot");
          NodeAssert.equal(status.local.refName, "main");
          const commit = (contents: string) =>
            Effect.gen(function* () {
              yield* client["projects.writeFile"]({ ...file, contents });
              const result = Option.getOrThrow(
                yield* Stream.runHead(
                  client["git.runStackedAction"]({
                    cwd,
                    actionId: SecureRandom.uuidV4Unsafe(),
                    action: "commit",
                    commitMessage: "It's a local commit",
                  }),
                ),
              );
              NodeAssert.equal(result.kind, "action_finished");
            });
          yield* commit("first");
          const listing = yield* client["projects.listEntries"]({ cwd });
          NodeAssert.deepEqual(
            listing.entries.map((entry) => entry.path),
            ["hello.ts"],
          );
          yield* client["vcs.createRef"]({ cwd, refName: "demo", switchRef: true });
          yield* commit("second");
          yield* client["vcs.switchRef"]({ cwd, refName: "main" });
          NodeAssert.equal((yield* client["projects.readFile"](file)).contents, "first");
          const other = yield* client["projects.createNew"]({ name: "Other" });
          const change = (fields: { title?: string; archived?: boolean; autoPull?: boolean }) =>
            client["projects.mutate"]({
              type: "project.update",
              commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
              projectId: other.projectId,
              ...fields,
            });
          NodeAssert.equal((yield* change({ title: "Renamed" })).title, "Renamed");
          NodeAssert.ok((yield* change({ archived: true })).archivedAt);
          NodeAssert.equal((yield* change({ archived: false })).archivedAt, null);
          NodeAssert.ok(yield* Effect.isFailure(change({ autoPull: true })));
          NodeAssert.equal(
            (yield* client["projects.readFile"]({
              ...file,
              cwd: other.workspaceRoot,
              allowMissing: true,
            })).exists,
            false,
          );
          NodeAssert.ok(
            yield* Effect.isFailure(
              client["projects.writeFile"]({ cwd, relativePath: "../x", contents: "bad" }),
            ),
          );
          const cmd = {
            type: "thread.create",
            projectId,
            threadId: ThreadId.make(SecureRandom.uuidV4Unsafe()),
            commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
            title: "Durable thread",
            createdBy: "user",
            creationSource: "web",
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6-luna" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
          } as const satisfies OrchestrationV2Command;
          const stream = yield* Stream.toPull(observer["orchestration.subscribeShell"]({}));
          const first = (yield* stream)[0];
          NodeAssert.equal(first.kind, "snapshot");
          NodeAssert.equal(first.snapshot.threads.length, 0);
          const prompt = send(
            cmd.threadId,
            "Remember this public sample ID " +
              word +
              " for my next question. Keep the sample ID out of the project files. In /workspace write slug.sh, a POSIX shell script that turns its first argument into a lowercase slug. Replace runs of non-alphanumeric characters with one hyphen and trim edge hyphens. Run it with sh on '  Orbit !! 917 ' and 'Blue__Moon' and save the two output lines to results.txt. Commit slug.sh and results.txt locally using git. Reply only with the full commit hash.",
          );
          const launch = {
            ...cmd,
            workspaceStrategy: { type: "root" as const },
            initialMessage: prompt,
          };
          if (!live) {
            NodeAssert.equal(config.providers.length, 0);
            NodeAssert.ok(yield* Effect.isFailure(client["orchestration.launchThread"](launch)));
          }
          const { sequence } = yield* Effect.scoped(
            Effect.gen(function* () {
              const sender = yield* connect(port, token);
              return live
                ? yield* sender["orchestration.launchThread"](launch)
                : yield* sender["orchestration.dispatchCommand"](cmd);
            }),
          );
          const update = (yield* stream)[0];
          NodeAssert.equal(update.kind, "snapshot");
          NodeAssert.equal(update.snapshot.snapshotSequence, sequence);
          NodeAssert.equal(update.snapshot.threads[0]?.id, cmd.threadId);
          NodeAssert.equal(
            (yield* read("/api/orchestration/threads/" + cmd.threadId + "/bounded")).status,
            200,
          );
          if (!live) {
            NodeAssert.ok(yield* Effect.isFailure(client["orchestration.dispatchCommand"](prompt)));
            return { cmd, cwd, sequence, proof: undefined };
          }
          NodeAssert.equal(config.providers[0]?.models[0]?.slug, cmd.modelSelection.model);
          const reply = yield* answer(observer, cmd.threadId, 1);
          const sha = reply.match(/[0-9a-f]{40}/)?.[0];
          NodeAssert.ok(sha);
          return { cmd, cwd, sequence, proof: { launch, sha } };
        }),
      );
      const { port } = yield* start;
      const client = yield* connect(port, token);
      NodeAssert.equal((yield* client["orchestration.dispatchCommand"](cmd)).sequence, sequence);
      NodeAssert.ok(
        yield* Effect.isFailure(
          client["orchestration.dispatchCommand"]({
            ...cmd,
            commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          }),
        ),
      );
      const projection = yield* client["orchestration.getThreadProjection"]({
        threadId: cmd.threadId,
      });
      NodeAssert.equal(projection.thread.title, cmd.title);
      const thread = Option.getOrThrow(
        yield* Stream.runHead(client["orchestration.subscribeThread"]({ threadId: cmd.threadId })),
      );
      NodeAssert.equal(thread.kind, "snapshot");
      NodeAssert.deepEqual(thread.projection, projection);
      const [shell, marker] = yield* Stream.runCollect(
        client["orchestration.subscribeShell"]({ requestCompletionMarker: true }).pipe(
          Stream.take(2),
        ),
      );
      NodeAssert.ok(shell);
      NodeAssert.equal(marker?.kind, "synchronized");
      NodeAssert.equal(shell.kind, "snapshot");
      NodeAssert.equal(shell.snapshot.threads.length, 1);
      NodeAssert.equal(shell.snapshot.projects.length, 2);
      if (proof) {
        NodeAssert.equal(
          (yield* client["orchestration.launchThread"](proof.launch)).sequence,
          sequence,
        );
        NodeAssert.equal(
          (yield* client["projects.readFile"]({
            cwd,
            relativePath: "results.txt",
          })).contents.trim(),
          "orbit-917\nblue-moon",
        );
        const script = yield* client["projects.readFile"]({ cwd, relativePath: "slug.sh" });
        NodeAssert.ok(script.contents.length > 0);
        NodeAssert.ok(!script.contents.includes(word));
        yield* client["orchestration.dispatchCommand"](
          send(
            cmd.threadId,
            "Run sh slug.sh '  T3..Is   HERE!! ' and git rev-parse HEAD. Reply with both outputs and the public sample ID from my previous message.",
          ),
        );
        const reply = yield* answer(client, cmd.threadId, 2);
        NodeAssert.ok(reply.includes(word), JSON.stringify({ word, reply }));
        NodeAssert.ok(reply.includes("t3-is-here"));
        NodeAssert.ok(reply.includes(proof.sha));
        const completed = yield* client["orchestration.getThreadProjection"]({
          threadId: cmd.threadId,
        });
        const timeline = completed.turnItems
          .filter((item) => item.runId === completed.runs.at(-1)?.id)
          .toSorted((a, b) => a.ordinal - b.ordinal);
        NodeAssert.ok(timeline.some((item) => item.type === "command_execution"));
        NodeAssert.equal(timeline.at(-1)?.type, "assistant_message");
      } else NodeAssert.equal(shell.snapshot.snapshotSequence, sequence);
      const settle = {
        type: "thread.settle",
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        threadId: cmd.threadId,
      } as const;
      const dispatch = client["orchestration.dispatchCommand"];
      NodeAssert.ok(
        yield* Effect.isFailure(dispatch({ ...settle, expectedLatestRunId: RunId.make("stale") })),
      );
      const settled = yield* dispatch(settle);
      NodeAssert.equal((yield* dispatch(settle)).sequence, settled.sequence);
      NodeAssert.equal((yield* threads(client))[0]?.settledOverride, "settled");
      yield* dispatch({
        type: "thread.unsettle",
        reason: "user",
        threadId: cmd.threadId,
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        restoreUnsettledAt: null,
      });
      NodeAssert.equal((yield* threads(client))[0]?.settledOverride, "active");
      NodeAssert.equal((yield* client["vcs.listRefs"]({ cwd })).totalCount, 2);
      yield* client["vcs.switchRef"]({ cwd, refName: "demo" });
      if (proof)
        NodeAssert.equal(
          (yield* client["projects.readFile"]({
            cwd,
            relativePath: "results.txt",
            allowMissing: true,
          })).exists,
          false,
        );
      NodeAssert.equal(
        (yield* client["projects.readFile"]({ cwd, relativePath: "hello.ts" })).contents,
        "second",
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);

type Client = Effect.Success<ReturnType<typeof connect>>;
const tasksWhen = (client: Client, ready: (tasks: ReadonlyArray<ScheduledTask>) => boolean) =>
  client["scheduledTasks.subscribe"]({}).pipe(
    Stream.map(({ tasks }) => tasks),
    Stream.filter(ready),
    Stream.runHead,
    Effect.map(Option.getOrThrow),
  );
const threads = (client: Client) =>
  client["orchestration.subscribeShell"]({}).pipe(
    Stream.runHead,
    Effect.map((head) => {
      const item = Option.getOrThrow(head);
      NodeAssert.equal(item.kind, "snapshot");
      return item.snapshot.threads;
    }),
  );
const taskInput = (
  client: Client,
  input: Pick<ScheduledTaskUpsertInput, "title" | "prompt" | "schedule">,
) =>
  Effect.map(client["projects.createNew"]({ name: "Scheduled" }), ({ projectId }) => ({
    ...input,
    projectId,
    enabled: true,
    commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
    workspaceStrategy: { type: "root" as const },
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6-luna" },
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
  }));
const soon = (seconds: number) =>
  Effect.map(DateTime.now, (now) => ({
    type: "once" as const,
    runAt: DateTime.formatIso(DateTime.add(now, { seconds })),
  }));

it.live(
  live
    ? "Nanocode runs a scheduled task with no client and continues its thread"
    : "A scheduled task starts one turn, which outlives a workerd restart",
  () =>
    Effect.gen(function* () {
      if (live) {
        const word = SecureRandom.uuidV4Unsafe().slice(0, 8);
        const { start, token } = yield* prepare(yield* codexRelay);
        const saved = yield* Effect.scoped(
          Effect.gen(function* () {
            const { port } = yield* start;
            const client = yield* connect(port, token);
            const input = yield* taskInput(client, {
              title: "Note",
              prompt: `Write ${word} to /workspace/note.txt. Reply with only the word done.`,
              schedule: yield* soon(5),
            });
            yield* client["scheduledTasks.upsert"](input);
            return input;
          }),
        );
        const { port } = yield* start;
        const client = yield* connect(port, token);
        // A one-time task leaves the list once its turn succeeds.
        yield* tasksWhen(client, (tasks) => tasks.length === 0);
        const [thread, ...others] = yield* threads(client);
        NodeAssert.ok(thread);
        NodeAssert.equal(others.length, 0);
        const { task } = yield* client["scheduledTasks.upsert"]({
          ...saved,
          commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          threadId: thread.id,
          prompt: "Without reading any file, reply with what you wrote to note.txt earlier.",
          schedule: { type: "interval", everyMs: 3_600_000 },
        });
        yield* client["scheduledTasks.runNow"]({ id: task.id });
        NodeAssert.ok((yield* answer(client, thread.id, 2)).includes(word));
        const [finished] = yield* tasksWhen(
          client,
          ([next]) => next !== undefined && next.lastRunStatus !== "running",
        );
        NodeAssert.equal(finished?.lastRunStatus, "succeeded");
        NodeAssert.equal(finished.nextRunAt, task.nextRunAt);
        return;
      }

      // Each model request waits here until the test answers it.
      const requests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
      const relay = yield* Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<WebSocketServer>((resolve) => {
              const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
              server.once("listening", () => resolve(server));
              server.on("connection", (socket) =>
                socket.on("message", (data) =>
                  Queue.offerUnsafe(requests, { socket, frame: data.toString() }),
                ),
              );
            }),
        ),
        (server) =>
          Effect.sync(() => {
            for (const client of server.clients) client.terminate();
            server.close();
          }),
      );
      const address = relay.address();
      NodeAssert.ok(address && typeof address === "object");
      const { start, token } = yield* prepare({
        CODEX_RELAY_PORT: String(address.port),
        CODEX_RELAY_TOKEN: "test",
        // Enables the provider. No Claude turn runs here.
        T3_OPUS: "test",
      });
      const once = yield* Effect.scoped(
        Effect.gen(function* () {
          const { port } = yield* start;
          const client = yield* connect(port, token);
          const input = yield* taskInput(client, {
            title: "Once",
            prompt: "Say hello.",
            schedule: yield* soon(2),
          });
          for (const unsupported of [
            { workspaceStrategy: { type: "worktree", baseRef: "main" } },
            {
              modelSelection: {
                ...input.modelSelection,
                options: [{ id: "reasoningEffort", value: "persistent" }],
              },
            },
            { sendMode: "auto" },
            { interactionMode: "plan" },
            { schedule: { type: "once", runAt: "2020-01-01T00:00:00Z" } },
          ] as const)
            NodeAssert.ok(
              yield* Effect.isFailure(
                client["scheduledTasks.upsert"]({ ...input, ...unsupported }),
              ),
            );
          const { task } = yield* client["scheduledTasks.upsert"](input);
          NodeAssert.equal((yield* client["scheduledTasks.upsert"](input)).task.id, task.id);
          const daily = yield* client["scheduledTasks.upsert"]({
            ...input,
            commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
            threadMode: "fresh_session",
            schedule: { type: "fixed_time", timeOfDay: "09:30" },
          });
          NodeAssert.equal(daily.task.nextRunAt?.slice(11, 16), "09:30");
          yield* client["scheduledTasks.setEnabled"]({ id: daily.task.id, enabled: false });
          yield* Queue.take(requests);
          NodeAssert.ok(
            yield* Effect.isFailure(client["scheduledTasks.runNow"]({ id: daily.task.id })),
          );
          yield* client["scheduledTasks.delete"]({ id: daily.task.id });
          return task;
        }),
      );
      const { port } = yield* start;
      // The turn resumes before any client connects.
      const { socket: resumed } = yield* Queue.take(requests);
      const client = yield* connect(port, token);
      const [running, ...rest] = yield* tasksWhen(client, () => true);
      NodeAssert.equal(rest.length, 0);
      NodeAssert.equal(running?.id, once.id);
      NodeAssert.equal(running.lastRunStatus, "running");
      const [active] = yield* threads(client);
      NodeAssert.ok(active);
      const snapshot = yield* client["orchestration.getThreadProjection"]({ threadId: active.id });
      NodeAssert.ok(
        yield* Effect.isFailure(
          client["orchestration.dispatchCommand"]({
            type: "thread.settle",
            commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
            threadId: active.id,
          }),
        ),
      );
      NodeAssert.ok(
        snapshot.providerTurns.some(
          (turn) =>
            turn.status === "running" &&
            turn.runAttemptId === snapshot.runs.at(-1)?.activeAttemptId,
        ),
      );
      const item = {
        type: "message",
        id: "msg_1",
        role: "assistant",
        status: "completed",
        content: [{ type: "output_text", text: "hello", annotations: [] }],
      };
      const respond = (socket: WebSocket, deltas: object[] = [], output: object[] = [item]) => {
        for (const event of [
          { type: "response.created", response: { id: "resp_1" } },
          ...deltas,
          ...output.map((done, output_index) => ({
            type: "response.output_item.done",
            output_index,
            item: done,
          })),
          {
            type: "response.completed",
            response: {
              id: "resp_1",
              status: "completed",
              output,
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          },
        ])
          socket.send(JSON.stringify(event));
      };
      // A second thread in this same project runs independently while the first awaits inference.
      const sibling = ThreadId.make(SecureRandom.uuidV4Unsafe());
      yield* client["orchestration.launchThread"]({
        threadId: sibling,
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        projectId: once.projectId,
        title: "Sibling",
        creationSource: "web",
        modelSelection: once.modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        workspaceStrategy: { type: "root" },
        initialMessage: send(sibling, "Say hello."),
      });
      const parallel = yield* Queue.take(requests);
      NodeAssert.notEqual(parallel.socket, resumed);
      NodeAssert.ok(
        yield* Effect.isFailure(
          client["orchestration.dispatchCommand"](send(sibling, "Already busy")),
        ),
      );
      const writeFrom = (id: string, cmd: string) => ({
        type: "function_call",
        id: "fc_" + id,
        call_id: "call_" + id,
        name: "exec_command",
        status: "completed",
        arguments: JSON.stringify({ cmd }),
      });
      respond(parallel.socket, [], [writeFrom("sibling", "echo sister > sibling.txt")]);
      respond((yield* Queue.take(requests)).socket);
      NodeAssert.equal(yield* answer(client, sibling, 1), "hello");
      // A project with an outstanding model request must not block another project's alarm.
      const second = yield* taskInput(client, {
        title: "Other project",
        prompt: "Say hello.",
        schedule: yield* soon(90),
      });
      const { task: other } = yield* client["scheduledTasks.upsert"](second);
      yield* client["scheduledTasks.runNow"]({ id: other.id });
      const concurrent = yield* Queue.take(requests);
      NodeAssert.notEqual(concurrent.socket, resumed);
      respond(concurrent.socket);
      yield* tasksWhen(client, (tasks) =>
        tasks.some((t) => t.id === other.id && t.lastRunStatus === "succeeded"),
      );
      yield* client["scheduledTasks.delete"]({ id: other.id });
      respond(
        resumed,
        [],
        [writeFrom("primary", "cat sibling.txt || echo isolated > primary.txt")],
      );
      respond((yield* Queue.take(requests)).socket);
      // A one-time task leaves the list once its turn succeeds.
      yield* tasksWhen(client, (tasks) => tasks.length === 0);
      const all = yield* threads(client);
      const thread = all.find((row) => row.projectId === once.projectId && row.id !== sibling);
      NodeAssert.ok(thread);
      NodeAssert.equal(all.length, 3);
      for (const [relativePath, expected] of [
        ["sibling.txt", "sister"],
        ["primary.txt", "isolated"],
      ] as const) {
        const read = yield* client["projects.readFile"]({
          cwd: "/projects/" + once.projectId,
          relativePath,
        });
        NodeAssert.equal(read.contents.trim(), expected);
      }
      const { runs, messages } = yield* client["orchestration.getThreadProjection"]({
        threadId: thread.id,
      });
      NodeAssert.equal(runs.length, 1);
      NodeAssert.equal(messages[0]?.scheduledTaskId, once.id);
      NodeAssert.equal(messages[1]?.text, "hello");
      const { providers } = yield* client["server.getConfig"]({});
      NodeAssert.deepEqual(
        providers.map((p) => [p.instanceId, p.models[0]?.slug]),
        [
          ["codex", "gpt-6.3-astra"],
          ["claudeAgent", "claude-opus-5-6"],
        ],
      );
      NodeAssert.ok(
        (providers.find((p) => p.instanceId === "claudeAgent")?.models.length ?? 0) > 1,
      );
      // A started thread can move to Opus and back. Codex then gets the earlier dialogue.
      for (const modelSelection of [
        {
          instanceId: ProviderInstanceId.make("claudeAgent"),
          model: "claude-opus-5-6",
          options: [{ id: "effort", value: "high" }],
        },
        {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-6.3-astra",
          options: [{ id: "reasoningEffort", value: "persistent" }],
        },
      ]) {
        const projection: typeof snapshot = yield* client["orchestration.getThreadProjection"]({
          threadId: thread.id,
        });
        const active = projection.providerThreads.find(
          (t) => t.id === projection.thread.activeProviderThreadId,
        );
        NodeAssert.equal(active?.appThreadId, thread.id);
        NodeAssert.equal(active?.providerInstanceId, projection.thread.modelSelection.instanceId);
        yield* client["orchestration.dispatchCommand"]({
          type: "thread.model-selection.set",
          threadId: thread.id,
          commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          modelSelection,
        });
        const moved: typeof snapshot = yield* client["orchestration.getThreadProjection"]({
          threadId: thread.id,
        });
        NodeAssert.deepEqual(moved.thread.modelSelection, modelSelection);
        NodeAssert.equal(moved.thread.providerInstanceId, modelSelection.instanceId);
      }
      yield* client["orchestration.dispatchCommand"]({
        type: "message.dispatch",
        threadId: thread.id,
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
        dispatchMode: { type: "start_immediately" },
        text: "Repeat your last reply.",
        createdBy: "user",
        creationSource: "web",
        attachments: [],
      });
      const { socket, frame } = yield* Queue.take(requests);
      NodeAssert.match(frame, /"model":"gpt-6.3-astra"/);
      NodeAssert.match(frame, /<persistent_mode>/);
      NodeAssert.match(frame, /hello/);
      NodeAssert.equal(JSON.parse(frame).reasoning.summary, "auto");
      const thought = { item_id: "rs_1", output_index: 0 };
      const summary = { ...thought, type: "response.reasoning_summary_text.delta" };
      const commentary = {
        ...item,
        id: "msg_2",
        phase: "commentary",
        content: [{ type: "output_text", text: "Checking.", annotations: [] }],
      };
      const tool = {
        type: "function_call",
        id: "fc_1",
        call_id: "call_1",
        name: "exec_command",
        status: "completed",
        arguments: JSON.stringify({ cmd: "echo out; exit 3" }),
      };
      respond(
        socket,
        [
          { ...summary, summary_index: 0, delta: "**One**" },
          { ...thought, type: "response.reasoning_summary_part.added", summary_index: 1 },
          { ...summary, summary_index: 1, delta: "**Two**" },
          { ...thought, type: "response.reasoning_text.delta", content_index: 0, delta: "private" },
        ],
        [commentary, tool],
      );
      respond((yield* Queue.take(requests)).socket);
      NodeAssert.equal(yield* answer(client, thread.id, 2), "hello");
      const { turnItems } = yield* client["orchestration.getThreadProjection"]({
        threadId: thread.id,
      });
      const row = { status: "completed" };
      NodeAssert.partialDeepStrictEqual(
        turnItems.filter((t) => t.runId === turnItems.at(-1)?.runId && t.type !== "user_message"),
        [
          { ...row, type: "reasoning", text: "**One**\n\n**Two**" },
          { ...row, type: "assistant_message", text: "Checking.", phase: "commentary" },
          { status: "failed", type: "command_execution", input: "echo out; exit 3", exitCode: 3 },
          { ...row, type: "assistant_message", text: "hello", phase: "final_answer" },
        ],
      );
      // Switching only effort should preserve the tool history inside the same Nanocode session.
      yield* client["orchestration.dispatchCommand"]({
        type: "thread.model-selection.set",
        threadId: thread.id,
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-6.3-astra",
          options: [{ id: "reasoningEffort", value: "high" }],
        },
      });
      // Exercise the real Nanocode tool host. Any thread can be read, but only this project's sent to.
      yield* client["orchestration.dispatchCommand"](send(thread.id, "Find our sibling."));
      const peer = { environmentId: "cloudflare", threadId: sibling };
      const foreign = all.find((t) => t.projectId !== once.projectId)!;
      let request = yield* Queue.take(requests);
      NodeAssert.match(request.frame, /echo out; exit 3/);
      NodeAssert.ok(
        request.frame.includes("persistent-mode instructions no longer apply."),
        "Persistent mode still active",
      );
      for (const [n, name, args, expected] of [
        [1, "t3_thread_list", { query: "sibling" }, sibling],
        [9, "t3_thread_search", { query: "Find our sibling." }, "Find our sibling."],
        [2, "t3_thread_read", peer, "hello"],
        [3, "t3_thread_wait", peer, "completed"],
        [4, "t3_thread_read", { ...peer, threadId: foreign.id }, "hello"],
        [6, "t3_thread_wait", { ...peer, threadId: foreign.id }, "unavailable in this project"],
        [
          5,
          "t3_thread_send",
          { ...peer, clientRequestId: "follow", message: "hi" },
          "Send only to supported project threads.",
        ],
      ] as const) {
        respond(
          request.socket,
          [],
          [
            {
              ...tool,
              id: "fc_t" + n,
              call_id: "call_t" + n,
              name,
              arguments: JSON.stringify(args),
            },
          ],
        );
        request = yield* Queue.take(requests);
        NodeAssert.ok(request.frame.includes(expected), request.frame.slice(-1000));
        if (name === "t3_thread_search")
          NodeAssert.match(
            JSON.stringify(JSON.parse(request.frame).input.at(-1).output),
            /Find our sibling/,
          );
      }
      // The owner can lend that thread, read-only, while the turn runs.
      const { projectId } = once;
      const shared = { environmentId: EnvironmentId.make("cloudflare"), threadId: foreign.id };
      for (const [n, type, name, expected] of [
        [7, "share-thread", "t3_thread_send", "Send only to supported project threads."],
        [8, "unshare-thread", "t3_thread_wait", "unavailable in this project"],
      ] as const) {
        yield* client["cloudProject.updateResources"]({
          projectId,
          change: { type, ...shared, title: "Lent" },
        });
        const post = { clientRequestId: "lent", message: "hi" };
        const input = name === "t3_thread_send" ? { ...shared, ...post } : shared;
        const call = { id: "fc_t" + n, call_id: "call_t" + n, name };
        respond(request.socket, [], [{ ...tool, ...call, arguments: JSON.stringify(input) }]);
        request = yield* Queue.take(requests);
        const { output } = JSON.parse(request.frame).input.at(-1);
        NodeAssert.ok(JSON.stringify(output).includes(expected), JSON.stringify(output));
      }
      const history = yield* client["cloudProject.revisions"]({ projectId });
      const refused = yield* Effect.flip(
        client["cloudProject.restoreRevision"]({
          projectId,
          revision: history.current,
          expected: history.current,
        }),
      );
      NodeAssert.match(refused.message, /idle/);
      respond(request.socket);
      NodeAssert.equal(yield* answer(client, thread.id, 3), "hello");
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("keeps project shares, grants, run defaults and file history across restarts", () =>
  Effect.gen(function* () {
    const vars: Record<string, string> = {};
    const { start, token } = yield* prepare(vars);
    const make = (client: Effect.Success<ReturnType<typeof connect>>, name: string) =>
      client["projects.createNew"]({ name });
    const { projectId, cwd, threadId } = yield* Effect.scoped(
      Effect.gen(function* () {
        const client = yield* connect((yield* start).port, token);
        const { projectId, workspaceRoot: cwd } = yield* make(client, "Reader");
        const other = yield* make(client, "Source");
        const threadId = ThreadId.make(SecureRandom.uuidV4Unsafe());
        yield* client["orchestration.dispatchCommand"]({
          type: "thread.create",
          projectId: other.projectId,
          threadId,
          commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          title: "Source thread",
          createdBy: "user",
          creationSource: "web",
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6-luna" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
        });
        const { capabilities } = (yield* client["server.getConfig"]({})).environment;
        NodeAssert.equal(capabilities.cloudProjectResources, true);
        const share = {
          type: "share-thread",
          environmentId: EnvironmentId.make("cloudflare"),
          threadId,
          title: "Client title",
        } as const;
        const execution = { type: "set-execution", target: "auto", timeoutSeconds: 300 } as const;
        const change = client["cloudProject.updateResources"];
        yield* change({ projectId, change: share });
        yield* change({ projectId, change: share });
        for (const [id, invalid] of [
          [other.projectId, share],
          [projectId, { ...share, threadId: ThreadId.make("missing") }],
          [projectId, { ...share, environmentId: EnvironmentId.make("offline") }],
          [projectId, { ...execution, target: "offline" }],
        ] as const)
          NodeAssert.ok(yield* Effect.isFailure(change({ projectId: id, change: invalid })));
        yield* change({
          projectId,
          change: { ...execution, target: "cloudflare", timeoutSeconds: 900 },
        });
        return { projectId, cwd, threadId };
      }),
    );
    vars.T3_CONNECTORS = JSON.stringify({
      [projectId]: {
        docs: {
          url: "https://upstream.example/mcp",
          headers: { Authorization: "Bearer private" },
          tools: ["search", "fetch"],
        },
      },
    });
    const client = yield* connect((yield* start).port, token);
    const saved = yield* client["cloudProject.resources"]({ projectId });
    NodeAssert.deepEqual(saved, {
      artifacts: [],
      threadShares: [
        { environmentId: "cloudflare", threadId, title: "Source thread", managed: false },
      ],
      connectors: [
        {
          name: "docs",
          kind: "remote",
          tools: [
            { name: "search", enabled: true },
            { name: "fetch", enabled: true },
          ],
        },
      ],
      execution: { target: "cloudflare", timeoutSeconds: 900 },
      targets: yield* inventory(projectId, {}, async () => []),
    });
    const grant = (tools: string[], enabled: boolean) =>
      client["cloudProject.updateResources"]({
        projectId,
        change: { type: "set-tools", connector: "docs", tools, enabled },
      });
    NodeAssert.ok(yield* Effect.isFailure(grant(["admin"], true)));
    const servers = client["tools.list"]({ projectId }).pipe(
      Effect.map(({ mcpServers }) => mcpServers.map(({ summary }) => summary)),
    );
    yield* grant(["search"], false);
    NodeAssert.deepEqual(yield* servers, ["Remote MCP · 1 read-only tools"]);
    yield* grant(["search", "fetch"], false);
    NodeAssert.deepEqual(yield* servers, []);
    const { connectors } = yield* grant(["search"], true);
    NodeAssert.deepEqual(
      connectors[0]?.tools.map((t) => t.enabled),
      [true, false],
    );

    const file = { cwd, relativePath: "note.txt" };
    const restore = (revision: string, expected: string) =>
      client["cloudProject.restoreRevision"]({ projectId, revision, expected });
    const contents = client["projects.readFile"](file).pipe(Effect.map((read) => read.contents));
    yield* client["projects.writeFile"]({ ...file, contents: "first" });
    const first = yield* client["cloudProject.revisions"]({ projectId });
    yield* client["projects.writeFile"]({ ...file, contents: "second" });
    NodeAssert.ok(yield* Effect.isFailure(restore(first.current, first.current)));
    NodeAssert.equal(yield* contents, "second");
    const second = yield* client["cloudProject.revisions"]({ projectId });
    NodeAssert.ok(yield* Effect.isFailure(restore("0".repeat(64), second.current)));
    NodeAssert.equal((yield* restore(first.current, second.current)).current, first.current);
    NodeAssert.equal(yield* contents, "first");
    yield* restore(second.current, first.current);
    NodeAssert.equal(yield* contents, "second");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("keeps Hand and T3 link grants apart when one computer has both", () =>
  Effect.gen(function* () {
    const connected: Record<string, string[]> = { "lab-1": ["lab-1"], old: [] };
    const machines = new Machines(
      {
        kv: { list: () => Object.keys(connected).map((name) => ["machine:" + name, true]) },
      } as never,
      {
        getByName: (name: string) => ({ status: async () => ({ hands: connected[name] }) }),
      } as never,
    );
    const targets = yield* inventory("project", {}, () => machines.hands());
    NodeAssert.deepEqual(
      targets.map((t) => [t.kind, t.id, t.status, t.access, t.capabilities.join()]),
      [
        ["workspace", "project", "online", "full-access", "files"],
        ["container", "cloudflare", "offline", "isolated", "files,commands"],
        ["machine", "lab-1", "online", "full-access", "files,commands"],
        ["machine", "old", "offline", "full-access", "files,commands"],
      ],
    );
  }),
);

it("coordinates linked children once, reuses outcomes and blocks dependents on failure", async () => {
  const sql = Sql.open(":memory:");
  const board = await Board.open({ sql, scope: "agents", actor: "agent:coordinator" });
  try {
    const task = {
      machine: "mac",
      model: "claude-opus-5-5",
      title: "test",
      task: "hello",
      needs: [],
    };
    const plan = { workspace: "project", tasks: [task, task, { ...task, needs: [0, 1] }] };
    const launched: string[] = [];
    let pinned = false;
    const launch = async (id: string, input: { task: string }, needs: string[] | null) => {
      NodeAssert.ok(pinned);
      launched.push(id);
      if (id.endsWith(":2")) {
        NodeAssert.deepEqual(needs, ["ok:0", "ok:1"]);
        NodeAssert.match(input.task, /left/);
        NodeAssert.match(input.task, /right/);
      }
      if (id === "fail:0") return { error: "offline" };
      return { status: "completed", result: id.endsWith(":0") ? "left" : "right" };
    };
    const unavailable = await coordinate(board, "blocked", plan, launch, async () => {
      throw new Error("storage unavailable");
    });
    NodeAssert.ok("error" in unavailable);
    NodeAssert.equal(launched.length, 0);
    const result = await coordinate(board, "ok", plan, launch, async () => {
      NodeAssert.equal(pinned, false);
      pinned = true;
    });
    NodeAssert.deepEqual(result, [{ done: "left" }, { done: "right" }, { done: "right" }]);
    NodeAssert.deepEqual(await coordinate(board, "ok", plan, launch), result);
    NodeAssert.equal(launched.length, 3);
    await coordinate(board, "fail", plan, launch);
    NodeAssert.equal(launched.length, 5);
    NodeAssert.ok(!launched.includes("fail:2"));
    await coordinate(
      board,
      "cycle",
      { workspace: "empty", tasks: [{ ...task, needs: [0] }] },
      launch,
    );
    NodeAssert.equal(launched.length, 5);
  } finally {
    await board.close();
    sql.close();
  }
});

it("checks every proposal preimage before writing any file", async () => {
  const db = Sql.open(":memory:");
  try {
    const fs = SqlFileSystem.create(db, { scope: "test" });
    await fs.mkdir("/workspace");
    await fs.write("/workspace/a", new TextEncoder().encode("changed"));
    await fs.write("/workspace/.env.local", new TextEncoder().encode("excluded"));
    const paths = async () => (await listing(fs, () => {})).map(({ path }) => path);
    const left = { path: "a", before: "seed", after: "new" };
    const right = { path: "dir/b", before: null, after: "extra" };
    await NodeAssert.rejects(applyEdits(fs, [right, left]), /Parent changed/);
    NodeAssert.deepEqual(await paths(), ["a"]);
    await applyEdits(fs, [right, { ...left, before: "changed", after: null }]);
    NodeAssert.deepEqual(await paths(), ["dir/b"]);
  } finally {
    db.close();
  }
});

it("forks a large workspace lazily and resumes the same proposal after reopening SQL", async () => {
  const db = Sql.open(":memory:");
  try {
    const fs = SqlFileSystem.create(db, { scope: "parent" });
    const bytes = (s: string) => new TextEncoder().encode(s);
    await fs.writeMany(
      ["/workspace"],
      Array.from({ length: 1100 }, (_, i) => ({
        path: "/workspace/file" + i,
        data: bytes("x".repeat(1024)),
        mtime: 1,
      })),
    );
    await fs.write("/workspace/.env", bytes("excluded"));
    const objects = new Map<string, Uint8Array>();
    const reads: string[] = [];
    const store = {
      async put(key: string, data: Uint8Array) {
        objects.set(key, data);
      },
      async get(key: string) {
        reads.push(key);
        return objects.get(key) ?? null;
      },
    };
    const base = await publish(store, fs);
    NodeAssert.equal(objects.size, 3);
    NodeAssert.equal(await publish(store, fs), base);
    await fs.write("/workspace/file1099", bytes("z".repeat(1024)));
    const next = await publish(store, fs);
    NodeAssert.notEqual(next, base);
    NodeAssert.equal(objects.size, 5);
    const bucket = {
      async get(key: string) {
        const data = objects.get(key.replace("v1/test/", ""));
        return data ? Object.assign(new Response(Buffer.from(data)), { size: data.length }) : null;
      },
    };
    const job = {
      projectId: "test",
      command: "node --test",
      target: "auto",
      timeoutSeconds: 300,
      revision: base,
    };
    const raw = async (revision: string, cached?: Set<string>) =>
      new Uint8Array(
        await new Response(
          await checkoutStream(bucket, { ...job, revision }, cached),
        ).arrayBuffer(),
      );
    const initial = await raw(base);
    const { cache } = await unpack(initial, new Map());
    const incremental = await raw(next, new Set(cache.keys()));
    NodeAssert.ok(incremental.length < initial.length);
    NodeAssert.ok((await raw(base, new Set(cache.keys()))).length < initial.length / 10);
    const updated = Array.from((await unpack(incremental, cache)).files);
    NodeAssert.equal(updated.length, 1100);
    NodeAssert.deepEqual(
      updated.find((f) => f.path === "file1099")?.bytes,
      bytes("z".repeat(1024)),
    );
    // A cached checkout on a disconnected Hand must not change the next target's download.
    const [hash, data] = [...cache.entries()][0]!;
    const pack = { hash, files: [{ path: "script", mode: 0o755, size: data.length }] };
    const retry = {
      ...job,
      revision: null,
      overlay: { key: "v1/test/pack/" + hash, pack, removed: [] },
    };
    await new Response(await checkoutStream(bucket, retry, new Set([hash]))).arrayBuffer();
    const cold = await unpack(
      new Uint8Array(await new Response(await checkoutStream(bucket, retry)).arrayBuffer()),
    );
    NodeAssert.deepEqual([...cold.files][0]?.bytes, data);
    initial[initial.length - 1] = 0;
    await NodeAssert.rejects(unpack(initial), /hash mismatch/);
    const { files, read } = await openRevision(store, base, [
      [{ path: "dependency", before: null, after: "from sibling" }],
    ]);
    NodeAssert.equal(files.length, 1101);
    const child = await fork(db, "child", files, read);
    NodeAssert.deepEqual(await child.fs.read("/workspace/dependency"), bytes("from sibling"));
    NodeAssert.deepEqual(reads, ["revision/" + base]);
    await child.fs.write("/workspace/file1099", bytes("mine"));
    const resumed = await fork(db, "child", files, read);
    NodeAssert.deepEqual(await resumed.fs.read("/workspace/dependency"), bytes("from sibling"));
    NodeAssert.deepEqual(
      await db.transaction("store", "test", [["SELECT count(*) FROM t3_overlay"]], "read"),
      [[[1]]],
    );
    NodeAssert.deepEqual(await resumed.changes(), [
      { path: "file1099", before: "x".repeat(1024), after: "mine" },
    ]);
    NodeAssert.equal(reads.length, 2);
    const sibling = await fork(db, "sibling", files, read);
    await sibling.fs.write("/workspace/another", bytes("separate"));
    await merge(fs, await sibling.updates());
    await NodeAssert.rejects(async () => merge(fs, await resumed.updates()), /Another turn/);
    NodeAssert.deepEqual(await fs.read("/workspace/another"), bytes("separate"));
    NodeAssert.deepEqual(await fs.read("/workspace/file1099"), bytes("z".repeat(1024)));
    const latest = await openRevision(store, next, []);
    NodeAssert.deepEqual(await latest.read("file1099"), bytes("z".repeat(1024)));
    await NodeAssert.rejects(() => latest.read(".env"));
    const edits = await resumed.changes();
    await NodeAssert.rejects(() => applyEdits(fs, edits), /Parent changed/);
    objects.delete(reads[1]!);
    const broken = await openRevision(store, base, []);
    await NodeAssert.rejects(() => broken.read("file1099"), /Missing or damaged/);
  } finally {
    db.close();
  }
});

it("accepts arbitrary shell commands for ephemeral cloud container runs", () => {
  NodeAssert.equal(validCommand("uv run pytest -q"), true);
  NodeAssert.equal(validCommand("pnpm test && cargo test"), true);
  NodeAssert.equal(validCommand(""), false);
  NodeAssert.equal(validCommand("   "), false);
  NodeAssert.equal(validCommand("echo hi\0bad"), false);
});

it.live("attaches a real Nanocode Hand, with its load, claims and T3 threads", () =>
  Effect.gen(function* () {
    const { start, token } = yield* prepare({});
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const { projectId } = yield* client["projects.createNew"]({ name: "Hands test" });
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const root = yield* fs.makeTempDirectoryScoped();
    // The machine's own T3 store, with one finished run its owner hasn't opened.
    const store = path.join(root, "userdata");
    yield* fs.makeDirectory(store);
    yield* fs.writeFileString(path.join(store, "environment-id"), "env-lab\n");
    const db = new NodeSqlite.DatabaseSync(path.join(store, "statev2.sqlite"));
    for (const statement of ddl) db.exec(statement);
    const at = "2026-12-01T10:00:00.000Z";
    const insert = (table: string, row: Record<string, string | number>) =>
      db
        .prepare(
          `INSERT INTO ${table}(${Object.keys(row).join()}) VALUES(${Object.keys(row).map(() => "?")})`,
        )
        .run(...Object.values(row));
    insert("projection_projects", {
      project_id: "p1",
      title: "Silver",
      workspace_root: root,
      scripts_json: "[]",
      created_at: at,
      updated_at: at,
    });
    insert("orchestration_v2_projection_threads", {
      thread_id: "t1",
      project_id: "p1",
      title: "Josh's cache",
      default_provider: "codex",
      runtime_mode: "full-access",
      interaction_mode: "default",
      created_at: at,
      updated_at: at,
      payload_json: JSON.stringify({ lastVisitedAt: at }),
    });
    insert("orchestration_v2_projection_runs", {
      run_id: "r1",
      thread_id: "t1",
      ordinal: 1,
      provider: "codex",
      status: "completed",
      requested_at: at,
      completed_at: "2026-12-01T11:00:00.000Z",
      payload_json: "{}",
    });
    insert("orchestration_v2_projection_messages", {
      message_id: "m1",
      thread_id: "t1",
      run_id: "r1",
      role: "assistant",
      streaming: 0,
      created_at: at,
      updated_at: at,
      payload_json: JSON.stringify({ text: "It's the Bazel cache. " + "x".repeat(9000) }),
    });
    db.close();
    yield* fs.makeDirectory(path.join(root, ".config"));
    yield* fs.writeFileString(path.join(root, ".config/t3-machine.md"), "Mail is signed in.");
    const handle = yield* spawner.spawn(
      ChildProcess.make(
        process.execPath,
        [path.join(import.meta.dirname, "hand.mjs"), `http://127.0.0.1:${worker.port}`, "lab-test"],
        {
          env: {
            ...process.env,
            HOME: root,
            T3CODE_HOME: root,
            T3CODE_HAND_TOKEN: token,
            T3CODE_HAND_ROOTS: root,
            T3CODE_HAND_CWD: root,
          },
          stdout: "pipe",
          stderr: "pipe",
        },
      ),
    );
    const stderrFiber = yield* handle.stderr.pipe(
      Stream.decodeText(),
      Stream.mkString,
      Effect.forkChild,
    );
    let sawAttached = false;
    yield* handle.stdout.pipe(
      Stream.decodeText(),
      Stream.tap((chunk) =>
        Effect.sync(() => {
          if (chunk.includes("attached")) sawAttached = true;
        }),
      ),
      Stream.takeUntil((chunk) => chunk.includes("attached")),
      Stream.runDrain,
      Effect.timeout("15 seconds"),
    );
    if (!sawAttached) {
      const err = yield* Fiber.join(stderrFiber).pipe(Effect.timeoutOption("2 seconds"));
      NodeAssert.fail(`Hand never attached. stderr=${Option.getOrElse(err, () => "")}`);
    }
    const hand = yield* client["cloudProject.resources"]({ projectId }).pipe(
      Effect.map((resources) =>
        resources.targets.find((t) => t.kind === "machine" && t.id === "lab-test"),
      ),
      Effect.filterOrFail((target) => target?.status === "online"),
      Effect.retry({ times: 50 }),
    );
    NodeAssert.deepEqual(hand, {
      kind: "machine",
      id: "lab-test",
      label: "lab-test",
      status: "online",
      access: "full-access",
      capabilities: ["files", "commands"],
      models: [],
    });

    const fleet = (tool: string, input: unknown, thread_id = "a", auth = token) =>
      Effect.promise(async () => {
        const response = await worker.fetch("/machine/fleet", {
          method: "POST",
          headers: { Authorization: "Bearer " + auth },
          body: JSON.stringify({ tool, input, host: "lab-test", thread_id }),
        });
        return response.status === 200 ? ((await response.json()) as any) : response.status;
      });
    NodeAssert.equal(yield* fleet("execution_targets", {}, "a", "wrong"), 401);
    const claim = { action: "claim", machine: "lab-test", cores: 1, memoryGiB: 0.1 };
    const cache = root + "/cache";
    const held = yield* fleet("machine_claim", { ...claim, work: "build", paths: [cache] });
    NodeAssert.equal(held.ok, true, JSON.stringify(held));
    const clash = yield* fleet(
      "machine_claim",
      { ...claim, work: "clean up", paths: [cache + "/bazel"] },
      "b",
    );
    NodeAssert.equal(clash.heldBy.work, "build");
    const { targets } = yield* fleet("execution_targets", {});
    NodeAssert.equal(targets[0].claims[0].threadId, "a");
    for (const field of ["cores", "memoryGiB", "freeGiB", "diskFreeGiB"])
      NodeAssert.ok(targets[0].load[field] > 0, field);
    NodeAssert.ok(targets[0].load.cpu && targets[0].load.tools.includes("node"));
    NodeAssert.equal(targets[0].load.notes, "Mail is signed in.");

    const link = { environmentId: "env-lab", threadId: "t1" };
    NodeAssert.match((yield* fleet("t3_thread_read", link)).error, /Unknown environment/);
    const waiting = yield* fleet("t3_thread_list", { query: "", needsUser: true });
    NodeAssert.equal(waiting.unreachable, undefined, JSON.stringify(waiting));
    NodeAssert.partialDeepStrictEqual(waiting.threads, [
      { ...link, machine: "lab-test", project: "Silver", status: "completed", unseen: 1 },
    ]);
    const found = yield* fleet("t3_thread_search", { query: "it's the bazel" });
    NodeAssert.match(found.threads[0].excerpt, /^It's the Bazel cache/);
    const { messages } = yield* fleet("t3_thread_read", link);
    NodeAssert.equal(messages[0].text.length, 3500);
    NodeAssert.ok((yield* fleet("t3_thread_read", { ...link, before: at })).error);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("advertises Antigravity Neon alongside Claude when T3_NEON is configured", () =>
  Effect.gen(function* () {
    const { start, token } = yield* prepare({ T3_NEON: "test-neon-key" });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const config = yield* client["server.getConfig"]({});
    const antigravity = config.providers.find((entry) => entry.instanceId === "antigravity");
    NodeAssert.ok(antigravity, "expected antigravity provider");
    NodeAssert.equal(antigravity.displayName, "Nanocode · Antigravity");
    NodeAssert.deepEqual(
      antigravity.models.map((m) => ({ slug: m.slug, name: m.name })),
      [{ slug: "gemini-4-neon", name: "Gemini 4 Neon" }],
    );
    NodeAssert.equal(resolveReportedProviderEnabled(config.settings, null, antigravity), true);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it("combines user AGENTS.md, project CLAUDE.md fallback, and mounted skills", async () => {
  const home = {
    agentsMd: "Global rule: be brief.",
    skills: {
      "scandinavian-design/SKILL.md":
        "---\nname: scandinavian-design\ndescription: Restrained neutral UI design.\n---\nBody.",
      "shared/SKILL.md": "---\nname: shared\ndescription: User version.\n---\nUser.",
    },
  };
  const fs = MemoryFileSystem.create({
    files: {
      "/workspace/CLAUDE.md": "Project Claude doc.",
      "/workspace/.agents/skills/shared/SKILL.md":
        "---\nname: shared\ndescription: Project version.\n---\nProject.",
    },
  });
  const mounted = mountHome(fs, home);
  const mountedSkill = await mounted.read("/home/user/.agents/skills/scandinavian-design/SKILL.md");
  NodeAssert.ok(mountedSkill, "expected mounted user skill");
  NodeAssert.match(new TextDecoder().decode(mountedSkill), /Restrained neutral UI design/);

  const withClaudeFallback = await resolveInstructions(fs, home);
  NodeAssert.ok(
    withClaudeFallback?.includes(
      `Global rule: be brief.${PROJECT_DOC_SEPARATOR}Project Claude doc.`,
    ),
  );
  NodeAssert.ok(
    withClaudeFallback?.includes(
      "- scandinavian-design (/home/user/.agents/skills/scandinavian-design/SKILL.md): Restrained neutral UI design.",
    ),
  );
  NodeAssert.ok(
    withClaudeFallback?.includes(
      "- shared (/workspace/.agents/skills/shared/SKILL.md): Project version.",
    ),
  );
  NodeAssert.ok(!withClaudeFallback?.includes("User version."));

  const encode = (text: string) => new TextEncoder().encode(text);
  await fs.write("/workspace/AGENTS.md", encode("Project AGENTS doc."));
  const withAgents = await resolveInstructions(fs, home);
  NodeAssert.ok(withAgents?.includes("Project AGENTS doc."));
  NodeAssert.ok(!withAgents?.includes("Project Claude doc."));

  await fs.write("/workspace/AGENTS.override.md", encode("Override doc."));
  const withOverride = await resolveInstructions(fs, home);
  NodeAssert.ok(withOverride?.includes("Override doc."));
  NodeAssert.ok(!withOverride?.includes("Project AGENTS doc."));
});

it.live("exposes synced user skills and project skills through config and tools.list", () =>
  Effect.gen(function* () {
    const admin = SecureRandom.uuidV4Unsafe();
    const { start } = yield* prepare({ T3_ADMIN: admin, T3_NEON: "test-neon-key" });
    const worker = yield* start;
    const put = yield* Effect.promise(() =>
      worker.fetch("/admin/home", {
        method: "PUT",
        headers: {
          Authorization: "Bearer " + admin,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          agentsMd: "Global instructions.",
          skills: {
            "ponytail-review/SKILL.md":
              "---\nname: ponytail-review\ndescription: Hunt over-engineering.\n---\nDetails.",
          },
        }),
      }),
    );
    NodeAssert.equal(put.status, 200);
    const client = yield* connect(worker.port, admin);
    const config = yield* client["server.getConfig"]({});
    const antigravity = config.providers.find((entry) => entry.instanceId === "antigravity");
    NodeAssert.ok(antigravity);
    NodeAssert.deepEqual(
      antigravity.skills.map((s) => ({ name: s.name, description: s.description, scope: s.scope })),
      [{ name: "ponytail-review", description: "Hunt over-engineering.", scope: "user" }],
    );
    const { projectId, workspaceRoot: cwd } = yield* client["projects.createNew"]({
      name: "Skills test",
    });
    yield* client["projects.writeFile"]({
      cwd,
      relativePath: ".agents/skills/repo-skill/SKILL.md",
      contents: "---\nname: repo-skill\ndescription: Local repo workflow.\n---\nBody.",
    });
    const tools = yield* client["tools.list"]({ projectId });
    NodeAssert.deepEqual(
      tools.skills.map((s) => ({ name: s.name, description: s.description })),
      [
        { name: "ponytail-review", description: "Hunt over-engineering." },
        { name: "repo-skill", description: "Local repo workflow." },
      ],
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live(
  "runs gateScript in WASM sandbox and handles edge webhooks with HMAC, filters, and Board dedupe",
  () =>
    Effect.gen(function* () {
      const { start, token } = yield* prepare({ T3_NEON: "test-neon-key" });
      const worker = yield* start;
      const client = yield* connect(worker.port, token);
      const config = yield* client["server.getConfig"]({});
      NodeAssert.equal(config.environment.capabilities.scheduledTaskGateScripts, true);

      const { projectId, workspaceRoot: cwd } = yield* client["projects.createNew"]({
        name: "Board schedules test",
      });
      const modelSelection = {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-neon",
      };

      // 1. gateScript fails -> skips without creating any thread or waking an LLM.
      const gated = yield* client["scheduledTasks.upsert"]({
        title: "Gated check",
        prompt: "Investigate flag",
        enabled: true,
        projectId,
        schedule: { type: "interval", everyMs: 3_600_000 },
        gateScript: "test -f /workspace/ready.flag",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        workspaceStrategy: { type: "root" },
      });
      const skipped = yield* client["scheduledTasks.runNow"]({ id: gated.task.id });
      NodeAssert.equal(skipped.task.runCount, 1);
      NodeAssert.equal(skipped.task.lastRunStatus, "succeeded");
      NodeAssert.equal(skipped.task.threadId, null);
      const shell = yield* Stream.runHead(client["orchestration.subscribeShell"]({}));
      NodeAssert.ok(Option.isSome(shell) && shell.value.kind === "snapshot");
      NodeAssert.equal(shell.value.snapshot.threads.length, 0);

      // A slow gate holds up its own task only.
      const { webhook: _, lastRunStatus: __, ...gatedInput } = gated.task;
      const slow = yield* client["scheduledTasks.upsert"]({
        ...gatedInput,
        gateScript: "sleep 4; false",
      });
      const checking = yield* Effect.forkScoped(
        client["scheduledTasks.runNow"]({ id: slow.task.id }),
        { startImmediately: true },
      );
      yield* Effect.flip(client["scheduledTasks.runNow"]({ id: slow.task.id })).pipe(
        Effect.tap(({ message }) =>
          Effect.sync(() => NodeAssert.match(message, /already checking its gate/)),
        ),
      );
      yield* client["scheduledTasks.setEnabled"]({ id: slow.task.id, enabled: false });
      NodeAssert.equal(checking.pollUnsafe(), undefined);
      NodeAssert.equal((yield* Fiber.join(checking)).task.runCount, 2);

      // The alarm checks gates too: one stops a due task, and one lets it start a turn.
      const due = yield* Effect.forEach(["false", "echo ready"], (gateScript) =>
        Effect.gen(function* () {
          return yield* client["scheduledTasks.upsert"]({
            ...gatedInput,
            id: ScheduledTaskId.make("scheduled-task:" + SecureRandom.uuidV4Unsafe()),
            schedule: yield* soon(2),
            gateScript,
          });
        }),
      );
      const ran = yield* tasksWhen(client, (tasks) =>
        due.every(({ task }) => tasks.find(({ id }) => id === task.id)?.runCount !== 0),
      );
      NodeAssert.equal(ran.find(({ id }) => id === due[0]?.task.id)?.lastRunStatus, "succeeded");
      NodeAssert.equal((yield* threads(client)).length, 1);

      // 2. Edge webhook with HMAC-SHA256, filter, and Board replayKey dedupe.
      const secret = "hook-secret";
      const hooked = yield* client["scheduledTasks.upsert"]({
        title: "PR webhook",
        prompt: "Handle {{body.action}} #{{body.id}}",
        enabled: true,
        projectId,
        schedule: {
          type: "webhook",
          signature: { header: "x-sig", prefix: "sha256=", encoding: "hex", secret },
          filters: [{ path: "body.action", op: "equals", value: "opened" }],
          dedupe: { replayKey: "{{body.id}}" },
        },
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        workspaceStrategy: { type: "root" },
      });
      const hookPath = hooked.task.webhook?.path;
      if (!hookPath || !hookPath.startsWith("/api/hooks/")) {
        return NodeAssert.fail("expected webhook path");
      }
      NodeAssert.equal(hooked.task.webhook?.hasSecret, true);

      const sign = async (body: string) => {
        const key = await crypto.subtle.importKey(
          "raw",
          new TextEncoder().encode(secret),
          { name: "HMAC", hash: "SHA-256" },
          false,
          ["sign"],
        );
        const mac = new Uint8Array(
          await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(body)),
        );
        return "sha256=" + Array.from(mac, (b) => b.toString(16).padStart(2, "0")).join("");
      };

      // Wrong URL token -> 401
      const badToken = yield* Effect.promise(() =>
        worker.fetch(hookPath.replace(/[^/]+$/, "wrong-token"), { method: "POST", body: "{}" }),
      );
      NodeAssert.equal(badToken.status, 401);

      // Bad signature -> 401
      const badSig = yield* Effect.promise(() =>
        worker.fetch(hookPath, {
          method: "POST",
          headers: { "content-type": "application/json", "x-sig": "sha256=deadbeef" },
          body: JSON.stringify({ action: "opened", id: "evt-1" }),
        }),
      );
      NodeAssert.equal(badSig.status, 401);

      // Valid signature, filtered out -> 202 filtered
      const closedBody = JSON.stringify({ action: "closed", id: "evt-0" });
      const closedSig = yield* Effect.promise(() => sign(closedBody));
      const filtered = yield* Effect.promise(async () => {
        const res = await worker.fetch(hookPath, {
          method: "POST",
          headers: { "content-type": "application/json", "x-sig": closedSig },
          body: closedBody,
        });
        return { status: res.status, body: (await res.json()) as { status?: string } };
      });
      NodeAssert.equal(filtered.status, 202);
      NodeAssert.equal(filtered.body.status, "filtered");

      // Valid signature, matching filter -> 202 accepted; replay -> 202 duplicate
      const openedBody = JSON.stringify({ action: "opened", id: "evt-1" });
      const openedSig = yield* Effect.promise(() => sign(openedBody));
      const postOpened = () =>
        Effect.promise(async () => {
          const res = await worker.fetch(hookPath, {
            method: "POST",
            headers: { "content-type": "application/json", "x-sig": openedSig },
            body: openedBody,
          });
          return { status: res.status, body: (await res.json()) as { status?: string } };
        });
      const first = yield* postOpened();
      NodeAssert.equal(first.status, 202, JSON.stringify(first.body));
      NodeAssert.equal(first.body.status, "accepted");
      const replay = yield* postOpened();
      NodeAssert.equal(replay.status, 202, JSON.stringify(replay.body));
      NodeAssert.equal(replay.body.status, "duplicate");

      // Keep cwd referenced cleanly
      NodeAssert.ok(cwd.startsWith("/projects/"));
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("restricts /machine strictly to T3_MACHINE in hosted mode", () =>
  Effect.gen(function* () {
    const admin = SecureRandom.uuidV4Unsafe();
    const machine = SecureRandom.uuidV4Unsafe();
    const { start } = yield* prepare({ T3_ADMIN: admin, T3_MACHINE: machine });
    const worker = yield* start;
    const withAdmin = yield* Effect.promise(() =>
      worker.fetch("/machine?name=lab-1", {
        headers: { Authorization: "Bearer " + admin },
      }),
    );
    NodeAssert.equal(withAdmin.status, 401);
    const withMachine = yield* Effect.promise(() =>
      worker.fetch("/machine?name=lab-1", {
        headers: { Authorization: "Bearer " + machine },
      }),
    );
    NodeAssert.equal(withMachine.status, 426);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("persists server settings updates such as model favorites across restarts", () =>
  Effect.gen(function* () {
    const { start, token } = yield* prepare({});
    const favorite = { provider: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" };
    yield* Effect.scoped(
      Effect.gen(function* () {
        const worker = yield* start;
        const client = yield* connect(worker.port, token);
        const updated = yield* client["server.updateSettings"]({
          patch: { setModelFavorites: [{ ...favorite, favorite: true }] },
        });
        NodeAssert.ok(
          updated.favorites?.some(
            (entry) => entry.provider === favorite.provider && entry.model === favorite.model,
          ),
        );
        const config = yield* client["server.getConfig"]({});
        NodeAssert.ok(
          config.settings.favorites?.some(
            (entry) => entry.provider === favorite.provider && entry.model === favorite.model,
          ),
        );
      }),
    );
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const persisted = yield* client["server.getConfig"]({});
    NodeAssert.ok(
      persisted.settings.favorites?.some(
        (entry) => entry.provider === favorite.provider && entry.model === favorite.model,
      ),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("accepts POST /machine/feedback with T3_MACHINE in hosted mode", () =>
  Effect.gen(function* () {
    const admin = SecureRandom.uuidV4Unsafe();
    const machine = SecureRandom.uuidV4Unsafe();
    const { start } = yield* prepare({ T3_ADMIN: admin, T3_MACHINE: machine });
    const worker = yield* start;
    const denied = yield* Effect.promise(() =>
      worker.fetch("/machine/feedback", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ title: "t", intent: "i", details: "d" }),
      }),
    );
    NodeAssert.equal(denied.status, 401);
    const posted = yield* Effect.promise(async () => {
      const res = await worker.fetch("/machine/feedback", {
        method: "POST",
        headers: {
          Authorization: "Bearer " + machine,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          title: "Test kink",
          intent: "Verify machine feedback ingest",
          details: "Posted from hub",
          host: "lab-1",
        }),
      });
      return { status: res.status, body: (await res.json()) as { ok: boolean; id: string } };
    });
    NodeAssert.equal(posted.status, 200);
    NodeAssert.equal(posted.body.ok, true);
    NodeAssert.ok(posted.body.id);
    const board = (token: string, action: string) =>
      Effect.promise(() =>
        worker.fetch("/machine/feedback", {
          method: "POST",
          headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
          body: JSON.stringify({ action, id: posted.body.id }),
        }),
      );
    NodeAssert.equal((yield* board(machine, "list")).status, 403);
    NodeAssert.equal((yield* board(admin, "finish")).status, 400);
    const blocked = yield* board(admin, "list");
    NodeAssert.equal(blocked.status, 200);
    NodeAssert.deepEqual(
      ((yield* Effect.promise(() => blocked.json())) as { tasks: unknown[] }).tasks,
      [],
    );
    const rejected = yield* board(admin, "unblock");
    NodeAssert.ok(((yield* Effect.promise(() => rejected.json())) as { error?: string }).error);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("continues a failed turn by itself, at most twice, then reports it", () =>
  Effect.gen(function* () {
    let billing = false;
    let firstFrame = "";
    let working = false;
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
            server.once("listening", () => resolve(server));
            server.on("connection", (socket) =>
              socket.on("message", (data) => {
                firstFrame ||= data.toString();
                const item = {
                  type: "message",
                  id: "msg",
                  role: "assistant",
                  status: "completed",
                  content: [{ type: "output_text", text: "Finished", annotations: [] }],
                };
                const error = {
                  type: "invalid_request_error",
                  code: "invalid_prompt",
                  message: billing
                    ? "Your credit balance is too low to access the Anthropic API."
                    : "Rejected by the test.",
                };
                const events = working
                  ? [
                      { type: "response.output_item.done", output_index: 0, item },
                      { type: "response.completed", response: { id: "resp", output: [] } },
                    ]
                  : [{ type: "error", status: 400, error }];
                for (const event of [
                  { type: "response.created", response: { id: "resp" } },
                  ...events,
                ])
                  socket.send(JSON.stringify(event));
              }),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const { projectId } = yield* client["projects.ensureScratch"]({});
    const { threadId } = yield* client["orchestration.launchThread"]({
      projectId,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      title: "Long work",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
      workspaceStrategy: { type: "root" },
    });
    const pull = yield* Stream.toPull(client["orchestration.subscribeThread"]({ threadId }));
    const settled = Effect.fn("test.settled")(function* (count: number) {
      for (;;) {
        const update = (yield* pull)[0];
        if (update.kind !== "snapshot") continue;
        const { runs, messages } = update.projection;
        if (runs.length < count || runs.some((run) => run.status === "running")) continue;
        return { statuses: runs.map((run) => run.status), messages };
      }
    });

    yield* client["orchestration.dispatchCommand"](send(threadId, "Do the long work"));
    const [pending] = yield* tasksWhen(client, (tasks) => tasks.length === 1);
    const { task } = yield* client["scheduledTasks.upsert"]({
      id: ScheduledTaskId.make(`scheduled-task:watch:${threadId}:early`),
      projectId,
      threadId,
      title: "Watch",
      prompt: "Watch woke early",
      enabled: true,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      schedule: { type: "interval", everyMs: 300_000 },
      workspaceStrategy: { type: "root" },
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
    });
    yield* client["scheduledTasks.runNow"]({ id: task.id });
    yield* settled(2);
    yield* client["scheduledTasks.delete"]({ id: task.id });
    const [after] = yield* tasksWhen(client, (tasks) => tasks.length === 1);
    NodeAssert.equal(after?.nextRunAt, pending?.nextRunAt);
    NodeAssert.ok(firstFrame.includes("eval") && firstFrame.includes("copy()"));
    const { statuses, messages } = yield* settled(4);
    NodeAssert.deepEqual(statuses, ["failed", "failed", "failed", "failed"]);
    const asked = messages.filter((m) => m.role === "user");
    NodeAssert.deepEqual(
      asked.map((m) => m.createdBy),
      ["user", "user", "agent", "agent"],
    );
    NodeAssert.match(asked[2]!.text, /Rejected by the test/);
    // After both retries fail, nothing more is scheduled.
    yield* tasksWhen(client, (tasks) => tasks.length === 0);

    working = true;
    yield* client["orchestration.dispatchCommand"](send(threadId, "Try again"));
    const recovered = yield* settled(5);
    NodeAssert.equal(recovered.statuses[4], "completed");

    working = false;
    billing = true;
    yield* client["scheduledTasks.upsert"]({ ...task, enabled: true });
    yield* client["scheduledTasks.runNow"]({ id: task.id });
    yield* settled(6);
    const scheduled = Option.getOrThrow(
      yield* Stream.runHead(client["scheduledTasks.subscribe"]({})),
    );
    NodeAssert.deepEqual(
      scheduled.tasks.map((t) => [t.id, t.enabled]),
      [[task.id, false]],
    );
    const shell = (yield* threads(client)).find((t) => t.id === threadId);
    NodeAssert.equal(shell?.lastErrorCode, "billing_required");
    NodeAssert.equal(shell?.lastErrorClass, "usage_limit");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("supports thread groups, swarm auto-grouping, stop, queue, and steer", () =>
  Effect.gen(function* () {
    const requests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
            server.once("listening", () => resolve(server));
            server.on("connection", (socket) =>
              socket.on("message", (data) =>
                Queue.offerUnsafe(requests, { socket, frame: data.toString() }),
              ),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
      T3_OPUS: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);

    const config = yield* client["server.getConfig"]({});
    NodeAssert.equal(config.environment.capabilities.threadGroups, true);
    NodeAssert.equal(config.environment.capabilities.threadStop, true);

    const { projectId } = yield* client["projects.ensureScratch"]({});
    const modelSelection = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-6.3-astra",
    };
    const launched = yield* client["orchestration.launchThread"]({
      projectId,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      title: "Captain",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      workspaceStrategy: { type: "root" },
    });
    const groupA = { id: SecureRandom.uuidV4Unsafe(), name: "Alpha" };

    // Disabled by default until enabled in Labs settings.
    NodeAssert.ok(
      yield* Effect.isFailure(
        client["orchestration.dispatchCommand"]({
          type: "thread.group.set",
          commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          threadId: launched.threadId,
          group: groupA,
        }),
      ),
    );
    yield* client["server.updateSettings"]({ patch: { threadGroupsEnabled: true } });

    // Set group, reject stale expectedGroup and >2-char monogram, then clear.
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.group.set",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      group: groupA,
      expectedGroup: null,
    });
    NodeAssert.deepEqual(
      (yield* client["orchestration.getThreadProjection"]({ threadId: launched.threadId })).thread
        .group,
      groupA,
    );
    NodeAssert.ok(
      yield* Effect.isFailure(
        client["orchestration.dispatchCommand"]({
          type: "thread.group.set",
          commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          threadId: launched.threadId,
          group: null,
          expectedGroup: { id: "wrong", name: "Wrong" },
        }),
      ),
    );
    NodeAssert.ok(
      yield* Effect.isFailure(
        client["orchestration.dispatchCommand"]({
          type: "thread.group.set",
          commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
          threadId: launched.threadId,
          group: { ...groupA, icon: { kind: "monogram", text: "ABC", color: "blue" } },
        }),
      ),
    );
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.group.set",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      group: null,
      expectedGroup: groupA,
    });
    NodeAssert.equal(
      (yield* client["orchestration.getThreadProjection"]({ threadId: launched.threadId })).thread
        .group,
      null,
    );

    // Launching directly into a group works when enabled.
    const direct = yield* client["orchestration.launchThread"]({
      projectId,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      title: "Direct member",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      workspaceStrategy: { type: "root" },
      group: groupA,
    });
    NodeAssert.deepEqual(direct.projection.thread.group, groupA);

    // Start run 1 on Captain; check capabilities, queue, edit, cancel, steer, swarm auto-group, stop, resume.
    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
      text: "Coordinate workers",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
    const req1 = yield* Queue.take(requests);
    const activeProj = yield* client["orchestration.getThreadProjection"]({
      threadId: launched.threadId,
    });
    const run1 = activeProj.runs.find((r) => r.status === "running");
    NodeAssert.ok(run1);
    NodeAssert.equal(activeProj.providerSessions[0]?.capabilities.turns.supportsInterrupt, true);
    NodeAssert.equal(
      activeProj.providerSessions[0]?.capabilities.turns.supportsActiveSteering,
      true,
    );
    NodeAssert.equal(
      activeProj.providerSessions[0]?.capabilities.turns.supportsQueuedMessages,
      true,
    );

    // Queue two messages, edit the first, cancel the second, and steer the active run.
    const q1MsgId = MessageId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      messageId: q1MsgId,
      text: "Queued draft",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "queue_after_active" },
    });
    const q2MsgId = MessageId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      messageId: q2MsgId,
      text: "Drop me",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "queue_after_active" },
    });
    const withQueue = yield* client["orchestration.getThreadProjection"]({
      threadId: launched.threadId,
    });
    const q1 = withQueue.runs.find((r) => r.userMessageId === q1MsgId);
    const q2 = withQueue.runs.find((r) => r.userMessageId === q2MsgId);
    NodeAssert.equal(q1?.status, "queued");
    NodeAssert.equal(q2?.status, "queued");
    yield* client["orchestration.dispatchCommand"]({
      type: "queued-run.edit",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      runId: q1!.id,
      text: "Queued edited",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "queued-run.cancel",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      runId: q2!.id,
    });
    const steerMsgId = MessageId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
      messageId: steerMsgId,
      text: "Adjust course",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "steer_active", targetRunId: run1.id },
    });
    const steeredProj = yield* client["orchestration.getThreadProjection"]({
      threadId: launched.threadId,
    });
    NodeAssert.equal(steeredProj.messages.find((m) => m.id === q1MsgId)?.text, "Queued edited");
    NodeAssert.equal(steeredProj.runs.find((r) => r.id === q2!.id)?.status, "cancelled");
    NodeAssert.ok(
      steeredProj.turnItems.some(
        (item) =>
          item.type === "user_message" &&
          item.messageId === steerMsgId &&
          item.inputIntent === "steer",
      ),
    );

    // Have Captain call t3_thread_launch -> both Captain and Worker A join one group.
    for (const event of [
      { type: "response.created", response: { id: "resp_launch" } },
      {
        type: "response.output_item.done",
        output_index: 0,
        item: {
          type: "function_call",
          id: "fc_swarm_1",
          call_id: "call_swarm_1",
          name: "t3_thread_launch",
          arguments: JSON.stringify({
            environmentId: "cloudflare",
            model: "claude-opus-5-5",
            title: "Worker A",
            message: "Inspect module",
            clientRequestId: "swarm-1",
          }),
        },
      },
      { type: "response.completed", response: { id: "resp_launch", output: [] } },
    ])
      req1.socket.send(JSON.stringify(event));
    yield* Queue.take(requests);
    const allThreads = yield* threads(client);
    const captain = allThreads.find((t) => t.id === launched.threadId);
    const workerA = allThreads.find((t) => t.title === "Worker A");
    NodeAssert.ok(captain?.group);
    NodeAssert.deepEqual(workerA?.group, captain?.group);
    NodeAssert.equal(captain?.group?.name, "Captain");

    // Stop Captain -> run1 interrupted immediately, q1 held; then resume q1 and complete it.
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.stop",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
    });
    const stoppedProj = yield* client["orchestration.getThreadProjection"]({
      threadId: launched.threadId,
    });
    NodeAssert.equal(stoppedProj.runs.find((r) => r.id === run1.id)?.status, "interrupted");
    NodeAssert.equal(stoppedProj.runs.find((r) => r.id === q1!.id)?.queueHeld, true);
    yield* client["orchestration.dispatchCommand"]({
      type: "queue.resume",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: launched.threadId,
    });
    const req2 = yield* Queue.take(requests);
    NodeAssert.ok(req2.frame.includes("Queued edited"));
    for (const event of [
      { type: "response.created", response: { id: "resp_q1" } },
      {
        type: "response.output_item.done",
        output_index: 0,
        item: {
          type: "message",
          id: "msg_q1",
          role: "assistant",
          status: "completed",
          content: [{ type: "output_text", text: "Resumed ok", annotations: [] }],
        },
      },
      { type: "response.completed", response: { id: "resp_q1", output: [] } },
    ])
      req2.socket.send(JSON.stringify(event));
    const pull = yield* Stream.toPull(
      client["orchestration.subscribeThread"]({ threadId: launched.threadId }),
    );
    for (;;) {
      const update = (yield* pull)[0];
      if (update.kind !== "snapshot") continue;
      if (update.projection.runs.find((r) => r.id === q1!.id)?.status !== "completed") continue;
      NodeAssert.ok(
        update.projection.messages.some((m) => m.role === "assistant" && m.text === "Resumed ok"),
      );
      break;
    }

    // Stopping a scheduled run settles its task instead of leaving it "running".
    const { task } = yield* client["scheduledTasks.upsert"]({
      title: "Stopped check",
      prompt: "Scheduled work",
      enabled: true,
      projectId: (yield* client["projects.createNew"]({ name: "Stop test" })).projectId,
      schedule: { type: "interval", everyMs: 3_600_000 },
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      workspaceStrategy: { type: "root" },
    });
    yield* client["scheduledTasks.runNow"]({ id: task.id });
    yield* Queue.take(requests);
    const scheduled = (yield* threads(client)).find((t) => t.title === "Stopped check");
    NodeAssert.ok(scheduled);
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.stop",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: scheduled.id,
    });
    yield* client["scheduledTasks.upsert"](
      yield* taskInput(client, {
        title: "Newer task",
        prompt: "Unrelated",
        schedule: { type: "interval", everyMs: 3600000 },
      }),
    );
    const tasks = yield* tasksWhen(client, (items) =>
      items.some((item) => item.id === task.id && item.lastRunStatus === "failed"),
    );
    const settled = tasks.find((item) => item.id === task.id);
    NodeAssert.equal(settled?.lastRunStatus, "failed");
    NodeAssert.equal(settled.lastRunError, "Stopped.");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("evicts unresponsive hands via liveness probe while keeping responsive hands online", () =>
  Effect.gen(function* () {
    const admin = SecureRandom.uuidV4Unsafe();
    const machine = SecureRandom.uuidV4Unsafe();
    const { start } = yield* prepare({ T3_ADMIN: admin, T3_MACHINE: machine });
    const worker = yield* start;
    const client = yield* connect(worker.port, admin);
    const { projectId } = yield* client["projects.ensureScratch"]({});

    const attachFakeHand = (name: string, respondToPing: boolean) =>
      Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<WebSocket>((resolve, reject) => {
              const ws = new WebSocket(
                `ws://127.0.0.1:${worker.port}/machine?name=${name}&probe=1`,
                {
                  headers: {
                    Authorization: "Bearer " + machine,
                    [Remote.wireHeader]: Remote.wireProtocol,
                  },
                },
              );
              const encoder = new Remote.WireEncoder();
              ws.once("open", () => {
                const catalog = JSON.stringify({
                  type: "catalog",
                  name,
                  runtime_id: "rt-" + name,
                  tools: [{ name: "exec_command" }],
                });
                ws.send(encoder.encodeBatch([catalog]), (err) => {
                  if (err) reject(err);
                  else resolve(ws);
                });
              });
              ws.on("message", (data, isBinary) => {
                if (!isBinary && data.toString() === "ping" && respondToPing) ws.send("pong");
              });
              ws.once("error", reject);
            }),
        ),
        (ws) =>
          Effect.sync(() => {
            try {
              ws.terminate();
            } catch {}
          }),
      );

    yield* attachFakeHand("awake", true);
    yield* attachFakeHand("sleepy", false);
    const res = yield* client["cloudProject.resources"]({ projectId });
    const byId = Object.fromEntries(
      res.targets.filter((t) => t.kind === "machine").map((t) => [t.id, t.status]),
    );
    NodeAssert.equal(byId.awake, "online");
    NodeAssert.equal(byId.sleepy, "offline");

    // A replacement that attaches while the old socket's probe is timing out stays attached.
    const status = (name: string) =>
      Effect.map(
        client["cloudProject.resources"]({ projectId }),
        ({ targets }) => targets.find((t) => t.kind === "machine" && t.id === name)?.status,
      );
    const old = yield* attachFakeHand("swapped", false);
    const pinged = Effect.promise(
      () =>
        new Promise<void>((resolve) =>
          old.on("message", (data, isBinary) => {
            if (!isBinary && data.toString() === "ping") resolve();
          }),
        ),
    );
    const probing = yield* Effect.forkChild(status("swapped"));
    yield* pinged;
    yield* attachFakeHand("swapped", true);
    yield* Fiber.join(probing);
    NodeAssert.equal(yield* status("swapped"), "online");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("generates thread titles with Luna and supports rename and regenerate", () =>
  Effect.gen(function* () {
    const titleRequests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server: WebSocketServer = new WebSocketServer(
              { host: "127.0.0.1", port: 0 },
              () => resolve(server),
            );
            server.on("connection", (socket) =>
              socket.on("message", (data) => {
                const frame = data.toString();
                const parsed = JSON.parse(frame) as { model?: string; tools?: unknown[] };
                if (parsed.model === "gpt-6-luna" && parsed.tools?.length === 0) {
                  Queue.offerUnsafe(titleRequests, { socket, frame });
                } else {
                  for (const event of [
                    { type: "response.created", response: { id: "resp_turn" } },
                    {
                      type: "response.output_item.done",
                      output_index: 0,
                      item: {
                        type: "message",
                        id: "msg_turn",
                        role: "assistant",
                        status: "completed",
                        content: [{ type: "output_text", text: "ok", annotations: [] }],
                      },
                    },
                    { type: "response.completed", response: { id: "resp_turn", output: [] } },
                  ])
                    socket.send(JSON.stringify(event));
                }
              }),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const { projectId } = yield* client["projects.ensureScratch"]({});
    const threadId = ThreadId.make(SecureRandom.uuidV4Unsafe());

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.create",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      projectId,
      title: "Can we look at the Xerx AMM...",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      initialMessage: {
        messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
        text: "Can we look at the Xerx AMM repo and compare gas snapshots?",
        attachments: [],
      },
    });
    const pull = yield* Stream.toPull(client["orchestration.subscribeThread"]({ threadId }));

    const sendTitle = (socket: WebSocket, title: string) => {
      for (const event of [
        { type: "response.output_text.delta", delta: title },
        { type: "response.completed", response: { id: "resp_title", output: [] } },
      ])
        socket.send(JSON.stringify(event));
    };

    const waitForTitle = (expected: string) =>
      Effect.gen(function* () {
        for (;;) {
          for (const update of yield* pull) {
            if (update.kind !== "snapshot") continue;
            if (update.projection.thread.title === expected) {
              NodeAssert.equal(update.projection.thread.titleRenamed, false);
              return;
            }
          }
        }
      });

    const firstReq = yield* Queue.take(titleRequests);
    NodeAssert.ok(firstReq.frame.includes("Xerx AMM repo"));
    sendTitle(firstReq.socket, '"Xerx AMM gas audit."');
    yield* waitForTitle("Xerx AMM gas audit");

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.metadata.update",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      title: "Manual Xerx Title",
    });
    const renamed = yield* client["orchestration.getThreadProjection"]({ threadId });
    NodeAssert.equal(renamed.thread.title, "Manual Xerx Title");
    NodeAssert.equal(renamed.thread.titleRenamed, true);

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.metadata.update",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      regenerateTitle: true,
    });
    const regenReq = yield* Queue.take(titleRequests);
    sendTitle(regenReq.socket, "Xerx AMM gas comparison");
    yield* waitForTitle("Xerx AMM gas comparison");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("supports inline composer context chips and assistant citations", () =>
  Effect.gen(function* () {
    const turnRequests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server: WebSocketServer = new WebSocketServer(
              { port: 0, host: "127.0.0.1" },
              () => resolve(server),
            );
            server.on("connection", (socket) =>
              socket.on("message", (data) => {
                const frame = data.toString();
                const parsed = JSON.parse(frame) as { model?: string; tools?: unknown[] };
                if (parsed.model === "gpt-6-luna" && parsed.tools?.length === 0) {
                  for (const event of [
                    { type: "response.output_text.delta", delta: "Context check" },
                    { type: "response.completed", response: { id: "resp_title", output: [] } },
                  ])
                    socket.send(JSON.stringify(event));
                  return;
                }
                Queue.offerUnsafe(turnRequests, { socket, frame });
                // Turn 1 calls call_ctx; turn 2 (follow-up without chip) calls call_ctx_2.
                const followUp = frame.includes("Yes, do this");
                const callId = followUp ? "call_ctx_2" : "call_ctx";
                const item = frame.includes(callId)
                  ? {
                      type: "message",
                      id: followUp ? "msg_ctx_2" : "msg_ctx",
                      role: "assistant",
                      status: "completed",
                      content: [{ type: "output_text", text: "seen", annotations: [] }],
                    }
                  : {
                      type: "function_call",
                      id: followUp ? "fc_ctx_2" : "fc_ctx",
                      call_id: callId,
                      name: "t3_thread_read",
                      status: "completed",
                      arguments: JSON.stringify({ environmentId: "lab-1", threadId: refThreadId }),
                    };
                for (const event of [
                  { type: "response.created", response: { id: "resp_ctx" } },
                  { type: "response.output_item.done", output_index: 0, item },
                  { type: "response.completed", response: { id: "resp_ctx", output: [] } },
                ])
                  socket.send(JSON.stringify(event));
              }),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const { projectId } = yield* client["projects.ensureScratch"]({});
    const threadId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    const refThreadId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    const contextId = ComposerContextId.make("thread_trading");
    const citationHref =
      "t3-citation://v1/cloudflare/t-1/m-1?text=six+quantlang+items&start=0&end=19&prefix=&suffix=&comment=check+with+trading";
    const context = {
      version: 1 as const,
      records: [
        {
          version: 1 as const,
          kind: "thread" as const,
          contextId,
          label: "Review Lab-1 Trading Setup",
          environmentId: EnvironmentId.make("lab-1"),
          threadId: refThreadId,
          title: "Review Lab-1 Trading Setup",
        },
      ],
    };

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.create",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      projectId,
      title: "Context chip test",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      initialMessage: {
        messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
        text: `[Assistant quote](${citationHref}) run by [Review Lab-1 Trading Setup](t3-context://v1/thread/${contextId})`,
        attachments: [],
        context,
      },
    });

    const req = yield* Queue.take(turnRequests);
    NodeAssert.ok(req.frame.includes("<t3_context"), "expected expanded <t3_context> block");
    NodeAssert.ok(req.frame.includes(refThreadId), "expected referenced threadId in prompt");
    NodeAssert.ok(
      req.frame.includes("<assistant_citations>"),
      "expected expanded <assistant_citations> block",
    );
    NodeAssert.ok(req.frame.includes("check with trading"), "expected citation comment in prompt");
    // The attached lab-1 thread passes the project grant; only the missing machine link stops it.
    const read = JSON.stringify(JSON.parse((yield* Queue.take(turnRequests)).frame).input.at(-1));
    NodeAssert.ok(read.includes("call_ctx"), read);
    NodeAssert.ok(!read.includes("unavailable in this project"), read);

    const projection = yield* client["orchestration.getThreadProjection"]({ threadId });
    const userMsg = projection.messages.find((m) => m.role === "user");
    NodeAssert.equal(userMsg?.context?.records.length, 1);
    NodeAssert.equal(userMsg?.context?.records[0]?.contextId, contextId);

    // Wait for turn 1 to settle, then follow up without re-attaching the chip.
    const pull = yield* Stream.toPull(client["orchestration.subscribeThread"]({ threadId }));
    for (;;) {
      const updates = yield* pull;
      if (
        updates.some(
          (u) => u.kind === "snapshot" && u.projection.runs.every((r) => r.status === "completed"),
        )
      )
        break;
    }

    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
      text: "Yes, do this",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
    yield* Queue.take(turnRequests);
    const read2 = JSON.stringify(JSON.parse((yield* Queue.take(turnRequests)).frame).input.at(-1));
    NodeAssert.ok(read2.includes("call_ctx_2"), read2);
    NodeAssert.ok(!read2.includes("unavailable in this project"), read2);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("supports watch_set with @hand gate, stdout wake, and self-removal", () =>
  Effect.gen(function* () {
    const turnRequests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server: WebSocketServer = new WebSocketServer(
              { port: 0, host: "127.0.0.1" },
              () => resolve(server),
            );
            server.on("connection", (socket: WebSocket) =>
              socket.on("message", (data: WebSocket.RawData) => {
                const frame = data.toString();
                const parsed = JSON.parse(frame) as { model?: string; tools?: unknown[] };
                if (parsed.model === "gpt-6-luna" && parsed.tools?.length === 0) {
                  for (const event of [
                    { type: "response.output_text.delta", delta: "Watch test" },
                    { type: "response.completed", response: { id: "resp_title", output: [] } },
                  ])
                    socket.send(JSON.stringify(event));
                  return;
                }
                Queue.offerUnsafe(turnRequests, { socket, frame });
                const item = frame.includes("call_watch_rm")
                  ? {
                      type: "message",
                      id: "msg_w2",
                      role: "assistant",
                      status: "completed",
                      content: [{ type: "output_text", text: "removed watch", annotations: [] }],
                    }
                  : frame.includes("PR #32 checks done")
                    ? {
                        type: "function_call",
                        id: "fc_watch_rm",
                        call_id: "call_watch_rm",
                        name: "watch_set",
                        status: "completed",
                        arguments: JSON.stringify({ action: "remove", id: "pr-32" }),
                      }
                    : frame.includes("call_watch_set")
                      ? {
                          type: "message",
                          id: "msg_w1",
                          role: "assistant",
                          status: "completed",
                          content: [{ type: "output_text", text: "watch armed", annotations: [] }],
                        }
                      : {
                          type: "function_call",
                          id: "fc_watch_set",
                          call_id: "call_watch_set",
                          name: "watch_set",
                          status: "completed",
                          arguments: JSON.stringify({
                            action: "set",
                            id: "pr-32",
                            everyMs: 60_000,
                            gateScript: "@hand:gate-hand:test -f ready.txt && cat ready.txt",
                            prompt: "PR #32 checks done",
                          }),
                        };
                for (const event of [
                  { type: "response.created", response: { id: "resp_watch" } },
                  { type: "response.output_item.done", output_index: 0, item },
                  { type: "response.completed", response: { id: "resp_watch", output: [] } },
                ])
                  socket.send(JSON.stringify(event));
              }),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const { projectId } = yield* client["projects.ensureScratch"]({});

    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const root = yield* fs.makeTempDirectoryScoped();
    const handle = yield* spawner.spawn(
      ChildProcess.make(
        process.execPath,
        [
          path.join(import.meta.dirname, "hand.mjs"),
          `http://127.0.0.1:${worker.port}`,
          "gate-hand",
        ],
        {
          env: {
            ...process.env,
            T3CODE_HAND_TOKEN: token,
            T3CODE_HAND_SANDBOX: "none",
            T3CODE_HAND_ROOTS: root,
            T3CODE_HAND_CWD: root,
          },
          stdout: "pipe",
          stderr: "pipe",
        },
      ),
    );
    yield* handle.stdout.pipe(
      Stream.decodeText(),
      Stream.takeUntil((chunk) => chunk.includes("attached")),
      Stream.runDrain,
      Effect.timeout("15 seconds"),
    );

    const threadId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.create",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      projectId,
      title: "Watch PR 32",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      initialMessage: {
        messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
        text: "Watch PR #32 until checks finish.",
        attachments: [],
      },
    });
    yield* Queue.take(turnRequests);
    const setOut = JSON.parse(
      JSON.parse((yield* Queue.take(turnRequests)).frame).input.at(-1).output,
    ) as { ok?: boolean; id?: string };
    NodeAssert.equal(setOut.ok, true);
    NodeAssert.equal(setOut.id, "pr-32");

    const pull = yield* Stream.toPull(client["orchestration.subscribeThread"]({ threadId }));
    const waitIdle = (expectedRuns: number) =>
      Effect.gen(function* () {
        for (;;) {
          const updates = yield* pull;
          if (
            updates.some(
              (u) =>
                u.kind === "snapshot" &&
                u.projection.runs.length === expectedRuns &&
                u.projection.runs.every((r) => r.status === "completed"),
            )
          )
            return;
        }
      });
    yield* waitIdle(1);

    const watchTaskId = ScheduledTaskId.make(`scheduled-task:watch:${threadId}:pr-32`);
    // Gate fails before ready.txt exists -> skips wake (still 1 run, 0 LLM calls).
    const skipped = yield* client["scheduledTasks.runNow"]({ id: watchTaskId });
    NodeAssert.equal(skipped.task.lastRunStatus, "succeeded");
    const afterSkip = yield* client["orchestration.getThreadProjection"]({ threadId });
    NodeAssert.equal(afterSkip.runs.length, 1);

    // Create ready.txt -> gate passes and wakes the thread with gate stdout.
    yield* fs.writeFileString(path.join(root, "ready.txt"), "all 42 checks passed\n");
    yield* client["scheduledTasks.runNow"]({ id: watchTaskId });

    const wakeReq = yield* Queue.take(turnRequests);
    NodeAssert.ok(wakeReq.frame.includes("PR #32 checks done"), wakeReq.frame);
    NodeAssert.ok(wakeReq.frame.includes("all 42 checks passed"), wakeReq.frame);
    const rmOut = JSON.parse(
      JSON.parse((yield* Queue.take(turnRequests)).frame).input.at(-1).output,
    ) as { ok?: boolean; removed?: boolean };
    NodeAssert.equal(rmOut.ok, true);
    NodeAssert.equal(rmOut.removed, true);
    yield* waitIdle(2);

    const finalSnap = yield* client["scheduledTasks.subscribe"]({}).pipe(Stream.runHead);
    const tasks = Option.isSome(finalSnap) ? finalSnap.value.tasks : [];
    NodeAssert.ok(
      !tasks.some((t) => t.id === watchTaskId),
      `expected watch to be removed, got: ${JSON.stringify(tasks)}`,
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("supports side chats with parent history context and onlyIfUnused cleanup", () =>
  Effect.gen(function* () {
    const turnRequests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server: WebSocketServer = new WebSocketServer(
              { port: 0, host: "127.0.0.1" },
              () => resolve(server),
            );
            server.on("connection", (socket: WebSocket) =>
              socket.on("message", (data: WebSocket.RawData) => {
                const frame = data.toString();
                const parsed = JSON.parse(frame) as { model?: string; tools?: unknown[] };
                if (parsed.model === "gpt-6-luna" && parsed.tools?.length === 0) {
                  for (const event of [
                    { type: "response.output_text.delta", delta: "Side chat title" },
                    { type: "response.completed", response: { id: "resp_title", output: [] } },
                  ])
                    socket.send(JSON.stringify(event));
                  return;
                }
                Queue.offerUnsafe(turnRequests, { socket, frame });
                const answer = frame.includes("What about Plasma sampling")
                  ? "Plasma sampling needs reconciliation."
                  : "Silver handles Mainnet execution.";
                for (const event of [
                  { type: "response.created", response: { id: "resp_sc" } },
                  {
                    type: "response.output_item.done",
                    output_index: 0,
                    item: {
                      type: "message",
                      id: "msg_sc",
                      role: "assistant",
                      status: "completed",
                      content: [{ type: "output_text", text: answer, annotations: [] }],
                    },
                  },
                  { type: "response.completed", response: { id: "resp_sc", output: [] } },
                ])
                  socket.send(JSON.stringify(event));
              }),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const config = yield* client["server.getConfig"]({});
    NodeAssert.equal(config.environment.capabilities.sideChats, true);

    const { projectId } = yield* client["projects.ensureScratch"]({});
    const parentId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.create",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: parentId,
      projectId,
      title: "Silver migration",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      initialMessage: {
        messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
        text: "Summarize the Silver migration plan.",
        attachments: [],
      },
    });
    yield* Queue.take(turnRequests);
    const parentPull = yield* Stream.toPull(
      client["orchestration.subscribeThread"]({ threadId: parentId }),
    );
    for (;;) {
      const updates = yield* parentPull;
      if (
        updates.some(
          (u) =>
            u.kind === "snapshot" &&
            u.projection.runs.length === 1 &&
            u.projection.runs[0]?.status === "completed",
        )
      )
        break;
    }

    // Unused side chat is deleted by thread.delete(onlyIfUnused: true).
    const unusedSideId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.fork",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      sourceThreadId: parentId,
      targetThreadId: unusedSideId,
      sourcePoint: { type: "latest_stable" },
      title: "Side chat",
      sideChat: true,
      createdBy: "user",
      creationSource: "web",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.delete",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: unusedSideId,
      onlyIfUnused: true,
    });
    const deletedExit = yield* Effect.exit(
      client["orchestration.getThreadProjection"]({ threadId: unusedSideId }),
    );
    NodeAssert.equal(deletedExit._tag, "Failure");

    // Used side chat inherits parent conversation on first turn and survives onlyIfUnused delete.
    const sideId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    const forkCmdId = CommandId.make(SecureRandom.uuidV4Unsafe());
    const forkCmd = {
      type: "thread.fork" as const,
      commandId: forkCmdId,
      sourceThreadId: parentId,
      targetThreadId: sideId,
      sourcePoint: { type: "latest_stable" as const },
      title: "Side chat",
      sideChat: true,
      createdBy: "user" as const,
      creationSource: "web" as const,
    };
    yield* client["orchestration.dispatchCommand"](forkCmd);
    // Idempotent retry of the same fork command succeeds.
    yield* client["orchestration.dispatchCommand"](forkCmd);

    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: sideId,
      messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
      text: "What about Plasma sampling?",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
    const sideReq = yield* Queue.take(turnRequests);
    NodeAssert.ok(
      sideReq.frame.includes("Silver handles Mainnet execution."),
      "expected parent history in side chat prompt",
    );
    NodeAssert.ok(
      sideReq.frame.includes("What about Plasma sampling?"),
      "expected side chat message in prompt",
    );

    const sidePull = yield* Stream.toPull(
      client["orchestration.subscribeThread"]({ threadId: sideId }),
    );
    for (;;) {
      const updates = yield* sidePull;
      if (
        updates.some(
          (u) =>
            u.kind === "snapshot" &&
            u.projection.runs.length === 1 &&
            u.projection.runs[0]?.status === "completed",
        )
      )
        break;
    }

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.delete",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: sideId,
      onlyIfUnused: true,
    });
    const keptProj = yield* client["orchestration.getThreadProjection"]({ threadId: sideId });
    NodeAssert.equal(keptProj.thread.deletedAt, null);
    NodeAssert.equal(keptProj.thread.lineage.sideChat, true);
    NodeAssert.equal(keptProj.thread.lineage.parentThreadId, parentId);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("supports attachments, thread organization, regular forks, and /clear", () =>
  Effect.gen(function* () {
    const turnRequests = yield* Queue.unbounded<{ frame: string }>();
    let seq = 0;
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server: WebSocketServer = new WebSocketServer(
              { host: "127.0.0.1", port: 0 },
              () => resolve(server),
            );
            server.on("connection", (socket: WebSocket) =>
              socket.on("message", (raw: WebSocket.RawData) => {
                const frame = raw.toString();
                if (frame.includes("short title for this")) {
                  for (const event of [
                    { type: "response.created", response: { id: "resp_title" } },
                    {
                      type: "response.output_item.done",
                      output_index: 0,
                      item: {
                        type: "message",
                        id: "msg_title",
                        role: "assistant",
                        status: "completed",
                        content: [
                          { type: "output_text", text: "Attachment Test", annotations: [] },
                        ],
                      },
                    },
                    { type: "response.completed", response: { id: "resp_title", output: [] } },
                  ])
                    socket.send(JSON.stringify(event));
                  return;
                }
                const id = `resp_${++seq}`;
                Queue.offerUnsafe(turnRequests, { frame });
                for (const event of [
                  { type: "response.created", response: { id } },
                  {
                    type: "response.output_item.done",
                    output_index: 0,
                    item: {
                      type: "message",
                      id: `msg_${seq}`,
                      role: "assistant",
                      status: "completed",
                      content: [{ type: "output_text", text: `Reply ${seq}`, annotations: [] }],
                    },
                  },
                  { type: "response.completed", response: { id, output: [] } },
                ])
                  socket.send(JSON.stringify(event));
              }),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const baseUrl = `http://127.0.0.1:${worker.port}`;
    const client = yield* connect(worker.port, token);

    const config = yield* client["server.getConfig"]({});
    NodeAssert.equal(config.environment.capabilities.attachmentUploads, true);
    NodeAssert.equal(config.environment.capabilities.threadSettlement, true);
    NodeAssert.equal(config.environment.capabilities.threadSnooze, true);

    // 1. Upload an image and a text file via signed R2 upload URLs.
    const pngBytes = new Uint8Array(
      NodeBuffer.Buffer.from(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
        "base64",
      ),
    );
    const fileBytes = new TextEncoder().encode("hello attachment world\n");

    const imgUpload = yield* client["attachments.createUploadUrl"]({
      type: "image",
      name: "pixel.png",
      mimeType: "image/png",
      sizeBytes: pngBytes.byteLength,
    });
    const fileUpload = yield* client["attachments.createUploadUrl"]({
      type: "file",
      name: "notes.txt",
      mimeType: "text/plain",
      sizeBytes: fileBytes.byteLength,
    });
    const dropUpload = yield* client["attachments.createUploadUrl"]({
      type: "file",
      name: "drop.txt",
      mimeType: "text/plain",
      sizeBytes: 4,
    });

    const rawFetch = (path: string, init?: RequestInit) =>
      // oxlint-disable-next-line effecttsgo/global-fetch-in-effect -- Direct local worker HTTP test.
      Effect.promise(() => fetch(baseUrl + path, init));

    // Wrong size returns 400.
    const badRes = yield* rawFetch(imgUpload.relativeUrl, {
      method: "POST",
      body: new Uint8Array([1, 2]),
    });
    NodeAssert.equal(badRes.status, 400);

    const [imgPut, filePut, dropPut] = yield* Effect.all([
      rawFetch(imgUpload.relativeUrl, { method: "POST", body: pngBytes }),
      rawFetch(fileUpload.relativeUrl, { method: "POST", body: fileBytes }),
      rawFetch(dropUpload.relativeUrl, { method: "POST", body: new Uint8Array(4) }),
    ]);
    NodeAssert.equal(imgPut.status, 204);
    NodeAssert.equal(filePut.status, 204);
    NodeAssert.equal(dropPut.status, 204);

    // Asset URLs serve both image (inline) and file (attachment) with sandbox CSP.
    const imgAsset = yield* client["assets.createUrl"]({
      resource: {
        _tag: "attachment",
        attachmentId: imgUpload.attachmentId,
        fileName: "pixel.png",
        mimeType: "image/png",
      },
    });
    const imgGet = yield* rawFetch(imgAsset.relativeUrl);
    NodeAssert.equal(imgGet.status, 200);
    NodeAssert.equal(imgGet.headers.get("content-type"), "image/png");
    NodeAssert.equal(imgGet.headers.get("content-security-policy"), "sandbox; default-src 'none'");
    NodeAssert.equal(imgGet.headers.get("content-disposition"), null);
    NodeAssert.deepEqual(
      new Uint8Array(yield* Effect.promise(() => imgGet.arrayBuffer())),
      pngBytes,
    );

    const fileAsset = yield* client["assets.createUrl"]({
      resource: {
        _tag: "attachment",
        attachmentId: fileUpload.attachmentId,
        fileName: "notes.txt",
        mimeType: "text/plain",
      },
    });
    const fileGet = yield* rawFetch(fileAsset.relativeUrl);
    NodeAssert.equal(fileGet.status, 200);
    NodeAssert.ok(fileGet.headers.get("content-disposition")?.includes('filename="notes.txt"'));
    NodeAssert.equal(yield* Effect.promise(() => fileGet.text()), "hello attachment world\n");

    // Deleting an uploaded attachment removes it from R2.
    yield* client["attachments.delete"]({ attachmentId: dropUpload.attachmentId });
    const deletedAssetExit = yield* Effect.exit(
      client["assets.createUrl"]({
        resource: { _tag: "attachment", attachmentId: dropUpload.attachmentId },
      }),
    );
    NodeAssert.equal(deletedAssetExit._tag, "Failure");

    // 2. Dispatch a turn with image + file attachments (and empty text!).
    const { projectId } = yield* client["projects.ensureScratch"]({});
    const threadId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    const waitRunCount = Effect.fn("test.waitRunCount")(function* (
      tid: ThreadId,
      expectedCount: number,
    ) {
      const pull = yield* Stream.toPull(client["orchestration.subscribeThread"]({ threadId: tid }));
      for (;;) {
        const updates = yield* pull;
        if (
          updates.some(
            (u) =>
              u.kind === "snapshot" &&
              u.projection.runs.length >= expectedCount &&
              u.projection.runs[expectedCount - 1]?.status === "completed",
          )
        )
          return;
      }
    });

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.create",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      projectId,
      title: "Attachments & Org",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      initialMessage: {
        messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
        text: "",
        attachments: [
          {
            type: "image",
            id: ChatAttachmentId.make(imgUpload.attachmentId),
            name: "pixel.png",
            mimeType: "image/png",
            sizeBytes: pngBytes.byteLength,
          },
          {
            type: "file",
            id: ChatAttachmentId.make(fileUpload.attachmentId),
            name: "notes.txt",
            mimeType: "text/plain",
            sizeBytes: fileBytes.byteLength,
          },
        ],
      },
    });
    // Composer cleanup may release the draft after the message has been accepted.
    yield* client["attachments.delete"]({ attachmentId: imgUpload.attachmentId });
    const retained = yield* rawFetch(imgAsset.relativeUrl);
    NodeAssert.equal(retained.status, 200);
    const req1 = yield* Queue.take(turnRequests);
    NodeAssert.ok(
      req1.frame.includes("data:image/png;base64,"),
      "expected base64 PNG image in model request",
    );
    NodeAssert.ok(
      req1.frame.includes("/workspace/.t3-attachments/notes.txt"),
      "expected file attachment note in model request",
    );
    yield* waitRunCount(threadId, 1);

    const saved = yield* client["projects.readFile"]({
      cwd: "/projects/scratch",
      relativePath: ".t3-attachments/notes.txt",
    });
    NodeAssert.equal(saved.contents, "hello attachment world\n");

    const projAfter1 = yield* client["orchestration.getThreadProjection"]({ threadId });
    NodeAssert.equal(projAfter1.messages[0]?.attachments.length, 2);

    // 3. Thread organization commands: pin, reorder, snooze, auto-settle, tag, mark-unread, archive.
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.pin",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      orderKey: "a0",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.pin.reorder",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      orderKey: "a1",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.active.reorder",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      orderKey: "b0",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.tag.set",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      tag: "important",
      tagged: true,
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.auto-settle.set",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      enabled: false,
    });
    const snoozeUntil = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 2 }));
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.snooze",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      snoozedUntil: snoozeUntil,
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.mark-unread",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
    });
    const orgProj = yield* client["orchestration.getThreadProjection"]({ threadId });
    NodeAssert.ok(orgProj.thread.pinnedAt !== null);
    NodeAssert.equal(orgProj.thread.pinOrderKey, "a1");
    NodeAssert.equal(orgProj.thread.activeOrderKey, "b0");
    NodeAssert.deepEqual(orgProj.thread.tags, ["important"]);
    NodeAssert.ok(orgProj.thread.autoSettleDisabledAt !== null);
    NodeAssert.ok(orgProj.thread.snoozedUntil !== null);
    NodeAssert.ok(orgProj.thread.lastVisitedAt !== null);

    yield* client["orchestration.dispatchCommand"]({
      type: "thread.unsnooze",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      reason: "user",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.unpin",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.archive",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
    });
    const archived = yield* client["orchestration.getThreadProjection"]({ threadId });
    NodeAssert.ok(archived.thread.archivedAt !== null);
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.unarchive",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
    });
    const unarchived = yield* client["orchestration.getThreadProjection"]({ threadId });
    NodeAssert.equal(unarchived.thread.archivedAt, null);

    // 4. Regular thread fork (non-side-chat) inherits parent history on turn 1.
    const forkId = ThreadId.make(SecureRandom.uuidV4Unsafe());
    yield* client["orchestration.dispatchCommand"]({
      type: "thread.fork",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      sourceThreadId: threadId,
      targetThreadId: forkId,
      sourcePoint: { type: "latest_stable" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId: forkId,
      messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
      text: "Continue from the fork.",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
    const forkReq = yield* Queue.take(turnRequests);
    NodeAssert.ok(
      forkReq.frame.includes("Parent thread conversation (forked thread context):"),
      "expected forked thread history header",
    );
    NodeAssert.ok(forkReq.frame.includes("Reply 1"), "expected parent reply in fork history");
    yield* waitRunCount(forkId, 1);
    const forkProj = yield* client["orchestration.getThreadProjection"]({ threadId: forkId });
    NodeAssert.equal(forkProj.thread.lineage.relationshipToParent, "fork");
    NodeAssert.equal(forkProj.thread.lineage.sideChat, undefined);

    // 5. /clear (freshContext: true) resets the Nanocode session (no previous_response_id).
    yield* client["orchestration.dispatchCommand"]({
      type: "message.dispatch",
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      threadId,
      messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
      text: "Start fresh after clear.",
      attachments: [],
      freshContext: true,
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
    const clearReq = yield* Queue.take(turnRequests);
    const clearBody = JSON.parse(clearReq.frame) as { previous_response_id?: string };
    NodeAssert.equal(clearBody.previous_response_id, undefined);
    NodeAssert.ok(
      !clearReq.frame.includes("Recent conversation before a model switch"),
      "expected /clear not to inject prior conversation handoff",
    );
    yield* waitRunCount(threadId, 2);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live(
  "answers artifact queries about the fleet, and serves bounded and older thread history",
  () =>
    Effect.gen(function* () {
      const publish = {
        type: "function_call",
        id: "fc_publish",
        call_id: "call_publish",
        name: "publish_artifact",
        arguments: JSON.stringify({
          title: "Fleet",
          html: "<p>Fleet</p>",
          height: 200,
          queries: {
            machines: { tool: "execution_targets" },
            waiting: { tool: "t3_thread_list", input: { query: "", needsUser: true } },
            missing: { hand: "nowhere", cmd: "true" },
          },
        }),
      };
      const done = {
        type: "message",
        id: "msg_done",
        role: "assistant",
        status: "completed",
        content: [{ type: "output_text", text: "Published.", annotations: [] }],
      };
      const cacheRoutes: unknown[][] = [];
      const relay = yield* Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<WebSocketServer>((resolve) => {
              const server: WebSocketServer = new WebSocketServer(
                { host: "127.0.0.1", port: 0 },
                () => resolve(server),
              );
              server.on("connection", (socket: WebSocket, request: { headers: object }) =>
                socket.on("message", (raw: WebSocket.RawData) => {
                  const key = JSON.parse(raw.toString()).prompt_cache_key;
                  if (key)
                    cacheRoutes.push([
                      (request.headers as Record<string, unknown>)["session-id"],
                      key,
                    ]);
                  const item = raw.toString().includes("call_publish") ? done : publish;
                  for (const event of [
                    { type: "response.created", response: { id: item.id } },
                    { type: "response.output_item.done", output_index: 0, item },
                    { type: "response.completed", response: { id: item.id, output: [] } },
                  ])
                    socket.send(JSON.stringify(event));
                }),
              );
            }),
        ),
        (server) =>
          Effect.sync(() => {
            for (const client of server.clients) client.terminate();
            server.close();
          }),
      );
      const address = relay.address();
      NodeAssert.ok(address && typeof address === "object");
      const { start, token } = yield* prepare({
        CODEX_RELAY_PORT: String(address.port),
        CODEX_RELAY_TOKEN: "test",
      });
      const worker = yield* start;
      const client = yield* connect(worker.port, token);
      const { projectId } = yield* client["projects.ensureScratch"]({});
      const threadId = ThreadId.make(SecureRandom.uuidV4Unsafe());
      yield* client["orchestration.dispatchCommand"]({
        type: "thread.create",
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        threadId,
        projectId,
        title: "Fleet page",
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
        initialMessage: {
          messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
          text: "Publish the fleet page",
          attachments: [],
        },
      });
      NodeAssert.equal(yield* answer(client, threadId, 1), "Published.");
      // Without this header the model service can't find the session's prompt cache.
      NodeAssert.ok(cacheRoutes.length && cacheRoutes.every(([route, key]) => route === key));
      const { artifacts = [] } = yield* client["cloudProject.resources"]({ projectId });
      const { artifactId } = artifacts.find((a) => a.title === "Fleet")!;
      const query = (name: string) =>
        client["cloudProject.queryArtifact"]({ projectId, artifactId, name });
      // Both run together, as a page would send them.
      const [machines, waiting] = yield* Effect.all([query("machines"), query("waiting")], {
        concurrency: "unbounded",
      });
      NodeAssert.deepEqual(machines.data, { targets: [] });
      NodeAssert.ok(Array.isArray((waiting.data as { threads: unknown[] }).threads));
      NodeAssert.match((yield* Effect.flip(query("missing"))).message, /offline/i);

      // Verify bounded WS subscription sends one initial snapshot followed by incremental events
      // (never replacement snapshots that would wipe older history pages), and HTTP /bounded & /history work.
      const boundedPull = yield* Stream.toPull(
        client["orchestration.subscribeThread"]({
          threadId,
          acceptBoundedSnapshot: true,
          acceptCompactTurnItems: true,
          acceptDedupedBodies: true,
          acceptCompactItemBodies: true,
        }),
      );
      const boundedBatch = yield* boundedPull;
      const boundedSnap = boundedBatch.find((u) => u.kind === "snapshot");
      NodeAssert.ok(boundedSnap && boundedSnap.kind === "snapshot");
      NodeAssert.equal(boundedSnap.turnItemsOmitLocalVisible, true);
      NodeAssert.equal(boundedSnap.projection.turnItems.length, 0);
      NodeAssert.ok(boundedSnap.projection.visibleTurnItems.length > 0);
      yield* client["orchestration.dispatchCommand"]({
        type: "thread.pin",
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        threadId,
      });
      const liveBatch = yield* boundedPull;
      NodeAssert.ok(
        liveBatch.some((u) => u.kind === "event"),
        "expected incremental event item after initial bounded snapshot",
      );
      NodeAssert.equal(
        liveBatch.some((u) => u.kind === "snapshot"),
        false,
        "expected no replacement snapshot after initial bounded snapshot",
      );
      const boundedHttp = yield* Effect.promise(async () => {
        const res = await worker.fetch(
          `/api/orchestration/threads/${encodeURIComponent(threadId)}/bounded?compactTurnItems=1&compactItemBodies=1&dedupeBodies=1`,
          { headers: { Authorization: "Bearer " + token } },
        );
        return {
          status: res.status,
          body: (await res.json()) as {
            turnItemsOmitLocalVisible?: boolean;
            projection: { turnItems: unknown[]; visibleTurnItems: unknown[] };
          },
        };
      });
      NodeAssert.equal(boundedHttp.status, 200);
      NodeAssert.equal(boundedHttp.body.turnItemsOmitLocalVisible, true);
      NodeAssert.equal(boundedHttp.body.projection.turnItems.length, 0);
      const historyMissing = yield* Effect.promise(() =>
        worker.fetch(`/api/orchestration/threads/${encodeURIComponent(threadId)}/history`, {
          headers: { Authorization: "Bearer " + token },
        }),
      );
      NodeAssert.equal(historyMissing.status, 400);
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("runs thread-bound watches while a sibling thread in the same project is busy", () =>
  Effect.gen(function* () {
    const requests = yield* Queue.unbounded<{ socket: WebSocket; frame: string }>();
    const relay = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<WebSocketServer>((resolve) => {
            const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
            server.once("listening", () => resolve(server));
            server.on("connection", (socket) =>
              socket.on("message", (data) =>
                Queue.offerUnsafe(requests, { socket, frame: data.toString() }),
              ),
            );
          }),
      ),
      (server) =>
        Effect.sync(() => {
          for (const client of server.clients) client.terminate();
          server.close();
        }),
    );
    const address = relay.address();
    NodeAssert.ok(address && typeof address === "object");
    const { start, token } = yield* prepare({
      CODEX_RELAY_PORT: String(address.port),
      CODEX_RELAY_TOKEN: "test",
    });
    const worker = yield* start;
    const client = yield* connect(worker.port, token);
    const input = yield* taskInput(client, {
      title: "Base",
      prompt: "wake check",
      schedule: { type: "interval", everyMs: 600_000 },
    });

    const respond = (socket: WebSocket, text: string) => {
      const item = {
        type: "message",
        id: "msg_1",
        role: "assistant",
        status: "completed",
        content: [{ type: "output_text", text, annotations: [] }],
      };
      for (const event of [
        { type: "response.created", response: { id: "resp_1" } },
        { type: "response.output_item.done", output_index: 0, item },
        {
          type: "response.completed",
          response: {
            id: "resp_1",
            status: "completed",
            output: [item],
            usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
          },
        },
      ])
        socket.send(JSON.stringify(event));
    };

    const idleThread = ThreadId.make(SecureRandom.uuidV4Unsafe());
    const busyThread = ThreadId.make(SecureRandom.uuidV4Unsafe());
    const makeThread = (threadId: ThreadId, title: string, text: string) =>
      client["orchestration.dispatchCommand"]({
        type: "thread.create",
        commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
        threadId,
        projectId: input.projectId,
        title,
        modelSelection: input.modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
        initialMessage: {
          messageId: MessageId.make(SecureRandom.uuidV4Unsafe()),
          text,
          attachments: [],
        },
      });

    // Finish idleThread first, then leave busyThread running in the same project.
    yield* makeThread(idleThread, "Idle sibling", "init idle");
    const initIdle = yield* Queue.take(requests);
    respond(initIdle.socket, "idle ready");
    NodeAssert.equal(yield* answer(client, idleThread, 1), "idle ready");

    yield* makeThread(busyThread, "Busy sibling", "stay busy");
    const busyTurn = yield* Queue.take(requests);

    const { task: idleWatch } = yield* client["scheduledTasks.upsert"]({
      ...input,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      title: "Idle watch",
      enabled: false,
      threadMode: "continue",
      threadId: idleThread,
    });
    const { task: busyWatch } = yield* client["scheduledTasks.upsert"]({
      ...input,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      title: "Busy watch",
      enabled: false,
      threadMode: "continue",
      threadId: busyThread,
    });
    const { task: projectTask } = yield* client["scheduledTasks.upsert"]({
      ...input,
      commandId: CommandId.make(SecureRandom.uuidV4Unsafe()),
      title: "Project task",
      enabled: false,
      threadMode: "new_thread",
    });

    // Busy thread's own watch and project-wide new_thread task stay blocked while busyThread runs.
    NodeAssert.ok(yield* Effect.isFailure(client["scheduledTasks.runNow"]({ id: busyWatch.id })));
    NodeAssert.ok(yield* Effect.isFailure(client["scheduledTasks.runNow"]({ id: projectTask.id })));

    // Idle thread's watch runs immediately even though busyThread is active in the same project.
    yield* client["scheduledTasks.runNow"]({ id: idleWatch.id });
    const watchTurn = yield* Queue.take(requests);
    respond(watchTurn.socket, "watch ran");
    respond(busyTurn.socket, "busy done");
    NodeAssert.equal(yield* answer(client, idleThread, 2), "watch ran");
  }).pipe(Effect.provide(NodeServices.layer)),
);
