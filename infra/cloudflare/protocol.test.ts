import * as NodeAssert from "node:assert/strict";
import { it } from "@effect/vitest";
import { generate } from "./schema.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EnvironmentId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2Command,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as FileSystem from "effect/FileSystem";
import * as Stream from "effect/Stream";
import * as Option from "effect/Option";
import * as Socket from "effect/socket/Socket";
import { unstable_dev } from "wrangler";
import WebSocket from "ws";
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

it.live(
  "T3 session streams live changes and recovers a thread, receipt and Git workspace across workerd restarts",
  () =>
    Effect.gen(function* () {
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
            vars: { T3_TOKEN: token },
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
      const { cmd, cwd, sequence } = yield* Effect.scoped(
        Effect.gen(function* () {
          const worker = yield* start;
          const { port } = worker;
          const denied = yield* Effect.promise(() => worker.fetch("/ws"));
          NodeAssert.equal(denied.status, 401);
          const client = yield* connect(port, token);
          const observer = yield* connect(port, token);
          const config = yield* client["server.getConfig"]({});
          NodeAssert.equal(config.environment.environmentId, "cloudflare");
          const initial = Option.getOrThrow(
            yield* Stream.runHead(observer.subscribeServerConfig({})),
          );
          NodeAssert.equal(initial.type, "snapshot");
          NodeAssert.deepEqual(initial.config, config);
          const { projectId, workspaceRoot: cwd } = yield* client["projects.createNew"]({
            name: "Demo",
          });
          const file = { cwd, relativePath: "hello.ts" };
          yield* client["vcs.init"]({ cwd });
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
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
            runtimeMode: "approval-required",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
          } as const satisfies OrchestrationV2Command;
          const stream = yield* Stream.toPull(observer["orchestration.subscribeShell"]({}));
          const first = (yield* stream)[0];
          NodeAssert.equal(first.kind, "snapshot");
          NodeAssert.equal(first.snapshot.threads.length, 0);
          const { sequence } = yield* client["orchestration.dispatchCommand"](cmd);
          const update = (yield* stream)[0];
          NodeAssert.equal(update.kind, "snapshot");
          NodeAssert.equal(update.snapshot.snapshotSequence, sequence);
          NodeAssert.equal(update.snapshot.threads[0]?.id, cmd.threadId);
          return { cmd, cwd, sequence };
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
      const shell = Option.getOrThrow(
        yield* Stream.runHead(client["orchestration.subscribeShell"]({})),
      );
      NodeAssert.equal(shell.kind, "snapshot");
      NodeAssert.equal(shell.snapshot.threads.length, 1);
      NodeAssert.equal(shell.snapshot.projects.length, 2);
      NodeAssert.equal(shell.snapshot.snapshotSequence, sequence);
      NodeAssert.equal((yield* client["vcs.listRefs"]({ cwd })).totalCount, 2);
      yield* client["vcs.switchRef"]({ cwd, refName: "demo" });
      NodeAssert.equal(
        (yield* client["projects.readFile"]({ cwd, relativePath: "hello.ts" })).contents,
        "second",
      );
    }).pipe(Effect.provide(NodeServices.layer)),
);
