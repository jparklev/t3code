import * as NodeAssert from "node:assert/strict";
import { it } from "@effect/vitest";
import { codexRelay } from "./codex.ts";
import { generate } from "./schema.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EnvironmentId,
  MessageId,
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
  live
    ? "Nanocode commits a program after dispatch and remembers it after workerd restarts"
    : "T3 streams changes and recovers a thread, receipt and Git workspace across workerd restarts",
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
      const pairing = SecureRandom.uuidV4Unsafe();
      const relay = live ? yield* codexRelay : {};
      const word = SecureRandom.uuidV4Unsafe().slice(0, 8);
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
            vars: { T3_TOKEN: token, T3_BROWSER_PAIRING: pairing, ...relay },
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
            "Remember the codeword " +
              word +
              " for later. Never write the codeword to disk. In /workspace write slug.sh, a POSIX shell script that turns its first argument into a lowercase slug. Replace runs of non-alphanumeric characters with one hyphen and trim edge hyphens. Run it with sh on '  Orbit !! 917 ' and 'Blue__Moon' and save the two output lines to results.txt. Commit slug.sh and results.txt locally using git. Reply only with the full commit hash.",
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
            "Run sh slug.sh '  T3..Is   HERE!! ' and git rev-parse HEAD. Reply with both outputs and the codeword from my previous message.",
          ),
        );
        const reply = yield* answer(client, cmd.threadId, 2);
        NodeAssert.ok(reply.includes(word));
        NodeAssert.ok(reply.includes("t3-is-here"));
        NodeAssert.ok(reply.includes(proof.sha));
      } else NodeAssert.equal(shell.snapshot.snapshotSequence, sequence);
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
