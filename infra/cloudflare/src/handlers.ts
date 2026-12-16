import {
  CloudflareWsRpcGroup as group,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  ORCHESTRATION_PROTOCOL_VERSION,
  type ServerConfig,
  ProjectListEntriesError,
  GitCommandError,
  type GitActionProgressEvent,
  CommandId,
  EventId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProjectReadFileError,
  ProjectWriteFileError,
  OrchestrationDispatchCommandError,
  OrchestrationV2DispatchCommandError,
  OrchestrationV2GetThreadProjectionError,
  OrchestrationV2GetShellSnapshotError,
  VcsUnsupportedOperationError,
  type OrchestrationV2Command,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import { Turns } from "./turns.ts";
import { model } from "./agent.ts";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { EventSinkV2 } from "../../../apps/server/src/orchestration-v2/EventSink.ts";
import { EventStoreV2 } from "../../../apps/server/src/orchestration-v2/EventStore.ts";
import { ProjectStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import { CommandReceiptStoreV2 } from "../../../apps/server/src/orchestration-v2/CommandReceiptStore.ts";
import { planProjectCommand } from "../../../apps/server/src/orchestration-v2/ProjectCommands.ts";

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

export const handlers = (enabled: boolean) =>
  group.toLayer(
    Effect.gen(function* () {
      const sink = yield* EventSinkV2;
      const events = yield* EventStoreV2;
      const projects = yield* ProjectStoreV2;
      const projections = yield* ProjectionStoreV2;
      const receipts = yield* CommandReceiptStoreV2;
      const turns = yield* Turns;
      const { revision, changed, serial } = turns;
      const create = Effect.fn("CloudProject.create")(function* (name: string) {
        const now = yield* DateTime.now;
        const projectId = ProjectId.make(SecureRandom.uuidV4Unsafe());
        const workspaceRoot = "/projects/" + projectId;
        const commandId = CommandId.make(SecureRandom.uuidV4Unsafe());
        const planned = planProjectCommand({
          command: { type: "project.create", commandId, projectId, title: name, workspaceRoot },
          state: { project: undefined, workspaceOwner: undefined },
          now,
          eventId: EventId.make(SecureRandom.uuidV4Unsafe()),
        });
        if (Result.isFailure(planned)) return yield* planned.failure;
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
      const dispatch = Effect.fn("CloudThread.dispatch")(function* (cmd: OrchestrationV2Command) {
        if (cmd.type !== "thread.create" && cmd.type !== "message.dispatch")
          return yield* Effect.fail("Unsupported command.");
        const prior = yield* receipts.getByCommandId(cmd.commandId);
        if (Option.isSome(prior)) {
          if (prior.value.threadId !== cmd.threadId || prior.value.commandType !== cmd.type)
            return yield* Effect.fail("Command ID already used.");
          return { sequence: prior.value.resultSequence };
        }
        if (cmd.type === "message.dispatch") return yield* turns.dispatch(cmd);
        if (
          cmd.worktreePath ||
          cmd.initialMessage ||
          cmd.titleRenamed ||
          cmd.group ||
          cmd.toolOverrides ||
          cmd.linkOrigin ||
          cmd.importedNativeThread ||
          cmd.workflowRun ||
          cmd.delegatedFrom
        )
          return yield* Effect.fail("Only idle thread creation is supported.");
        const {
          threadId,
          commandId,
          projectId,
          title,
          modelSelection,
          runtimeMode,
          interactionMode,
          branch,
          createdBy,
          creationSource,
        } = cmd;
        if (Option.isNone(yield* projects.get(projectId)))
          return yield* Effect.fail("Unknown project.");
        if (yield* projections.findThread(threadId))
          return yield* Effect.fail("Thread already exists.");
        const now = yield* DateTime.now;
        const { receipt } = yield* sink.commitCommand({
          threadId,
          commandId,
          commandType: cmd.type,
          acceptedAt: now,
          effects: [],
          events: [
            {
              id: EventId.make(SecureRandom.uuidV4Unsafe()),
              type: "thread.created",
              threadId,
              occurredAt: now,
              payload: {
                id: threadId,
                projectId,
                title,
                createdBy,
                creationSource,
                providerInstanceId: modelSelection.instanceId,
                modelSelection,
                runtimeMode,
                interactionMode,
                branch,
                worktreePath: null,
                activeProviderThreadId: null,
                lineage: {
                  rootThreadId: threadId,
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
            },
          ],
        });
        yield* changed;
        return { sequence: receipt.resultSequence };
      });
      const snapshot = (threadId: ThreadId) =>
        projections.getThreadSnapshot(threadId).pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2GetThreadProjectionError({
                cause,
                threadId,
                message: "Could not load thread.",
              }),
          ),
        );
      const shell = Effect.gen(function* () {
        const threads = yield* projections.getShellSnapshot();
        const projectsList = yield* projects.listShells();
        return {
          kind: "snapshot" as const,
          snapshot: {
            ...threads,
            projects: projectsList,
            snapshotSequence: yield* events.latestApplicationSequence,
          },
        };
      }).pipe(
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
        if (turns.active()) return yield* Effect.fail("Workspace busy with a Codex turn.");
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
          serial,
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
      const config: ServerConfig = {
        environment: {
          environmentId: EnvironmentId.make("cloudflare"),
          label: "Cloudflare",
          platform: { os: "unknown", arch: "other" },
          serverVersion: "0.1.16-cloudflare",
          orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
          capabilities: { repositoryIdentity: false, connectionProbe: true },
        },
        auth: {
          policy: "remote-reachable",
          bootstrapMethods: [],
          sessionMethods: ["bearer-access-token"],
          sessionCookieName: "t3-cloudflare",
        },
        cwd: "/projects",
        keybindingsConfigPath: "/keybindings.json",
        keybindings: [],
        issues: [],
        providers: enabled
          ? [
              {
                instanceId: ProviderInstanceId.make("codex"),
                driver: ProviderDriverKind.make("codex"),
                displayName: "Nanocode · Codex",
                enabled: true,
                installed: true,
                version: null,
                status: "ready",
                auth: { status: "unknown" },
                checkedAt: DateTime.formatIso(yield* DateTime.now),
                supportedRuntimeModes: ["full-access"],
                supportsTextGeneration: false,
                models: [
                  {
                    slug: model,
                    name: "Luna",
                    isDefault: true,
                    isCustom: false,
                    capabilities: null,
                  },
                ],
                slashCommands: [],
                skills: [],
              },
            ]
          : [],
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
      return group.of({
        "server.probe": () =>
          Effect.map(DateTime.now, (now) => ({ serverTime: DateTime.formatIso(now) })),
        "server.getConfig": () => Effect.succeed(config),
        subscribeServerConfig: () =>
          Stream.concat(
            Stream.succeed({ type: "snapshot" as const, version: 1 as const, config }),
            Stream.never,
          ),
        "projects.listEntries": ({ cwd, directoryPath }) =>
          workspace(cwd, directoryPath || undefined).pipe(
            Effect.flatMap((sh) =>
              virtualIO(async () => {
                const prefix = directoryPath ? directoryPath + "/" : "";
                const names = await sh.fs.list("/workspace/" + prefix);
                const entries = [];
                for (const name of names) {
                  if (name === ".git") continue;
                  const path = prefix + name;
                  const stat = await sh.fs.stat("/workspace/" + path);
                  if (stat) entries.push({ path, kind: stat.kind });
                }
                return { entries, truncated: false };
              }),
            ),
            serial,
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
        "orchestration.getThreadProjection": ({ threadId }) =>
          snapshot(threadId).pipe(Effect.map((x) => x.projection)),
        "orchestration.subscribeShell": () =>
          SubscriptionRef.changes(revision).pipe(Stream.mapEffect(() => shell)),
        "orchestration.subscribeThread": ({ threadId }) =>
          SubscriptionRef.changes(revision).pipe(
            Stream.mapEffect(() => snapshot(threadId)),
            Stream.map(({ snapshotSequence, projection }) => ({
              kind: "snapshot" as const,
              snapshotSequence,
              projection,
            })),
          ),
        "projects.readFile": ({ cwd, relativePath, allowMissing }) =>
          workspace(cwd, relativePath).pipe(
            Effect.flatMap((sh) =>
              virtualIO(async () => {
                const path = "/workspace/" + relativePath;
                if (allowMissing && !(await sh.fs.stat(path)))
                  return {
                    relativePath,
                    contents: "",
                    byteLength: 0,
                    truncated: false,
                    exists: false,
                  };
                const bytes = await sh.fs.read(path);
                return {
                  relativePath,
                  contents: new TextDecoder("utf-8", { fatal: true }).decode(bytes),
                  byteLength: bytes.length,
                  truncated: false,
                };
              }),
            ),
            serial,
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
