import {
  NodeId,
  TurnItemId,
  EventId,
  PeerLinkThreadReadError,
  type EnvironmentId,
  type PeerLinkSummary,
  type PeerLinkThreadInput,
  type OrchestrationV2Subagent,
  type OrchestrationV2Run,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as Duration from "effect/Duration";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Schedule from "effect/Schedule";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { RpcClient, RpcSerialization, type RpcClientError } from "effect/rpc";
import { Socket } from "effect/socket";
import type { DurableObjectStorage, WebSocket as PeerSocket } from "@cloudflare/workers-types";
import {
  PeerRpc,
  Discovery,
  type Target,
  type Files,
  type Replacements,
  type Delegation,
  type Outcome,
  type McpTools,
  type McpCall,
} from "./peerRpc.ts";
import { environment } from "./browser.ts";

const discovery = Schema.toCodecJson(Discovery);
type Client = RpcClient.FromGroup<typeof PeerRpc, RpcClientError.RpcClientError>;
const key = (ref: PeerLinkThreadInput) =>
  "child:" + JSON.stringify([ref.environmentId, ref.threadId]);
const unavailable = () =>
  new PeerLinkThreadReadError({
    reason: "unreachable",
    label: null,
    message: "The linked T3 machine is unavailable.",
  });

// T3 machines dial out. The Worker calls back over the same authenticated connection.
// A desktop may follow only children that this environment actually launched.
export class Peers {
  private routes = new Map<
    string,
    { link: PeerLinkSummary; targets: readonly Target[]; client: Client }
  >();
  private refreshedAt = 0;
  private readonly storage;
  constructor(storage: DurableObjectStorage) {
    this.storage = storage;
  }
  connect(socket: Socket.Socket, peer?: PeerSocket) {
    const routes = this.routes;
    const kv = this.storage.kv;
    return Effect.gen(function* () {
      const client = yield* RpcClient.make(PeerRpc);
      // Keep a reference on the socket. Inventories can exceed the 2 KiB attachment limit.
      const saved: string | undefined = peer?.deserializeAttachment();
      const record = saved && kv.get(saved);
      const catalog = record
        ? yield* Schema.decodeUnknownEffect(discovery)(record)
        : yield* client.discover().pipe(Effect.timeout("15 seconds"));
      if (peer) {
        const id = saved || "bridge:" + SecureRandom.uuidV4Unsafe();
        if (!record) {
          kv.put(id, yield* Schema.encodeEffect(discovery)(catalog));
          peer.serializeAttachment(id);
        }
        yield* Effect.addFinalizer(() => Effect.sync(() => kv.delete(id)));
      }
      const { links, targets } = catalog;
      for (const link of links)
        routes.set(link.environmentId, {
          client,
          link,
          targets: targets.filter((t) => t.environmentId === link.environmentId),
        });
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          for (const [id, route] of routes) if (route.client === client) routes.delete(id);
        }),
      );
      return yield* Effect.never;
    }).pipe(
      Effect.provide(
        RpcClient.layerProtocolSocket({
          retryTransientErrors: false,
          pingInterval: peer ? Duration.infinity : "15 seconds",
          pingTimeout: "45 seconds",
        }).pipe(
          Layer.provide(RpcSerialization.layerJson),
          Layer.provide(Layer.succeed(Socket.Socket, socket)),
        ),
      ),
      Effect.scoped,
    );
  }
  // A link can drop while its bridge stays connected, so ask each bridge again (cached 15s).
  refresh(maxAgeMs = 15_000) {
    const now = DateTime.toEpochMillis(DateTime.nowUnsafe());
    if (maxAgeMs > 0 && now - this.refreshedAt < maxAgeMs) return Effect.void;
    this.refreshedAt = now;
    const { routes } = this;
    const clients = new Set(Array.from(routes.values(), (r) => r.client));
    return Effect.forEach(
      clients,
      (client) =>
        client.discover().pipe(
          Effect.timeout("5 seconds"),
          Effect.map(({ links }) => links),
          Effect.orElseSucceed((): PeerLinkSummary[] => []),
          Effect.map((links) => {
            for (const [id, route] of routes)
              if (route.client === client)
                route.link = links.find((link) => link.environmentId === id) ?? {
                  ...route.link,
                  status: "unreachable",
                };
          }),
        ),
      { concurrency: "unbounded", discard: true },
    );
  }
  links() {
    return Array.from(this.routes.values(), (r) => r.link);
  }
  targets() {
    return Array.from(this.routes.values()).flatMap((r) => r.targets);
  }
  machine(environmentId: EnvironmentId): Effect.Effect<Client, PeerLinkThreadReadError> {
    const route = this.routes.get(environmentId);
    return route ? Effect.succeed(route.client) : Effect.fail(unavailable());
  }
  tools(environmentId: EnvironmentId, names: readonly string[]) {
    return this.machine(environmentId).pipe(
      Effect.flatMap((client) => client.tools({ environmentId, names })),
      Effect.mapError(() => "The linked T3 machine is unavailable."),
    );
  }
  callTool(environmentId: EnvironmentId, name: string, input: Readonly<Record<string, unknown>>) {
    return this.machine(environmentId).pipe(
      Effect.flatMap((client) => client.callTool({ environmentId, name, input })),
      Effect.mapError(() => "The linked T3 machine could not run the tool."),
    );
  }
  mcpTools(environmentId: EnvironmentId, request: typeof McpTools.Type) {
    return this.machine(environmentId).pipe(
      Effect.flatMap((client) => client.mcpTools(request)),
      Effect.mapError(() => "The linked machine is unavailable."),
    );
  }
  callMcpTool(environmentId: EnvironmentId, request: typeof McpCall.Type) {
    return this.machine(environmentId).pipe(
      Effect.flatMap((client) => client.callMcpTool(request)),
      Effect.mapError(() => "The linked machine could not run the tool."),
    );
  }
  private read(ref: PeerLinkThreadInput): Effect.Effect<Client, PeerLinkThreadReadError> {
    const route = this.routes.get(ref.environmentId);
    return route && this.storage.kv.get(key(ref))
      ? Effect.succeed(route.client)
      : Effect.fail(unavailable());
  }
  readonly reads = {
    "peerLinks.list": () => Effect.sync(() => ({ links: this.links() })),
    "peerLinks.names": () =>
      Effect.sync(() => ({
        links: this.links().map(({ environmentId, label }) => ({ environmentId, label })),
      })),
    "peerLinks.subscribeThread": (input: Parameters<Client["peerLinks.subscribeThread"]>[0]) =>
      Stream.unwrap(
        this.read(input).pipe(Effect.map((client) => client["peerLinks.subscribeThread"](input))),
      ).pipe(Stream.mapError(() => unavailable())),
    "peerLinks.threadHistoryPage": (input: Parameters<Client["peerLinks.threadHistoryPage"]>[0]) =>
      this.read(input).pipe(
        Effect.flatMap((client) => client["peerLinks.threadHistoryPage"](input)),
        Effect.mapError(() => unavailable()),
      ),
    "peerLinks.threadItem": (input: Parameters<Client["peerLinks.threadItem"]>[0]) =>
      this.read(input).pipe(
        Effect.flatMap((client) => client["peerLinks.threadItem"](input)),
        Effect.mapError(() => unavailable()),
      ),
  };
  stop(task: OrchestrationV2Subagent) {
    const ref = task.remoteChild;
    if (!ref) return Effect.fail("Unknown remote child.");
    return this.read(ref).pipe(
      Effect.flatMap((client) => client.stop({ ...ref, runId: ref.runId ?? null })),
      Effect.mapError(() => "Cannot stop the remote child while its machine is offline."),
    );
  }
  delegate<E>(
    run: OrchestrationV2Run,
    title: string,
    callId: string,
    input: Delegation,
    previous: OrchestrationV2Subagent | undefined,
    files: Files | undefined,
    record: (
      task: OrchestrationV2Subagent,
      files?: Replacements,
    ) => Effect.Effect<string | undefined, E>,
  ) {
    const routes = this.routes;
    const route = routes.get(input.machine);
    const target = route?.targets.find((t) => t.modelSelection.model === input.model);
    const storage = this.storage;
    return Effect.gen(function* () {
      if (previous?.completedAt) return { status: previous.status, result: previous.result };
      if (!target || !route) return { error: "This machine or model is unavailable." };
      if (files && !target.projectFiles)
        return { error: "This machine does not accept project snapshots." };
      const parent = { environmentId: environment.environmentId, threadId: run.threadId, title };
      const child =
        previous?.remoteChild ??
        (yield* route.client
          .launch({ input, requestId: callId, parent, ...(files ? { files } : {}) })
          .pipe(Effect.timeout("45 seconds")));
      const ref = {
        environmentId: input.machine,
        threadId: child.threadId,
        runId: child.runId ?? null,
      };
      storage.kv.put(key(ref), true);
      const now = yield* DateTime.now;
      const task =
        previous ??
        childTask(run, callId, input, target, now, null, {
          environmentId: ref.environmentId,
          threadId: ref.threadId,
          label: target.label,
          title: input.title,
          ...(ref.runId ? { runId: ref.runId } : {}),
        });
      if (!previous) yield* record(task);
      let status = task.status;
      for (;;) {
        // A machine may reconnect while its child is running. Follow the same run on
        // the replacement connection. Never launch a second thread after a dropped reply.
        const outcome: Outcome = yield* Effect.suspend(() => {
          const current = routes.get(ref.environmentId);
          return current
            ? current.client
                .follow({ ...ref, projectFiles: !!files })
                .pipe(Effect.mapError(() => unavailable()))
            : Effect.fail(unavailable());
        }).pipe(
          Effect.timeout("35 seconds"),
          Effect.retry({ times: 4, schedule: Schedule.spaced("3 seconds") }),
          Effect.orElseSucceed(() => ({
            status: "interrupted" as const,
            result: "Lost the link. Check the child thread before retrying.",
          })),
        );
        const done = outcome.status !== "running" && outcome.status !== "waiting";
        if (done || status !== outcome.status) {
          const at = yield* DateTime.now;
          const { replacements: output, ...summary } = outcome;
          const result = yield* record(
            { ...task, ...summary, updatedAt: at, completedAt: done ? at : null },
            output,
          );
          if (done) return { ...summary, result: result ?? summary.result, machine: target.label };
          status = outcome.status;
        }

        if (status === "waiting") yield* Effect.sleep("2 seconds");
      }
    }).pipe(
      Effect.catch((cause) =>
        Effect.succeed({
          error:
            typeof cause === "string"
              ? cause
              : "Could not confirm delegation. Check the linked machine.",
        }),
      ),
    );
  }
}

export function childEvents(task: OrchestrationV2Subagent): OrchestrationV2DomainEvent[] {
  const {
    threadId,
    runId,
    driver,
    providerInstanceId,
    childThreadId,
    remoteChild,
    origin,
    prompt,
    result,
    status,
    title,
    startedAt,
    completedAt,
    updatedAt,
  } = task;
  const context = { threadId, occurredAt: updatedAt };
  const base = {
    threadId,
    runId: runId!,
    status,
    startedAt,
    completedAt,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
  };
  const id = () => EventId.make(SecureRandom.uuidV4Unsafe());
  return [
    {
      ...context,
      id: id(),
      type: "node.updated",
      payload: {
        ...base,
        id: task.id,
        parentNodeId: task.parentNodeId,
        rootNodeId: task.parentNodeId,
        kind: "subagent",
        countsForRun: false,
        runtimeRequestId: null,
        checkpointScopeId: null,
      },
    },
    { ...context, id: id(), type: "subagent.updated", payload: task },
    {
      ...context,
      id: id(),
      type: "turn-item.updated",
      payload: {
        ...base,
        type: "subagent",
        nodeId: task.id,
        subagentId: task.id,
        id: TurnItemId.make("item:" + task.id),
        parentItemId: null,
        ordinal: 0,
        title,
        updatedAt,
        origin,
        driver,
        providerInstanceId,
        childThreadId,
        remoteChild,
        prompt,
        result,
      },
    },
  ];
}

export function childTask(
  run: OrchestrationV2Run,
  callId: string,
  input: Delegation,
  target: Target,
  now: DateTime.Utc,
  childThreadId: OrchestrationV2Subagent["childThreadId"],
  remoteChild: OrchestrationV2Subagent["remoteChild"],
): OrchestrationV2Subagent {
  return {
    id: NodeId.make(callId),
    threadId: run.threadId,
    runId: run.id,
    parentNodeId: NodeId.make(run.id),
    origin: "app_owned",
    createdBy: "agent",
    driver: target.driver,
    providerInstanceId: target.modelSelection.instanceId,
    providerThreadId: null,
    childThreadId,
    ...(remoteChild ? { remoteChild } : {}),
    nativeTaskRef: null,
    prompt: input.task,
    title: input.title,
    model: input.model,
    modelSelection: target.modelSelection,
    status: "running",
    result: null,
    startedAt: now,
    completedAt: null,
    updatedAt: now,
  };
}
