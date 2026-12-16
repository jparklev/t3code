import type {
  DurableObjectState,
  DurableObjectNamespace,
  DurableObjectStorage,
  Request,
} from "@cloudflare/workers-types";
import * as Sqlite from "@effect/sql-sqlite-do/SqliteClient";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as NetAddress from "effect/net/NetAddress";
import * as Digest from "effect/crypto/Digest";
import { RpcSerialization, RpcServer } from "effect/rpc";
import { Socket, SocketServer } from "effect/socket";
import * as EventSink from "../../../apps/server/src/orchestration-v2/EventSink.ts";
import * as EventStore from "../../../apps/server/src/orchestration-v2/EventStore.ts";
import * as ProjectStore from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import * as Receipts from "../../../apps/server/src/orchestration-v2/CommandReceiptStore.ts";
import ddl from "../schema.json" with { type: "json" };
import { CloudflareWsRpcGroup as group } from "@t3tools/contracts";
import { Turns, turnsLayer } from "./turns.ts";
import type { Inference } from "./agent.ts";
import { handlers } from "./handlers.ts";

declare const WebSocketPair: typeof import("@cloudflare/workers-types").WebSocketPair;

interface Env {
  ENVIRONMENT: DurableObjectNamespace;
  T3_TOKEN: string;
  OPENAI_API_KEY?: string;
  CODEX_RELAY_PORT?: string;
  CODEX_RELAY_TOKEN?: string;
}

const runtime = (storage: DurableObjectStorage, env: Env) => {
  const auth: Inference | undefined =
    env.CODEX_RELAY_PORT && env.CODEX_RELAY_TOKEN
      ? { port: Number(env.CODEX_RELAY_PORT), token: env.CODEX_RELAY_TOKEN }
      : env.OPENAI_API_KEY
        ? { key: env.OPENAI_API_KEY }
        : undefined;
  storage.transactionSync(() => {
    if (
      storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name = 'orchestration_events'").toArray()
        .length === 0
    ) {
      for (const statement of ddl) storage.sql.exec(statement);
    }
  });
  const stores = Layer.mergeAll(
    EventStore.layer,
    ProjectionStore.layer,
    ProjectStore.layer,
    Receipts.layer,
  );
  return ManagedRuntime.make(
    handlers(!!auth).pipe(
      Layer.provideMerge(turnsLayer(storage, auth)),
      Layer.provide(Layer.mergeAll(stores, EventSink.layer.pipe(Layer.provide(stores)))),
      Layer.provide(Layer.merge(Sqlite.layer({ storage }), Digest.layerWebCrypto)),
    ),
  );
};

export class Environment {
  private readonly services;
  constructor(ctx: DurableObjectState, env: Env) {
    this.services = runtime(ctx.storage, env);
  }
  alarm() {
    return this.services.runPromise(Effect.flatMap(Turns, (turns) => turns.alarm));
  }

  async fetch() {
    const { 0: client, 1: server } = new WebSocketPair();
    server.accept();
    const socket = await Effect.runPromise(
      Socket.fromWebSocket(Effect.succeed(server), { disableReconnects: true }),
    );
    const protocol = RpcServer.layerProtocolSocketServer.pipe(
      Layer.provide(RpcSerialization.layerJson),
      Layer.provide(
        Layer.succeed(SocketServer.SocketServer, {
          address: NetAddress.inetAddressUnsafe(NetAddress.ipv4Loopback, 0),
          run: Effect.fn("SocketServer.run")(function* <R, E, A>(
            handle: (socket: Socket.Socket) => Effect.Effect<A, E, R>,
          ) {
            yield* handle(socket).pipe(Effect.ignoreCause({ log: true }));
            return yield* Effect.never;
          }),
        }),
      ),
    );
    const fiber = this.services.runFork(
      RpcServer.make(group).pipe(Effect.provide(protocol), Effect.scoped),
    );
    server.addEventListener("close", () => Effect.runFork(Fiber.interrupt(fiber)));
    const upgrade = { status: 101, webSocket: client };
    return new Response(null, upgrade);
  }
}

export default {
  async fetch(request: Request, env: Env) {
    if (new URL(request.url).pathname !== "/ws") return new Response(null, { status: 404 });
    if (!env.T3_TOKEN || request.headers.get("Authorization") !== "Bearer " + env.T3_TOKEN)
      return new Response(null, { status: 401 });
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket")
      return new Response(null, { status: 426 });
    return env.ENVIRONMENT.getByName("default").fetch(request);
  },
};
