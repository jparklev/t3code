import { Board, type Contracts } from "nanocode-ts";
import { Sql } from "nanocode-ts/cloudflare";
import boardModule from "nanocode-ts/nanocode_board.wasm";
import { connectors, callConnector } from "./connectors.ts";
import { disabledTools, projectRevisions, executionDefaults, inventory } from "./resources.ts";
import type { CloudTestNamespace } from "./cloudTest.ts";
import { Peers } from "./peers.ts";
import { readHome } from "./instructions.ts";
import { cloud, cloudCodex, cloudNeon, type Delegation, type Target } from "./peerRpc.ts";
import { FeedbackStore, parseFeedbackInput, type FeedbackReport } from "./feedback.ts";
import { readRpcBytes } from "./rpcStream.ts";
import type { Edit } from "./proposal.ts";
import { Releases } from "./releases.ts";

import { Machines, type Hand } from "./machine.ts";
import { DurableObject } from "cloudflare:workers";
import { HandRelay } from "./relay.ts";
import {
  openProject,
  Project,
  TurnRunner,
  inference,
  type Answer,
  type Progress,
} from "./project.ts";
export { HandRelay, Project, TurnRunner };
import type {
  DurableObjectState,
  WebSocket as PeerSocket,
  DurableObjectNamespace,
  DurableObjectStorage,
  Request,
} from "@cloudflare/workers-types";
import * as Sqlite from "@effect/sql-sqlite-do/SqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as NetAddress from "effect/net/NetAddress";
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { RpcSerialization, RpcServer } from "effect/rpc";
import { Socket, SocketServer } from "effect/socket";
import * as EventSink from "../../../apps/server/src/orchestration-v2/EventSink.ts";
import * as EventStore from "../../../apps/server/src/orchestration-v2/EventStore.ts";
import * as ProjectStore from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import * as Receipts from "../../../apps/server/src/orchestration-v2/CommandReceiptStore.ts";
import { boundedSnapshotResponseFields } from "../../../apps/server/src/orchestration-v2/ThreadStream.ts";
import {
  buildBoundedThreadProjection,
  decodeThreadHistoryCursor,
  isConversationHistoryItem,
  selectHistoryPageFromCursor,
} from "../../../apps/server/src/orchestration-v2/threadHistoryPaging.ts";
import {
  compactHistoryPageForWire,
  projectThreadProjectionForWire,
} from "../../../apps/server/src/orchestration-v2/WireProjection.ts";
import { dedupeHistoryPageBodies } from "../../../packages/shared/src/orchestrationV2DedupedBodies.ts";
import ddl from "../schema.json" with { type: "json" };
import * as Schema from "effect/Schema";
import {
  CloudflareWsRpcGroup as group,
  OrchestrationV2ShellSnapshot,
  OrchestrationV2ThreadBoundedSnapshot,
  OrchestrationV2ThreadDetailSnapshot,
  OrchestrationV2ThreadHistoryPage,
  ThreadId,
} from "@t3tools/contracts";
import { Turns, turnsLayer } from "./turns.ts";

import { hosted, type Hosted } from "./hosted.ts";
import { getAssetSigningSecret, handleAttachmentUpload, serveArtifactAsset } from "./artifacts.ts";
import { browser, environment } from "./browser.ts";
import {
  handlers,
  makeShellReader,
  readWindowedHistorySlice,
  readWindowedSnapshot,
} from "./handlers.ts";

declare const WebSocketPair: typeof import("@cloudflare/workers-types").WebSocketPair;

let cachedParseThreadId: ReturnType<typeof Schema.decodeEffect<typeof ThreadId>> | undefined;
let cachedEncodeThread:
  | ReturnType<
      typeof Schema.encodeEffect<
        ReturnType<typeof Schema.toCodecJson<typeof OrchestrationV2ThreadDetailSnapshot>>
      >
    >
  | undefined;
let cachedEncodeBoundedThread:
  | ReturnType<
      typeof Schema.encodeEffect<
        ReturnType<typeof Schema.toCodecJson<typeof OrchestrationV2ThreadBoundedSnapshot>>
      >
    >
  | undefined;
let cachedEncodeHistoryPage:
  | ReturnType<
      typeof Schema.encodeEffect<
        ReturnType<typeof Schema.toCodecJson<typeof OrchestrationV2ThreadHistoryPage>>
      >
    >
  | undefined;
let cachedEncodeShell:
  | ReturnType<
      typeof Schema.encodeEffect<
        ReturnType<typeof Schema.toCodecJson<typeof OrchestrationV2ShellSnapshot>>
      >
    >
  | undefined;
const parseThreadId = (input: string) =>
  (cachedParseThreadId ??= Schema.decodeEffect(ThreadId))(input);
const encodeThread = (input: OrchestrationV2ThreadDetailSnapshot) =>
  (cachedEncodeThread ??= Schema.encodeEffect(
    Schema.toCodecJson(OrchestrationV2ThreadDetailSnapshot),
  ))(input);
const encodeBoundedThread = (input: OrchestrationV2ThreadBoundedSnapshot) =>
  (cachedEncodeBoundedThread ??= Schema.encodeEffect(
    Schema.toCodecJson(OrchestrationV2ThreadBoundedSnapshot),
  ))(input);
const encodeHistoryPage = (input: OrchestrationV2ThreadHistoryPage) =>
  (cachedEncodeHistoryPage ??= Schema.encodeEffect(
    Schema.toCodecJson(OrchestrationV2ThreadHistoryPage),
  ))(input);
const encodeShell = (input: OrchestrationV2ShellSnapshot) =>
  (cachedEncodeShell ??= Schema.encodeEffect(Schema.toCodecJson(OrchestrationV2ShellSnapshot)))(
    input,
  );

async function bearerMatches(
  header: string | null,
  expected: string | undefined,
): Promise<boolean> {
  if (!header || !expected) return false;
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(header)),
    crypto.subtle.digest("SHA-256", enc.encode("Bearer " + expected)),
  ]);
  const viewA = new Uint8Array(a);
  const viewB = new Uint8Array(b);
  let diff = 0;
  for (let i = 0; i < viewA.length; i++) diff |= viewA[i]! ^ viewB[i]!;
  return diff === 0;
}

export interface Env extends Partial<Hosted> {
  ENVIRONMENT: DurableObjectNamespace<Environment>;
  RUNNER: import("@cloudflare/workers-types").Service<TurnRunner>;
  PYTHON?: import("nanocode-ts/cloudflare/python").Service;
  PROJECT: DurableObjectNamespace<Project>;
  REVISIONS: import("@cloudflare/workers-types").R2Bucket;
  CLOUD_TEST?: CloudTestNamespace;
  HANDS: DurableObjectNamespace<HandRelay>;
  T3_PEER?: string;
  T3_CONNECTORS?: string;
  T3_THREAD_SHARES?: string;
  T3_OPUS?: string;
  T3_NEON?: string;
  T3_CLAUDE_PLAN?: string;
  T3_ANTIGRAVITY_PLAN?: string;
  T3_RELEASE?: string;
  T3_MACHINE?: string;
  T3_TOKEN?: string;
  T3_BROWSER_PAIRING?: string;
  OPENAI_API_KEY?: string;
  CODEX_RELAY_PORT?: string;
  CODEX_RELAY_TOKEN?: string;
}

const runtime = (
  storage: DurableObjectStorage,
  env: Env,
  releases: Releases,
  peers: Peers,
  hands: () => Promise<Hand[]>,
  feedback: FeedbackStore,
  kick?: () => void,
  scheduleTitle?: (threadId: ThreadId, message: string, force?: boolean) => void,
) => {
  const instances = Object.keys(inference(env));
  storage.transactionSync(() => {
    const existing = new Set(
      storage.sql
        .exec<{ name: string }>("SELECT name FROM sqlite_schema")
        .toArray()
        .map((row) => row.name),
    );
    const ensureColumn = (table: string, column: string, definition: string) => {
      if (
        !existing.has(table) ||
        storage.sql
          .exec<{ name: string }>(`PRAGMA table_info(${table})`)
          .toArray()
          .some((row) => row.name === column)
      ) {
        return false;
      }
      storage.sql.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${definition}`);
      return true;
    };
    ensureColumn("orchestration_v2_projection_messages", "cjk_bigrams", "TEXT");
    const addedModelAnchor = ensureColumn(
      "orchestration_v2_projection_runs",
      "model_anchor",
      "INTEGER NOT NULL DEFAULT 0",
    );
    for (const statement of ddl) {
      const name =
        /^CREATE\s+(?:UNIQUE\s+|VIRTUAL\s+)?(?:TABLE|INDEX|TRIGGER)\s+(?:IF\s+NOT\s+EXISTS\s+)?["`[]?(\w+)/i.exec(
          statement,
        )?.[1];
      if (!name || !existing.has(name)) storage.sql.exec(statement);
    }
    if (addedModelAnchor) {
      storage.sql.exec(
        "UPDATE orchestration_v2_projection_runs SET status = status WHERE status = 'completed'",
      );
    }
    storage.sql.exec(
      "UPDATE projection_projects SET default_model_selection_json = NULL WHERE default_model_selection_json LIKE '%\"gpt-6-luna\"%'",
    );
  });
  const stores = Layer.mergeAll(
    EventStore.layer,
    ProjectionStore.layer,
    ProjectStore.layer,
    Receipts.layer,
  );
  return ManagedRuntime.make(
    handlers(instances, !!env.T3_ADMIN, !!env.T3_PEER, storage, env, hands).pipe(
      Layer.provideMerge(
        turnsLayer(storage, env, instances, releases, peers, kick, scheduleTitle, feedback),
      ),
      Layer.provideMerge(Layer.mergeAll(stores, EventSink.layer.pipe(Layer.provide(stores)))),
      Layer.provide(
        Layer.mergeAll(
          Sqlite.layer({ storage }),
          Digest.layerWebCrypto,
          Mac.layerWebCrypto.pipe(Layer.provide(SecureRandom.layerWebCrypto)),
        ),
      ),
    ),
  );
};

export class Environment extends DurableObject<Env> {
  private readonly releases;
  private readonly peers;
  private readonly bridges = new Map<PeerSocket, { events: EventTarget; close: () => void }>();
  private readonly machine;
  private readonly feedback;
  private readonly services;
  private readonly storage;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.storage = ctx.storage;
    this.releases = new Releases(ctx.storage);
    this.machine = new Machines(ctx.storage, env.HANDS);
    this.feedback = new FeedbackStore(() =>
      Board.open({
        module: boardModule,
        sql: Sql.create(ctx.storage),
        scope: "fleet-feedback",
        actor: "agent:fleet",
      }).then(async (board) => {
        await board.setTextLimit(null, { key: "fleet-feedback-text-limit" }).catch(() => {});
        return board;
      }),
    );
    this.peers = new Peers(ctx.storage);
    this.services = runtime(
      ctx.storage,
      env,
      this.releases,
      this.peers,
      () => this.machine.hands(),
      this.feedback,
      () => {
        ctx.waitUntil(this.alarm().catch(() => {}));
      },
      (threadId, message, force) => {
        ctx.waitUntil(this.retitle(threadId, message, force).catch(() => {}));
      },
    );
    const bridges = ctx.getWebSockets("peer").filter((ws) => ws.readyState === 1);
    // A deploy can discard a bridge without running its close handler.
    const live = new Set(bridges.map((ws) => ws.deserializeAttachment()));
    for (const [id] of ctx.storage.kv.list({ prefix: "bridge:" }))
      if (!live.has(id)) ctx.storage.kv.delete(id);
    for (const ws of bridges) this.bridge(ws);
  }

  // Cloudflare delivers hibernating socket events to the object instead of the socket.
  // Keep Effect's RPC protocol and rebuild only its in-memory transport on wake.
  private bridge(ws: PeerSocket) {
    const events = Object.assign(new EventTarget(), {
      readyState: ws.readyState,
      send: (data: string | Uint8Array<ArrayBuffer>) => ws.send(data),
      close: () => ws.close(),
    });
    const socket = Effect.runSync(
      Socket.fromWebSocket(Effect.succeed(events), { disableReconnects: true }),
    );
    const fiber = Effect.runFork(
      this.peers.connect(socket, ws).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            this.bridges.delete(ws);
            ws.close();
          }),
        ),
      ),
    );
    this.bridges.set(ws, { events, close: () => Effect.runFork(Fiber.interrupt(fiber)) });
  }
  override webSocketMessage(ws: PeerSocket, data: string | ArrayBuffer) {
    this.bridges.get(ws)?.events.dispatchEvent(Object.assign(new Event("message"), { data }));
  }
  override webSocketClose(ws: PeerSocket) {
    this.bridges.get(ws)?.close();
  }
  override webSocketError(ws: PeerSocket) {
    this.webSocketClose(ws);
  }
  async home() {
    return readHome(this.storage);
  }
  async connectors(projectId: string) {
    const off = disabledTools(this.storage, projectId);
    return connectors(projectId, this.env.T3_CONNECTORS, off, this.peers);
  }
  async callConnector(projectId: string, name: string, input: unknown) {
    const off = disabledTools(this.storage, projectId);
    return callConnector(projectId, this.env.T3_CONNECTORS, off, this.peers, name, input);
  }
  async targets() {
    const linked = this.peers.targets().filter((t) => t.environmentId !== cloud.environmentId);
    const local = [
      ...(this.env.T3_ADMIN ||
      (this.env.CODEX_RELAY_PORT && this.env.CODEX_RELAY_TOKEN) ||
      this.env.OPENAI_API_KEY
        ? [cloudCodex]
        : []),
      ...(this.env.T3_OPUS || (this.env.T3_ADMIN && this.env.T3_CLAUDE_PLAN === "1")
        ? [cloud]
        : []),
      ...(this.env.T3_NEON || (this.env.T3_ADMIN && this.env.T3_ANTIGRAVITY_PLAN === "1")
        ? [cloudNeon]
        : []),
    ];
    return [...local, ...linked];
  }
  async conversation(
    threadId: string,
    runId: string,
    name: string,
    input: unknown,
  ): Promise<unknown> {
    return this.services.runPromise(
      Effect.flatMap(Turns, (t) => t.conversation(threadId, runId, name, input)).pipe(
        Effect.timeout("45 seconds"),
        Effect.catch((e) =>
          Effect.succeed({
            error:
              typeof e === "string" ? e : "T3 thread unavailable. Retry with the same request ID.",
          }),
        ),
      ),
    );
  }
  async delegate(
    threadId: string,
    runId: string,
    callId: string,
    input: Delegation,
    dependencies: string[] | null,
  ) {
    return this.services.runPromise(
      Effect.flatMap(Turns, (t) => t.delegate(threadId, runId, callId, input, dependencies)),
    );
  }
  async execution(projectId: string) {
    return executionDefaults(this.storage, projectId);
  }
  async inventory(projectId: string) {
    const targets = this.peers
      .refresh()
      .pipe(Effect.andThen(inventory(projectId, this.env, this.peers, () => this.machine.hands())));
    return {
      execution: await this.execution(projectId),
      targets: await Effect.runPromise(targets),
    };
  }
  async onlineHands() {
    return this.machine.onlineNames();
  }
  async turnBootstrap(
    projectId: string,
    needTargets: boolean,
    needConnectors: boolean,
  ): Promise<string> {
    const [onlineHands, targets, remote] = await Promise.all([
      this.machine.onlineNames().catch((): string[] => []),
      needTargets ? this.targets() : Promise.resolve<Target[]>([]),
      needConnectors ? this.connectors(projectId) : Promise.resolve<Contracts.HostTool[]>([]),
    ]);
    return JSON.stringify({
      onlineHands,
      home: readHome(this.storage),
      targets,
      remote,
    });
  }
  async submitFeedback(report: Omit<FeedbackReport, "id" | "created_at">) {
    return this.feedback.submit(report);
  }
  async fleetBoard(input: unknown, threadId?: string) {
    return this.feedback.boardAction(input, threadId);
  }
  async watch(threadId: string, runId: string, input: unknown) {
    return this.services.runPromise(Effect.flatMap(Turns, (t) => t.watch(threadId, runId, input)));
  }
  async emitClimbProposal(
    projectId: string,
    threadId: string,
    runId: string,
    climbId: string,
    title: string,
    edits: Edit[],
  ) {
    await this.services.runPromise(
      Effect.flatMap(Turns, (t) =>
        t.emitClimbProposal(projectId, threadId, runId, climbId, title, edits),
      ),
    );
  }
  async progress(threadId: string, runId: string, update: Progress) {
    await this.services.runPromise(
      Effect.flatMap(Turns, (t) => t.progress(threadId, runId, update)),
    );
  }
  async finish(threadId: string, runId: string, result: Answer) {
    await this.services.runPromise(Effect.flatMap(Turns, (t) => t.finish(threadId, runId, result)));
  }
  override alarm() {
    return this.services.runPromise(Effect.flatMap(Turns, (turns) => turns.alarm));
  }
  private retitle(threadId: ThreadId, message: string, force = false) {
    return this.services.runPromise(
      Effect.flatMap(Turns, (turns) => turns.retitle(threadId, message, force)),
    );
  }

  override fetch(request: Request) {
    return this.handle(request) as unknown as Promise<import("@cloudflare/workers-types").Response>;
  }
  private async handle(request: Request) {
    const path = new URL(request.url).pathname;
    const hookMatch = path.match(/^\/api\/hooks\/([^/]+)\/([^/]+)$/);
    if (hookMatch && ["POST", "PUT", "PATCH", "GET"].includes(request.method)) {
      const taskId = decodeURIComponent(hookMatch[1]!);
      const token = decodeURIComponent(hookMatch[2]!);
      const rawBody = new Uint8Array(await request.arrayBuffer());
      if (rawBody.length > 512 * 1024) return new Response("Payload too large.", { status: 413 });
      const url = new URL(request.url);
      const headers: Record<string, string> = {};
      request.headers.forEach((value, key) => {
        headers[key.toLowerCase()] = value;
      });
      const result = await this.services.runPromise(
        Effect.flatMap(Turns, ({ serial, schedule }) =>
          serial(
            schedule.handleWebhook(
              taskId,
              token,
              {
                method: request.method,
                path: url.pathname,
                query: url.search.startsWith("?") ? url.search.slice(1) : "",
                headers,
                bodyText: new TextDecoder().decode(rawBody),
              },
              rawBody,
            ),
          ),
        ),
      );
      return Response.json(result.body, {
        status: result.status,
        headers: { "Cache-Control": "no-store" },
      });
    }
    if (path.startsWith("/api/attachments/upload/")) {
      return handleAttachmentUpload(
        request,
        this.env.REVISIONS,
        getAssetSigningSecret(this.storage),
      );
    }
    if (path.startsWith("/api/assets/")) {
      return serveArtifactAsset(
        request,
        this.env.REVISIONS,
        getAssetSigningSecret(this.storage),
        async (projectId, relativePath) =>
          readRpcBytes(
            await (
              await openProject(this.storage, this.env, projectId)
            ).read("/workspace/" + relativePath, true),
          ),
      );
    }
    if (path === "/peer") {
      if (
        !this.env.T3_PEER ||
        request.headers.get("Authorization") !== "Bearer " + this.env.T3_PEER ||
        request.headers.get("upgrade")?.toLowerCase() !== "websocket"
      )
        return new Response(null, { status: 401 });
      const { 0: client, 1: server } = new WebSocketPair();
      this.ctx.acceptWebSocket(server, ["peer"]);
      this.bridge(server);
      const upgrade = { status: 101, webSocket: client };
      return new Response(null, upgrade);
    }
    if (path === "/machine") {
      const authHeader = request.headers.get("Authorization");
      const expected = this.env.T3_ADMIN ? this.env.T3_MACHINE : this.env.T3_TOKEN;
      if (!(await bearerMatches(authHeader, expected))) return new Response(null, { status: 401 });
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket")
        return new Response(null, { status: 426 });
      return this.machine.attach(request);
    }
    if (path === "/machine/feedback" && request.method === "POST") {
      const authHeader = request.headers.get("Authorization");
      const isMachine = await bearerMatches(
        authHeader,
        this.env.T3_ADMIN ? this.env.T3_MACHINE : this.env.T3_TOKEN,
      );
      const isAdmin = this.env.T3_ADMIN
        ? await bearerMatches(authHeader, this.env.T3_ADMIN)
        : false;
      if (!isMachine && !isAdmin) return new Response(null, { status: 401 });
      const raw = (await request.json().catch(() => null)) as Record<string, unknown> | null;
      if (!raw) return Response.json({ error: "Expected JSON body." }, { status: 400 });
      try {
        const parsed = parseFeedbackInput(raw);
        const report = await this.feedback.submit({
          ...parsed,
          host: typeof raw.host === "string" && raw.host.trim() ? raw.host.trim() : "external",
          provider:
            typeof raw.provider === "string" && raw.provider.trim()
              ? raw.provider.trim()
              : "external",
          model: typeof raw.model === "string" && raw.model.trim() ? raw.model.trim() : "external",
          project:
            typeof raw.project === "string" && raw.project.trim() ? raw.project.trim() : "fleet",
          thread_id:
            typeof raw.thread_id === "string" && raw.thread_id.trim()
              ? raw.thread_id.trim()
              : "external",
        });
        return Response.json(
          { ok: true, id: report.id, kind: report.kind },
          { headers: { "Cache-Control": "no-store" } },
        );
      } catch (error) {
        return Response.json(
          { error: error instanceof Error ? error.message : String(error) },
          { status: 400 },
        );
      }
    }
    if (this.env.T3_ADMIN) {
      const history = path.match(/^\/admin\/projects\/([a-f0-9-]{36})\/(revisions|seed)$/);
      if (history) {
        if (request.headers.get("Authorization") !== "Bearer " + this.env.T3_ADMIN)
          return new Response(null, { status: 401 });
        const projectId = history[1]!;
        if (!this.storage.kv.get("project:" + projectId))
          return new Response(null, { status: 404 });
        if (history[2] === "seed") {
          const size = Number(request.headers.get("content-length"));
          if (request.method !== "POST" || !(size > 0 && size <= 16 * 1024 * 1024))
            return new Response(null, { status: 413 });
          const bytes = new Uint8Array(await request.arrayBuffer());
          const result = await this.services.runPromise(
            Effect.flatMap(Turns, ({ serial, active, open, changed }) =>
              serial(
                Effect.gen(function* () {
                  if (active(projectId)) return { error: "Project busy." };
                  const result = yield* Effect.promise(async () =>
                    (await open(projectId)).seed(bytes).catch(() => ({
                      error: "Seed requires an empty project and valid checkout.",
                    })),
                  );
                  if (!("error" in result)) yield* changed;
                  return result;
                }),
              ),
            ),
          );
          return Response.json(result, { status: "error" in result ? 409 : 200 });
        }
        const restoring = request.method !== "GET";
        const body = restoring
          ? await request.json<{ revision: string; expected: string }>().catch(() => null)
          : undefined;
        const valid =
          !restoring ||
          (request.method === "POST" &&
            [body?.revision, body?.expected].every(
              (v) => typeof v === "string" && /^[a-f0-9]{64}$/.test(v),
            ));
        const result = valid
          ? await this.services.runPromise(
              Effect.flatMap(Turns, (turns) =>
                projectRevisions(turns, projectId, body ?? undefined),
              ),
            )
          : { error: "Invalid revision." };
        return Response.json(result, {
          status: result.error ? 409 : 200,
          headers: { "Cache-Control": "no-store" },
        });
      }
      const machineMatch = path.match(/^\/admin\/machines\/([\w.-]{1,64})$/);
      if (machineMatch && request.method === "DELETE") {
        if (request.headers.get("Authorization") !== "Bearer " + this.env.T3_ADMIN)
          return new Response(null, { status: 401 });
        const removed = await this.machine.forget(machineMatch[1]!);
        return Response.json({ ok: true, removed }, { headers: { "Cache-Control": "no-store" } });
      }
      if (path === "/admin/update") {
        if (
          request.headers.get("Authorization") !==
          "Bearer " + (this.env.T3_RELEASE || this.env.T3_ADMIN)
        )
          return new Response(null, { status: 401 });
        return this.releases.handle(request, (thread, id, result) =>
          this.finish(thread, id, result),
        );
      }
      const response = await hosted(
        request,
        this.storage,
        this.env as Hosted,
        path === "/admin/status" ? await this.machine.connected() : 0,
      );
      if (response) return response;
    } else if (
      !this.env.T3_TOKEN ||
      request.headers.get("Authorization") !== "Bearer " + this.env.T3_TOKEN
    ) {
      if (!this.env.T3_BROWSER_PAIRING) return new Response(null, { status: 401 });
      const response = await browser(request, this.storage, this.env.T3_BROWSER_PAIRING);
      if (response) return response;
    }
    if (path !== "/ws") {
      const threadMatch = /^\/api\/orchestration\/threads\/([^/]+)(?:\/(bounded|history))?$/.exec(
        path,
      );
      const threadId = threadMatch?.[1];
      const subroute = threadMatch?.[2];
      if (request.method !== "GET" || (!threadId && path !== "/api/orchestration/shell"))
        return new Response(null, { status: 404 });
      const query = new URL(request.url).searchParams;
      if (subroute === "history") {
        const cursor = query.get("cursor");
        if (!cursor) return Response.json({ error: "Missing history cursor." }, { status: 400 });
        try {
          decodeThreadHistoryCursor(cursor);
        } catch {
          return Response.json({ error: "Invalid history cursor." }, { status: 400 });
        }
      }
      const storage = this.storage;
      const result = await this.services.runPromise(
        Effect.gen(function* () {
          const { serial } = yield* Turns;
          if (threadId) {
            const projections = yield* ProjectionStore.ProjectionStoreV2;
            const id = yield* parseThreadId(decodeURIComponent(threadId));
            if (subroute === "history") {
              const cursor = query.get("cursor")!;
              const conversationOnly = query.get("view") === "conversation";
              const decoded = decodeThreadHistoryCursor(cursor);
              const anchorOrdinal =
                decoded.o ??
                storage.sql
                  .exec<{ ordinal: number }>(
                    "SELECT ordinal FROM orchestration_v2_projection_turn_items WHERE thread_id = ? AND turn_item_id = ? LIMIT 1",
                    id,
                    decoded.si,
                  )
                  .toArray()[0]?.ordinal;
              const slice = yield* serial(
                readWindowedHistorySlice(storage, projections, id, anchorOrdinal),
              );
              const allItems = conversationOnly
                ? slice.visibleTurnItems.filter((row) => isConversationHistoryItem(row.item))
                : slice.visibleTurnItems;
              const selected = selectHistoryPageFromCursor({
                items: allItems,
                cursor,
                snapshotSequence: slice.snapshotSequence,
                throughEntryId: query.get("throughEntryId") ?? undefined,
                ...(slice.hasOlder
                  ? { prefix: { hasUserTurn: true, startedRuns: new Set<string>() } }
                  : {}),
              });
              const messageIds = new Set(
                selected.items.flatMap((row) =>
                  row.item.type === "user_message" || row.item.type === "assistant_message"
                    ? [row.item.messageId]
                    : [],
                ),
              );
              const subagentIds = new Set(
                selected.items.flatMap((row) =>
                  row.item.type === "subagent" ? [row.item.subagentId] : [],
                ),
              );
              const messages = slice.messages.filter((m) => messageIds.has(m.id));
              const subagents = slice.subagents.filter((s) => subagentIds.has(s.id));
              const page: OrchestrationV2ThreadHistoryPage = {
                snapshotSequence: slice.snapshotSequence,
                items: selected.items,
                nextCursor: selected.nextCursor,
                hasMoreHistory: selected.hasMoreHistory,
                ...(messages.length ? { messages } : {}),
                ...(subagents.length ? { subagents } : {}),
              };
              const compacted =
                query.get("compactItemBodies") === "1" ? compactHistoryPageForWire(page) : page;
              const deduped =
                query.get("dedupeBodies") === "1" ? dedupeHistoryPageBodies(compacted) : compacted;
              return yield* encodeHistoryPage(
                query.get("compactIds") === "1" ? { ...deduped, idTable: true as const } : deduped,
              );
            }
            const snap = yield* serial(readWindowedSnapshot(storage, projections, id));
            if (subroute === "bounded") {
              const pruneOffWindowMessages = query.get("pruneOffWindowMessages") === "1";
              const bounded = buildBoundedThreadProjection({
                projection: projectThreadProjectionForWire(snap.projection),
                snapshotSequence: snap.snapshotSequence,
                pruneOffWindowMessages,
              });
              return yield* encodeBoundedThread({
                snapshotSequence: snap.snapshotSequence,
                ...boundedSnapshotResponseFields({
                  bounded,
                  compactTurnItems: query.get("compactTurnItems") === "1",
                  dedupeBodies: query.get("dedupeBodies") === "1",
                  compactIds: query.get("compactIds") === "1",
                  compactItemBodies: query.get("compactItemBodies") === "1",
                }),
              });
            }
            return yield* encodeThread({
              ...snap,
              projection: projectThreadProjectionForWire(snap.projection),
              historyCursor: null,
              hasMoreHistory: false,
              latestLocalTurnOrdinal: snap.projection.runs.at(-1)?.ordinal ?? null,
            });
          }
          const readShell = yield* makeShellReader;
          return yield* readShell().pipe(serial, Effect.flatMap(encodeShell));
        }),
      );
      return Response.json(result, { headers: { "Cache-Control": "no-store" } });
    }
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket")
      return new Response(null, { status: 426 });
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

const FRONTEND_KEY = "v1/frontend/bundle.tar.gz";

async function handleFrontendBundle(request: Request, env: Env) {
  const auth = request.headers.get("Authorization") ?? "";
  const isAdmin =
    (env.T3_ADMIN && auth === "Bearer " + env.T3_ADMIN) ||
    (env.T3_RELEASE && auth === "Bearer " + env.T3_RELEASE);
  const isMachine = env.T3_MACHINE && auth === "Bearer " + env.T3_MACHINE;
  if (request.method === "PUT") {
    if (!isAdmin) return new Response(null, { status: 401 });
    if (!request.body) return new Response("Missing bundle body.", { status: 400 });
    const sha = (request.headers.get("x-bundle-sha") ?? "").slice(0, 128);
    await env.REVISIONS.put(FRONTEND_KEY, request.body, {
      httpMetadata: { contentType: "application/gzip" },
      customMetadata: { sha, updatedAt: DateTime.formatIso(DateTime.nowUnsafe()) },
    });
    return Response.json({ ok: true, sha });
  }
  if (request.method !== "GET" && request.method !== "HEAD")
    return new Response(null, { status: 405 });
  if (!isAdmin && !isMachine) return new Response(null, { status: 401 });
  const head = await env.REVISIONS.head(FRONTEND_KEY);
  if (!head) return new Response(null, { status: 404 });
  const sha = head.customMetadata?.sha || head.etag;
  const etag = `"${sha}"`;
  const headers = {
    "content-type": "application/gzip",
    "cache-control": "no-store",
    etag,
    "x-bundle-sha": sha,
  };
  if (request.headers.get("if-none-match") === etag)
    return new Response(null, { status: 304, headers });
  if (request.method === "HEAD") return new Response(null, { status: 200, headers });
  const obj = await env.REVISIONS.get(FRONTEND_KEY);
  if (!obj) return new Response(null, { status: 404 });
  return new Response(obj.body, { status: 200, headers });
}

export default {
  async fetch(request: Request, env: Env) {
    const path = new URL(request.url).pathname;
    // The stock web client sends trace batches even with tracing disabled. Discard locally.
    if (path === "/api/observability/v1/traces" && request.method === "POST")
      return new Response(null, { status: 204 });
    if (path === "/machine/frontend" && env.T3_ADMIN) return handleFrontendBundle(request, env);
    if (env.T3_ADMIN) {
      const cors = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "*",
        "Access-Control-Max-Age": "600",
      };
      if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: cors });
      if (path === "/.well-known/t3/environment")
        return Response.json(environment, { headers: cors });
      const response = await env.ENVIRONMENT.getByName("default").fetch(request);
      if (response.status === 101) return response;
      const headers = new Headers(response.headers);
      for (const [key, value] of Object.entries(cors)) headers.set(key, value);
      return new Response(response.body, { status: response.status, headers });
    }
    if (path === "/.well-known/t3/environment") return Response.json(environment);
    if (
      ![
        "/ws",
        "/peer",
        "/machine",
        "/machine/feedback",
        "/api/auth/session",
        "/api/auth/browser-session",
        "/api/orchestration/shell",
      ].includes(path) &&
      !path.startsWith("/api/orchestration/threads/") &&
      !path.startsWith("/api/hooks/") &&
      !path.startsWith("/api/assets/") &&
      !path.startsWith("/api/attachments/upload/")
    )
      return new Response(null, { status: 404 });
    return env.ENVIRONMENT.getByName("default").fetch(request);
  },
};
