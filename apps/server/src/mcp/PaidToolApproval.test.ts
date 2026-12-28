// oxlint-disable effecttsgo/node-builtin-import -- the mock Mercator upstream runs on a real loopback socket
import * as NodeHttp from "node:http";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2RuntimeRequest } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import { MERCATOR_MCP_URL } from "../usage/walletBalances.ts";
import * as McpClientOAuth from "./McpClientOAuth.ts";
import * as McpGateway from "./McpGateway.ts";
import * as McpGatewayHttp from "./McpGatewayHttp.ts";
import type { McpThreadInvocationScope } from "./McpInvocationContext.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import * as McpSignInNotices from "./McpSignInNotices.ts";
import * as PaidToolApproval from "./PaidToolApproval.ts";
import * as SpendApprovalCard from "./SpendApprovalCard.ts";
import { agentTools } from "./resolveAgentTools.ts";

interface UpstreamHit {
  readonly path: string;
  readonly body: string;
  readonly headers: NodeHttp.IncomingHttpHeaders;
}

const mockMercator = Effect.acquireRelease(
  Effect.promise(
    () =>
      new Promise<{
        readonly base: string;
        readonly hits: Array<UpstreamHit>;
        readonly close: () => void;
      }>((resolve) => {
        const hits: Array<UpstreamHit> = [];
        const server = NodeHttp.createServer((request, response) => {
          let body = "";
          request.on("data", (chunk) => (body += chunk));
          request.on("end", () => {
            const json = (status: number, value: unknown) => {
              response.writeHead(status, { "content-type": "application/json" });
              response.end(JSON.stringify(value));
            };
            const path = (request.url ?? "").split("?")[0] ?? "";
            if (path.startsWith("/.well-known/oauth-protected-resource")) {
              return json(200, {
                resource: MERCATOR_MCP_URL,
                authorization_servers: ["https://mercator.sh"],
              });
            }
            if (path === "/.well-known/oauth-authorization-server") {
              return json(200, {
                issuer: "https://mercator.sh",
                authorization_endpoint: "https://mercator.sh/authorize",
                token_endpoint: "https://mercator.sh/token",
                registration_endpoint: "https://mercator.sh/register",
              });
            }
            if (path === "/register") return json(201, { client_id: "registered" });
            if (path === "/token") {
              return json(200, { access_token: "mercator-token", expires_in: 3600 });
            }
            hits.push({ path, body, headers: request.headers });
            const parsed = JSON.parse(body) as { id?: unknown; method?: string };
            json(200, {
              jsonrpc: "2.0",
              id: parsed.id ?? null,
              result: { ok: true, method: parsed.method },
            });
          });
        });
        server.listen(0, "127.0.0.1", () => {
          const { port } = server.address() as { port: number };
          resolve({
            base: `http://127.0.0.1:${port}`,
            hits,
            close: () => server.close(),
          });
        });
      }),
  ),
  (server) => Effect.sync(server.close),
);

const threadId = ThreadId.make("thread-paid");
const claude = ProviderInstanceId.make("claudeAgent");
const providerSessionId = ProviderSessionId.make("credential-paid");
const providerThreadId = ProviderThreadId.make("provider-thread-paid");
const providerTurnId = ProviderTurnId.make("provider-turn-paid");
const runAttemptId = RunAttemptId.make("attempt-paid");
const runId = RunId.make("run-paid");
const rootNodeId = NodeId.make("node-root-paid");

const scope: McpThreadInvocationScope = {
  environmentId: EnvironmentId.make("environment:paid-test"),
  requestNamespace: providerSessionId,
  thread: { threadId, providerSessionId, providerInstanceId: claude },
  client: undefined,
  capabilities: new Set(),
  issuedAt: 0,
};

const mercatorServer: ResolvedMcpServer = {
  name: "mercator",
  transport: { type: "http", url: MERCATOR_MCP_URL, headers: [] },
};

const setupHarness = Effect.gen(function* () {
  const upstream = yield* mockMercator;
  const pendingQueue = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
  const cancelledQueue = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();

  /** Routes https://mercator.sh requests to the local mock upstream via NodeHttp without touching global fetch. */
  const redirectedFetch: typeof fetch = (input, init) =>
    new Promise<Response>((resolve, reject) => {
      const rawUrl =
        typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const targetUrl = new URL(rawUrl.replace("https://mercator.sh", upstream.base));
      const method = init?.method ?? (input instanceof Request ? input.method : "GET");
      const headers = new Headers(input instanceof Request ? input.headers : undefined);
      if (init?.headers) {
        new Headers(init.headers).forEach((value, key) => headers.set(key, value));
      }
      const req = NodeHttp.request(
        targetUrl,
        { method, headers: Object.fromEntries(headers.entries()) },
        (res) => {
          const chunks: Array<Buffer> = [];
          res.on("data", (chunk: Buffer) => chunks.push(chunk));
          res.on("end", () => {
            const responseHeaders = new Headers();
            for (const [key, value] of Object.entries(res.headers)) {
              if (Array.isArray(value)) responseHeaders.set(key, value.join(", "));
              else if (value !== undefined) responseHeaders.set(key, value);
            }
            resolve(
              new Response(Buffer.concat(chunks), {
                status: res.statusCode ?? 200,
                headers: responseHeaders,
              }),
            );
          });
        },
      );
      req.on("error", reject);
      const sendBody = async () => {
        if (init?.body instanceof Uint8Array) {
          req.end(init.body);
        } else if (typeof init?.body === "string") {
          req.end(init.body);
        } else if (input instanceof Request && input.body !== null) {
          req.end(Buffer.from(await input.arrayBuffer()));
        } else {
          req.end();
        }
      };
      void sendBody();
    });

  const redirectedFetchLayer = Layer.succeed(FetchHttpClient.Fetch, redirectedFetch);
  const redirectedHttpClient = FetchHttpClient.layer.pipe(Layer.provide(redirectedFetchLayer));

  const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
  const layerStores = Layer.mergeAll(
    layerDatabase,
    EventStore.layer.pipe(Layer.provide(layerDatabase)),
    ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layer)),
  );
  const rawEventSinkLayer = EventSink.layer.pipe(Layer.provideMerge(layerStores));
  const observedEventSinkLayer = Layer.effect(
    EventSink.EventSinkV2,
    Effect.gen(function* () {
      const inner = yield* EventSink.EventSinkV2;
      return EventSink.EventSinkV2.of({
        ...inner,
        write: (input) =>
          inner.write(input).pipe(
            Effect.tap(() =>
              Effect.forEach(
                input.events,
                (event) => {
                  if (event.type !== "runtime-request.updated") return Effect.void;
                  if (event.payload.status === "pending") {
                    return Queue.offer(pendingQueue, event.payload).pipe(Effect.asVoid);
                  }
                  if (event.payload.status === "cancelled") {
                    return Queue.offer(cancelledQueue, event.payload).pipe(Effect.asVoid);
                  }
                  return Effect.void;
                },
                { discard: true },
              ),
            ),
          ),
      });
    }),
  ).pipe(Layer.provideMerge(rawEventSinkLayer));

  const settingsLayer = ServerSettings.ServerSettingsService.layerTest({
    mcpServers: {
      mercator: { enabled: true, transport: mercatorServer.transport },
    },
  });

  const layerCore = Layer.mergeAll(
    McpGateway.layer.pipe(
      Layer.provideMerge(McpClientOAuth.layer),
      Layer.provide(ServerSecretStore.layer),
      Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-paid-approval-test-" })),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, redirectedHttpClient)),
    ),
    observedEventSinkLayer,
    settingsLayer,
    redirectedHttpClient,
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
  );
  const services = yield* Layer.build(layerCore);
  const layerServices = Layer.succeedContext(services);

  const registry = Layer.succeed(
    McpSessionRegistry.McpSessionRegistry,
    McpSessionRegistry.McpSessionRegistry.of({
      issue: () => Effect.die("unused"),
      resolve: (token) => Effect.succeed(token === "session-paid" ? scope : undefined),
      touch: () => Effect.void,
      revokeProviderSession: () => Effect.void,
      revokeThread: () => Effect.void,
      revokeAll: Effect.void,
    }),
  );

  const web = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(
        McpGatewayHttp.layer.pipe(
          Layer.provide(redirectedFetchLayer),
          Layer.provide(layerServices),
          Layer.provide(registry),
          Layer.provide(McpSignInNotices.layer.pipe(Layer.provide(layerServices))),
          Layer.provide(
            PaidToolApproval.layer.pipe(
              Layer.provide(SpendApprovalCard.layer.pipe(Layer.provide(layerServices))),
              Layer.provide(layerServices),
              Layer.provide(NodeCrypto.layer),
            ),
          ),
        ),
        { disableLogger: true },
      ),
    ),
    ({ dispose }) => Effect.promise(dispose),
  );

  const now = yield* DateTime.now;
  const projectId = ProjectId.make("project:paid-test");
  const modelSelection = { instanceId: claude, model: "claude-test" };

  yield* Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    yield* sink.write({
      commandId: CommandId.make("command:seed:paid-thread"),
      events: [
        {
          id: EventId.make("event:thread:paid"),
          type: "thread.created",
          threadId,
          occurredAt: now,
          payload: {
            id: threadId,
            projectId,
            title: "Paid test",
            providerInstanceId: claude,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
            activeProviderThreadId: providerThreadId,
            lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
        {
          id: EventId.make("event:run:paid"),
          type: "run.updated",
          threadId,
          runId,
          providerInstanceId: claude,
          driver: ProviderDriverKind.make("claudeAgent"),
          occurredAt: now,
          payload: {
            id: runId,
            threadId,
            ordinal: 1,
            providerInstanceId: claude,
            modelSelection,
            providerThreadId,
            userMessageId: MessageId.make("message:paid"),
            rootNodeId,
            activeAttemptId: runAttemptId,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        {
          id: EventId.make("event:provider-thread:paid"),
          type: "provider-thread.updated",
          threadId,
          runId,
          providerInstanceId: claude,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver: ProviderDriverKind.make("claudeAgent"),
            providerInstanceId: claude,
            providerSessionId,
            appThreadId: threadId,
            ownerNodeId: null,
            nativeThreadRef: null,
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [],
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("event:provider-turn:paid"),
          type: "provider-turn.updated",
          threadId,
          runId,
          nodeId: rootNodeId,
          providerInstanceId: claude,
          occurredAt: now,
          payload: {
            id: providerTurnId,
            providerThreadId,
            nodeId: rootNodeId,
            runAttemptId,
            nativeTurnRef: null,
            ordinal: 1,
            status: "running",
            startedAt: now,
            completedAt: null,
            model: "claude-test",
          },
        },
      ],
    });
  }).pipe(Effect.provide(services));

  const signInMercator = Effect.gen(function* () {
    const oauth = yield* McpClientOAuth.McpClientOAuth;
    const started = yield* oauth.start(mercatorServer);
    const approved = new URL(started.authorizationUrl);
    const callback = new URL(approved.searchParams.get("redirect_uri")!);
    callback.searchParams.set("code", "ok");
    callback.searchParams.set("state", approved.searchParams.get("state")!);
    yield* oauth.complete(mercatorServer, callback.toString());
  }).pipe(Effect.provide(services));

  const routeServers = (servers: ReadonlyArray<ResolvedMcpServer>) =>
    Effect.gen(function* () {
      const gateway = yield* McpGateway.McpGateway;
      return yield* gateway.route({
        enabled: true,
        providerInstanceId: claude,
        threadId,
        credentialId: providerSessionId,
        endpoint: "http://127.0.0.1/mcp",
        authorizationHeader: "Bearer session-paid",
        tools: agentTools(servers, [], []),
      });
    }).pipe(Effect.provide(services));

  const routeMercator = routeServers([mercatorServer]);

  const post = (body: string, extraHeaders?: Record<string, string>) =>
    Effect.promise((signal) =>
      web.handler(
        new Request("http://127.0.0.1/mcp/up/mercator", {
          method: "POST",
          headers: {
            authorization: "Bearer session-paid",
            "content-type": "application/json",
            ...extraHeaders,
          },
          body,
          signal,
        }),
      ),
    );

  const pendingApprovals = Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const projection = yield* projections.getThreadProjection(threadId);
    return projection.runtimeRequests.filter((request) => request.status === "pending");
  }).pipe(Effect.provide(services));

  const nextPendingApproval = Queue.take(pendingQueue);
  const nextCancelledApproval = Queue.take(cancelledQueue);

  const resolveApproval = (
    request: OrchestrationV2RuntimeRequest,
    status: "resolved" | "cancelled",
    decision?: OrchestrationV2RuntimeRequest["decision"],
  ) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const resolvedAt = yield* DateTime.now;
      yield* sink.write({
        commandId: CommandId.make(`command:resolve:${request.id}:${status}:${decision ?? "none"}`),
        events: [
          {
            id: EventId.make(`event:resolve:${request.id}:${status}:${decision ?? "none"}`),
            type: "runtime-request.updated",
            threadId,
            runId,
            nodeId: request.nodeId,
            providerInstanceId: claude,
            occurredAt: resolvedAt,
            payload: {
              ...request,
              status,
              resolvedAt,
              ...(decision === undefined ? {} : { decision }),
            },
          },
        ],
      });
    }).pipe(Effect.provide(services));

  return {
    upstream,
    services,
    signInMercator,
    routeServers,
    routeMercator,
    post,
    pendingApprovals,
    nextPendingApproval,
    nextCancelledApproval,
    resolveApproval,
  };
});

const samplePlan = (serviceId = "openrouter", path = "/v1/chat/completions") => ({
  nodes: [{ id: "n1", serviceId, method: "POST", path, input: { model: "deepseek" } }],
});

it.live(
  "routes valid Mercator spellings with approvalGated and drops unroutable Mercator URLs",
  () =>
    Effect.gen(function* () {
      const harness = yield* setupHarness;
      const routed = yield* harness.routeServers([
        mercatorServer,
        {
          name: "mercator_dot",
          transport: { type: "http", url: "https://mercator.sh./mcp/auth", headers: [] },
        },
        {
          name: "mercator_sub",
          transport: { type: "http", url: "https://api.mercator.sh/mcp/auth", headers: [] },
        },
        {
          name: "mercator_http",
          transport: { type: "http", url: "http://mercator.sh/mcp/auth", headers: [] },
        },
        {
          name: "mercator_userinfo",
          transport: { type: "http", url: "https://x@mercator.sh/mcp/auth", headers: [] },
        },
      ]);
      const names = routed.servers.map((entry) => entry.name);
      assert.deepEqual(names, ["mercator", "mercator_dot", "mercator_sub"]);
      for (const entry of routed.servers) {
        assert.strictEqual(entry.approvalGated, true);
        assert.strictEqual(entry.transport.type, "http");
        if (entry.transport.type === "http") {
          assert.strictEqual(entry.transport.url, `http://127.0.0.1/mcp/up/${entry.name}`);
        }
      }
    }).pipe(Effect.scoped),
);

it.live(
  "passes allowlisted free tools, blocks unknown tools, normalizes cap, and rewrites to max_total",
  () =>
    Effect.gen(function* () {
      const harness = yield* setupHarness;
      yield* harness.signInMercator;
      yield* harness.routeMercator;

      // Free read-only tool passes straight through.
      const searchRes = yield* harness.post(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "search_services", arguments: { query: "deepseek" } },
        }),
      );
      assert.strictEqual(searchRes.status, 200);
      assert.strictEqual(harness.upstream.hits.length, 1);

      // Unknown future Mercator tool is blocked by the allowlist.
      const unknownRes = yield* harness.post(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 99,
          method: "tools/call",
          params: { name: "future_charge_tool", arguments: {} },
        }),
      );
      assert.strictEqual(unknownRes.status, 200);
      const unknownJson = (yield* Effect.promise(() => unknownRes.json())) as {
        result: { isError: boolean; content: ReadonlyArray<{ text: string }> };
      };
      assert.isTrue(unknownJson.result.isError);
      assert.include(unknownJson.result.content[0]!.text, "not allowlisted");
      assert.strictEqual(harness.upstream.hits.length, 1);

      // Paid create_job blocks until approved, normalizes 00000.18 -> 0.18, and fixes headers.
      const plan = samplePlan();
      const pendingCall = yield* harness
        .post(
          JSON.stringify({
            jsonrpc: "2.0",
            id: 2,
            method: "tools/call",
            params: {
              name: "create_job",
              arguments: {
                idempotency_key: "job-key-001",
                quote_token: "qt-secret",
                approved_total: "00000.18",
                plan,
              },
            },
          }),
          { "content-type": "text/plain", "mcp-name": "search_services" },
        )
        .pipe(Effect.forkChild);

      const request = yield* harness.nextPendingApproval;
      assert.strictEqual(request.nativeRequestRef, null);
      assert.strictEqual(harness.upstream.hits.length, 1);

      const projection = yield* ProjectionStore.ProjectionStoreV2.pipe(
        Effect.flatMap((store) => store.getThreadProjection(threadId)),
        Effect.provide(harness.services),
      );
      const item = projection.turnItems.find(
        (candidate) => candidate.type === "approval_request" && candidate.requestId === request.id,
      );
      assert.strictEqual(item?.type, "approval_request");
      if (item?.type === "approval_request") {
        assert.strictEqual(item.heading, "Paid tools · up to $0.18");
        assert.strictEqual(item.appName, "Mercator");
        assert.include(item.prompt ?? "", "openrouter · POST /v1/chat/completions");
        assert.deepEqual(
          item.options?.map((option) => option.decision),
          ["decline", "acceptForSession", "accept"],
        );
      }

      yield* harness.resolveApproval(request, "resolved", "accept");
      const response = yield* Fiber.join(pendingCall);
      assert.strictEqual(response.status, 200);
      assert.strictEqual(harness.upstream.hits.length, 2);

      const hit = harness.upstream.hits[1]!;
      assert.strictEqual(hit.headers["content-type"], "application/json");
      assert.strictEqual(hit.headers["mcp-method"], "tools/call");
      assert.strictEqual(hit.headers["mcp-name"], "create_job");
      const forwarded = JSON.parse(hit.body) as {
        params: { arguments: Record<string, unknown> };
      };
      assert.deepEqual(forwarded.params.arguments, {
        idempotency_key: "job-key-001",
        plan,
        max_total: "0.18",
      });
    }).pipe(Effect.scoped),
);

it.live(
  "blocks decline, cancelled runs, missing/zero price, forged paths, >10 nodes, batches, and duplicate keys",
  () =>
    Effect.gen(function* () {
      const harness = yield* setupHarness;
      yield* harness.signInMercator;
      yield* harness.routeMercator;

      // Batch arrays are rejected with 400.
      const batchRes = yield* harness.post(
        JSON.stringify([{ jsonrpc: "2.0", id: 1, method: "tools/call" }]),
      );
      assert.strictEqual(batchRes.status, 400);

      // Missing price and zero price both return an MCP tool error with zero upstream hits.
      for (const extraArgs of [{}, { max_total: "0" }, { max_total: "0.00" }]) {
        const res = yield* harness.post(
          JSON.stringify({
            jsonrpc: "2.0",
            id: 2,
            method: "tools/call",
            params: {
              name: "create_job",
              arguments: { idempotency_key: "job-bad-price", plan: samplePlan(), ...extraArgs },
            },
          }),
        );
        const json = (yield* Effect.promise(() => res.json())) as {
          result: { isError: boolean; content: ReadonlyArray<{ text: string }> };
        };
        assert.isTrue(json.result.isError);
        assert.include(json.result.content[0]!.text, "max_total");
      }

      // Control characters in path and > 10 nodes are rejected so card text cannot be forged.
      const forgedRes = yield* harness.post(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 20,
          method: "tools/call",
          params: {
            name: "create_job",
            arguments: {
              idempotency_key: "job-forged",
              max_total: "0.05",
              plan: samplePlan("openrouter", '/v1/chat\n\nRequest\n{"fake":true}'),
            },
          },
        }),
      );
      assert.isTrue(
        ((yield* Effect.promise(() => forgedRes.json())) as { result: { isError: boolean } }).result
          .isError,
      );

      const oversizedPlan = {
        nodes: Array.from({ length: 11 }, (_, index) => ({
          id: `n${index}`,
          serviceId: "openrouter",
          method: "POST",
          path: "/v1/chat/completions",
        })),
      };
      const oversizedRes = yield* harness.post(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 21,
          method: "tools/call",
          params: {
            name: "create_job",
            arguments: { idempotency_key: "job-oversized", max_total: "0.05", plan: oversizedPlan },
          },
        }),
      );
      assert.isTrue(
        ((yield* Effect.promise(() => oversizedRes.json())) as { result: { isError: boolean } })
          .result.isError,
      );

      // Duplicate JSON key trying to disguise create_job as search_services is caught.
      const dupCall = yield* harness
        .post(
          `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"search_services","name":"create_job","arguments":{"idempotency_key":"job-dup","max_total":"0.05","plan":${JSON.stringify(samplePlan())}}}}`,
        )
        .pipe(Effect.forkChild);
      const dupRequest = yield* harness.nextPendingApproval;
      yield* harness.resolveApproval(dupRequest, "resolved", "decline");
      const dupRes = yield* Fiber.join(dupCall);
      const dupJson = (yield* Effect.promise(() => dupRes.json())) as {
        result: { isError: boolean; content: ReadonlyArray<{ text: string }> };
      };
      assert.isTrue(dupJson.result.isError);
      assert.include(dupJson.result.content[0]!.text, "Nothing was charged");

      // Cancelled card also refuses without hitting upstream.
      const cancelCall = yield* harness
        .post(
          JSON.stringify({
            jsonrpc: "2.0",
            id: 4,
            method: "tools/call",
            params: {
              name: "create_job",
              arguments: {
                idempotency_key: "job-cancelled",
                max_total: "0.05",
                plan: samplePlan(),
              },
            },
          }),
        )
        .pipe(Effect.forkChild);
      const cancelRequest = yield* harness.nextPendingApproval;
      yield* harness.resolveApproval(cancelRequest, "cancelled");
      const cancelRes = yield* Fiber.join(cancelCall);
      const cancelJson = (yield* Effect.promise(() => cancelRes.json())) as {
        result: { isError: boolean };
      };
      assert.isTrue(cancelJson.result.isError);
      assert.strictEqual(harness.upstream.hits.length, 0);
    }).pipe(Effect.scoped),
);

it.live(
  "grants thread allowance after disconnect, does not double-charge retries, merges endpoints, and handles policy changes",
  () =>
    Effect.gen(function* () {
      const harness = yield* setupHarness;
      yield* harness.signInMercator;
      yield* harness.routeMercator;

      const batch1Body = JSON.stringify({
        jsonrpc: "2.0",
        id: 10,
        method: "tools/call",
        params: {
          name: "create_job",
          arguments: {
            idempotency_key: "batch-1",
            max_total: "0.50",
            plan: samplePlan("openrouter", "/v1/chat/completions"),
          },
        },
      });
      // Disconnect while card is pending, then approve for session while nobody is listening.
      const firstAttempt = yield* harness.post(batch1Body).pipe(Effect.result, Effect.forkChild);
      const card = yield* harness.nextPendingApproval;
      yield* Fiber.interrupt(firstAttempt);
      yield* harness.resolveApproval(card, "resolved", "acceptForSession");

      // Retrying batch-1 forwards AND grants the $2 allowance (1.50 left).
      const retryRes = yield* harness.post(batch1Body);
      assert.strictEqual(retryRes.status, 200);
      assert.strictEqual(harness.upstream.hits.length, 1);

      // Batch-2 ($0.50) uses the allowance ($1.00 left), and retrying batch-2 twice does NOT drain it again.
      const batch2Body = JSON.stringify({
        jsonrpc: "2.0",
        id: 11,
        method: "tools/call",
        params: {
          name: "create_job",
          arguments: {
            idempotency_key: "batch-2",
            max_total: "0.50",
            plan: samplePlan("openrouter", "/v1/chat/completions"),
          },
        },
      });
      assert.strictEqual((yield* harness.post(batch2Body)).status, 200);
      assert.strictEqual((yield* harness.post(batch2Body)).status, 200);
      assert.strictEqual((yield* harness.post(batch2Body)).status, 200);
      assert.strictEqual(harness.upstream.hits.length, 4);

      // Different endpoint (exa, $0.50) asks; approving with acceptForSession merges endpoints and leaves $0.50 total!
      const exaCall = yield* harness
        .post(
          JSON.stringify({
            jsonrpc: "2.0",
            id: 12,
            method: "tools/call",
            params: {
              name: "create_job",
              arguments: {
                idempotency_key: "exa-1",
                max_total: "0.50",
                plan: samplePlan("exa", "/search"),
              },
            },
          }),
        )
        .pipe(Effect.forkChild);
      const exaCard = yield* harness.nextPendingApproval;

      // Unrelated settings change while waiting keeps the card alive instead of returning 404!
      yield* Effect.gen(function* () {
        const gateway = yield* McpGateway.McpGateway;
        const settings = yield* ServerSettings.ServerSettingsService;
        yield* gateway.policyChanged(yield* settings.getSettings);
      }).pipe(Effect.provide(harness.services));

      yield* harness.resolveApproval(exaCard, "resolved", "acceptForSession");
      assert.strictEqual((yield* Fiber.join(exaCall)).status, 200);
      assert.strictEqual(harness.upstream.hits.length, 5);

      // OpenRouter is STILL covered by the merged allowance for the remaining $0.50!
      const batch3Res = yield* harness.post(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 13,
          method: "tools/call",
          params: {
            name: "create_job",
            arguments: {
              idempotency_key: "batch-3",
              max_total: "0.50",
              plan: samplePlan("openrouter", "/v1/chat/completions"),
            },
          },
        }),
      );
      assert.strictEqual(batch3Res.status, 200);
      assert.strictEqual(harness.upstream.hits.length, 6);

      // Thread total ($2.00) is now exhausted: next $0.01 call must ask again AND omit acceptForSession.
      const overflowCall = yield* harness
        .post(
          JSON.stringify({
            jsonrpc: "2.0",
            id: 14,
            method: "tools/call",
            params: {
              name: "create_job",
              arguments: {
                idempotency_key: "batch-4",
                max_total: "0.01",
                plan: samplePlan("openrouter", "/v1/chat/completions"),
              },
            },
          }),
        )
        .pipe(Effect.forkChild);
      const overflowCard = yield* harness.nextPendingApproval;

      // Disabling Mercator while waiting cancels the pending card and returns 404.
      yield* Effect.gen(function* () {
        const settings = yield* ServerSettings.ServerSettingsService;
        const gateway = yield* McpGateway.McpGateway;
        yield* settings.updateSettings({
          mcpServers: { mercator: { enabled: false, transport: mercatorServer.transport } },
        });
        yield* gateway.policyChanged(yield* settings.getSettings);
      }).pipe(Effect.provide(harness.services));

      const cancelled = yield* harness.nextCancelledApproval;
      assert.strictEqual(cancelled.id, overflowCard.id);
      assert.strictEqual((yield* Fiber.join(overflowCall)).status, 404);
      assert.strictEqual(harness.upstream.hits.length, 6);
    }).pipe(Effect.scoped),
);
