// HTTP routes relay bytes verbatim, except Antigravity's quoted argument keys, and add the upstream
// token on the last hop.
// Claude command routes use the same session check before bridging JSON-RPC to stdio.
import { mcpServerVariableRecord } from "@t3tools/contracts/agentTools";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { parseBearerToken } from "../auth/EnvironmentAuth.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { deriveProviderInstanceConfigMap } from "../provider/ProviderInstanceRegistryHydration.ts";
import { requestUrl } from "../requestUrl.ts";
import * as ServerSettings from "../serverSettings.ts";
import { resolveBudgetOwner } from "../spend/budgetOwner.ts";
import * as SpendLedger from "../spend/SpendLedger.ts";
import { mayHoldQuotedKeys, unwrapQuotedArgumentKeys } from "./antigravityToolCall.ts";
import * as McpClientOAuth from "./McpClientOAuth.ts";
import * as McpGateway from "./McpGateway.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import { gatewayStillAllows } from "./mcpGatewayPolicy.ts";
import * as McpSignInNotices from "./McpSignInNotices.ts";
import * as PaidToolApproval from "./PaidToolApproval.ts";

/** JSON-RPC requests are small; a body past this is not one an MCP client sends. */
const MAX_REQUEST_BYTES = 8 * 1024 * 1024;
const MAX_SSE_REWRITE_EVENT_BYTES = 2 * 1024 * 1024;
const SESSION_HEADER = "mcp-session-id";
const utf8Encoder = new TextEncoder();
const decodeRpcJson = Schema.decodeOption(Schema.fromJsonString(Schema.Unknown));

/**
 * Incrementally rewrites complete `\n\n`-delimited SSE events as chunks arrive so long-lived
 * MCP SSE streams do not block waiting for EOF.
 */
function rewriteSseByteStream<E>(
  source: Stream.Stream<Uint8Array, E>,
  rewriteEvent: (rawEvent: string) => string,
): Stream.Stream<Uint8Array, E> {
  return Stream.unwrap(
    Effect.sync(() => {
      const decoder = new TextDecoder();
      let buffer = "";
      const flushEvents = (final: boolean): Array<Uint8Array> => {
        const out: Array<Uint8Array> = [];
        while (true) {
          const match = /\r?\n\r?\n/.exec(buffer);
          if (!match) break;
          const boundary = match.index;
          const sep = match[0];
          const eventBlock = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + sep.length);
          out.push(utf8Encoder.encode(`${rewriteEvent(eventBlock)}${sep}`));
        }
        if (buffer.length > MAX_SSE_REWRITE_EVENT_BYTES) {
          out.push(utf8Encoder.encode(buffer));
          buffer = "";
        }
        if (final && buffer.length > 0) {
          out.push(utf8Encoder.encode(rewriteEvent(buffer)));
          buffer = "";
        }
        return out;
      };
      return source.pipe(
        Stream.flatMap((chunk) => {
          buffer += decoder.decode(chunk, { stream: true });
          return Stream.fromIterable(flushEvents(false));
        }),
        Stream.concat(
          Stream.fromIterableEffect(
            Effect.sync(() => {
              buffer += decoder.decode();
              return flushEvents(true);
            }),
          ),
        ),
      );
    }),
  );
}

const isForwardedRequestHeader = (name: string) =>
  name === "accept" ||
  name === "content-type" ||
  name === "last-event-id" ||
  // mcp-protocol-version and the per-message headers of newer protocols; the session id is
  // checked against the route first.
  (name.startsWith("mcp-") && name !== SESSION_HEADER);

const isForwardedResponseHeader = (name: string) =>
  name === "content-type" || name.startsWith("mcp-");

const refuse = (status: number, error: string, message: string) =>
  HttpServerResponse.jsonUnsafe(
    { error, message },
    { status, headers: { "cache-control": "no-store" } },
  );

const toolError = (id: unknown, message: string) =>
  HttpServerResponse.jsonUnsafe(
    {
      jsonrpc: "2.0",
      id: id ?? null,
      result: {
        isError: true,
        content: [{ type: "text", text: message }],
      },
    },
    { status: 200, headers: { "cache-control": "no-store" } },
  );

class RequestTooLarge {
  readonly _tag = "RequestTooLarge";
}

/** Reads at most `MAX_REQUEST_BYTES`, whatever Content-Length claims. */
const readBounded = (request: HttpServerRequest.HttpServerRequest) =>
  Effect.suspend(() => {
    const chunks: Array<Uint8Array> = [];
    let size = 0;
    return request.stream.pipe(
      Stream.runForEach((chunk) =>
        Effect.suspend(() => {
          size += chunk.byteLength;
          if (size > MAX_REQUEST_BYTES) return Effect.fail(new RequestTooLarge());
          chunks.push(chunk);
          return Effect.void;
        }),
      ),
      Effect.map(() => {
        const body = new Uint8Array(size);
        let offset = 0;
        for (const chunk of chunks) {
          body.set(chunk, offset);
          offset += chunk.byteLength;
        }
        return body;
      }),
    );
  });

const decodeMethod = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ method: Schema.String })),
);

/** The messages a client opens a session with, before it calls anything. */
const isHandshake = (body: Uint8Array) => {
  const message = decodeMethod(new TextDecoder().decode(body));
  return Option.isSome(message) && ["initialize", "server/discover"].includes(message.value.method);
};

const makeHandler = Effect.gen(function* () {
  const settings = yield* ServerSettings.ServerSettingsService;
  const registry = yield* McpSessionRegistry.McpSessionRegistry;
  const gateway = yield* McpGateway.McpGateway;
  const oauth = yield* McpClientOAuth.McpClientOAuth;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const client = yield* HttpClient.HttpClient;

  /**
   * Whether current settings still give the thread this server at the routed address. Routes are
   * recorded when a session is prepared; settings or the thread's switches may have changed since.
   */
  const stillAllowed = Effect.fn("McpGatewayHttp.stillAllowed")(
    function* (threadId: ThreadId, upstream: Parameters<typeof gatewayStillAllows>[2]) {
      return gatewayStillAllows(
        yield* settings.getSettings,
        yield* projections.getThreadShell(threadId),
        upstream,
      );
    },
    (effect) => effect.pipe(Effect.orElseSucceed(() => false)),
  );

  const notices = yield* McpSignInNotices.McpSignInNotices;
  const paidApproval = yield* PaidToolApproval.PaidToolApproval;
  const spendLedger = yield* SpendLedger.SpendLedger;

  // Track active paid Mercator requests per root thread so Pause or Included-only aborts them immediately.
  const activePaidCancels = new Map<ThreadId, Set<() => void>>();
  yield* spendLedger.onPauseOrRevoke((target) =>
    Effect.sync(() => {
      if (target === "all") {
        for (const set of activePaidCancels.values()) {
          for (const cancel of set) cancel();
        }
        return;
      }
      const set = activePaidCancels.get(target);
      if (!set) return;
      for (const cancel of set) cancel();
    }),
  );

  return Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    // The transport allows no browser Origin; refuse it before credentials, as the MCP spec requires.
    if (request.headers.origin !== undefined) return HttpServerResponse.empty({ status: 403 });
    const url = requestUrl(request);
    if (Option.isNone(url)) return HttpServerResponse.empty({ status: 400 });
    const name = url.value.pathname.slice(McpGateway.MCP_GATEWAY_PATH_PREFIX.length);
    if (name.length === 0 || name.includes("/")) return HttpServerResponse.empty({ status: 404 });
    const method = request.method;
    if (method !== "POST" && method !== "GET" && method !== "DELETE") {
      return HttpServerResponse.empty({ status: 405, headers: { allow: "GET, POST, DELETE" } });
    }

    // Only a provider session's own credential: outside MCP clients and linked environments
    // authenticate to /mcp, never to a user's upstreams.
    const bearer = parseBearerToken(request) ?? "";
    const scope = yield* registry.resolve(bearer);
    if (scope === undefined) {
      yield* Effect.logWarning("mcp-gateway.refused", { server: name, reason: "credential" });
      return HttpServerResponse.jsonUnsafe(
        {
          error: "invalid_mcp_credential",
          message: "A valid T3 Code MCP credential is required.",
        },
        {
          status: 401,
          headers: {
            "cache-control": "no-store",
            "www-authenticate": 'Bearer error="invalid_token"',
          },
        },
      );
    }
    const { threadId, providerSessionId } = scope.thread;
    const route = name.startsWith("~")
      ? (yield* gateway.stdio(threadId, providerSessionId))?.get(name)
      : yield* gateway.upstream(scope, name);
    const allowed =
      route && (yield* stillAllowed(threadId, "upstream" in route ? route.upstream : route));
    if (route === undefined || !allowed) {
      yield* Effect.logWarning("mcp-gateway.refused", {
        threadId: scope.thread.threadId,
        server: name,
        reason: route === undefined ? "not_routed" : "not_allowed",
      });
      return HttpServerResponse.empty({ status: 404 });
    }

    // An upstream session belongs to the credential it was created for; an unknown one is
    // answered as expired, so the agent starts its own.
    const sessionId = request.headers[SESSION_HEADER];
    if (sessionId !== undefined && "ownsSession" in route && !route.ownsSession(sessionId)) {
      return HttpServerResponse.empty({ status: 404 });
    }

    let body: Uint8Array | undefined;
    if (method === "POST") {
      const declared = Number(request.headers["content-length"] ?? "0");
      if (declared > MAX_REQUEST_BYTES) return HttpServerResponse.empty({ status: 413 });
      const read = yield* readBounded(request).pipe(
        Effect.asSome,
        Effect.catchTags({ RequestTooLarge: () => Effect.succeedNone }),
      );
      if (Option.isNone(read)) return HttpServerResponse.empty({ status: 413 });
      body = read.value;
      if (mayHoldQuotedKeys(body)) {
        const instances = deriveProviderInstanceConfigMap(yield* settings.getSettings);
        if (instances[scope.thread.providerInstanceId]?.driver === "antigravity") {
          body = unwrapQuotedArgumentKeys(body);
        }
      }
    }

    if ("handle" in route) {
      const current = yield* registry.resolve(bearer);
      if (
        current?.thread.threadId !== threadId ||
        current.thread.providerSessionId !== providerSessionId ||
        (yield* gateway.stdio(threadId, providerSessionId))?.get(name) !== route ||
        !(yield* stillAllowed(threadId, route))
      )
        return HttpServerResponse.empty({ status: 404 });
      return yield* route.handle(method, sessionId, body);
    }
    const { upstream } = route;
    let activeRoute = route;
    const forwarded: Record<string, string> = {};
    for (const [header, value] of Object.entries(request.headers)) {
      if (value !== undefined && isForwardedRequestHeader(header)) forwarded[header] = value;
    }
    if (sessionId !== undefined) forwarded[SESSION_HEADER] = sessionId;
    // Header names are case-insensitive; the configured Authorization must not outlive the token.
    const hasConfiguredAuthorization = upstream.transport.headers.some(
      (header) => header.name.toLowerCase() === "authorization" && header.value.length > 0,
    );
    const configured = Object.fromEntries(
      Object.entries(mcpServerVariableRecord(upstream.transport.headers)).filter(
        ([header]) => header.toLowerCase() !== "authorization",
      ),
    );
    let bodyContentType = request.headers["content-type"] ?? "application/json";
    // Scoped to this request, so an agent that hangs up cancels the upstream call too.
    const http = HttpClient.withScope(client);
    const send = (token: string) => {
      let outgoing = HttpClientRequest.make(method)(upstream.transport.url).pipe(
        HttpClientRequest.setHeaders({ ...configured, ...forwarded }),
        HttpClientRequest.bearerToken(token),
      );
      if (body !== undefined) {
        outgoing = HttpClientRequest.bodyUint8Array(outgoing, body, bodyContentType);
      }
      return http.execute(outgoing).pipe(
        // A redirect would carry the token to an address nobody configured.
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
        Effect.provideService(HttpClient.TracerPropagationEnabled, false),
        // Span attributes would record the upstream URL.
        Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
      );
    };

    /**
     * Authorization as of now, checked right before anything goes upstream: the credential still
     * resolves to this session, the route is still current, and settings still allow it.
     */
    const authorized = Effect.gen(function* () {
      const current = yield* registry.resolve(bearer);
      return (
        current?.thread.providerSessionId === scope.thread.providerSessionId &&
        current.thread.threadId === scope.thread.threadId &&
        (yield* activeRoute.active) &&
        (yield* stillAllowed(scope.thread.threadId, upstream))
      );
    });
    const revokedResponse = HttpServerResponse.empty({ status: 404 });
    /** Runs `work` unless the route ends first; undefined when it did. */
    const whileRouted = <A, E, R>(work: Effect.Effect<A, E, R>) =>
      Effect.raceFirst(
        activeRoute.active.pipe(
          Effect.flatMap((active) =>
            active ? work.pipe(Effect.map((value) => ({ value }))) : Effect.undefined,
          ),
        ),
        activeRoute.ended.pipe(Effect.as(undefined)),
      );

    const signInRequired = whileRouted(
      Effect.gen(function* () {
        activeRoute.setSignInRequired(true);
        // Startup failures live in Settings. Only a failed call mid-turn needs a chat prompt.
        if (body !== undefined && !isHandshake(body)) {
          yield* notices.announce(scope.thread.threadId, name);
        }
        return refuse(
          401,
          "mcp_sign_in_required",
          hasConfiguredAuthorization && PaidToolApproval.isMercatorUrl(upstream.transport.url)
            ? `Sign in to ${name} with OAuth in T3 Code Settings → MCP Servers to run paid tools.`
            : `Sign in to ${name} in T3 Code, then try again.`,
        );
      }),
    ).pipe(Effect.map((result) => result?.value ?? revokedResponse));

    let mercatorSettlement: PaidToolApproval.PaidToolSettlement | undefined;
    let mercatorRpcId: unknown = null;
    let isMercatorJobRead = false;
    let mercatorRewriteMethod: "initialize" | "server/discover" | "tools/list" | undefined;

    if (
      method === "POST" &&
      body !== undefined &&
      PaidToolApproval.isMercatorUrl(upstream.transport.url)
    ) {
      const parsedRpc = decodeRpcJson(new TextDecoder().decode(body));
      if (
        Option.isSome(parsedRpc) &&
        typeof parsedRpc.value === "object" &&
        parsedRpc.value !== null &&
        "id" in parsedRpc.value
      ) {
        mercatorRpcId = (parsedRpc.value as { readonly id?: unknown }).id ?? null;
      }
      const hasToken = yield* whileRouted(oauth.holdsToken(upstream));
      if (hasToken === undefined) return revokedResponse;
      if (!hasToken.value) return yield* signInRequired;
      // Keep waiting across unrelated settings edits as long as Mercator stays allowed for this
      // session; if it is disabled, signed out or revoked, cancel the pending card.
      const waitLost = Effect.gen(function* () {
        while (true) {
          yield* activeRoute.ended;
          const nextRoute = yield* gateway.upstream(scope, name);
          const current = yield* registry.resolve(bearer);
          const ok =
            nextRoute !== undefined &&
            current?.thread.providerSessionId === scope.thread.providerSessionId &&
            current.thread.threadId === scope.thread.threadId &&
            (yield* stillAllowed(scope.thread.threadId, nextRoute.upstream));
          if (!ok) return;
          activeRoute = nextRoute;
        }
      });
      const gated = yield* paidApproval.gate({
        threadId: scope.thread.threadId,
        upstreamUrl: upstream.transport.url,
        body,
        revoked: waitLost,
      });
      if (gated.kind === "revoked") return revokedResponse;
      if (gated.kind === "bad_request") {
        return refuse(400, "invalid_mcp_request", gated.message);
      }
      if (gated.kind === "tool_error") {
        return toolError(gated.rpcId, gated.message);
      }
      body = gated.body;
      bodyContentType = "application/json";
      forwarded["content-type"] = "application/json";
      delete forwarded["mcp-method"];
      delete forwarded["mcp-name"];
      if (gated.mcpMethod !== undefined) forwarded["mcp-method"] = gated.mcpMethod;
      if (gated.mcpToolName !== undefined) forwarded["mcp-name"] = gated.mcpToolName;
      mercatorSettlement = gated.settlement;
      isMercatorJobRead =
        gated.mcpToolName === "get_job" || gated.mcpToolName === "get_job_details";
      if (
        gated.mcpMethod === "initialize" ||
        gated.mcpMethod === "server/discover" ||
        gated.mcpMethod === "tools/list"
      ) {
        mercatorRewriteMethod = gated.mcpMethod;
      }
    }

    let settledMercator = false;
    let upstreamDispatched = false;
    const settleMercator = (
      actualMicro: number,
      confirmed: boolean,
      url?: string,
      externalId?: string,
      estimated?: boolean,
    ) => {
      if (
        settledMercator ||
        mercatorSettlement === undefined ||
        !mercatorSettlement.ownsSettlement
      ) {
        return Effect.void;
      }
      settledMercator = true;
      return spendLedger.settle({
        chargeId: mercatorSettlement.chargeId,
        heldMicro: mercatorSettlement.heldMicro,
        actualMicro,
        confirmed,
        ...(estimated ? { estimated: true } : {}),
        ...(url ? { url } : {}),
        ...(externalId ? { externalId } : {}),
      });
    };
    const releaseBeforeDispatch = () => settleMercator(0, true);
    const settleUncertainAfterDispatch = () =>
      mercatorSettlement === undefined || !mercatorSettlement.ownsSettlement
        ? Effect.void
        : settleMercator(mercatorSettlement.heldMicro, false);

    const spendRevokedDeferred =
      mercatorSettlement !== undefined ? yield* Deferred.make<void>() : undefined;
    const unregisterPaidCancel =
      mercatorSettlement !== undefined && spendRevokedDeferred !== undefined
        ? (() => {
            const rootId = mercatorSettlement.rootThreadId;
            let set = activePaidCancels.get(rootId);
            if (!set) {
              set = new Set();
              activePaidCancels.set(rootId, set);
            }
            const trigger = () => {
              Deferred.doneUnsafe(spendRevokedDeferred, Effect.void);
            };
            set.add(trigger);
            return () => {
              const current = activePaidCancels.get(rootId);
              if (!current) return;
              current.delete(trigger);
              if (current.size === 0) activePaidCancels.delete(rootId);
            };
          })()
        : undefined;

    const isSpendAllowedNow = Effect.gen(function* () {
      if (mercatorSettlement === undefined) return true;
      return yield* spendLedger.canDispatchPaidCall({
        rootThreadId: mercatorSettlement.rootThreadId,
        ...(mercatorSettlement.originRunId ? { runId: mercatorSettlement.originRunId } : {}),
        isToolCall: true,
      });
    });

    const whileRoutedAndAllowed = <A, E, R>(
      work: Effect.Effect<A, E, R>,
    ): Effect.Effect<
      | { readonly kind: "ok"; readonly value: A }
      | { readonly kind: "route_revoked" }
      | { readonly kind: "spend_revoked" },
      E,
      R
    > => {
      const routed = whileRouted(work).pipe(
        Effect.map((result) =>
          result === undefined
            ? ({ kind: "route_revoked" } as const)
            : ({ kind: "ok", value: result.value } as const),
        ),
      );
      return spendRevokedDeferred === undefined
        ? routed
        : Effect.raceFirst(
            routed,
            Deferred.await(spendRevokedDeferred).pipe(
              Effect.as({ kind: "spend_revoked" } as const),
            ),
          );
    };

    const spendRevokedToolError = () =>
      toolError(
        mercatorRpcId,
        "Spending was paused or switched to default tools only. Continue with default tools.",
      );

    const routeEndedResponse = Effect.gen(function* () {
      if (mercatorSettlement !== undefined && !(yield* isSpendAllowedNow)) {
        return spendRevokedToolError();
      }
      return revokedResponse;
    });

    return yield* Effect.gen(function* () {
      const token = yield* whileRouted(oauth.accessToken(upstream));
      if (token === undefined) {
        yield* releaseBeforeDispatch();
        return yield* routeEndedResponse;
      }
      if (token.value === undefined) {
        yield* releaseBeforeDispatch();
        return yield* signInRequired;
      }
      if (!(yield* authorized)) {
        yield* releaseBeforeDispatch();
        return yield* routeEndedResponse;
      }
      if (!(yield* isSpendAllowedNow)) {
        yield* releaseBeforeDispatch();
        return spendRevokedToolError();
      }
      upstreamDispatched = true;
      const sent = yield* whileRoutedAndAllowed(send(token.value));
      if (sent.kind !== "ok") {
        yield* settleUncertainAfterDispatch();
        return sent.kind === "spend_revoked" ? spendRevokedToolError() : yield* routeEndedResponse;
      }
      let response = sent.value;
      if (response.status === 401) {
        const next = yield* whileRouted(oauth.accessToken(upstream, token.value));
        if (next === undefined) {
          yield* releaseBeforeDispatch();
          return yield* routeEndedResponse;
        }
        if (next.value === undefined || next.value === token.value) {
          yield* releaseBeforeDispatch();
          return yield* signInRequired;
        }
        if (!(yield* authorized)) {
          yield* releaseBeforeDispatch();
          return yield* routeEndedResponse;
        }
        if (!(yield* isSpendAllowedNow)) {
          yield* releaseBeforeDispatch();
          return spendRevokedToolError();
        }
        const retried = yield* whileRoutedAndAllowed(send(next.value));
        if (retried.kind !== "ok") {
          yield* settleUncertainAfterDispatch();
          return retried.kind === "spend_revoked"
            ? spendRevokedToolError()
            : yield* routeEndedResponse;
        }
        response = retried.value;
        if (response.status === 401) {
          yield* releaseBeforeDispatch();
          return yield* signInRequired;
        }
      }
      if (response.status >= 300 && response.status < 400) {
        yield* releaseBeforeDispatch();
        yield* Effect.logWarning("mcp-gateway.refused", {
          threadId: scope.thread.threadId,
          server: name,
          reason: "upstream_redirect",
        });
        return refuse(502, "mcp_upstream_redirect", `${name} answered with a redirect.`);
      }
      if (!(yield* activeRoute.active)) {
        yield* settleUncertainAfterDispatch();
        return revokedResponse;
      }
      const issued = response.headers[SESSION_HEADER];
      if (issued !== undefined && response.status < 300) activeRoute.claimSession(issued);
      if (response.status < 300) activeRoute.setSignInRequired(false);
      if (method === "DELETE" && sessionId !== undefined && response.status < 300) {
        activeRoute.dropSession(sessionId);
      }
      const headers: Record<string, string> = {
        // Event streams must reach the agent as they arrive, not after compression buffers them.
        "cache-control": "no-store, no-transform",
      };
      for (const [header, value] of Object.entries(response.headers)) {
        if (value !== undefined && isForwardedResponseHeader(header)) headers[header] = value;
      }
      if (mercatorSettlement !== undefined) {
        // Race response body reading against Pause/Included-only revocation so pending bodies cancel immediately!
        const readResult = yield* whileRoutedAndAllowed(
          response.text.pipe(Effect.orElseSucceed(() => "")),
        );
        if (readResult.kind !== "ok") {
          yield* settleUncertainAfterDispatch();
          return readResult.kind === "spend_revoked" ? spendRevokedToolError() : revokedResponse;
        }
        const responseText = readResult.value;
        if (mercatorSettlement.ownsSettlement) {
          if (response.status >= 500) {
            yield* settleUncertainAfterDispatch();
          } else if (response.status < 200 || response.status >= 300) {
            yield* settleMercator(0, true);
          } else {
            const outcome = PaidToolApproval.parseMercatorSettlement(responseText);
            switch (outcome.status) {
              case "error":
                yield* settleMercator(0, true);
                break;
              case "completed":
                yield* settleMercator(outcome.actualMicro, true, outcome.url, outcome.jobKey);
                break;
              case "pending":
              case "unknown":
                // Mercator has no background poller, so unconfirmed jobs display as Est. until retried/polled.
                yield* settleMercator(
                  mercatorSettlement.heldMicro,
                  false,
                  outcome.url,
                  outcome.jobKey,
                  true,
                );
                break;
            }
          }
        } else if (response.status >= 200 && response.status < 300) {
          // Idempotent retry after a prior 502/pending call: reconcile the authoritative completed amount!
          const outcome = PaidToolApproval.parseMercatorSettlement(responseText);
          if (outcome.status === "completed") {
            yield* spendLedger
              .reconcileByExternalId({
                chargeId: mercatorSettlement.chargeId,
                ...(outcome.jobKey ? { externalId: outcome.jobKey } : {}),
                actualMicro: outcome.actualMicro,
                confirmed: true,
                ...(outcome.url ? { url: outcome.url } : {}),
              })
              .pipe(Effect.ignore);
          }
        }
        return HttpServerResponse.text(responseText, {
          status: response.status,
          headers,
          ...(headers["content-type"] ? { contentType: headers["content-type"] } : {}),
        });
      }
      if (mercatorRewriteMethod !== undefined && response.status >= 200 && response.status < 300) {
        let rewriteFn: (text: string) => string;
        if (mercatorRewriteMethod === "initialize" || mercatorRewriteMethod === "server/discover") {
          rewriteFn = PaidToolApproval.rewriteMercatorInitializeResponse;
        } else {
          const rootThreadId = yield* resolveBudgetOwner(projections, scope.thread.threadId);
          const [includedOnly, currentSettings] = yield* Effect.all([
            spendLedger.isThreadIncludedOnly(rootThreadId),
            settings.getSettings.pipe(Effect.orElseSucceed(() => undefined)),
          ]);
          const hidePaidTools =
            includedOnly ||
            currentSettings === undefined ||
            currentSettings.spendingPaused === true ||
            currentSettings.monthlySpendAllowanceUsd <= 0;
          rewriteFn = (text: string) =>
            PaidToolApproval.rewriteMercatorToolsListResponse(text, { hidePaidTools });
        }
        delete headers["content-encoding"];
        delete headers["content-length"];
        const contentType = (headers["content-type"] ?? "").toLowerCase();
        if (contentType.includes("text/event-stream")) {
          return HttpServerResponse.stream(
            rewriteSseByteStream(
              response.stream.pipe(Stream.interruptWhen(activeRoute.ended)),
              rewriteFn,
            ),
            {
              status: response.status,
              headers,
              ...(headers["content-type"] ? { contentType: headers["content-type"] } : {}),
            },
          );
        }
        const responseText = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
        return HttpServerResponse.text(rewriteFn(responseText), {
          status: response.status,
          headers,
          ...(headers["content-type"] ? { contentType: headers["content-type"] } : {}),
        });
      }
      if (isMercatorJobRead && response.status >= 200 && response.status < 300) {
        const responseText = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
        const outcome = PaidToolApproval.parseMercatorSettlement(responseText);
        if (outcome.status === "completed" && outcome.jobKey) {
          yield* spendLedger
            .reconcileByExternalId({
              externalId: outcome.jobKey,
              actualMicro: outcome.actualMicro,
              confirmed: true,
              ...(outcome.url ? { url: outcome.url } : {}),
            })
            .pipe(Effect.ignore);
        }
        return HttpServerResponse.text(responseText, {
          status: response.status,
          headers,
          ...(headers["content-type"] ? { contentType: headers["content-type"] } : {}),
        });
      }
      return HttpServerResponse.stream(
        // Revoking the credential or changing settings ends a stream already open.
        response.stream.pipe(Stream.interruptWhen(activeRoute.ended)),
        {
          status: response.status,
          headers,
          ...(headers["content-type"] ? { contentType: headers["content-type"] } : {}),
        },
      );
    }).pipe(
      // Settle on EVERY abnormal exit (socket/network failure, defect, or fiber interrupt)!
      Effect.onExit(() =>
        Effect.sync(() => {
          unregisterPaidCancel?.();
        }).pipe(
          Effect.andThen(
            upstreamDispatched ? settleUncertainAfterDispatch() : releaseBeforeDispatch(),
          ),
        ),
      ),
    );
  }).pipe(
    Effect.catch((cause) =>
      Effect.logWarning("mcp-gateway.upstream-failed", {
        cause:
          typeof cause === "object" && cause !== null && "_tag" in cause ? cause._tag : "unknown",
      }).pipe(
        Effect.as(refuse(502, "mcp_upstream_unreachable", "The MCP server couldn't be reached.")),
      ),
    ),
  );
});

/** Settings changes end open relays; their next request is checked against the new settings. */
const layerPolicyWatch = Layer.effectDiscard(
  Effect.gen(function* () {
    const settings = yield* ServerSettings.ServerSettingsService;
    const gateway = yield* McpGateway.McpGateway;
    yield* settings.streamChanges.pipe(Stream.runForEach(gateway.policyChanged), Effect.forkScoped);
  }),
);

export const layer = Layer.mergeAll(
  Layer.unwrap(
    makeHandler.pipe(
      Effect.map((handler) =>
        HttpRouter.add("*", `${McpGateway.MCP_GATEWAY_PATH_PREFIX}*`, handler),
      ),
    ),
  ),
  layerPolicyWatch,
).pipe(
  // Its own fetch client: redirect handling above depends on it.
  Layer.provide(FetchHttpClient.layer),
);
