import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import type { ProviderInferenceEndpoint } from "@t3tools/provider-core/server/ProviderHost";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as NetAddress from "effect/net/NetAddress";
import { Chain } from "viem/tempo";

import { parseBearerToken } from "../auth/EnvironmentAuth.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import {
  type BoundlessPiModelConfig,
  createBoundlessCatalogCache,
  toBoundlessPiModels,
  toBoundlessServerModels,
} from "./boundlessCatalog.ts";
import { resolveBudgetContext } from "./budgetOwner.ts";
import * as TempoChannel from "./TempoChannel.ts";
import * as TempoWallet from "./TempoWallet.ts";

const MAX_REQUEST_BYTES = 8 * 1024 * 1024;

interface IssuedInferenceToken {
  readonly threadId: ThreadId;
  readonly getProviderTurnId?: () => string | undefined;
}

export interface InferenceGatewayShape {
  readonly hasFunding: () => Effect.Effect<boolean>;
  readonly listBoundlessModels: () => Effect.Effect<ReadonlyArray<ServerProviderModel>>;
  readonly listBoundlessPiModels: () => Effect.Effect<ReadonlyArray<BoundlessPiModelConfig>>;
  readonly issueThreadToken: (input: {
    readonly threadId: ThreadId;
    readonly getProviderTurnId?: () => string | undefined;
  }) => Effect.Effect<ProviderInferenceEndpoint | undefined>;
  readonly resolveToken: (rawToken: string) => IssuedInferenceToken | undefined;
}

export class InferenceGateway extends Context.Service<InferenceGateway, InferenceGatewayShape>()(
  "t3/spend/InferenceGatewayHttp/InferenceGateway",
) {}

const getEndpointHost = (address: NetAddress.IpAddress): string =>
  NetAddress.isUnspecified(address)
    ? "127.0.0.1"
    : NetAddress.formatUrlHostString(NetAddress.formatIp(address));

const makeGateway = Effect.gen(function* () {
  const random = yield* SecureRandom.SecureRandom;
  const httpServer = yield* HttpServer.HttpServer;
  const wallet = yield* TempoWallet.TempoWallet;
  const boundlessCatalog = createBoundlessCatalogCache();
  const tokens = new Map<string, IssuedInferenceToken>();

  const isMainnetBoundlessTempo = (
    tempoConfig: TempoWallet.TempoSigningConfig | undefined,
  ): boolean =>
    tempoConfig !== undefined &&
    tempoConfig.chainId === Chain.mainnet.id &&
    tempoConfig.url === TempoWallet.DEFAULT_TEMPO_OPENROUTER_URL;

  const hasFunding: InferenceGatewayShape["hasFunding"] = Effect.fn("InferenceGateway.hasFunding")(
    function* () {
      if (yield* wallet.isConnected()) return true;
      return (yield* wallet.getOpenRouterApiKey()) !== undefined;
    },
  );

  const readBoundlessEntries = Effect.gen(function* () {
    const tempoConfig = yield* wallet.getSigningConfig();
    if (!isMainnetBoundlessTempo(tempoConfig)) return [];
    return yield* Effect.tryPromise({
      try: (signal) => boundlessCatalog.getModels(signal),
      catch: () => undefined,
    }).pipe(Effect.orElseSucceed(() => []));
  });

  const listBoundlessModels: InferenceGatewayShape["listBoundlessModels"] = Effect.fn(
    "InferenceGateway.listBoundlessModels",
  )(function* () {
    return toBoundlessServerModels(yield* readBoundlessEntries);
  });

  const listBoundlessPiModels: InferenceGatewayShape["listBoundlessPiModels"] = Effect.fn(
    "InferenceGateway.listBoundlessPiModels",
  )(function* () {
    return toBoundlessPiModels(yield* readBoundlessEntries);
  });

  const issueThreadToken: InferenceGatewayShape["issueThreadToken"] = Effect.fn(
    "InferenceGateway.issueThreadToken",
  )(function* (input) {
    if (!NetAddress.isInetAddress(httpServer.address)) return undefined;
    const tempoConfig = yield* wallet.getSigningConfig();
    const openRouterKey = yield* wallet.getOpenRouterApiKey();
    const boundlessEnabled = isMainnetBoundlessTempo(tempoConfig);
    const openRouterEnabled =
      openRouterKey !== undefined || (tempoConfig !== undefined && !boundlessEnabled);
    if (!openRouterEnabled && !boundlessEnabled) return undefined;

    const host = getEndpointHost(httpServer.address.address);
    const port = httpServer.address.port;
    const bytes = yield* random.randomBytes(32);
    const token = Buffer.from(bytes).toString("base64url");
    tokens.set(token, {
      threadId: input.threadId,
      ...(input.getProviderTurnId ? { getProviderTurnId: input.getProviderTurnId } : {}),
    });

    return {
      ...(openRouterEnabled ? { baseUrl: `http://${host}:${port}/inference/v1` } : {}),
      ...(boundlessEnabled
        ? { boundlessBaseUrl: `http://${host}:${port}/inference/boundless/v1` }
        : {}),
      token,
      revoke: Effect.sync(() => {
        tokens.delete(token);
      }),
    };
  });

  return InferenceGateway.of({
    hasFunding,
    listBoundlessModels,
    listBoundlessPiModels,
    issueThreadToken,
    resolveToken: (rawToken) => tokens.get(rawToken),
  });
});

export const layerGateway = Layer.effect(InferenceGateway, makeGateway);

function extractToken(request: HttpServerRequest.HttpServerRequest): string | undefined {
  const bearer = parseBearerToken(request);
  if (bearer) return bearer;
  const apiKey = request.headers["x-api-key"];
  return typeof apiKey === "string" && apiKey.trim().length > 0 ? apiKey.trim() : undefined;
}

const readBoundedText = (request: HttpServerRequest.HttpServerRequest) =>
  Effect.suspend(() => {
    const chunks: Array<Uint8Array> = [];
    let size = 0;
    return request.stream.pipe(
      Stream.runForEach((chunk) =>
        Effect.suspend(() => {
          size += chunk.byteLength;
          if (size > MAX_REQUEST_BYTES) return Effect.fail("too_large" as const);
          chunks.push(chunk);
          return Effect.void;
        }),
      ),
      Effect.map(() => {
        const merged = new Uint8Array(size);
        let offset = 0;
        for (const chunk of chunks) {
          merged.set(chunk, offset);
          offset += chunk.byteLength;
        }
        return new TextDecoder().decode(merged);
      }),
    );
  });

const fromWebResponse = (response: Response) => {
  const headers: Record<string, string> = { "cache-control": "no-store" };
  const contentType = response.headers.get("content-type");
  if (contentType) headers["content-type"] = contentType;
  if (!response.body) {
    return HttpServerResponse.empty({ status: response.status, headers });
  }
  const stream = Stream.fromReadableStream({
    evaluate: () => response.body!,
    onError: (cause) => cause,
  });
  return HttpServerResponse.stream(stream, { status: response.status, headers });
};

const jsonError = (status: number, message: string) =>
  HttpServerResponse.jsonUnsafe(
    { error: { message } },
    { status, headers: { "cache-control": "no-store" } },
  );

export const layerRoutes = HttpRouter.use((router) =>
  Effect.gen(function* () {
    const gateway = yield* InferenceGateway;
    const channel = yield* TempoChannel.TempoChannel;
    const projections = yield* ProjectionStore.ProjectionStoreV2;

    const requireSession = (request: HttpServerRequest.HttpServerRequest) => {
      const token = extractToken(request);
      if (!token) return undefined;
      return gateway.resolveToken(token);
    };

    yield* router.add(
      "GET",
      "/inference/v1/models",
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (!requireSession(request)) {
          return jsonError(401, "Missing or invalid T3 inference token.");
        }
        return yield* channel.listModels().pipe(
          Effect.map(fromWebResponse),
          Effect.catch((err) => Effect.succeed(jsonError(err.status ?? 502, err.message))),
        );
      }),
    );

    const handleChatCompletions = Effect.fn("InferenceGatewayHttp.handleChatCompletions")(
      function* (backend?: TempoChannel.TempoInferenceBackend) {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const session = requireSession(request);
        if (!session) {
          return jsonError(401, "Missing or invalid T3 inference token.");
        }
        const rawBody = yield* readBoundedText(request).pipe(Effect.orElseSucceed(() => null));
        if (rawBody === null) {
          return jsonError(413, "Request payload exceeds 8 MB limit.");
        }
        const running = yield* projections
          .getRunningTurnContext(session.threadId)
          .pipe(Effect.orElseSucceed(() => undefined));
        const { rootThreadId, originRunId } = yield* resolveBudgetContext(
          projections,
          session.threadId,
          running?.run?.id,
        );
        const providerTurnId = session.getProviderTurnId?.();
        return yield* channel
          .executeChatCompletion({
            threadId: session.threadId,
            rootThreadId,
            ...(providerTurnId ? { providerTurnId } : {}),
            ...(originRunId ? { runId: originRunId } : {}),
            ...(backend ? { backend } : {}),
            rawBody,
          })
          .pipe(
            Effect.map(fromWebResponse),
            Effect.catch((err) => Effect.succeed(jsonError(err.status ?? 502, err.message))),
          );
      },
    );

    yield* router.add("POST", "/inference/v1/chat/completions", handleChatCompletions());

    yield* router.add(
      "GET",
      "/inference/boundless/v1/models",
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (!requireSession(request)) {
          return jsonError(401, "Missing or invalid T3 inference token.");
        }
        const models = yield* gateway.listBoundlessPiModels();
        return HttpServerResponse.jsonUnsafe(
          { data: models },
          { status: 200, headers: { "cache-control": "no-store" } },
        );
      }),
    );

    yield* router.add(
      "POST",
      "/inference/boundless/v1/chat/completions",
      handleChatCompletions("boundless"),
    );
  }),
);
