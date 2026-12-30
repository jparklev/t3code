import { OpenRouterSignInError } from "@t3tools/contracts/speech";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

const AUTHORIZE_URL = "https://openrouter.ai/auth";
const EXCHANGE_URL = "https://openrouter.ai/api/v1/auth/keys";

const ExchangedKey = Schema.Struct({ key: Schema.String });
const isOpenRouterSignInError = Schema.is(OpenRouterSignInError);

export interface OpenRouterPkceAuthorization {
  readonly authorizationUrl: string;
  readonly state: string;
  readonly verifier: string;
}

/** Builds an OpenRouter OAuth PKCE authorization URL with a fresh S256 verifier and state. */
export const authorizeOpenRouter = Effect.fn("openRouterPkce.authorize")(function* (input: {
  readonly callbackUrl: string | null;
  readonly label: string;
  readonly limit?: number;
}): Effect.fn.Return<
  OpenRouterPkceAuthorization,
  never,
  SecureRandom.SecureRandom | Digest.Digest
> {
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const state = Base64Url.encode(yield* random.randomBytes(32));
  const verifier = Base64Url.encode(yield* random.randomBytes(64));
  const challenge = Base64Url.encode(
    yield* digest.digest(Digest.sha256, new TextEncoder().encode(verifier)),
  );
  const url = new URL(AUTHORIZE_URL);
  url.search = new URLSearchParams({
    ...(input.callbackUrl ? { callback_url: input.callbackUrl } : {}),
    code_challenge: challenge,
    code_challenge_method: "S256",
    key_label: input.label,
    ...(input.limit !== undefined ? { limit: String(input.limit) } : {}),
    state,
  }).toString();
  return { authorizationUrl: url.toString(), state, verifier };
});

/** Exchanges an OpenRouter PKCE authorization code for an API key. */
export const exchangeOpenRouterCode = Effect.fn("openRouterPkce.exchange")(function* (
  code: string,
  verifier: string,
): Effect.fn.Return<string, OpenRouterSignInError, HttpClient.HttpClient> {
  const http = yield* HttpClient.HttpClient;
  return yield* http
    .execute(
      HttpClientRequest.post(EXCHANGE_URL).pipe(
        HttpClientRequest.bodyJsonUnsafe({
          code,
          code_verifier: verifier,
          code_challenge_method: "S256",
        }),
      ),
    )
    .pipe(
      Effect.flatMap((response) => {
        if (response.status === 400 || response.status === 403) {
          return Effect.fail(new OpenRouterSignInError({ reason: "rejected" }));
        }
        if (response.status < 200 || response.status >= 300) {
          return Effect.fail(new OpenRouterSignInError({ reason: "unavailable" }));
        }
        return HttpClientResponse.schemaBodyJson(ExchangedKey)(response).pipe(
          Effect.map(({ key }) => key),
          Effect.mapError((cause) => new OpenRouterSignInError({ reason: "unavailable", cause })),
        );
      }),
      Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
      Effect.provideService(HttpClient.TracerPropagationEnabled, false),
      Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
      Effect.timeout("20 seconds"),
      Effect.mapError((cause) =>
        isOpenRouterSignInError(cause)
          ? cause
          : new OpenRouterSignInError({ reason: "unavailable", cause }),
      ),
    );
});
