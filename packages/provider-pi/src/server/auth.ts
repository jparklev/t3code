import {
  ProviderDriverKind,
  ProviderInstanceEnvironmentVariableName,
  type ProviderInstanceId,
} from "@t3tools/contracts/providerInstance";
import { ProviderSetupError, type ProviderAuthMethod } from "@t3tools/contracts/providerSetup";
import type * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  authorizeOpenRouter,
  exchangeOpenRouterCode,
} from "@t3tools/provider-core/server/openRouterPkce";
import * as ProviderAuthFlow from "@t3tools/provider-core/server/providerAuthFlow";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";

const DRIVER_KIND = ProviderDriverKind.make("pi");
export const OPENROUTER_API_KEY_VAR =
  ProviderInstanceEnvironmentVariableName.make("OPENROUTER_API_KEY");

const OPENROUTER_METHOD: ProviderAuthMethod = {
  id: "openrouter",
  name: "OpenRouter",
  description: "Sign in with OpenRouter to create an API key for Pi.",
  type: "agent",
};

function extractOpenRouterCode(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed.length === 0) return "";
  const parsed = URL.parse(trimmed);
  const fromQuery = parsed?.searchParams.get("code")?.trim();
  return fromQuery || trimmed;
}

export const makePiAuthFlow = Effect.fn("PiAuth.make")(function* (input: {
  readonly instanceId: ProviderInstanceId;
  readonly displayName: string | undefined;
  readonly host: ProviderHost.ProviderHost["Service"];
  readonly httpClient: HttpClient.HttpClient;
  readonly random: SecureRandom.SecureRandom["Service"];
  readonly digest: Digest.Digest["Service"];
}) {
  const keyLabel = input.displayName?.trim()
    ? `T3 Code (${input.displayName.trim()})`
    : "T3 Code (Pi)";

  return yield* ProviderAuthFlow.make({
    instanceId: input.instanceId,
    credentialBinding: { owner: "t3", key: `pi:${input.instanceId}` },
    methods: Effect.succeed([OPENROUTER_METHOD]),
    defaultMethodId: OPENROUTER_METHOD.id,
    timeoutMs: 600_000,
    authenticate: Effect.fn("PiAuth.authenticate")(function* (_methodId, context) {
      const { authorizationUrl, verifier } = yield* authorizeOpenRouter({
        callbackUrl: null,
        label: keyLabel,
        limit: 20,
      }).pipe(
        Effect.provideService(SecureRandom.SecureRandom, input.random),
        Effect.provideService(Digest.Digest, input.digest),
      );
      const exchangedKey = yield* Deferred.make<string>();
      yield* context.setInteraction(
        {
          type: "browser",
          id: "openrouter",
          url: authorizationUrl,
          requiresConsent: false,
          acceptsCallback: true,
          callbackKind: "code",
        },
        undefined,
        Effect.fn("PiAuth.complete")(function* (rawInput: string) {
          const code = extractOpenRouterCode(rawInput);
          if (code.length === 0) {
            return yield* new ProviderSetupError({
              instanceId: input.instanceId,
              operation: "complete",
              detail: "Paste the code from OpenRouter.",
            });
          }
          const apiKey = yield* exchangeOpenRouterCode(code, verifier).pipe(
            Effect.provideService(HttpClient.HttpClient, input.httpClient),
            Effect.mapError(
              (error) =>
                new ProviderSetupError({
                  instanceId: input.instanceId,
                  operation: "complete",
                  detail:
                    error.reason === "rejected"
                      ? "OpenRouter rejected that code. Check it and try again."
                      : "Could not reach OpenRouter to finish sign-in. Try again.",
                  cause: error,
                }),
            ),
          );
          yield* Deferred.succeed(exchangedKey, apiKey);
        }),
      );
      const apiKey = yield* Deferred.await(exchangedKey);
      yield* context.verifying;
      // Uninterruptible because saving the key rebuilds the Pi instance that owns this flow.
      yield* input.host
        .setInstanceVariable(input.instanceId, DRIVER_KIND, OPENROUTER_API_KEY_VAR, apiKey)
        .pipe(
          Effect.uninterruptible,
          Effect.mapError(
            (cause) =>
              new ProviderSetupError({
                instanceId: input.instanceId,
                operation: "complete",
                detail: "Could not save the OpenRouter API key. Try again.",
                cause,
              }),
          ),
        );
    }),
    logout: input.host
      .setInstanceVariable(input.instanceId, DRIVER_KIND, OPENROUTER_API_KEY_VAR, null)
      .pipe(
        Effect.uninterruptible,
        Effect.mapError(
          (cause) =>
            new ProviderSetupError({
              instanceId: input.instanceId,
              operation: "logout",
              detail: "Could not remove the OpenRouter API key. Try again.",
              cause,
            }),
        ),
        Effect.as("Removed OpenRouter API key from T3 Code."),
      ),
  }).pipe(Effect.provideService(SecureRandom.SecureRandom, input.random));
});
