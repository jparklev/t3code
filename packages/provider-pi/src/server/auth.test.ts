import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { makePiAuthFlow, OPENROUTER_API_KEY_VAR } from "./auth.ts";

const instanceId = ProviderInstanceId.make("pi");
const owner = "client-1";

it.effect(
  "retries a rejected OpenRouter code, saves OPENROUTER_API_KEY, and removes it on logout",
  () => {
    const exchangedKey = "sk-or-v1-test-pi-key";
    const httpClient = HttpClient.make((request, url) =>
      Effect.sync(() => {
        expect(url.href).toBe("https://openrouter.ai/api/v1/auth/keys");
        const rawBody =
          request.body._tag === "Uint8Array" ? new TextDecoder().decode(request.body.body) : "";
        const body = JSON.parse(rawBody) as {
          readonly code?: string;
          readonly code_verifier?: string;
        };
        expect(typeof body.code_verifier).toBe("string");
        if (body.code === "bad-code") {
          return HttpClientResponse.fromWeb(request, new Response("rejected", { status: 403 }));
        }
        expect(body.code).toBe("good-code");
        return HttpClientResponse.fromWeb(request, Response.json({ key: exchangedKey }));
      }),
    );

    return Effect.gen(function* () {
      const host = yield* ProviderHost.ProviderHost;
      const random = yield* SecureRandom.SecureRandom;
      const digest = yield* Digest.Digest;
      const auth = yield* makePiAuthFlow({
        instanceId,
        displayName: "Pi",
        host,
        httpClient,
        random,
        digest,
      });

      const started = yield* auth.start(owner);
      const waiting = yield* auth.subscribe(owner).pipe(
        Stream.filter((state) => state.phase === "waiting"),
        Stream.runHead,
      );
      expect(waiting._tag).toBe("Some");
      if (waiting._tag !== "Some") return;
      expect(waiting.value.interaction).toMatchObject({
        type: "browser",
        acceptsCallback: true,
        callbackKind: "code",
      });
      expect(waiting.value.authorizationUrl).toContain("https://openrouter.ai/auth?");
      expect(new URL(waiting.value.authorizationUrl!).searchParams.get("limit")).toBe("20");

      // Bad code fails without ending the flow so the user can paste again.
      const badResult = yield* auth
        .complete(owner, { flowId: started.flowId!, callbackUrl: "bad-code" })
        .pipe(Effect.result);
      expect(badResult._tag).toBe("Failure");

      // Good code completes and persists OPENROUTER_API_KEY as a sensitive variable.
      yield* auth.complete(owner, { flowId: started.flowId!, callbackUrl: "good-code" });
      const succeeded = yield* auth.subscribe(owner).pipe(
        Stream.filter((state) => state.phase === "succeeded"),
        Stream.runHead,
      );
      expect(succeeded._tag).toBe("Some");
      const afterLogin = yield* host.settings.get;
      expect(afterLogin.providerInstances[instanceId]?.environment).toEqual([
        { name: OPENROUTER_API_KEY_VAR, value: exchangedKey, sensitive: true },
      ]);

      // Logout removes OPENROUTER_API_KEY.
      yield* auth.logout(Effect.void);
      const afterLogout = yield* host.settings.get;
      expect(afterLogout.providerInstances[instanceId]?.environment).toBeUndefined();
    }).pipe(
      Effect.provide(
        TestProviderHost.layer().pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    );
  },
);

it.effect(
  "completes saving OPENROUTER_API_KEY without deadlocking when saving rebuilds the owning scope",
  () => {
    const httpClient = HttpClient.make((request) =>
      Effect.succeed(
        HttpClientResponse.fromWeb(request, Response.json({ key: "sk-or-v1-rebuild" })),
      ),
    );

    return Effect.gen(function* () {
      const baseHost = yield* ProviderHost.ProviderHost;
      const random = yield* SecureRandom.SecureRandom;
      const digest = yield* Digest.Digest;
      const authScope = yield* Scope.make();
      const saved = yield* Deferred.make<string | null>();

      const rebuildingHost: ProviderHost.ProviderHost["Service"] = {
        ...baseHost,
        setInstanceVariable: (id, driver, name, value) =>
          Effect.gen(function* () {
            // Simulate ProviderInstanceRegistry closing the old Pi instance scope while saving.
            yield* Scope.close(authScope, Exit.void).pipe(Effect.forkDetach);
            yield* Effect.yieldNow;
            yield* baseHost.setInstanceVariable(id, driver, name, value);
            yield* Deferred.succeed(saved, value);
          }),
      };

      const auth = yield* makePiAuthFlow({
        instanceId,
        displayName: undefined,
        host: rebuildingHost,
        httpClient,
        random,
        digest,
      }).pipe(Effect.provideService(Scope.Scope, authScope));

      const started = yield* auth.start(owner);
      yield* auth.subscribe(owner).pipe(
        Stream.filter((state) => state.phase === "waiting"),
        Stream.runHead,
      );
      yield* auth.complete(owner, { flowId: started.flowId!, callbackUrl: "valid-code" });
      expect(yield* Deferred.await(saved)).toBe("sk-or-v1-rebuild");
      const settings = yield* baseHost.settings.get;
      expect(settings.providerInstances[instanceId]?.environment).toEqual([
        { name: OPENROUTER_API_KEY_VAR, value: "sk-or-v1-rebuild", sensitive: true },
      ]);
    }).pipe(
      Effect.provide(
        TestProviderHost.layer().pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    );
  },
);
