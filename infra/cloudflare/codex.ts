import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { WebSocket, WebSocketServer } from "ws";
import { unstable_dev } from "wrangler";

const tokenFile = Schema.fromJsonString(
  Schema.Struct({
    tokens: Schema.Struct({
      access_token: Schema.NonEmptyString,
      account_id: Schema.NonEmptyString,
    }),
  }),
);

// Keep the local Codex sign-in in Node. The Worker only receives a per-launch relay token.
export const codexRelay = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const home = yield* Config.NonEmptyString("CODEX_HOME").pipe(
    Config.orElse(() => Config.NonEmptyString("HOME").pipe(Config.map((dir) => dir + "/.codex"))),
  );
  const raw = yield* fs.readFileString(home + "/auth.json");
  const parsed = Schema.decodeOption(tokenFile)(raw);
  if (parsed._tag === "None") return yield* Effect.fail("Sign in to Codex with ChatGPT first.");
  const { tokens } = parsed.value;
  const secret = SecureRandom.uuidV4Unsafe();
  const server = yield* Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<WebSocketServer>((resolve, reject) => {
          const listener = new WebSocketServer({
            host: "127.0.0.1",
            port: 0,
            verifyClient: ({ req }: Parameters<WebSocket.VerifyClientCallbackSync>[0]) =>
              req.headers.authorization === "Bearer " + secret,
          });
          listener.once("listening", () => resolve(listener));
          listener.once("error", reject);
        }),
    ),
    (listener) =>
      Effect.sync(() => {
        for (const client of listener.clients) client.terminate();
        listener.close();
      }),
  );
  server.on("connection", (client) => {
    client.pause();
    const upstream = new WebSocket("wss://chatgpt.com/backend-api/codex/responses", {
      headers: {
        authorization: "Bearer " + tokens.access_token,
        "ChatGPT-Account-Id": tokens.account_id,
        "OpenAI-Beta": "responses_websockets=2026-02-06",
      },
    });
    const close = () => {
      client.terminate();
      upstream.terminate();
    };
    client.on("error", close);
    upstream.on("error", close);
    client.on("close", () => upstream.close());
    upstream.on("close", () => client.close());
    upstream.on("open", () => client.resume());
    client.on("message", (data) => {
      try {
        const request = JSON.parse(data.toString());
        // Codex's lite transport requires serial tool calls.
        if (request.type === "response.create") request.parallel_tool_calls = false;
        upstream.send(JSON.stringify(request));
      } catch {
        close();
      }
    });
    upstream.on("message", (data, binary) => client.send(data, { binary }));
  });
  const addr = server.address();
  if (!addr || typeof addr === "string") return yield* Effect.fail("Missing Codex relay port.");
  return { CODEX_RELAY_PORT: String(addr.port), CODEX_RELAY_TOKEN: secret };
});

const ui = process.argv.includes("--ui");
if (import.meta.main)
  NodeRuntime.runMain(
    Effect.gen(function* () {
      const vars = yield* codexRelay;
      const pairing = SecureRandom.uuidV4Unsafe();
      const worker = yield* Effect.acquireRelease(
        Effect.promise(() =>
          unstable_dev("src/worker.ts", {
            config: "wrangler.jsonc",
            ip: "127.0.0.1",
            local: true,
            ...(ui ? { env: "ui", port: 0, persist: true } : {}),
            vars: ui ? { ...vars, T3_BROWSER_PAIRING: pairing } : vars,
            logLevel: "error",
            experimental: {
              watch: false,
              disableExperimentalWarning: true,
              showInteractiveDevSession: false,
            },
          }),
        ),
        (server) => Effect.promise(() => server.stop()),
      );
      yield* Console.log(
        ui
          ? "Open T3 Code once at http://127.0.0.1:" + worker.port + "/#token=" + pairing
          : "T3 with Nanocode on ws://127.0.0.1:" + worker.port + "/ws",
      );
      yield* Effect.promise(() => worker.waitUntilExit());
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
