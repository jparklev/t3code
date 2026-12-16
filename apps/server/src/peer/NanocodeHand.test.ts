import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { resolveHandLaunch } from "./NanocodeHand.ts";

describe("NanocodeHand.resolveHandLaunch", () => {
  it.live("stays disabled when neither hand.json nor env vars enable it", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped();
      const result = yield* resolveHandLaunch({
        env: {},
        configPath: path.join(dir, "hand.json"),
        projectRoots: [dir],
      });
      expect(result).toBeNull();
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.live("defaults allowedRoots to registered T3 project roots and respects read-only mode", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped();
      const script = path.join(dir, "hand.mjs");
      const tokenFile = path.join(dir, "machine");
      const configPath = path.join(dir, "hand.json");
      yield* fs.writeFileString(script, "// stub");
      yield* fs.writeFileString(tokenFile, "secret-token\n");
      yield* fs.writeFileString(
        configPath,
        JSON.stringify({
          enabled: true,
          url: "https://t3-nanocode.example.workers.dev",
          name: "lab-1",
          tokenFile,
          runtimeMode: "read-only",
          handScript: script,
        }),
      );
      const launch = yield* resolveHandLaunch({
        env: {},
        configPath,
        projectRoots: [dir, dir],
      });
      expect(launch).toEqual({
        url: "https://t3-nanocode.example.workers.dev",
        name: "lab-1",
        token: "secret-token",
        allowedRoots: [path.resolve(dir)],
        runtimeMode: "read-only",
        handScript: script,
      });
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
