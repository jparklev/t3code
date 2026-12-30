import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Stream from "effect/Stream";

import { resolveBundledPiCliPath } from "./bundledPi.ts";

describe("bundledPi", () => {
  it.live(
    "resolves the bundled Pi CLI and serves --version and OpenRouter models over __pi RPC",
    () =>
      Effect.gen(function* () {
        const cliPath = resolveBundledPiCliPath();
        expect(cliPath).toBeDefined();

        const path = yield* Path.Path;
        const fs = yield* FileSystem.FileSystem;
        const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const execPath = yield* HostProcess.ExecutablePath;
        const baseEnv = yield* HostProcess.Environment;
        const binPath = yield* path.fromFileUrl(new URL("../bin.ts", import.meta.url));

        const versionOut = yield* spawner.string(
          ChildProcess.make(execPath, [binPath, "__pi", "--version"], {
            env: { ...baseEnv, ELECTRON_RUN_AS_NODE: "1" },
            shell: false,
          }),
        );
        expect(versionOut.trim()).toMatch(/^\d+\.\d+\.\d+/);

        const tmpHome = yield* fs.makeTempDirectoryScoped({ prefix: "t3-bundled-pi-" });
        const handle = yield* spawner.spawn(
          ChildProcess.make(
            execPath,
            [binPath, "__pi", "--mode", "rpc", "--no-session", "--offline"],
            {
              cwd: tmpHome,
              env: {
                PATH: baseEnv.PATH,
                HOME: tmpHome,
                ELECTRON_RUN_AS_NODE: "1",
                OPENROUTER_API_KEY: "t3-wallet-gateway-probe",
              },
              shell: false,
              stdin: Stream.make(
                new TextEncoder().encode(
                  `${JSON.stringify({ id: "1", type: "get_available_models" })}\n`,
                ),
              ),
            },
          ),
        );
        const [stdout, exitCode] = yield* Effect.all([
          Stream.mkString(Stream.decodeText(handle.stdout)),
          handle.exitCode,
        ]);
        expect(exitCode).toBe(0);
        let models = 0;
        for (const line of stdout.trim().split("\n")) {
          if (!line) continue;
          const parsed = JSON.parse(line) as { id?: string; data?: { models?: unknown[] } };
          if (parsed.id === "1" && Array.isArray(parsed.data?.models)) {
            models = parsed.data.models.length;
          }
        }
        expect(models).toBeGreaterThan(50);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
