import { it } from "@effect/vitest";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import { describe, expect } from "vite-plus/test";

import { mergePiCommandEnv, resolvePiCommand } from "./command.ts";

const BUNDLED = {
  command: "/opt/t3/node",
  args: ["/opt/t3/bin.mjs", "__pi"],
  env: { ELECTRON_RUN_AS_NODE: "1" },
} as const;

describe("resolvePiCommand", () => {
  it.effect("prefers explicit custom binaryPath over bundled Pi", () =>
    Effect.gen(function* () {
      const resolved = yield* resolvePiCommand("/custom/pi", {}, BUNDLED);
      expect(resolved).toEqual({ command: "/custom/pi", prefixArgs: [], bundled: false });
    }).pipe(Effect.provideService(SpawnExecutableResolution, () => undefined)),
  );

  it.effect("prefers external pi on PATH when installed", () =>
    Effect.gen(function* () {
      const resolved = yield* resolvePiCommand("pi", {}, BUNDLED);
      expect(resolved).toEqual({ command: "pi", prefixArgs: [], bundled: false });
    }).pipe(Effect.provideService(SpawnExecutableResolution, () => "/usr/local/bin/pi")),
  );

  it.effect("falls back to T3's bundled __pi command when external pi is absent", () =>
    Effect.gen(function* () {
      const resolved = yield* resolvePiCommand("pi", {}, BUNDLED);
      expect(resolved).toEqual({
        command: "/opt/t3/node",
        prefixArgs: ["/opt/t3/bin.mjs", "__pi"],
        env: { ELECTRON_RUN_AS_NODE: "1" },
        bundled: true,
      });
      expect(
        mergePiCommandEnv(
          { OPENROUTER_API_KEY: "probe", ELECTRON_RUN_AS_NODE: undefined },
          resolved,
        ),
      ).toEqual({ OPENROUTER_API_KEY: "probe", ELECTRON_RUN_AS_NODE: "1" });
    }).pipe(Effect.provideService(SpawnExecutableResolution, () => undefined)),
  );
});
