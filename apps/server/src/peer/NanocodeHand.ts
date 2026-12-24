import * as NodeOS from "node:os";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { ProjectStoreV2 } from "../orchestration-v2/ProjectStore.ts";

const Config = Schema.Struct({
  enabled: Schema.Boolean,
  url: Schema.String,
  name: Schema.optionalKey(Schema.String),
  token: Schema.optionalKey(Schema.String),
  tokenFile: Schema.optionalKey(Schema.String),
  allowedRoots: Schema.optionalKey(Schema.Array(Schema.String)),
  runtimeMode: Schema.optionalKey(Schema.Literals(["read-only", "full-access"])),
  sandbox: Schema.optionalKey(Schema.Literals(["bwrap", "seatbelt", "none"])),
  handScript: Schema.optionalKey(Schema.String),
});
const decodeConfig = Schema.decodeUnknownEffect(Schema.fromJsonString(Config));

export interface ResolvedHandLaunch {
  readonly url: string;
  readonly name: string;
  readonly token: string;
  readonly allowedRoots: readonly string[];
  readonly runtimeMode: "read-only" | "full-access";
  readonly sandbox?: "bwrap" | "seatbelt" | "none" | undefined;
  readonly handScript: string;
}

export const resolveHandLaunch = Effect.fn("NanocodeHand.resolveHandLaunch")(function* (options: {
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly configPath?: string;
  readonly projectRoots: readonly string[];
}): Effect.fn.Return<ResolvedHandLaunch | null, never, FileSystem.FileSystem | Path.Path> {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const env = options.env ?? process.env;
  const readTrim = (file: string) =>
    fs.readFileString(file).pipe(
      Effect.map((text) => text.trim() || undefined),
      Effect.orElseSucceed(() => undefined),
    );
  const dir = path.join(NodeOS.homedir(), ".config/t3-cloudflare");
  const raw = yield* readTrim(options.configPath ?? path.join(dir, "hand.json"));
  const cfg = raw
    ? yield* decodeConfig(raw).pipe(Effect.orElseSucceed(() => undefined))
    : undefined;
  const url = env.T3CODE_HAND_URL?.trim() || (cfg?.enabled ? cfg.url.trim() : "");
  const token =
    env.T3CODE_HAND_TOKEN?.trim() ||
    cfg?.token?.trim() ||
    (yield* readTrim(cfg?.tokenFile ?? path.join(dir, "machine")));
  if (!url || !token) return null;

  let handScript: string | undefined;
  for (const candidate of [
    cfg?.handScript,
    env.T3CODE_HAND_SCRIPT,
    path.resolve(import.meta.dirname, "../../../../infra/cloudflare/hand.mjs"),
    path.join(NodeOS.homedir(), ".local/share/t3-cloudflare/hand.mjs"),
  ]) {
    if (candidate && (yield* fs.exists(candidate).pipe(Effect.orElseSucceed(() => false)))) {
      handScript = candidate;
      break;
    }
  }
  const envRoots = (env.T3CODE_HAND_ROOTS ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const rawRoots = envRoots.length ? envRoots : (cfg?.allowedRoots ?? options.projectRoots);
  const allowedRoots = Array.from(new Set(rawRoots.map((root) => path.resolve(root))));
  if (!handScript || !allowedRoots.length) return null;

  const sandbox =
    env.T3CODE_HAND_SANDBOX === "bwrap" || env.T3CODE_HAND_SANDBOX === "seatbelt"
      ? env.T3CODE_HAND_SANDBOX
      : cfg?.sandbox === "bwrap" || cfg?.sandbox === "seatbelt"
        ? cfg.sandbox
        : undefined;
  return {
    url,
    name: env.T3CODE_HAND_NAME?.trim() || cfg?.name?.trim() || NodeOS.hostname(),
    token,
    allowedRoots,
    runtimeMode:
      env.T3CODE_HAND_MODE === "read-only" || cfg?.runtimeMode === "read-only"
        ? "read-only"
        : "full-access",
    ...(sandbox ? { sandbox } : {}),
    handScript,
  };
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const shells = yield* (yield* ProjectStoreV2).listShells().pipe(Effect.orElseSucceed(() => []));
    const launch = yield* resolveHandLaunch({ projectRoots: shells.map((p) => p.workspaceRoot) });
    if (!launch) return;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const fiber = yield* Effect.forkDetach(
      Effect.gen(function* () {
        let delayMs = 2_000;
        for (;;) {
          const startedAt = yield* Clock.currentTimeMillis;
          const code = yield* spawner
            .spawn(
              ChildProcess.make(process.execPath, [launch.handScript, launch.url, launch.name], {
                env: {
                  ...process.env,
                  T3CODE_HAND_TOKEN: launch.token,
                  T3CODE_HAND_ROOTS: launch.allowedRoots.join(","),
                  T3CODE_HAND_CWD: launch.allowedRoots[0]!,
                  T3CODE_HAND_MODE: launch.runtimeMode,
                  ...(launch.sandbox ? { T3CODE_HAND_SANDBOX: launch.sandbox } : {}),
                },
                stdout: "pipe",
                stderr: "pipe",
              }),
            )
            .pipe(
              Effect.flatMap((handle) => handle.exitCode),
              Effect.scoped,
              Effect.orElseSucceed(() => 1),
            );
          if ((yield* Clock.currentTimeMillis) - startedAt > 30_000) delayMs = 2_000;
          yield* Effect.logWarning("Embedded Nanocode Hand exited; reconnecting", {
            name: launch.name,
            code,
          });
          yield* Effect.sleep(Duration.millis(delayMs));
          delayMs = Math.min(delayMs * 2, 30_000);
        }
      }),
    );
    yield* Effect.addFinalizer(() => Fiber.interrupt(fiber));
  }),
);
