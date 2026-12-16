import * as NodeOS from "node:os";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { ProjectStoreV2 } from "../orchestration-v2/ProjectStore.ts";

export const NanocodeHandConfigSchema = Schema.Struct({
  enabled: Schema.Boolean,
  url: Schema.String,
  name: Schema.optionalKey(Schema.String),
  token: Schema.optionalKey(Schema.String),
  tokenFile: Schema.optionalKey(Schema.String),
  allowedRoots: Schema.optionalKey(Schema.Array(Schema.String)),
  runtimeMode: Schema.optionalKey(Schema.Literals(["read-only", "full-access"])),
  handScript: Schema.optionalKey(Schema.String),
});
export type NanocodeHandConfig = typeof NanocodeHandConfigSchema.Type;

const decodeConfig = Schema.decodeUnknownEffect(Schema.fromJsonString(NanocodeHandConfigSchema));

export interface ResolvedHandLaunch {
  readonly url: string;
  readonly name: string;
  readonly token: string;
  readonly allowedRoots: readonly string[];
  readonly runtimeMode: "read-only" | "full-access";
  readonly handScript: string;
}

const readTrimmedFile = Effect.fn("NanocodeHand.readTrimmedFile")(function* (filePath: string) {
  const fs = yield* FileSystem.FileSystem;
  const text = yield* fs.readFileString(filePath).pipe(Effect.orElseSucceed(() => ""));
  const trimmed = text.trim();
  return trimmed.length > 0 ? trimmed : undefined;
});

export const resolveHandScript = Effect.fn("NanocodeHand.resolveHandScript")(function* (
  explicit?: string,
  envScript?: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const candidates = [
    explicit,
    envScript,
    path.resolve(import.meta.dirname, "../../../../infra/cloudflare/hand.mjs"),
    path.join(NodeOS.homedir(), ".local/share/t3-cloudflare/hand.mjs"),
  ].filter((candidate): candidate is string => Boolean(candidate));
  for (const candidate of candidates) {
    if (yield* fs.exists(candidate).pipe(Effect.orElseSucceed(() => false))) return candidate;
  }
  return undefined;
});

export const resolveHandLaunch = Effect.fn("NanocodeHand.resolveHandLaunch")(function* (options: {
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly configPath?: string;
  readonly projectRoots: readonly string[];
}): Effect.fn.Return<ResolvedHandLaunch | null, never, FileSystem.FileSystem | Path.Path> {
  const path = yield* Path.Path;
  const env = options.env ?? process.env;
  const configDir = path.join(NodeOS.homedir(), ".config/t3-cloudflare");
  const configPath = options.configPath ?? path.join(configDir, "hand.json");

  const raw = yield* readTrimmedFile(configPath);
  const fileConfig = raw
    ? yield* decodeConfig(raw).pipe(Effect.orElseSucceed(() => undefined))
    : undefined;

  const envUrl = env.T3CODE_HAND_URL?.trim();
  const enabled = Boolean(envUrl) || fileConfig?.enabled === true;
  if (!enabled) return null;

  const url = envUrl || fileConfig?.url?.trim();
  if (!url) return null;

  const token =
    env.T3CODE_HAND_TOKEN?.trim() ||
    fileConfig?.token?.trim() ||
    (yield* readTrimmedFile(fileConfig?.tokenFile ?? path.join(configDir, "machine")));
  if (!token) return null;

  const handScript = yield* resolveHandScript(fileConfig?.handScript, env.T3CODE_HAND_SCRIPT);
  if (!handScript) return null;

  const envRoots = (env.T3CODE_HAND_ROOTS ?? "")
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
  const roots = envRoots.length
    ? envRoots
    : fileConfig?.allowedRoots?.length
      ? fileConfig.allowedRoots
      : options.projectRoots;
  const normalizedRoots = Array.from(new Set(roots.map((root) => path.resolve(root))));
  if (normalizedRoots.length === 0) return null;

  const runtimeMode: "read-only" | "full-access" =
    env.T3CODE_HAND_MODE === "read-only" || fileConfig?.runtimeMode === "read-only"
      ? "read-only"
      : "full-access";

  return {
    url,
    name: env.T3CODE_HAND_NAME?.trim() || fileConfig?.name?.trim() || NodeOS.hostname(),
    token,
    allowedRoots: normalizedRoots,
    runtimeMode,
    handScript,
  };
});

const runHandOnce = Effect.fn("NanocodeHand.runOnce")(function* (launch: ResolvedHandLaunch) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const handle = yield* spawner.spawn(
    ChildProcess.make(process.execPath, [launch.handScript, launch.url, launch.name], {
      env: {
        ...process.env,
        T3CODE_HAND_URL: launch.url,
        T3CODE_HAND_NAME: launch.name,
        T3CODE_HAND_TOKEN: launch.token,
        T3CODE_HAND_ROOTS: launch.allowedRoots.join(","),
        T3CODE_HAND_CWD: launch.allowedRoots[0]!,
        T3CODE_HAND_MODE: launch.runtimeMode,
      },
      stdout: "pipe",
      stderr: "pipe",
    }),
  );
  return yield* handle.exitCode;
}, Effect.scoped);

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const projectStore = yield* ProjectStoreV2;
    const shells = yield* projectStore.listShells().pipe(Effect.orElseSucceed(() => []));
    const launch = yield* resolveHandLaunch({
      projectRoots: shells.map((project) => project.workspaceRoot),
    });
    if (!launch) return;

    yield* Effect.logInfo("Starting embedded Nanocode Hand", {
      name: launch.name,
      url: launch.url,
      runtimeMode: launch.runtimeMode,
      roots: launch.allowedRoots.length,
    });

    const supervisor = Effect.gen(function* () {
      let delayMs = 2_000;
      for (;;) {
        const startedAt = yield* Clock.currentTimeMillis;
        const code = yield* runHandOnce(launch).pipe(Effect.orElseSucceed(() => 1));
        const elapsed = (yield* Clock.currentTimeMillis) - startedAt;
        if (elapsed > 30_000) delayMs = 2_000;
        yield* Effect.logWarning("Embedded Nanocode Hand exited; reconnecting", {
          name: launch.name,
          code,
          retryInMs: delayMs,
        });
        yield* Effect.sleep(Duration.millis(delayMs));
        delayMs = Math.min(delayMs * 2, 30_000);
      }
    });

    const fiber = yield* Effect.forkDetach(supervisor);
    yield* Effect.addFinalizer(() => Fiber.interrupt(fiber));
  }),
);
