import type { ProviderBundledCommand } from "@t3tools/provider-core/server/ProviderHost";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";

export interface ResolvedPiCommand {
  readonly command: string;
  readonly prefixArgs: ReadonlyArray<string>;
  readonly env?: NodeJS.ProcessEnv;
  readonly bundled: boolean;
}

/**
 * Resolves which Pi executable to run:
 * 1. Explicit custom `binaryPath` (anything other than empty or `"pi"`) always wins.
 * 2. Otherwise prefer an installed `pi` on PATH when available.
 * 3. Fall back to T3's bundled `__pi` runtime when provided by the host.
 */
export const resolvePiCommand = Effect.fn("resolvePiCommand")(function* (
  binaryPath: string,
  env: NodeJS.ProcessEnv,
  bundledPiCommand?: ProviderBundledCommand,
): Effect.fn.Return<ResolvedPiCommand> {
  const configured = binaryPath.trim();
  if (configured !== "" && configured !== "pi") {
    return { command: configured, prefixArgs: [], bundled: false };
  }
  if (bundledPiCommand !== undefined) {
    const platform = yield* HostProcess.Platform;
    const resolveExecutable = yield* SpawnExecutableResolution;
    const externalPi = yield* Effect.promise(async () => resolveExecutable("pi", platform, env));
    if (externalPi === undefined) {
      return {
        command: bundledPiCommand.command,
        prefixArgs: bundledPiCommand.args,
        ...(bundledPiCommand.env ? { env: bundledPiCommand.env } : {}),
        bundled: true,
      };
    }
  }
  return { command: configured || "pi", prefixArgs: [], bundled: false };
});

export function mergePiCommandEnv(
  baseEnv: NodeJS.ProcessEnv,
  resolved: ResolvedPiCommand,
): NodeJS.ProcessEnv {
  return resolved.env ? { ...baseEnv, ...resolved.env } : baseEnv;
}
