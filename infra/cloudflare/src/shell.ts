import { Bash, PythonSci, type FileSystem } from "nanocode-ts/bash";
import interpreter from "nanocode-ts/interpreter.wasm";
import psh from "nanocode-ts/psh.wasm";
import type { Service as PythonService } from "nanocode-ts/cloudflare/python";
import { mountHome, type HomeBundle } from "./instructions.ts";

const pythonCpuMs = 20_000;
const pythonStepsPerMs = 42_000;
const workspaceMemoryBytes = 32 * 1024 * 1024;

export function createShell(
  fs: FileSystem.FileSystem,
  options?: {
    python?: PythonService | undefined;
    cwd?: string | undefined;
    home?: HomeBundle | undefined;
  },
) {
  const mounted = options?.home ? mountHome(fs, options.home) : fs;
  const python = options?.python
    ? {
        cpuMs: pythonCpuMs,
        module: false as const,
        sci: {
          ...PythonSci.rpc(
            {
              cancel: (runId) => options.python!.cancel?.(runId) ?? Promise.resolve(),
              run: (request, spawn, vfs) => options.python!.run(request, spawn, vfs),
            },
            { demandPaged: true },
          ),
          mode: "all" as const,
        },
        stepsPerMs: pythonStepsPerMs,
      }
    : undefined;
  return Bash.create({
    cwd: options?.cwd ?? "/workspace",
    fs: mounted,
    limits: { maxMemoryBytes: workspaceMemoryBytes },
    psh,
    wasm: { interpreter },
    ...(python ? { python } : {}),
  });
}
