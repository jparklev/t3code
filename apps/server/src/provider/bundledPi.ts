// oxlint-disable effecttsgo/node-builtin-import -- Fast-path __pi launcher runs directly under Node before Effect initializes.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

const BUNDLED_PI_SUBPATH = NodePath.join("dist", "bundle", "cli.js");

/** Locates T3's bundled Pi CLI entrypoint in packaged builds or the monorepo workspace. */
export function resolveBundledPiCliPath(): string | undefined {
  const moduleDir = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
  const execDir = NodePath.dirname(process.execPath);
  const candidates = [
    // Packaged CLI / desktop bundle (`dist/bin.mjs` -> `dist/pi-runtime/dist/bundle/cli.js`).
    NodePath.resolve(moduleDir, "pi-runtime", BUNDLED_PI_SUBPATH),
    NodePath.resolve(moduleDir, "..", "pi-runtime", BUNDLED_PI_SUBPATH),
    // Single-executable build with sibling `pi-runtime/`.
    NodePath.resolve(execDir, "pi-runtime", BUNDLED_PI_SUBPATH),
    // Development / test monorepo (`apps/server/src/provider` -> `packages/provider-pi/node_modules/...`).
    NodePath.resolve(
      moduleDir,
      "..",
      "..",
      "..",
      "..",
      "packages",
      "provider-pi",
      "node_modules",
      "@earendil-works",
      "pi-coding-agent",
      BUNDLED_PI_SUBPATH,
    ),
  ];
  for (const candidate of candidates) {
    if (NodeFS.existsSync(candidate)) {
      return candidate;
    }
  }
  return undefined;
}

export async function runBundledPiCli(args: ReadonlyArray<string>): Promise<void> {
  // Desktop spawns `__pi` with ELECTRON_RUN_AS_NODE=1; clear it so Pi's child tools never inherit it.
  delete process.env.ELECTRON_RUN_AS_NODE;
  const cliPath = resolveBundledPiCliPath();
  if (!cliPath) {
    throw new Error("Bundled Pi runtime is not available in this T3 Code installation.");
  }
  process.argv = [process.execPath, cliPath, ...args];
  await import(/* @vite-ignore */ NodeURL.pathToFileURL(cliPath).href);
}
