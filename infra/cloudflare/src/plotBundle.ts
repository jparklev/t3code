// oxlint-disable-next-line effecttsgo/node-builtin-import -- Node-only fallback for Worker text module.
import * as NodeFSP from "node:fs/promises";

let cached: string | undefined;

export async function getPlotScripts(): Promise<string> {
  cached ??= await NodeFSP.readFile(new URL("../plot-bundle.txt", import.meta.url), "utf8");
  return cached;
}
