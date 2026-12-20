import { DurableObject } from "cloudflare:workers";
import { RelayContainer as Relay } from "nanocode-ts/plans/cloudflare/container";

export { PlanVault } from "nanocode-ts/plans/cloudflare";

// The relay runs as PID 1. Give it an explicit handler for the idle shutdown signal,
// and keep it awake long enough for multi-minute Persistent reasoning steps.
export class RelayContainer extends Relay {
  override sleepAfter = "15m";
  override entrypoint = [
    "node",
    "-e",
    'process.once("SIGTERM", () => process.exit(0)); import("./main.js")',
  ];
}

// Historical Nanocode sessions retain their original SQLite objects without a public route.
export class ArchivedSession extends DurableObject {}
