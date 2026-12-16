import type { Contracts } from "nanocode-ts";
import { validCommand, validTimeout } from "../cloud-test/commands.ts";
import type { Env } from "./worker.ts";
import { withOverlay } from "./checkout.ts";
import type { Update } from "./fork.ts";
import type { NativeResult } from "./machine.ts";

export function execution(
  env: Env,
  projectId: string,
  revision: string | null,
  updates: () => Promise<Pick<Update, "path" | "after" | "mode">[]>,
) {
  const host = env.ENVIRONMENT.getByName("default");
  const run = async (command: string, timeoutSeconds?: number) => {
    if (!validCommand(command)) throw new Error("Command must be a non-empty shell string.");
    if (!timeoutSeconds) {
      const defaults = await host.execution(projectId);
      timeoutSeconds = defaults.timeoutSeconds;
    }
    const job = { projectId, revision, command, target: "cloudflare", timeoutSeconds };
    return withOverlay<NativeResult>(
      env.REVISIONS,
      await updates(),
      (overlay) => host.nativeTest(overlay ? { ...job, overlay } : job) as Promise<NativeResult>,
    );
  };
  const tools: Contracts.HostTool[] = [
    {
      name: "execution_targets",
      effect: "idempotent",
      description:
        "List available execution targets with live status: attached Nanocode Hands (direct execution on your machines), the ephemeral Cloudflare Linux container (fallback with Node, uv/Python, Rust, git, and normal package-install egress), and linked T3 environments for agent delegation.",
      parameters: { type: "object", properties: {}, additionalProperties: false },
    },
    {
      name: "run_project",
      effect: "idempotent",
      description:
        "Run any shell command inside a fresh ephemeral Cloudflare Linux container (Node 24, uv/Python, Rust/Cargo, git, normal package-install egress) on this revision plus current edits. Use attached Nanocode Hands directly in Code Mode when your own machine is online; use run_project as an isolated fallback when Hands are offline.",
      parameters: {
        type: "object",
        properties: {
          command: { type: "string" },
          timeoutSeconds: { type: "integer", minimum: 10, maximum: 900 },
        },
        required: ["command"],
        additionalProperties: false,
      },
    },
  ];
  return {
    tools,
    async call(name: string, input: unknown) {
      if (name === "execution_targets") return host.inventory(projectId);
      if (name !== "run_project") return { error: "Unknown project tool." };
      const { command, timeoutSeconds } = (input ?? {}) as Record<string, unknown>;
      if (
        typeof command !== "string" ||
        !validCommand(command) ||
        (timeoutSeconds !== undefined &&
          (typeof timeoutSeconds !== "number" || !validTimeout(timeoutSeconds)))
      )
        return { error: "Expected a shell command and an optional 10–900 second timeout." };
      try {
        const result = await run(command, timeoutSeconds as number | undefined);
        return "output" in result
          ? { target: result.target, ...result.output }
          : { error: `Cloudflare container is ${result.unavailable}.` };
      } catch (error) {
        return { error: error instanceof Error ? error.message : "Execution unavailable." };
      }
    },
  };
}
