import type { Contracts } from "nanocode-ts";
import { nativeCommand, validTimeout } from "../cloud-test/commands.ts";
import type { Env } from "./worker.ts";
import { withOverlay } from "./checkout.ts";
import type { Update } from "./fork.ts";
import type { Edit } from "./proposal.ts";
import { nativeTests } from "./machine.ts";

export function execution(
  env: Env,
  projectId: string,
  revision: string | null,
  updates: () => Promise<Update[]>,
  prerequisites: Edit[][] = [],
) {
  const host = env.ENVIRONMENT.getByName("default");
  const inventory = async () => host.execution(projectId);
  const run = async (command: string, target?: string, timeoutSeconds?: number) => {
    if (!nativeCommand(command)) throw new Error("Use a standalone project task or test command.");
    if (!target || !timeoutSeconds) {
      const defaults = await inventory();
      target ??= defaults.target;
      timeoutSeconds ??= defaults.timeoutSeconds;
    }
    const job = { projectId, revision, command, target, timeoutSeconds };
    return withOverlay(env.REVISIONS, await updates(), prerequisites, async (overlay) =>
      host.nativeTest(overlay ? { ...job, overlay } : job),
    );
  };
  const tools: Contracts.HostTool[] = [
    {
      name: "execution_targets",
      effect: "idempotent",
      description:
        "Discover live native test machines, Cloudflare container availability and project defaults. Use the current Durable Object's virtual shell for ordinary file, search, Git and scripting work. Use run_project for native dependencies. Agent destinations are listed separately by delegate_task and t3_thread_launch.",
      parameters: { type: "object", properties: {}, additionalProperties: false },
    },
    {
      name: "run_project",
      effect: "idempotent",
      description:
        "Run an isolated offline job on this revision plus current edits. Only output returns. Use auto for an available machine then a fresh Cloudflare container, cloudflare to start a container directly, or a specific name from execution_targets. A named target never falls back. Commands: t3 run NAME from [tool.t3.python] in pyproject.toml, python -m pytest, node --test, cargo test. Use 30–900 seconds. Prefer the project defaults unless the work needs a particular target or duration. Parallelize independent jobs when useful.",
      parameters: {
        type: "object",
        properties: {
          command: { type: "string" },
          target: { type: "string" },
          timeoutSeconds: { type: "integer", minimum: 30, maximum: 900 },
        },
        required: ["command", "target", "timeoutSeconds"],
        additionalProperties: false,
      },
    },
  ];
  return {
    tools,
    workspace: (workspace: Contracts.WorkspaceHost) => nativeTests(workspace, run),
    async call(name: string, input: unknown) {
      if (name === "execution_targets") return inventory();
      if (name !== "run_project") return { error: "Unknown project tool." };
      const { command, target, timeoutSeconds } = (input ?? {}) as Record<string, unknown>;
      if (
        typeof command !== "string" ||
        !nativeCommand(command) ||
        typeof target !== "string" ||
        !/^(?:[\w.-]{1,64})$/.test(target) ||
        typeof timeoutSeconds !== "number" ||
        !validTimeout(timeoutSeconds)
      )
        return { error: "Expected a project command, target and 30–900 second timeout." };
      try {
        const result = await run(command, target, timeoutSeconds);
        return "output" in result
          ? { target: result.target, ...result.output }
          : {
              error:
                "Target " + target + " is " + result.unavailable + ". Refresh execution_targets.",
            };
      } catch (error) {
        return { error: error instanceof Error ? error.message : "Execution unavailable." };
      }
    },
  };
}
