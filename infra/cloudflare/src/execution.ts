import type { Contracts } from "nanocode-ts";
import { nativeCommand, validTimeout } from "../cloud-test/commands.ts";
import type { Env } from "./worker.ts";
import { prepare, withOverlay } from "./checkout.ts";
import type { Update } from "./fork.ts";

import { nativeTests } from "./machine.ts";

export function execution(
  env: Env,
  projectId: string,
  revision: string | null,
  updates: () => Promise<Pick<Update, "path" | "after" | "mode">[]>,
) {
  const host = env.ENVIRONMENT.getByName("default");
  const run = async (command: string, target?: string, timeoutSeconds?: number) => {
    if (!nativeCommand(command)) throw new Error("Use a standalone project task or test command.");
    if (!target || !timeoutSeconds) {
      const defaults = await host.execution(projectId);
      target ??= defaults.target;
      timeoutSeconds ??= defaults.timeoutSeconds;
    }
    const job = { projectId, revision, command, target, timeoutSeconds };
    return withOverlay(env.REVISIONS, await updates(), async (overlay) => {
      const full = overlay ? { ...job, overlay } : job;
      const result = await host.nativeTest(full);
      return command === "t3 prepare" ? prepare(env.REVISIONS, full, result) : result;
    });
  };
  const tools: Contracts.HostTool[] = [
    {
      name: "execution_targets",
      effect: "idempotent",
      description:
        "List where this project's work can go, with live status, access and capabilities, plus the default run_project target and timeout. The workspace is this project's Durable Object: use your own virtual shell there for ordinary file, search, Git and scripting work. Pass a container or machine id to run_project for native dependencies. Pass an agent id to delegate_task or t3_thread_launch, if you have those tools, never to run_project. One computer can be both a machine and an agent. These are separate grants. An online machine can still lack the image a command needs. Then use auto or cloudflare.",
      parameters: { type: "object", properties: {}, additionalProperties: false },
    },
    {
      name: "run_project",
      effect: "idempotent",
      description:
        "Run an isolated offline job on this revision plus current edits. Only output returns. Use auto for an available machine then a fresh Cloudflare container, cloudflare to start a container directly, or a machine id from execution_targets. A named target never falls back. Run t3 prepare once per uv.lock to cache hash-verified public PyPI wheels for later offline jobs on any supported target. Other commands: t3 run NAME from [tool.t3.python] in pyproject.toml, python -m pytest, node --test, cargo test. Use 30–900 seconds. Prefer the project defaults unless the work needs a particular target or duration. Parallelize independent jobs when useful.",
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
      if (name === "execution_targets") return host.inventory(projectId);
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
