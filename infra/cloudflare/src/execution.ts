import type { Contracts } from "nanocode-ts";
import type { Env } from "./worker.ts";

export function execution(env: Env, projectId: string) {
  const host = env.ENVIRONMENT.getByName("default");
  const tools: Contracts.HostTool[] = [
    {
      name: "execution_targets",
      effect: "idempotent",
      description:
        "List available execution targets with live status: attached Nanocode Hands on your machines (lab-1, com-0101), the lazy Cloudflare Linux container Hand ('cloudflare', wakes on first call with Node 24, uv/Python, Rust/Cargo, git, and persistent workspace/caches), and linked T3 environments for agent delegation.",
      parameters: { type: "object", properties: {}, additionalProperties: false },
    },
  ];
  return {
    tools,
    async call(name: string) {
      if (name === "execution_targets") return host.inventory(projectId);
      return { error: "Unknown project tool." };
    },
  };
}
