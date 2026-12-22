import type { Contracts } from "nanocode-ts";
import { environmentOf } from "./environment.ts";
import type { Env } from "./worker.ts";

export function execution(env: Env, projectId: string) {
  const host = environmentOf(env);
  const tools: Contracts.HostTool[] = [
    {
      name: "execution_targets",
      effect: "idempotent",
      description:
        "List execution targets with live status. Machines (Hands) show their CPU (an Apple chip also has a GPU for Metal and MLX), installed tools, notes (signed-in browsers, apps and data already there; kept in ~/.config/t3-machine.md on that machine), cores, 1-minute load, free memory and disk, and what other threads have claimed with machine_claim. Also the lazy Cloudflare Linux container Hand ('cloudflare', wakes on first call with Node 24, uv/Python, Rust/Cargo, git, and persistent workspace/caches). Before deleting files on a machine that you didn't create, check its claims.",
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
