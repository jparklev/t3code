import type { PlanDispatch } from "./agent.ts";

export const account = "owner";

export async function planRequest(
  provider: "antigravity" | "claude" | "codex",
  request: Parameters<PlanDispatch>[0],
  signal: AbortSignal,
) {
  return new Request("https://egress.internal/model", {
    method: "POST",
    headers: {
      "x-nanocode-model": JSON.stringify({
        provider,
        authority: { account_id: account },
        endpoint: request.endpoint,
        headers: request.headers,
        subscription: true,
      }),
    },
    // Long conversations arrive as a stream.
    body: await new Response(request.body as NonNullable<RequestInit["body"]>).arrayBuffer(),
    signal,
  });
}
