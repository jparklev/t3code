// Test Worker for handRecovery.test.ts: one agent object and the real Hand relay.
import { DurableObject } from "cloudflare:workers";
import type { DurableObjectNamespace, Request } from "@cloudflare/workers-types";
import { Contracts } from "nanocode-ts";
import { Sql } from "nanocode-ts/cloudflare";
import { runAgent, type Inference } from "./agent.ts";
import { attachHand, connectHands } from "./machine.ts";
import { HandRelay } from "./relay.ts";
export { HandRelay };

type Env = {
  HANDS: DurableObjectNamespace<HandRelay>;
  AGENT: DurableObjectNamespace<Agent>;
  LOADER: unknown;
};
type Call = { name: string; arguments: string } | { name: string; input: string };

export class Agent extends DurableObject<Env> {
  private readonly session = this.ctx.storage.kv.get<string>("session") ?? Contracts.sessionUuid();

  // One runner slice against a model that makes each call in turn, then answers DONE.
  async slice(calls: Call[], maxSliceMs: number) {
    const hands = await connectHands(this.env.HANDS, ["test"], {}, { session: this.session });
    this.ctx.storage.kv.put("session", this.session);
    const bodies: string[] = [];
    let yielded = false;
    const real = globalThis.fetch;
    globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
      const body =
        typeof init?.body === "string"
          ? init.body
          : new TextDecoder().decode(init?.body as ArrayBuffer);
      bodies.push(body);
      const made = calls.filter((_, i) => body.includes(`"call_${i}"`)).length;
      const call = calls[made];
      const item = !call
        ? {
            type: "message",
            id: "msg_1",
            role: "assistant",
            status: "completed",
            content: [{ type: "output_text", text: "DONE", annotations: [] }],
          }
        : {
            type: "input" in call ? "custom_tool_call" : "function_call",
            id: "fc_" + made,
            call_id: "call_" + made,
            status: "completed",
            ...call,
          };
      const events = [
        { type: "response.created", response: { id: "resp_" + made } },
        { type: "response.output_item.done", output_index: 0, item },
        {
          type: "response.completed",
          response: {
            id: "resp_" + made,
            status: "completed",
            output: [item],
            usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
          },
        },
      ];
      return new Response(events.map((e) => "data: " + JSON.stringify(e) + "\n\n").join(""), {
        headers: { "content-type": "text/event-stream" },
      });
    }) as typeof fetch;
    try {
      const inference = { key: "test", loader: this.env.LOADER } as Inference;
      const text = await runAgent({
        sql: Sql.create(this.ctx.storage as never),
        workspace: {
          read: async () => null,
          readBytes: async () => null,
          write: async () => {},
          writeBytes: async () => {},
          remove: async () => {},
          run: async () => ({ exit_code: 0, stdout: "", stderr: "", truncated: false }),
        } as unknown as Contracts.WorkspaceHost,
        session: this.session,
        requestId: "turn",
        prompt: "go",
        inference,
        selection: { instanceId: "codex", model: "gpt-5.4" } as never,
        progress: async () => {},
        hands,
        subagents: false,
        maxSliceMs,
        onYield: () => (yielded = true),
      });
      return { text, yielded, bodies };
    } finally {
      globalThis.fetch = real;
      await hands.remote.dispose?.();
    }
  }
}

export default {
  async fetch(request: Request, env: Env) {
    const url = new URL(request.url);
    if (url.pathname === "/machine") return attachHand(env.HANDS, "test", url.searchParams);
    if (url.pathname === "/retire")
      return Response.json(await env.HANDS.getByName("test").retire(0));
    if (url.pathname === "/drop")
      return Response.json(await env.HANDS.getByName("test").disconnectHand());
    if (url.pathname === "/status")
      return Response.json(await env.HANDS.getByName("test").status());
    const { calls, maxSliceMs } = (await request.json()) as { calls: Call[]; maxSliceMs: number };
    return Response.json(await env.AGENT.getByName(url.pathname).slice(calls, maxSliceMs));
  },
};
