import type { ModelSelection } from "@t3tools/contracts";
import type { Progress } from "./project.ts";
import { timeline } from "./timeline.ts";
import { reasoning } from "./models.ts";
import * as Effect from "effect/Effect";
import * as LoaderCells from "nanocode-ts/cloudflare/loader-cells";
import { AgentRuntime, HostCells, type Contracts } from "nanocode-ts";
import nanocode from "nanocode-ts/nanocode_wasm.wasm";

const anthropic = "https://api.anthropic.com/v1/messages";
const api = "https://api.openai.com/v1";

export type Inference =
  | {
      loader: LoaderCells.Env["LOADER"];
      connect: () => Promise<Response>;
    }
  | { key: string }
  | { opus: string; signal?: AbortSignal }
  | { port: number; token: string };

// Ask for public reasoning summaries, as T3's Codex adapter does. Nanocode reports raw reasoning
// text as a summary, so drop it before it reaches the runtime.
export function summarize(socket: Contracts.MessageSocket): Contracts.MessageSocket {
  return {
    close: socket.close.bind(socket),
    addEventListener(type, listener) {
      socket.addEventListener(type, (event) => {
        if (type !== "message" || typeof event.data !== "string") return listener(event);
        if (!event.data.includes('"response.reasoning_')) return listener(event);
        const frame = JSON.parse(event.data);
        if (frame.type.startsWith("response.reasoning_text.")) return;
        if (frame.type !== "response.reasoning_summary_part.added" || !frame.summary_index)
          return listener(event);
        // Nanocode joins summary parts without a break.
        const delta = { ...frame, type: "response.reasoning_summary_text.delta", delta: "\n\n" };
        listener({ data: JSON.stringify(delta) });
      });
    },
    send(message) {
      if (typeof message === "string") {
        const frame = JSON.parse(message);
        if (frame.type === "response.create") {
          frame.parallel_tool_calls = false;
          if (frame.reasoning) frame.reasoning.summary = "auto";
          message = JSON.stringify(frame);
        }
      }
      socket.send(message);
    },
  };
}

function transport(auth: Inference): Contracts.RuntimeOptions {
  if ("opus" in auth)
    return {
      dispatch(request, signal) {
        if (request.endpoint !== anthropic) throw new Error("Unexpected model endpoint");
        const headers = new Headers(request.headers);
        headers.set("x-api-key", auth.opus);
        // oxlint-disable-next-line effecttsgo/global-fetch -- Nanocode reads the streaming Messages response.
        return fetch(anthropic, {
          method: "POST",
          headers,
          body: request.body as NonNullable<RequestInit["body"]>,
          signal: auth.signal ? AbortSignal.any([auth.signal, signal]) : signal,
          redirect: "manual",
        });
      },
    };
  if ("key" in auth)
    return {
      dispatch(request, signal) {
        if (request.endpoint !== api + "/responses")
          throw new Error("Unexpected inference endpoint");
        // oxlint-disable-next-line effecttsgo/global-fetch -- The SDK consumes a native streaming Response.
        return fetch(request.endpoint, {
          method: "POST",
          headers: {
            authorization: "Bearer " + auth.key,
            "content-type": "application/json",
            accept: "text/event-stream",
          },
          body: request.body as NonNullable<RequestInit["body"]>,
          signal,
          redirect: "manual",
        });
      },
    };
  return {
    async dispatch() {
      throw new Error("Codex requires the model socket.");
    },
    socket: {
      async admit() {},
      async open(_, signal) {
        const response = (await ("connect" in auth
          ? auth.connect()
          : // oxlint-disable-next-line effecttsgo/global-fetch -- Workers exposes the upgraded socket on the native Response.
            fetch("http://127.0.0.1:" + auth.port, {
              headers: { upgrade: "websocket", authorization: "Bearer " + auth.token },
              signal,
              redirect: "manual",
            }))) as Response & { webSocket?: Contracts.MessageSocket & { accept(): void } };
        const socket = response.webSocket;
        if (!socket) throw new Error("Codex relay rejected the connection");
        socket.accept();
        return {
          status: response.status,
          headers: response.headers,
          socket: summarize(socket),
          text: () => response.text(),
        };
      },
    },
  };
}

export async function runAgent(input: {
  sql: Contracts.SqlHost;
  workspace: Contracts.WorkspaceHost;
  session: string;
  requestId: string;
  prompt: string;
  inference: Inference;
  selection: ModelSelection;
  progress: (update: Progress) => Promise<void>;
  delegation?: { tool: Contracts.HostTool; host: NonNullable<Contracts.RuntimeOptions["tools"]> };
}) {
  const claude = "opus" in input.inference;
  const subscription = !claude && !("key" in input.inference);
  const cells =
    "loader" in input.inference
      ? HostCells.create({
          evaluate: LoaderCells.create({ loader: input.inference.loader }),
          workspace: { host: input.workspace, root: "/workspace" },
          async fetch() {
            throw new Error("Network access is disabled for code cells.");
          },
        })
      : undefined;
  const { publish, flush } = timeline(input.requestId, (rows) =>
    input.progress({
      type: "rows",
      // Only the socket drops raw reasoning.
      rows: subscription ? rows : rows.filter((row) => row.type !== "reasoning"),
    }),
  );
  const runtime = await AgentRuntime.instantiate(nanocode, input.sql, {
    live: publish,
    published: publish,
  });
  try {
    await runtime.open(
      {
        provider: claude ? "claude" : "codex",
        model: input.selection.model,
        // The WASM catalog includes ultra and persistent ahead of the SDK declarations.
        thinking: reasoning(input.selection) as Contracts.Thinking,
        subscription,
        endpoint: claude ? anthropic : subscription ? "https://chatgpt.com/backend-api/codex" : api,
        session_id: input.session,
        scope: input.session,
        workspace: "/workspace",
        workspace_tools: "all",
        codex_orchestration: cells ? "code_mode" : "direct",
        ...(claude
          ? {
              claude_orchestration: "direct" as const,
              // Only a root turn can delegate.
              instructions: input.delegation
                ? "You are Claude Opus 5.5, a coding agent in a T3 project on Cloudflare. Use the provided filesystem and shell tools in /workspace. Shell commands and Git are virtual."
                : "You are Claude Opus 5.5, a coding agent in a private Nanocode workspace on Cloudflare. Work only on the T3 task. Use the provided filesystem and shell tools in /workspace. Do not delegate, commit or publish. T3 returns a proposal for human review.",
              code_mode: false,
              hands: false,
            }
          : {}),
        host_cells: !!cells,
        subagents: false,
        ...(input.delegation ? { tools: [input.delegation.tool] } : {}),
        web_search: false,
      },
      {
        workspace: input.workspace,
        ...(input.delegation ? { tools: input.delegation.host } : {}),
        ...(cells ? { cells } : {}),
        ...transport(input.inference),
      },
    );
    await input.progress({ type: "ready" });
    const submitted = await runtime.submit(input.session, {
      request_id: input.requestId,
      prompt: input.prompt,
      metadata: {},
    });
    if (submitted.submitted !== "accepted" && submitted.submitted !== "existing")
      throw new Error("Nanocode rejected the turn");
    while (
      (await runtime.pending(input.session)).some((t) => t.report.request_id === input.requestId)
    ) {
      const result = await runtime.drive(input.requestId);
      if (result.retry || result.busy || result.idle) return null;
      if (result.waiting) await Effect.runPromise(Effect.sleep("500 millis"));
    }
    const report = (await runtime.turn(input.session, input.requestId))?.report;
    const ok = report?.ok;
    if (
      report?.status !== "completed" ||
      !ok ||
      typeof ok !== "object" ||
      !("message" in ok) ||
      typeof ok.message !== "string"
    )
      throw new Error("Missing Nanocode reply");
    return ok.message;
  } finally {
    await runtime.dispose();
    await flush();
  }
}
