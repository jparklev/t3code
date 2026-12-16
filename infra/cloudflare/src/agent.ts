import type { ModelSelection } from "@t3tools/contracts";
import type { Progress } from "./project.ts";
import { LiveEvent } from "nanocode-ts/client";
import { reasoning } from "./models.ts";
import * as Effect from "effect/Effect";
import * as LoaderCells from "nanocode-ts/cloudflare/loader-cells";
import { AgentRuntime, HostCells, type Contracts } from "nanocode-ts";
import codex from "nanocode-ts/nanocode_wasm_codex.wasm";

const api = "https://api.openai.com/v1";

export type Inference =
  | {
      loader: LoaderCells.Env["LOADER"];
      connect: () => Promise<Response>;
    }
  | { key: string }
  | { port: number; token: string };

function transport(auth: Inference): Contracts.RuntimeOptions {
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
          socket:
            "connect" in auth
              ? {
                  addEventListener: socket.addEventListener.bind(socket),
                  close: socket.close.bind(socket),
                  send(message) {
                    if (typeof message === "string") {
                      const frame = JSON.parse(message);
                      if (frame.type === "response.create") {
                        frame.parallel_tool_calls = false;
                        message = JSON.stringify(frame);
                      }
                    }
                    socket.send(message);
                  },
                }
              : socket,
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
  const subscription = !("key" in input.inference);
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
  let writing: Promise<void> | undefined;
  let item: unknown;
  let text = "";
  // Send the tail of each burst even when the next event is a long-running tool.
  const flush = async () => {
    let sent: string;
    do {
      await Effect.runPromise(Effect.sleep("350 millis"));
      sent = text;
      if (sent) await input.progress({ type: "text", text: sent });
    } while (sent !== text);
  };
  const publish = (events: Contracts.LoggedEvent[]) => {
    for (const event of events) {
      if (event.request_id && event.request_id !== input.requestId) continue;
      const update = LiveEvent.fromLogged(event);
      if (update?.type !== "text" || typeof update.delta !== "string") continue;
      if (item !== update.item) {
        item = update.item;
        text = "";
      }
      const offset = typeof update.offset === "number" ? update.offset : text.length;
      text = text.slice(0, offset) + update.delta;
      if (!text || writing) continue;
      writing = flush()
        .catch(() => undefined)
        .finally(() => {
          writing = undefined;
        });
    }
  };
  const runtime = await AgentRuntime.instantiate(codex, input.sql, {
    live: publish,
    published: publish,
  });
  try {
    await runtime.open(
      {
        provider: "codex",
        model: input.selection.model,
        // The WASM catalog includes ultra and persistent ahead of the SDK declarations.
        thinking: reasoning(input.selection) as Contracts.Thinking,
        subscription,
        endpoint: subscription ? "https://chatgpt.com/backend-api/codex" : api,
        session_id: input.session,
        scope: input.session,
        workspace: "/workspace",
        workspace_tools: "all",
        codex_orchestration: cells ? "code_mode" : "direct",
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
    await writing;
  }
}
