import * as Effect from "effect/Effect";
import { AgentRuntime, type Contracts } from "nanocode-ts";
import codex from "nanocode-ts/nanocode_wasm_codex.wasm";

const api = "https://api.openai.com/v1";
export const model = "gpt-6-luna";
export type Inference = { key: string } | { port: number; token: string };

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
        // oxlint-disable-next-line effecttsgo/global-fetch -- Workers exposes the upgraded socket on the native Response.
        const response = (await fetch("http://127.0.0.1:" + auth.port, {
          headers: { upgrade: "websocket", authorization: "Bearer " + auth.token },
          signal,
          redirect: "manual",
        })) as Response & { webSocket?: Contracts.MessageSocket & { accept(): void } };
        const socket = response.webSocket;
        if (!socket) throw new Error("Codex relay rejected the connection");
        socket.accept();
        return {
          status: response.status,
          headers: response.headers,
          socket,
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
}) {
  const subscription = "port" in input.inference;
  const runtime = await AgentRuntime.instantiate(codex, input.sql, {});
  try {
    await runtime.open(
      {
        provider: "codex",
        model,
        subscription,
        endpoint: subscription ? "https://chatgpt.com/backend-api/codex" : api,
        session_id: input.session,
        scope: input.session,
        workspace: "/workspace",
        workspace_tools: "all",
        codex_orchestration: "direct",
        subagents: false,
        web_search: false,
      },
      { workspace: input.workspace, ...transport(input.inference) },
    );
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
      if (result.retry || result.busy || result.idle) throw new Error("Nanocode interrupted");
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
  }
}
