import * as NodeBuffer from "node:buffer";
import type { ModelSelection } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import type { Progress } from "./project.ts";
import { queueCells } from "./loader.ts";
import { timeline } from "./timeline.ts";
import { claudeMaxTokens, modelName, reasoning } from "./models.ts";
import type { AttachedHands } from "./machine.ts";
import * as Effect from "effect/Effect";
import * as LoaderCells from "nanocode-ts/cloudflare/loader-cells";
import { AgentRuntime, Contracts, HostCells } from "nanocode-ts";
import nanocode from "nanocode-ts/nanocode_wasm.wasm";

const anthropic = "https://api.anthropic.com/v1/messages";
const api = "https://api.openai.com/v1";
const codexApi = "https://chatgpt.com/backend-api/codex/";
const geminiApi = "https://generativelanguage.googleapis.com";
const antigravityApi = "https://daily-cloudcode-pa.googleapis.com";
const MAX_CELL_YIELD_MS = 180_000;
const EXEC_PRAGMA = "// @exec:";

export function sliceCellYieldBudget(maxSliceMs: number | undefined, elapsedMs: number): number {
  if (!maxSliceMs) return MAX_CELL_YIELD_MS;
  const floor = Math.min(15_000, Math.max(100, Math.floor(maxSliceMs / 2)));
  const reserve = Math.min(30_000, Math.floor(maxSliceMs / 4));
  const remaining = maxSliceMs - Math.max(0, elapsedMs);
  return Math.min(MAX_CELL_YIELD_MS, Math.max(floor, remaining - reserve));
}

function capYieldMs(value: unknown, cap: number): number | undefined {
  if (typeof value !== "number") return undefined;
  return !Number.isFinite(value) || value > cap ? cap : value;
}

function capExecPragma(source: string, cap: number): string {
  if (!source.startsWith(EXEC_PRAGMA)) return source;
  const end = source.indexOf("\n");
  const line = end < 0 ? source : source.slice(0, end);
  try {
    const parsed = JSON.parse(line.slice(EXEC_PRAGMA.length)) as Record<string, unknown>;
    const capped = capYieldMs(parsed.yield_time_ms, cap);
    if (capped === undefined || capped === parsed.yield_time_ms) return source;
    return `${EXEC_PRAGMA} ${JSON.stringify({ ...parsed, yield_time_ms: capped })}${end < 0 ? "" : source.slice(end)}`;
  } catch {
    return source;
  }
}

export function boundCellYield(cells: HostCells.Cells, capMs: () => number): HostCells.Cells {
  return {
    cancel: (id) => cells.cancel(id),
    execute(request, id) {
      if (request.op !== "host_cell_exec" && request.op !== "host_cell_wait") {
        return cells.execute(request, id);
      }
      const cap = Math.max(100, capMs());
      const yieldMs = capYieldMs(request.yield_ms, cap);
      const source =
        request.op === "host_cell_exec" && typeof request.source === "string"
          ? capExecPragma(request.source, cap)
          : request.source;
      return cells.execute(
        {
          ...request,
          ...(yieldMs === undefined ? {} : { yield_ms: yieldMs }),
          ...(source === request.source ? {} : { source }),
        },
        id,
      );
    },
  };
}

export type PlanDispatch = (
  request: {
    endpoint: string;
    headers: [string, string][];
    body: Uint8Array | ReadableStream<Uint8Array>;
  },
  signal: AbortSignal,
) => Promise<Response>;

export type Inference =
  | {
      loader: LoaderCells.Env["LOADER"];
      connect: (headers: [string, string][]) => Promise<Response>;
      dispatch?: PlanDispatch;
    }
  | { key: string }
  | { opus: string; signal?: AbortSignal; loader?: LoaderCells.Env["LOADER"] }
  | { claudePlan: PlanDispatch; signal?: AbortSignal; loader?: LoaderCells.Env["LOADER"] }
  | { neon: string; signal?: AbortSignal; loader?: LoaderCells.Env["LOADER"] }
  | { neonPlan: PlanDispatch; signal?: AbortSignal; loader?: LoaderCells.Env["LOADER"] }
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

function combineSignal(a: AbortSignal | undefined, b: AbortSignal): AbortSignal {
  return a ? AbortSignal.any([a, b]) : b;
}

function transport(
  auth: Inference,
  stop?: AbortSignal,
  onNote?: (note: string) => void,
): Contracts.RuntimeOptions {
  if ("claudePlan" in auth || "neonPlan" in auth) {
    const [prefix, dispatch] =
      "claudePlan" in auth ? [anthropic, auth.claudePlan] : [antigravityApi, auth.neonPlan];
    const outer =
      auth.signal && stop ? AbortSignal.any([auth.signal, stop]) : (auth.signal ?? stop);
    return {
      dispatch(request, signal) {
        const merged = combineSignal(outer, signal);
        merged.throwIfAborted();
        if (!request.endpoint.startsWith(prefix)) throw new Error("Unexpected model endpoint");
        return dispatch(
          {
            endpoint: request.endpoint,
            headers: request.headers,
            body: request.body,
          },
          merged,
        );
      },
    };
  }
  if ("neon" in auth) {
    const outer =
      auth.signal && stop ? AbortSignal.any([auth.signal, stop]) : (auth.signal ?? stop);
    return {
      dispatch(request, signal) {
        const merged = combineSignal(outer, signal);
        merged.throwIfAborted();
        if (!request.endpoint.startsWith(geminiApi)) throw new Error("Unexpected model endpoint");
        const headers = new Headers(request.headers);
        headers.set("x-goog-api-key", auth.neon);
        // oxlint-disable-next-line effecttsgo/global-fetch -- Nanocode reads the streaming Gemini response.
        return fetch(request.endpoint, {
          method: "POST",
          headers,
          body: request.body as NonNullable<RequestInit["body"]>,
          signal: merged,
          redirect: "manual",
        });
      },
    };
  }
  if ("opus" in auth) {
    const outer =
      auth.signal && stop ? AbortSignal.any([auth.signal, stop]) : (auth.signal ?? stop);
    return {
      dispatch(request, signal) {
        const merged = combineSignal(outer, signal);
        merged.throwIfAborted();
        if (request.endpoint !== anthropic) throw new Error("Unexpected model endpoint");
        const headers = new Headers(request.headers);
        headers.set("x-api-key", auth.opus);
        // oxlint-disable-next-line effecttsgo/global-fetch -- Nanocode reads the streaming Messages response.
        return fetch(anthropic, {
          method: "POST",
          headers,
          body: request.body as NonNullable<RequestInit["body"]>,
          signal: merged,
          redirect: "manual",
        });
      },
    };
  }
  if ("key" in auth)
    return {
      dispatch(request, signal) {
        const merged = combineSignal(stop, signal);
        merged.throwIfAborted();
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
          signal: merged,
          redirect: "manual",
        });
      },
    };
  return {
    dispatch(request, signal) {
      const merged = combineSignal(stop, signal);
      merged.throwIfAborted();
      if ("dispatch" in auth && auth.dispatch) {
        if (!request.endpoint.startsWith(codexApi)) throw new Error("Unexpected model endpoint");
        return auth.dispatch(
          {
            endpoint: request.endpoint,
            headers: request.headers,
            body: request.body,
          },
          merged,
        );
      }
      throw new Error("Codex requires the model socket.");
    },
    socket: {
      async admit() {},
      async open(request, signal) {
        const merged = combineSignal(stop, signal);
        merged.throwIfAborted();
        const response = (await ("connect" in auth
          ? auth.connect(request.headers)
          : // oxlint-disable-next-line effecttsgo/global-fetch -- Workers exposes the upgraded socket on the native Response.
            fetch("http://127.0.0.1:" + auth.port, {
              headers: [
                ...request.headers,
                ["upgrade", "websocket"],
                ["authorization", "Bearer " + auth.token],
              ],
              signal: merged,
              redirect: "manual",
            }))) as Response & { webSocket?: Contracts.MessageSocket & { accept(): void } };
        const socket = response.webSocket;
        if (!socket)
          throw new Error(`Codex relay rejected the connection (HTTP ${response.status})`);
        socket.accept();
        socket.addEventListener("close", (event: unknown) => {
          const e = event as { code?: number; reason?: string };
          onNote?.(
            `codex socket closed (${e.code ?? "?"}${e.reason ? ": " + e.reason.slice(0, 120) : ""})`,
          );
        });
        socket.addEventListener("error", () => onNote?.("codex socket error"));
        socket.addEventListener("message", (event: unknown) => {
          const data = (event as { data?: unknown }).data;
          if (typeof data !== "string") return;
          if (!data.includes('"error"') && !data.includes('"response.failed"')) return;
          try {
            const frame = JSON.parse(data) as {
              type?: string;
              error?: { message?: string; code?: string };
              response?: { error?: { message?: string; code?: string } };
            };
            const err = frame.error ?? frame.response?.error;
            if (err?.message || err?.code) {
              onNote?.(
                `codex ${frame.type ?? "error"}: ${[err.code, err.message].filter(Boolean).join(" ").slice(0, 200)}`,
              );
            }
          } catch {}
        });
        const onAbort = () => {
          try {
            socket.close(1000, "interrupted");
          } catch {}
        };
        merged.addEventListener("abort", onAbort, { once: true });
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

type ToolHost = NonNullable<Contracts.RuntimeOptions["tools"]>;

// Calls inside a Code Mode cell all carry the cell's call ID, so two plans would share one Board
// batch. Identify a plan by its content, which also lets a later cell collect its results.
// Run plans in order, as the project allows one at a time.
function cellDelegation(host: ToolHost) {
  let last: Promise<unknown> = Promise.resolve();
  return {
    host: {
      call(name, input, signal, context) {
        if (name !== "delegate_task") return host.call(name, input, signal, context);
        const result = last.then(async () => {
          const bytes = new TextEncoder().encode(JSON.stringify(input));
          const digest = await crypto.subtle.digest("SHA-256", bytes);
          const call_id = "plan-" + NodeBuffer.Buffer.from(digest).toString("hex");
          return host.call(name, input, signal, { ...context, call_id });
        });
        last = result.catch(() => {});
        return result;
      },
    } satisfies ToolHost,
    settled: () => last,
  };
}

const terminalTag = Symbol.for("t3.terminalTurnError");
function terminalTurnError(message: string) {
  return Object.assign(new Error(message), { [terminalTag]: true as const });
}
export function isTerminalTurnError(error: unknown): error is Error {
  if (error instanceof Contracts.HostFailureError && error.permanent) return true;
  return error instanceof Error && terminalTag in error;
}

export type TurnControl = {
  cancelled: boolean;
  steers: { id: string; text: string }[];
};

export async function runAgent(input: {
  sql: Contracts.SqlHost;
  workspace: Contracts.WorkspaceHost;
  session: string;
  requestId: string;
  prompt: string;
  images?: readonly string[];
  inference: Inference;
  selection: ModelSelection;
  progress: (update: Progress) => Promise<void>;
  delegation?: { tools: Contracts.HostTool[]; host: ToolHost };
  projectInstructions?: string | undefined;
  hands?: AttachedHands | undefined;
  pollControl?: () => Promise<TurnControl>;
  ackSteer?: ((id: string) => Promise<void>) | undefined;
  signal?: AbortSignal | undefined;
  onRetry?: ((reason: string) => void) | undefined;
  onProgress?: ((marks: string[]) => void) | undefined;
  onYield?: (() => void) | undefined;
  maxSliceMs?: number | undefined;
  workspaceTools?: Contracts.WorkspaceTools | undefined;
  subagents?: boolean | undefined;
}) {
  const claude = "opus" in input.inference || "claudePlan" in input.inference;
  const neon = "neon" in input.inference || "neonPlan" in input.inference;
  const subscription =
    "claudePlan" in input.inference ||
    "neonPlan" in input.inference ||
    (!claude && !neon && !("key" in input.inference));
  const loader = "loader" in input.inference ? input.inference.loader : undefined;
  const orchestration = loader && !neon ? "code_mode" : "direct";
  const sliceStart = DateTime.toEpochMillis(DateTime.nowUnsafe());
  const stop = new AbortController();
  const cells = loader
    ? boundCellYield(
        HostCells.create({
          evaluate: LoaderCells.create({ loader: queueCells(loader, () => stop.signal.aborted) }),
          workspace: { host: input.workspace, root: "/workspace" },
          async fetch() {
            throw new Error("Network access is disabled for code cells.");
          },
        }),
        () =>
          sliceCellYieldBudget(
            input.maxSliceMs,
            DateTime.toEpochMillis(DateTime.nowUnsafe()) - sliceStart,
          ),
      )
    : undefined;
  const queue = cells && input.delegation && cellDelegation(input.delegation.host);
  const { publish, flush } = timeline(input.requestId, (rows) =>
    input.progress({
      type: "rows",
      // Only the socket drops raw reasoning.
      rows: subscription ? rows : rows.filter((row) => row.type !== "reasoning"),
    }),
  );
  let cancelled = false;
  let yielded = false;
  let handReplaced = Boolean(input.hands?.runtimeReplaced?.());
  let replacedTimer: ReturnType<typeof setTimeout> | undefined;
  const unsubHandReplaced = input.hands?.onRuntimeReplaced?.(() => {
    handReplaced = true;
    // A root waiting on subagents reaches no boundary while their calls to this Hand all fail.
    if (input.maxSliceMs && input.onYield)
      // oxlint-disable-next-line effecttsgo/global-timers -- Bound how long a slice keeps a dead Hand.
      replacedTimer ??= setTimeout(triggerYield, input.maxSliceMs / 20);
  });
  const onExternalAbort = () => {
    cancelled = true;
    stop.abort();
  };
  if (input.signal) {
    if (input.signal.aborted) {
      cancelled = true;
      stop.abort();
    } else {
      input.signal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }
  let lastNote = "";
  const note = (text: string) => {
    if (text) lastNote = text;
  };
  const pendingMarks: string[] = [];
  const sentMarks = new Set<string>();
  const appliedSteerIds = new Set<string>();
  const readySteerIds = new Set<string>();
  const flushProgress = () => {
    if (!input.onProgress || !pendingMarks.length) return;
    const batch = pendingMarks.splice(0, pendingMarks.length);
    input.onProgress(batch);
  };
  let steerFlush: Promise<void> = Promise.resolve();
  const flushCommittedSteers = () => {
    if (!input.ackSteer || !readySteerIds.size) return steerFlush;
    const ids = [...readySteerIds];
    readySteerIds.clear();
    steerFlush = steerFlush.then(async () => {
      for (const id of ids) await input.ackSteer!(id).catch(() => {});
    });
    return steerFlush;
  };
  const triggerYield = () => {
    if (yielded || cancelled || stop.signal.aborted) return;
    // Freeze journal writes and UI timeline before aborting in-flight calls so
    // cooperative slice handoffs never persist abort errors as turn or subagent failures.
    yielded = true;
    flushProgress();
    void flushCommittedSteers();
    // Leave the Hands without cancelling: the next slice collects what is still running.
    void input.hands?.remote.dispose?.();
    stop.abort();
  };
  const onLive = (events: Contracts.LoggedEvent[]) => {
    if (yielded) return;
    publish(events);
  };
  const onPublished = (events: Contracts.LoggedEvent[]) => {
    if (yielded) return;
    publish(events);
    let hitSafeBoundary = false;
    let completedTurn = false;
    for (const logged of events) {
      if (logged.request_id && logged.request_id !== input.requestId) continue;
      const raw = (
        logged.event as { event?: { type?: string; payload?: Record<string, unknown> } } | null
      )?.event;
      const type = raw?.type;
      const payload = raw?.payload;
      if (type === "run.steered") {
        const steerId = typeof payload?.message_id === "string" ? payload.message_id : "";
        if (steerId) appliedSteerIds.add(steerId);
        continue;
      }
      if (
        type === "model.attempt.failed" ||
        type === "model.call.failed" ||
        type === "run.failed"
      ) {
        const msg =
          typeof payload?.error === "string"
            ? payload.error
            : typeof payload?.message === "string"
              ? payload.message
              : "";
        if (msg) note(`${type}: ${msg.slice(0, 200)}`);
        continue;
      }
      // Allowlist only genuinely completed durable work whose identity survives runtime replacement.
      let mark = "";
      if (type === "tool.result" && typeof payload?.call_id === "string" && payload.call_id) {
        mark = "tool:" + payload.call_id;
        hitSafeBoundary = true;
        if (
          typeof payload.output === "string" &&
          payload.output.includes("reconnected as a new runtime")
        ) {
          handReplaced = true;
        }
      } else if (type === "model.call.completed" && payload?.status === "completed") {
        for (const steerId of appliedSteerIds) readySteerIds.add(steerId);
        appliedSteerIds.clear();
        const respId = typeof payload.response_id === "string" ? payload.response_id : "";
        const fallback =
          typeof payload.turn_id === "string" && typeof payload.call_index === "number"
            ? `${payload.turn_id}:${payload.call_index}`
            : "";
        if (respId || fallback) {
          mark = "resp:" + (respId || fallback);
          if (Number(payload.tool_calls ?? 0) > 0) hitSafeBoundary = true;
        }
      } else if (type === "assistant.message") {
        const itemId = typeof payload?.item_id === "string" ? payload.item_id : "";
        if (itemId) mark = "msg:" + itemId;
      } else if (type === "run.completed" && payload?.status === "completed") {
        for (const steerId of appliedSteerIds) readySteerIds.add(steerId);
        appliedSteerIds.clear();
        mark = "done:" + input.requestId;
        completedTurn = true;
      }
      if (mark && !sentMarks.has(mark)) {
        sentMarks.add(mark);
        pendingMarks.push(mark);
      }
    }
    if (
      hitSafeBoundary &&
      !completedTurn &&
      ((handReplaced && Boolean(input.onYield)) ||
        (input.maxSliceMs &&
          DateTime.toEpochMillis(DateTime.nowUnsafe()) - sliceStart >= input.maxSliceMs))
    ) {
      triggerYield();
    }
  };
  // Flush staged progress marks and steer acks only after Nanocode's durable log write commits.
  const trackedSql: Contracts.SqlHost = {
    ...input.sql,
    transaction(kind, operation, statements, access) {
      if (yielded && access !== "read") throw new Error("runner yielded");
      const res = input.sql.transaction(kind, operation, statements, access);
      const isLogWrite = kind === "log" && access !== "read" && access !== "schema";
      if (res instanceof Promise) {
        return res.then(async (rows) => {
          if (isLogWrite) {
            flushProgress();
            await flushCommittedSteers();
          }
          return rows;
        });
      }
      if (isLogWrite) {
        flushProgress();
        void flushCommittedSteers();
      }
      return res;
    },
  };
  const runtime = await AgentRuntime.instantiate(nanocode, trackedSql, {
    live: onLive,
    published: onPublished,
  });
  let controlTimer: ReturnType<typeof setInterval> | undefined;
  let yieldTimer: ReturnType<typeof setTimeout> | undefined;
  let syncingControl = false;
  const pendingSteers: { id: string; text: string }[] = [];
  const seenSteerIds = new Set<string>();
  const syncControl = async () => {
    if (!input.pollControl || stop.signal.aborted || syncingControl) return;
    syncingControl = true;
    try {
      const ctrl = await input.pollControl().catch(() => null);
      if (ctrl?.cancelled) {
        cancelled = true;
        stop.abort();
        await runtime.cancel(input.session, input.requestId, {}).catch(() => {});
        return;
      }
      if (ctrl?.steers.length) {
        for (const s of ctrl.steers) {
          if (!seenSteerIds.has(s.id)) {
            seenSteerIds.add(s.id);
            pendingSteers.push(s);
          }
        }
      }
      while (pendingSteers.length && !stop.signal.aborted) {
        const next = pendingSteers[0]!;
        if (await runtime.steered(next.id, next.text).catch(() => false)) {
          pendingSteers.shift();
          await input.ackSteer?.(next.id).catch(() => {});
          continue;
        }
        const applied = await runtime.steer(next.id, next.text, input.requestId).catch(() => false);
        if (!applied) break;
        pendingSteers.shift();
      }
    } finally {
      syncingControl = false;
    }
  };
  try {
    const thinking = reasoning(input.selection) as Contracts.Thinking;
    const provider = neon ? "antigravity" : claude ? "claude" : "codex";
    const endpoint = neon
      ? subscription
        ? antigravityApi
        : geminiApi
      : claude
        ? anthropic + (subscription ? "?beta=true" : "")
        : subscription
          ? "https://chatgpt.com/backend-api/codex"
          : api;
    const attachedHands = input.hands?.attached.length ? input.hands : undefined;
    const subagents = input.subagents ?? (!neon && !("signal" in input.inference) && !input.signal);
    const maxTokens = claude ? claudeMaxTokens(input.selection.model) : undefined;
    await runtime.open(
      {
        provider,
        model: input.selection.model,
        // The WASM catalog includes ultra and persistent ahead of the SDK declarations.
        thinking,
        subscription,
        endpoint,
        ...(maxTokens ? { max_tokens: maxTokens } : {}),
        ...(neon && subscription ? { google: { auth: "antigravity" as const } } : {}),
        session_id: input.session,
        scope: input.session,
        workspace: "/workspace",
        workspace_tools: input.workspaceTools ?? "all",
        ...(input.projectInstructions && !neon
          ? {
              environment: {
                cwd: "/workspace",
                project_instructions: input.projectInstructions,
              },
            }
          : {}),
        ...(!neon ? { codex_orchestration: orchestration } : {}),
        ...(!claude && !neon
          ? {
              hand_tools: {
                codex: { include: ["apply_patch", "exec_command", "view_image"] },
              },
            }
          : {}),
        ...(claude
          ? {
              claude_orchestration: orchestration,
              // Code Mode routes only these Claude tools to Hands; without this, Hands also offer Codex's exec_command.
              hand_tools: {
                claude: { include: ["Bash", "Edit", "Read", "TaskOutput", "TaskStop", "Write"] },
              },
              // Metered API keys need explicit T3 instructions; Claude plans keep the native harness prompt.
              ...("opus" in input.inference
                ? {
                    instructions: !("signal" in input.inference)
                      ? `You are ${modelName(input.selection)}, a coding agent in a T3 project on Cloudflare. Use the provided filesystem and shell tools in /workspace. Shell commands and Git are virtual.` +
                        (queue
                          ? " Await every delegate_task call before its cell ends. If one reports an unknown outcome, call it again with the same input to collect its results. The same input never starts new tasks in this turn."
                          : "")
                      : `You are ${modelName(input.selection)}, a coding agent in a private Nanocode workspace on Cloudflare. Work only on the T3 task. Use the provided filesystem and shell tools in /workspace. Do not delegate, commit or publish. T3 returns a proposal for human review.`,
                  }
                : {}),
              code_mode: !!cells,
              // Cap cell yields well under COOP_SLICE_MS so long waits return before a slice ends.
              ...(cells ? { cell_yield_ms: MAX_CELL_YIELD_MS } : {}),
            }
          : {}),
        hands: !!attachedHands,
        ...(attachedHands ? { attached_hands: attachedHands.attached } : {}),
        host_cells: !!cells,
        subagents,
        ...(subagents ? { subagent_facts: "resume" as const } : {}),
        ...(input.delegation ? { tools: input.delegation.tools } : {}),
      },
      {
        workspace: input.workspace,
        ...(attachedHands ? { remote: attachedHands.remote } : {}),
        ...(input.delegation ? { tools: queue?.host ?? input.delegation.host } : {}),
        ...(cells ? { cells } : {}),
        ...transport(input.inference, stop.signal, note),
      },
    );
    if (thinking) await runtime.setThinking(thinking);
    void input.progress({ type: "ready" }).catch(() => {});
    const submitted = await runtime.submit(input.session, {
      request_id: input.requestId,
      prompt:
        neon && input.projectInstructions
          ? `${input.projectInstructions}\n\n---\n\n${input.prompt}`
          : input.prompt,
      ...(input.images?.length ? { images: [...input.images] } : {}),
      metadata: {},
    });
    if (submitted.submitted !== "accepted" && submitted.submitted !== "existing")
      throw terminalTurnError("Nanocode rejected the turn.");
    // If a prior runner died after Nanocode committed completion but before saveCompletedReply,
    // recover the completed reply directly from the journal instead of driving into runtime idle.
    if (submitted.turn?.report?.status === "completed") {
      const existingOk = submitted.turn.report.ok;
      if (
        existingOk &&
        typeof existingOk === "object" &&
        "message" in existingOk &&
        typeof existingOk.message === "string"
      ) {
        return existingOk.message;
      }
      let recovered: string | null = null;
      let cursor = 0;
      for (;;) {
        const page = await runtime.page(input.session, cursor, 200, input.requestId);
        for (const logged of page.events) {
          const ev = logged.event as {
            type?: string;
            report?: { ok?: { message?: unknown } };
            event?: { type?: string; payload?: { text?: unknown } };
          } | null;
          if (ev?.event?.type === "assistant.message" && typeof ev.event.payload?.text === "string")
            recovered = ev.event.payload.text;
          else if (ev?.type === "result" && typeof ev.report?.ok?.message === "string")
            recovered = ev.report.ok.message;
        }
        if (!page.has_more) break;
        cursor = page.next_cursor;
      }
      if (recovered !== null) return recovered;
    }
    if (input.pollControl) {
      await syncControl();
      if (stop.signal.aborted) return null;
      // oxlint-disable-next-line effecttsgo/global-timers -- Poll DO stop/steer control channel while driving a turn.
      controlTimer = setInterval(() => void syncControl(), 750);
    }
    if (input.maxSliceMs) {
      // Fallback slice ceiling with enough grace for an in-flight persistent model call to finish.
      const hardMs = input.maxSliceMs + Math.min(input.maxSliceMs, 4 * 60_000);
      // oxlint-disable-next-line effecttsgo/global-timers -- Bound runner slice before DO invocation ceiling.
      yieldTimer = setTimeout(triggerYield, hardMs);
    }
    let cleanedStale = false;
    let finishedReport: { status?: string; ok?: unknown; error?: unknown } | undefined;
    for (let first = true; !stop.signal.aborted; first = false) {
      if (!first) {
        if (
          (handReplaced && Boolean(input.onYield)) ||
          (input.maxSliceMs &&
            DateTime.toEpochMillis(DateTime.nowUnsafe()) - sliceStart >= input.maxSliceMs)
        ) {
          triggerYield();
          input.onYield?.();
          return null;
        }
        if (
          !(await runtime.pending(input.session)).some(
            (t) => t.report.request_id === input.requestId,
          )
        )
          break;
        await syncControl();
        if (stop.signal.aborted) {
          if (yielded && !cancelled) input.onYield?.();
          return null;
        }
      }
      let result: Awaited<ReturnType<typeof runtime.drive>>;
      try {
        result = await runtime.drive(input.requestId);
      } catch (err) {
        if (cancelled) return null;
        if (yielded) {
          input.onYield?.();
          return null;
        }
        const msg = err instanceof Error ? err.message : String(err ?? "");
        if (/durability store operation was not committed|agent runtime is closed/i.test(msg)) {
          input.onRetry?.(lastNote || "runtime retry");
          return null;
        }
        throw err;
      }
      if (cancelled) return null;
      if (result.finished?.report.request_id === input.requestId) {
        finishedReport = result.finished.report;
        yielded = false;
        break;
      }
      if (stop.signal.aborted) {
        if (yielded) input.onYield?.();
        return null;
      }
      if (result.retry) {
        input.onRetry?.(lastNote || "runtime retry");
        return null;
      }
      if (result.idle) {
        input.onRetry?.(lastNote || "runtime idle");
        return null;
      }
      if (result.busy) {
        if (cleanedStale) {
          input.onRetry?.(lastNote || "runtime busy");
          return null;
        }
        cleanedStale = true;
        for (const stale of await runtime.pending(input.session)) {
          if (stale.report.request_id !== input.requestId) {
            await runtime.cancel(input.session, stale.report.request_id, {}).catch(() => {});
          }
        }
        continue;
      }
      if (result.finished?.report.request_id === input.requestId) {
        finishedReport = result.finished.report;
        break;
      }
      if (result.waiting) await Effect.runPromise(Effect.sleep("500 millis"));
    }
    if (cancelled) return null;
    if (yielded && !finishedReport) {
      input.onYield?.();
      return null;
    }
    const report = finishedReport ?? (await runtime.turn(input.session, input.requestId))?.report;
    const ok = report?.ok;
    if (
      report?.status !== "completed" ||
      !ok ||
      typeof ok !== "object" ||
      !("message" in ok) ||
      typeof ok.message !== "string"
    ) {
      const err =
        report && "error" in report && typeof report.error === "string" && report.error
          ? `: ${report.error.slice(0, 240)}`
          : "";
      throw terminalTurnError(`Nanocode could not complete the turn${err}.`);
    }
    flushProgress();
    return ok.message;
  } finally {
    clearInterval(controlTimer);
    clearTimeout(yieldTimer);
    clearTimeout(replacedTimer);
    unsubHandReplaced?.();
    input.signal?.removeEventListener("abort", onExternalAbort);
    await runtime.dispose().catch(() => {});
    // A cell can outlive the turn. The project must not finish while its children run.
    if (!cancelled) {
      await steerFlush;
      await queue?.settled();
      await flush();
    }
  }
}
