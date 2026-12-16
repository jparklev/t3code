import type { Contracts } from "nanocode-ts";
import { LiveEvent, Tool } from "nanocode-ts/client";
import * as Effect from "effect/Effect";

type Output = { input: string; output?: string };
export type Row = {
  id: string;
  status: "running" | "completed" | "failed" | "cancelled";
  started: number;
  ended?: number;
} & (
  | { type: "reasoning"; text: string }
  | { type: "text"; text: string; phase?: "commentary" | "final_answer" }
  | ({ type: "command"; exit?: number } & Output)
  | ({ type: "tool"; name: string; title: string } & Output)
);
type TextRow = Extract<Row, { text: string }>;

const limit = 16000;

function toolRow(cell: Tool.Cell, args: unknown): Row {
  const { input } = Tool.clip(cell, { limit });
  const { output } = Tool.clip(cell, { limit, tail: true });
  const base = {
    id: cell.call_id,
    started: cell.started_at,
    // A yielded cell keeps working, and later calls report on it.
    status: cell.status === "yielded" ? ("completed" as const) : cell.status,
    ...(cell.status === "running" ? {} : { output }),
  };
  if (cell.tool === "exec_command")
    return {
      ...base,
      type: "command",
      input: input || cell.title.slice(0, limit),
      ...(cell.exit_code === undefined ? {} : { exit: cell.exit_code }),
      ...(cell.exit_code ? { status: "failed" } : {}),
    };
  const code = cell.name === "code" && cell.tool !== "wait";
  return {
    ...base,
    type: "tool",
    // T3 has a JavaScript row for tools named js.
    name: code ? "js" : cell.tool,
    title: code ? "" : cell.title.slice(0, 200),
    input: input || (JSON.stringify(args) ?? "").slice(0, limit),
  };
}

// Nanocode reuses sequence numbers and gets new message IDs when it recovers a turn.
// Positions within a model call and tool call IDs stay the same, so T3 updates the same rows.
export function timeline(requestId: string, send: (rows: Row[]) => Promise<void>) {
  const tools = new Map<unknown, { cell: Tool.Cell; args: unknown }>();
  const messages = new Map<unknown, TextRow>();
  let current: TextRow | undefined;
  let call: unknown;
  let part = 0;
  let dirty = new Map<string, Row>();
  let writing: Promise<void> | undefined;

  const write = async () => {
    while (dirty.size) {
      await Effect.runPromise(Effect.sleep("350 millis"));
      const batch = dirty;
      dirty = new Map();
      try {
        await send([...batch.values()]);
      } catch {
        dirty = new Map([...batch, ...dirty]);
        return;
      }
    }
  };
  const flush = () =>
    (writing ??= write().finally(() => {
      writing = undefined;
    }));
  const close = (at: number) => {
    if (current?.status === "running") {
      Object.assign(current, { status: "completed", ended: at });
      dirty.set(current.id, current);
    }
    current = undefined;
  };

  const push = (logged: Contracts.LoggedEvent) => {
    if (logged.request_id && logged.request_id !== requestId) return;
    const raw = (
      logged.event as { event?: { type: string; payload: Record<string, unknown> } } | null
    )?.event;
    const at = logged.created_at;
    if (raw?.type === "model.call.completed" || raw?.type === "model.attempt.failed") close(at);
    if (raw?.type === "model.attempt.failed") part = 0;
    const event = LiveEvent.fromLogged(logged);
    if (event?.type === "text" || event?.type === "reasoning") {
      const { model_call_index: index, phase } = raw!.payload;
      if (index !== call) {
        call = index;
        part = 0;
      }
      let row =
        event.type === "text"
          ? messages.get(event.item)
          : current?.type === "reasoning"
            ? current
            : undefined;
      if (typeof event.delta !== "string" || (!row && !event.delta)) return;
      if (!row) {
        close(at);
        const base = {
          id: event.type + ":" + String(index) + "." + part++,
          status: "running" as const,
          started: at,
          text: "",
        };
        if (event.type === "reasoning") row = { ...base, type: "reasoning" };
        else {
          row = {
            ...base,
            type: "text",
            ...(phase === "commentary" || phase === "final_answer" ? { phase } : {}),
          };
          messages.set(event.item, row);
        }
        current = row;
      }
      const offset = typeof event.offset === "number" ? event.offset : row.text.length;
      row.text = row.text.slice(0, offset) + event.delta;
      dirty.set(row.id, row);
      if (raw!.type === "assistant.message") close(at);
    } else if (event?.type === "tool_start") {
      close(at);
      // Each delegated child has its own T3 row.
      if (event.name === "delegate_task") return;
      const cell = Tool.describe(
        Tool.create({ callId: String(event.call_id), tool: String(event.name), startedAt: at }),
        { args: event.args },
      );
      tools.set(event.call_id, { cell, args: event.args });
      dirty.set(cell.call_id, toolRow(cell, event.args));
    } else if (event?.type === "tool_end") {
      const tool = tools.get(event.call_id);
      if (!tool) return;
      tools.delete(event.call_id);
      dirty.set(tool.cell.call_id, {
        ...toolRow(Tool.finish(tool.cell, { event }), tool.args),
        ended: at,
      });
    }
  };
  return {
    publish(events: Contracts.LoggedEvent[]) {
      for (const event of events) push(event);
      void flush();
    },
    flush,
  };
}
