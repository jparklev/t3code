import type { Contracts } from "nanocode-ts";
import { LiveEvent, type Subagents, Tool } from "nanocode-ts/client";
import * as DateTime from "effect/DateTime";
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
  | ({ type: "command"; title?: string; exit?: number } & Output)
  | ({ type: "tool"; name: string; title: string } & Output)
  | { type: "subagent"; title: string; prompt: string; result?: string }
);
type TextRow = Extract<Row, { text: string }>;
type SubagentRow = Extract<Row, { type: "subagent" }>;

const limit = 16000;
const maxSingleRowBytes = 16 * 1024 * 1024;
const maxClippedTextChars = 4 * 1024 * 1024;
const encoder = new TextEncoder();
const defaultMaxBatchBytes = 2 * 1024 * 1024;

function boundRow(row: Row): [Row, number] {
  const size = encoder.encode(JSON.stringify(row)).length;
  if (size <= maxSingleRowBytes || !("text" in row)) return [row, size];
  const clipped: Row = { ...row, text: row.text.slice(-maxClippedTextChars) };
  return [clipped, encoder.encode(JSON.stringify(clipped)).length];
}

function handOf(args: unknown): string | undefined {
  if (!args || typeof args !== "object") return undefined;
  const hand = (args as { hand?: unknown }).hand;
  return typeof hand === "string" && hand.trim() && hand !== "local" ? hand.trim() : undefined;
}

function descOf(args: unknown): string | undefined {
  if (!args || typeof args !== "object") return undefined;
  const desc = (args as { description?: unknown }).description;
  return typeof desc === "string" && desc.trim() ? desc.trim() : undefined;
}

function toolRow(cell: Tool.Cell, args: unknown): Row {
  const { input } = Tool.clip(cell, { limit });
  const { output } = Tool.clip(cell, { limit, tail: true });
  const hand = handOf(args);
  const desc = descOf(args);
  const base = {
    id: cell.call_id,
    started: cell.started_at,
    // A yielded cell keeps working, and later calls report on it.
    status: cell.status === "yielded" ? ("completed" as const) : cell.status,
    ...(cell.status === "running" ? {} : { output }),
  };
  if (cell.name === "run") {
    const title = hand ? `${hand} · ${desc ?? "Command"}` : desc;
    return {
      ...base,
      type: "command",
      ...(title ? { title: title.slice(0, 200) } : {}),
      input: input || cell.title.slice(0, limit),
      ...(cell.exit_code === undefined ? {} : { exit: cell.exit_code }),
      ...(cell.exit_code ? { status: "failed" } : {}),
    };
  }
  const code = cell.name === "code" && cell.tool !== "wait";
  const rawTitle = code ? "" : cell.title.slice(0, 200);
  const title = !code && hand ? `${hand} · ${rawTitle || cell.tool}`.slice(0, 200) : rawTitle;
  return {
    ...base,
    type: "tool",
    // T3 has a JavaScript row for tools named js.
    name: code ? "js" : cell.tool,
    title,
    input: input || (JSON.stringify(args) ?? "").slice(0, limit),
  };
}

// Nanocode reuses sequence numbers and gets new message IDs when it recovers a turn.
// Positions within a model call and tool call IDs stay the same, so T3 updates the same rows.
export function timeline(
  requestId: string,
  send: (rows: Row[]) => Promise<void>,
  maxBatchBytes = defaultMaxBatchBytes,
) {
  const tools = new Map<unknown, { cell: Tool.Cell; args: unknown }>();
  const subagents = new Map<number, SubagentRow>();
  const messages = new Map<unknown, TextRow>();
  let current: TextRow | undefined;
  let call: unknown;
  let part = 0;
  let dirty = new Map<string, Row>();
  let writing: Promise<void> | undefined;
  let lastSent = 0;

  // Leading-edge flush: ship the first chunk at 0ms, then batch deltas every 150ms.
  const write = async () => {
    while (dirty.size) {
      const waitMs = Math.max(0, 150 - (DateTime.toEpochMillis(DateTime.nowUnsafe()) - lastSent));
      if (waitMs > 0) await Effect.runPromise(Effect.sleep(`${waitMs} millis`));
      const batch = dirty;
      dirty = new Map();
      lastSent = DateTime.toEpochMillis(DateTime.nowUnsafe());
      const entries = [...batch.entries()];
      let idx = 0;
      while (idx < entries.length) {
        const chunk: [string, Row][] = [];
        let bytes = 0;
        while (idx < entries.length) {
          const entry = entries[idx]!;
          const [bounded, size] = boundRow(entry[1]);
          if (chunk.length && bytes + size > maxBatchBytes) break;
          chunk.push([entry[0], bounded]);
          bytes += size;
          idx++;
        }
        try {
          await send(chunk.map(([, row]) => row));
        } catch {
          dirty = new Map([...chunk, ...entries.slice(idx), ...dirty]);
          return;
        }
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
    } else if (event?.type === "subagent") {
      const update = event.update as Subagents.Update;
      if (update.type === "added" && typeof update.agent?.id === "number") {
        const agentId = update.agent.id;
        const role = typeof update.agent.role === "string" ? update.agent.role.trim() : "";
        const task = typeof update.agent.task === "string" ? update.agent.task.trim() : "";
        const row: SubagentRow = {
          type: "subagent",
          id: "subagent:" + String(agentId),
          title: (role || `Subagent ${agentId}`).slice(0, 200),
          prompt: task.slice(0, limit),
          status: "running",
          started: at,
        };
        subagents.set(agentId, row);
        dirty.set(row.id, row);
      } else if (
        (update.type === "status" || update.type === "completion") &&
        typeof update.id === "number"
      ) {
        const row = subagents.get(update.id);
        if (!row) return;
        const st = (update.status ?? {}) as Record<string, unknown>;
        const state = typeof st.state === "string" ? st.state : "";
        const nextStatus: Row["status"] =
          state === "failed" || state === "error"
            ? "failed"
            : state === "cancelled" || state === "interrupted"
              ? "cancelled"
              : state === "completed" || state === "closed" || update.type === "completion"
                ? "completed"
                : "running";
        const resultText =
          typeof st.result === "string"
            ? st.result
            : typeof st.message === "string"
              ? st.message
              : typeof st.error === "string"
                ? st.error
                : undefined;
        const next: SubagentRow = {
          ...row,
          status: nextStatus,
          ...(resultText !== undefined ? { result: resultText.slice(0, limit) } : {}),
          ...(nextStatus === "running" ? {} : { ended: at }),
        };
        subagents.set(update.id, next);
        dirty.set(next.id, next);
      }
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
