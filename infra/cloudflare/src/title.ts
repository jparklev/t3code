import type { Contracts } from "nanocode-ts";
import { inference } from "./project.ts";
import type { Env } from "./worker.ts";

const TITLE_MODEL = "gpt-6-luna";
const TITLE_INSTRUCTIONS =
  "Write a short, specific 3-6 word title for this thread based on the user's message. Plain text only, no quotes, no markdown, no trailing period.";
const TITLE_TIMEOUT_MS = 15_000;

export function shouldGenerateTitle(
  title: string,
  firstMessage: string,
  renamed?: boolean,
): boolean {
  if (renamed === true) return false;
  const trimmed = title.trim();
  if (!trimmed || trimmed === "New thread") return true;
  const prefix = trimmed.replace(/(?:\.\.\.|…)$/, "").trim();
  if (!prefix) return true;
  const normalizedMsg = firstMessage.replace(/\s+/g, " ").trim().toLowerCase();
  const normalizedPrefix = prefix.replace(/\s+/g, " ").trim().toLowerCase();
  return normalizedMsg.startsWith(normalizedPrefix);
}

export function cleanGeneratedTitle(raw: string): string | null {
  const firstLine =
    raw
      .split(/\r?\n/)
      .map((line) => line.trim())
      .find(Boolean) ?? "";
  const cleaned = firstLine
    .replace(/^["'`*#\-\s]+|["'`*\s]+$/g, "")
    .replace(/\.+$/, "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 80);
  return cleaned || null;
}

function readSocketTitle(socket: Contracts.MessageSocket, message: string): Promise<string | null> {
  return new Promise((resolve) => {
    let settled = false;
    let deltaText = "";
    let doneText = "";
    const finish = (text: string | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        socket.close(1000, "done");
      } catch {}
      resolve(text ? cleanGeneratedTitle(text) : null);
    };
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound background thread title generation.
    const timer = setTimeout(() => finish(deltaText || doneText || null), TITLE_TIMEOUT_MS);
    socket.addEventListener("message", (event) => {
      if (typeof event.data !== "string") return;
      let frame: {
        type?: string;
        delta?: string;
        item?: { type?: string; content?: { type?: string; text?: string }[] };
      };
      try {
        frame = JSON.parse(event.data);
      } catch {
        return;
      }
      if (frame.type === "response.output_text.delta" && typeof frame.delta === "string") {
        deltaText += frame.delta;
      } else if (frame.type === "response.output_item.done" && frame.item?.type === "message") {
        const text = (frame.item.content ?? [])
          .filter((part) => part.type === "output_text" && typeof part.text === "string")
          .map((part) => part.text!)
          .join("");
        if (text) doneText = text;
      } else if (frame.type === "response.completed") {
        finish(deltaText || doneText || null);
      } else if (frame.type === "response.failed" || frame.type === "error") {
        finish(null);
      }
    });
    socket.addEventListener("close", () => finish(deltaText || doneText || null));
    socket.addEventListener("error", () => finish(null));
    try {
      socket.send(
        JSON.stringify({
          type: "response.create",
          model: TITLE_MODEL,
          instructions: TITLE_INSTRUCTIONS,
          store: false,
          tools: [],
          reasoning: { effort: "low" },
          input: [
            {
              type: "message",
              role: "user",
              content: [{ type: "input_text", text: message.slice(0, 2000) }],
            },
          ],
        }),
      );
    } catch {
      finish(null);
    }
  });
}

export async function generateThreadTitle(env: Env, message: string): Promise<string | null> {
  const auth = inference(env).codex;
  if (!auth) return null;
  if ("key" in auth) {
    try {
      // oxlint-disable-next-line effecttsgo/global-fetch -- Direct OpenAI Responses API fallback for titles.
      const res = await fetch("https://api.openai.com/v1/responses", {
        method: "POST",
        headers: {
          authorization: "Bearer " + auth.key,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          model: TITLE_MODEL,
          instructions: TITLE_INSTRUCTIONS,
          store: false,
          reasoning: { effort: "low" },
          input: message.slice(0, 2000),
        }),
        signal: AbortSignal.timeout(TITLE_TIMEOUT_MS),
      });
      if (!res.ok) return null;
      const body = (await res.json()) as {
        output_text?: string;
        output?: { type?: string; content?: { type?: string; text?: string }[] }[];
      };
      const text =
        body.output_text ??
        (body.output ?? [])
          .flatMap((item) => item.content ?? [])
          .map((part) => part.text ?? "")
          .join("");
      return cleanGeneratedTitle(text);
    } catch {
      return null;
    }
  }
  if (!("connect" in auth || "port" in auth)) return null;
  try {
    const response = (await ("connect" in auth
      ? auth.connect([["OpenAI-Beta", "responses_websockets=2026-02-06"]])
      : // oxlint-disable-next-line effecttsgo/global-fetch -- Workers exposes the upgraded socket on the native Response.
        fetch("http://127.0.0.1:" + auth.port, {
          headers: { upgrade: "websocket", authorization: "Bearer " + auth.token },
          redirect: "manual",
        }))) as Response & { webSocket?: Contracts.MessageSocket & { accept(): void } };
    const socket = response.webSocket;
    if (!socket) return null;
    socket.accept();
    return await readSocketTitle(socket, message);
  } catch {
    return null;
  }
}
