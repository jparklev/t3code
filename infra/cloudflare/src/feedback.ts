import type { DurableObjectStorage } from "@cloudflare/workers-types";
import * as DateTime from "effect/DateTime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import type { Contracts } from "nanocode-ts";

export type FeedbackKind = "bug" | "kink" | "improvement";

export type FeedbackReport = {
  id: string;
  title: string;
  intent: string;
  details: string;
  workaround: string | null;
  kind: FeedbackKind;
  host: string;
  provider: string;
  model: string;
  project: string;
  thread_id: string;
  created_at: string;
};

const PREFIX = "feedback:";
const MAX_PENDING = 200;

export const feedbackTool: Contracts.HostTool = {
  name: "submit_feedback",
  effect: "external",
  description:
    "Report a bug, rough edge, slow path, workaround, or concrete improvement for the T3 Cloudflare / Nanocode setup—even when your task succeeds. Set kind to 'improvement', 'kink', or 'bug'. Reports sync into the private Fleet Feedback hub for triage and fixing. Never include secrets.",
  parameters: {
    type: "object",
    properties: {
      title: {
        type: "string",
        description: "One-line summary of the issue or improvement (max 200 chars).",
      },
      intent: { type: "string", description: "What you were trying to do (max 1000 chars)." },
      details: {
        type: "string",
        description:
          "Exact error, timing, rough edge, or concrete improvement proposal (max 8000 chars).",
      },
      workaround: {
        type: ["string", "null"],
        description: "What got you past it, if anything (max 4000 chars).",
      },
      kind: {
        type: "string",
        enum: ["bug", "kink", "improvement"],
        description:
          "Classification: 'bug' (broken), 'kink' (rough edge/workaround), or 'improvement' (better design/speed/ergonomics).",
      },
    },
    required: ["title", "intent", "details"],
    additionalProperties: false,
  },
};

export function parseFeedbackInput(input: unknown): {
  title: string;
  intent: string;
  details: string;
  workaround: string | null;
  kind: FeedbackKind;
} {
  const raw = (input ?? {}) as Record<string, unknown>;
  const title = typeof raw.title === "string" ? raw.title.trim().slice(0, 200) : "";
  const intent = typeof raw.intent === "string" ? raw.intent.trim().slice(0, 1000) : "";
  const details = typeof raw.details === "string" ? raw.details.trim().slice(0, 8000) : "";
  if (!title || !intent || !details) throw new Error("title, intent, and details are required.");
  const workaround =
    typeof raw.workaround === "string" && raw.workaround.trim()
      ? raw.workaround.trim().slice(0, 4000)
      : null;
  const kind: FeedbackKind =
    raw.kind === "bug" || raw.kind === "kink" || raw.kind === "improvement" ? raw.kind : "kink";
  return { title, intent, details, workaround, kind };
}

export class FeedbackStore {
  private readonly storage: DurableObjectStorage;

  constructor(storage: DurableObjectStorage) {
    this.storage = storage;
  }

  submit(report: Omit<FeedbackReport, "id" | "created_at">): FeedbackReport {
    const now = DateTime.nowUnsafe();
    const created_at = DateTime.formatIso(now);
    const id = `${DateTime.toEpochMillis(now)}-${SecureRandom.uuidV4Unsafe().slice(0, 8)}`;
    const full: FeedbackReport = { id, created_at, ...report };
    const existing = Array.from(this.storage.kv.list<FeedbackReport>({ prefix: PREFIX }));
    if (existing.length >= MAX_PENDING) {
      const oldest = existing[0]?.[0];
      if (oldest) this.storage.kv.delete(oldest);
    }
    this.storage.kv.put(PREFIX + id, full);
    return full;
  }

  list(): FeedbackReport[] {
    return Array.from(this.storage.kv.list<FeedbackReport>({ prefix: PREFIX }), ([, v]) => v);
  }

  ack(ids: readonly string[]): number {
    let removed = 0;
    for (const id of ids) {
      if (typeof id === "string" && id && this.storage.kv.delete(PREFIX + id)) removed++;
    }
    return removed;
  }
}
