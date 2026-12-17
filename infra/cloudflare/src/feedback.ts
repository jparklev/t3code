import type { DurableObjectStorage } from "@cloudflare/workers-types";
import * as DateTime from "effect/DateTime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { Board, type Contracts } from "nanocode-ts";

export type FeedbackKind = "bug" | "kink" | "improvement";

export type BoardTaskSummary = {
  id: string;
  scope: string;
  title: string;
  stage: string;
  kind?: string;
  host?: string;
  details?: string;
  outcome?: string;
  replies: { by: string; body: string }[];
  createdAt?: string;
};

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
const BOARD_SCOPE = "fleet-feedback";
const CLAIM_LEASE_MS = 60 * 60 * 1000;
const CLOSED_STAGES = new Set(["done", "failed", "cancelled"]);
const isOpenStage = (stage: string) => !CLOSED_STAGES.has(stage);

export const feedbackTool: Contracts.HostTool = {
  name: "submit_feedback",
  effect: "external",
  description:
    "Report a bug, rough edge, slow path, workaround, or concrete improvement for the T3 Cloudflare / Nanocode setup—even when your task succeeds. Set kind to 'improvement', 'kink', or 'bug'. Reports post to the Cloudflare fleet-feedback Board for triage and fixing. Never include secrets.",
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

export const fleetBoardTool: Contracts.HostTool = {
  name: "fleet_board",
  effect: "external",
  description:
    "Manage the Cloudflare Nanocode fleet-feedback Board: list open/all items, claim with a lease, add a reply note, release a claim back to open, finish ('done' or 'failed'), or cancel.",
  parameters: {
    type: "object",
    required: ["action"],
    additionalProperties: false,
    properties: {
      action: { type: "string", enum: ["list", "claim", "release", "reply", "finish", "cancel"] },
      status: {
        type: "string",
        enum: ["open", "done", "all"],
        description: "For list (default 'open').",
      },
      id: {
        type: "string",
        description: "Board task id (for claim, release, reply, finish, cancel).",
      },
      claim: {
        type: "string",
        description:
          "Token from the claim response's `claim` field. Omit it to use the item's current claim: all runs share one Board actor, so claims guard against double work, not ownership.",
      },
      body: { type: "string", description: "Reply text (for reply)." },
      outcome: {
        type: "string",
        enum: ["done", "failed"],
        description: "For finish (default 'done').",
      },
      summary: { type: "string", description: "Outcome summary, release note, or cancel reason." },
    },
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

function parseReport(spec: string): Partial<FeedbackReport> | null {
  try {
    const parsed = JSON.parse(spec) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Partial<FeedbackReport>)
      : null;
  } catch {
    return null;
  }
}

function formatOutcome(outcome: Board.Outcome | undefined): string | undefined {
  if (!outcome) return undefined;
  return "done" in outcome ? outcome.done : outcome.failed;
}

function toSummary(task: Board.Task): BoardTaskSummary {
  const report = parseReport(task.spec);
  const title = (report?.title || task.spec).trim().slice(0, 200);
  const kind = report?.kind ?? task.labels.kind;
  const host = report?.host ?? task.labels.host;
  const parts = [
    report?.intent ? `Intent: ${report.intent}` : "",
    report?.details ?? (!report ? task.spec : ""),
    report?.workaround ? `Workaround: ${report.workaround}` : "",
  ].filter(Boolean);
  const details = parts.join("\n\n").slice(0, 4000) || undefined;
  const outcome = formatOutcome(task.outcome);
  const createdAt = report?.created_at;
  return {
    id: task.id,
    scope: BOARD_SCOPE,
    title,
    stage: task.stage,
    ...(kind ? { kind } : {}),
    ...(host ? { host } : {}),
    ...(details ? { details } : {}),
    ...(outcome ? { outcome } : {}),
    replies: task.replies.map((r) => ({ by: r.by, body: r.body })),
    ...(createdAt ? { createdAt } : {}),
  };
}

export class FeedbackStore {
  private readonly storage: DurableObjectStorage;
  private readonly openBoardFn: () => Promise<Board.Board>;
  private boardPromise: Promise<Board.Board> | undefined;

  constructor(storage: DurableObjectStorage, openBoard: () => Promise<Board.Board>) {
    this.storage = storage;
    this.openBoardFn = openBoard;
  }

  private async board(): Promise<Board.Board> {
    if (!this.boardPromise) {
      this.boardPromise = this.openBoardFn()
        .then(async (b) => {
          // Backfill any pre-existing KV reports onto the Board once (idempotent via key).
          for (const report of this.list()) {
            await b
              .post(
                {
                  id: report.id,
                  spec: JSON.stringify(report),
                  labels: {
                    kind: report.kind,
                    host: report.host,
                    project: report.project,
                    status: "triage",
                  },
                },
                { key: report.id },
              )
              .catch(() => {});
          }
          return b;
        })
        .catch((error) => {
          this.boardPromise = undefined;
          throw error;
        });
    }
    return this.boardPromise;
  }

  async submit(report: Omit<FeedbackReport, "id" | "created_at">): Promise<FeedbackReport> {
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
    const b = await this.board();
    await b.post(
      {
        id,
        spec: JSON.stringify(full),
        labels: { kind: full.kind, host: full.host, project: full.project, status: "triage" },
      },
      { key: id },
    );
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

  async readyCount(): Promise<number> {
    const b = await this.board();
    return (await b.ready()).length;
  }

  async summary(limit = 50): Promise<BoardTaskSummary[]> {
    const b = await this.board();
    const all = await b.tasks();
    return all
      .toSorted((x, y) => {
        const xOpen = isOpenStage(x.stage) ? 0 : 1;
        const yOpen = isOpenStage(y.stage) ? 0 : 1;
        if (xOpen !== yOpen) return xOpen - yOpen;
        return y.id.localeCompare(x.id);
      })
      .slice(0, limit)
      .map(toSummary);
  }

  async boardAction(rawInput: unknown): Promise<unknown> {
    const input = (rawInput ?? {}) as Record<string, unknown>;
    const action = typeof input.action === "string" ? input.action : "";
    const id = typeof input.id === "string" ? input.id.trim() : "";
    const b = await this.board();

    if (action === "list") {
      const status =
        input.status === "done" || input.status === "all" || input.status === "open"
          ? input.status
          : "open";
      const tasks = (await b.tasks())
        .filter((t) =>
          status === "all"
            ? true
            : status === "open"
              ? isOpenStage(t.stage)
              : !isOpenStage(t.stage),
        )
        .toSorted((x, y) => y.id.localeCompare(x.id))
        .slice(0, 50)
        .map((t) => ({ ...toSummary(t), ...(t.claim ? { claim: t.claim } : {}) }));
      return { ok: true, count: tasks.length, tasks };
    }

    if (!id) return { error: "id is required." };

    if (action === "claim") {
      const claimed = await b.claim(id, { leaseMs: CLAIM_LEASE_MS });
      return claimed.ok
        ? { ok: true, id, claim: claimed.claim, untilMs: claimed.untilMs }
        : { error: `Could not claim ${id}: ${claimed.rejection.kind}` };
    }

    if (action === "release") {
      let claim = typeof input.claim === "string" && input.claim.trim() ? input.claim.trim() : "";
      if (!claim) claim = (await b.task(id))?.claim ?? "";
      if (!claim) return { error: `Item ${id} is not claimed.` };
      const note =
        typeof input.summary === "string" && input.summary.trim()
          ? input.summary.trim().slice(0, 1000)
          : undefined;
      const res = await b.release(id, claim, note);
      return res.ok
        ? { ok: true, id, released: true }
        : { error: `Release failed: ${res.rejection.kind}` };
    }

    if (action === "reply") {
      const body = typeof input.body === "string" ? input.body.trim().slice(0, 4000) : "";
      if (!body) return { error: "body is required." };
      const res = await b.reply(id, body);
      return res.ok ? { ok: true, id } : { error: `Reply failed: ${res.rejection.kind}` };
    }

    if (action === "finish") {
      const summary =
        typeof input.summary === "string" && input.summary.trim()
          ? input.summary.trim().slice(0, 4000)
          : "Resolved.";
      let claim = typeof input.claim === "string" && input.claim.trim() ? input.claim.trim() : "";
      if (!claim) {
        const existing = await b.task(id);
        if (existing?.claim) claim = existing.claim;
        else {
          const auto = await b.claim(id, { leaseMs: CLAIM_LEASE_MS });
          if (!auto.ok) return { error: `Could not claim ${id}: ${auto.rejection.kind}` };
          claim = auto.claim;
        }
      }
      const outcome: Board.Outcome =
        input.outcome === "failed" ? { failed: summary } : { done: summary };
      const res = await b.finish(id, claim, outcome);
      if (!res.ok) return { error: `Finish failed: ${res.rejection.kind}` };
      this.ack([id]);
      return { ok: true, id, outcome: input.outcome === "failed" ? "failed" : "done" };
    }

    if (action === "cancel") {
      const reason =
        typeof input.summary === "string" && input.summary.trim()
          ? input.summary.trim().slice(0, 1000)
          : "Cancelled.";
      const res = await b.cancel(id, reason);
      if (!res.ok) return { error: `Cancel failed: ${res.rejection.kind}` };
      this.ack([id]);
      return { ok: true, id, cancelled: true };
    }

    return { error: "Unknown action. Use list, claim, release, reply, finish, or cancel." };
  }
}
