import * as DateTime from "effect/DateTime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { Board, type Contracts } from "nanocode-ts";
import { cloud } from "./targets.ts";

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

const BOARD_SCOPE = "fleet-feedback";
const CLAIM_LEASE_MS = 60 * 60 * 1000;
const CLOSED_STAGES = new Set(["done", "failed", "cancelled"]);
const isOpenStage = (stage: string) => !CLOSED_STAGES.has(stage) && stage !== "blocked";

export const feedbackTool: Contracts.HostTool = {
  name: "submit_feedback",
  effect: "external",
  description:
    "Report a bug, rough edge, slow path, or improvement for the shared T3 / Nanocode / Hand setup (not project bugs, repo tests, or research data quirks). Set kind to 'improvement', 'kink', or 'bug'. Reports post to the Cloudflare fleet-feedback Board for triage. Never include secrets.",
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
    "Manage the Cloudflare Nanocode fleet-feedback Board: list open/blocked/done/all items, claim with a lease, add a reply note, release a claim back to open, block/park an item out of the open queue (with kind like 'upstream' or 'needs-josh'), unblock back to open, finish ('done' or 'failed'), or cancel.",
  parameters: {
    type: "object",
    required: ["action"],
    additionalProperties: false,
    properties: {
      action: {
        type: "string",
        enum: ["list", "claim", "release", "block", "unblock", "reply", "finish", "cancel"],
      },
      status: {
        type: "string",
        enum: ["open", "blocked", "done", "all"],
        description: "For list (default 'open', which excludes blocked and closed items).",
      },
      id: {
        type: "string",
        description: "Board task id (for claim, release, block, unblock, reply, finish, cancel).",
      },
      claim: {
        type: "string",
        description:
          "Token from the claim response's `claim` field. Omit it to use the item's current claim: all runs share one Board actor, so claims guard against double work, not ownership.",
      },
      kind: {
        type: "string",
        description:
          "For block: short category such as 'upstream' or 'needs-josh' (default 'blocked').",
      },
      body: { type: "string", description: "Reply text (for reply)." },
      outcome: {
        type: "string",
        enum: ["done", "failed"],
        description: "For finish (default 'done').",
      },
      summary: {
        type: "string",
        description: "Outcome summary, release note, block reason, or cancel reason.",
      },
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

function toSummary(task: Board.Task) {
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
  const threadId = report?.thread_id !== "external" ? report?.thread_id : undefined;
  return {
    id: task.id,
    scope: BOARD_SCOPE,
    title,
    stage: task.stage,
    ...(kind ? { kind } : {}),
    ...(host ? { host } : {}),
    ...(details ? { details } : {}),
    ...(task.blocked ? { blocked: task.blocked } : {}),
    ...(outcome ? { outcome } : {}),
    replies: task.replies.map((r) => ({ by: r.by, body: r.body })),
    ...(createdAt ? { createdAt } : {}),
    // The thread that filed the report; this Worker's own threads also name their environment.
    ...(threadId ? { threadId } : {}),
    ...(threadId && host === "t3-nanocode" ? { environmentId: cloud.environmentId } : {}),
  };
}

export class FeedbackStore {
  private readonly openBoardFn: () => Promise<Board.Board>;
  private boardPromise: Promise<Board.Board> | undefined;

  constructor(openBoard: () => Promise<Board.Board>) {
    this.openBoardFn = openBoard;
  }

  private async board(): Promise<Board.Board> {
    if (!this.boardPromise) {
      this.boardPromise = this.openBoardFn().catch((error) => {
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
    const b = await this.board();
    const posted = await b.post(
      {
        id,
        spec: JSON.stringify(full),
        labels: { kind: full.kind, host: full.host, project: full.project, status: "triage" },
      },
      { key: id },
    );
    if (!posted.ok) throw new Error(`The Board rejected this report: ${posted.rejection.kind}`);
    return full;
  }

  async readyCount(): Promise<number> {
    const b = await this.board();
    return (await b.ready()).length;
  }

  async retest(id?: string) {
    const board = await this.board();
    const eligible = (t: Board.Task) =>
      t.stage === "blocked" &&
      (t.blocked?.kind === "upstream" || t.blocked?.kind === "awaiting-deploy");
    if (id === undefined) return { tasks: (await board.tasks()).filter(eligible).map(toSummary) };
    const task = await board.task(id);
    if (!task || !eligible(task)) return { error: "Not awaiting a fix or deploy." };
    return this.boardAction({ action: "unblock", id });
  }

  async boardAction(rawInput: unknown, threadId?: string): Promise<unknown> {
    const input = (rawInput ?? {}) as Record<string, unknown>;
    const action = typeof input.action === "string" ? input.action : "";
    const id = typeof input.id === "string" ? input.id.trim() : "";
    const b = await this.board();

    if (action === "list") {
      const status =
        input.status === "blocked" ||
        input.status === "done" ||
        input.status === "all" ||
        input.status === "open"
          ? input.status
          : "open";
      const tasks = (await b.tasks())
        .filter((t) =>
          status === "all"
            ? true
            : status === "open"
              ? isOpenStage(t.stage)
              : status === "blocked"
                ? t.stage === "blocked"
                : CLOSED_STAGES.has(t.stage),
        )
        .toSorted((x, y) => y.id.localeCompare(x.id));
      // count is the full total; tasks holds the newest 50, so triage can tell when more remain.
      return {
        ok: true,
        count: tasks.length,
        tasks: tasks
          .slice(0, 50)
          .map((t) => ({ ...toSummary(t), ...(t.claim ? { claim: t.claim } : {}) })),
      };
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

    if (action === "block") {
      const reason =
        typeof input.summary === "string" && input.summary.trim()
          ? input.summary.trim().slice(0, 1000)
          : "Blocked.";
      const kind =
        typeof input.kind === "string" && input.kind.trim()
          ? input.kind.trim().slice(0, 64)
          : "blocked";
      let claim = typeof input.claim === "string" && input.claim.trim() ? input.claim.trim() : "";
      if (!claim) claim = (await b.task(id))?.claim ?? "";
      const res = await b.submit({
        op: "tasks",
        act: "block",
        task: id,
        claim: claim || null,
        kind,
        reason,
      });
      return res.ok
        ? { ok: true, id, blocked: { kind, reason } }
        : { error: `Block failed: ${res.rejection.kind}` };
    }

    if (action === "unblock") {
      const res = await b.submit({ op: "tasks", act: "unblock", task: id });
      return res.ok
        ? { ok: true, id, unblocked: true }
        : { error: `Unblock failed: ${res.rejection.kind}` };
    }

    if (action === "reply") {
      const body = typeof input.body === "string" ? input.body.trim().slice(0, 4000) : "";
      if (!body) return { error: "body is required." };
      // All runs share one Board actor, so name the replying thread in the note.
      const res = await b.reply(id, threadId ? `${body}\n\n(thread ${threadId})` : body);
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
      return { ok: true, id, outcome: input.outcome === "failed" ? "failed" : "done" };
    }

    if (action === "cancel") {
      const reason =
        typeof input.summary === "string" && input.summary.trim()
          ? input.summary.trim().slice(0, 1000)
          : "Cancelled.";
      const res = await b.cancel(id, reason);
      if (!res.ok) return { error: `Cancel failed: ${res.rejection.kind}` };
      return { ok: true, id, cancelled: true };
    }

    return {
      error: "Unknown action. Use list, claim, release, block, unblock, reply, finish, or cancel.",
    };
  }
}
