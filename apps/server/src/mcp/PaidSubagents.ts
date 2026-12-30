import { CommandId, RuntimeRequestId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import type { ProviderApprovalOption } from "@t3tools/contracts/providerPolicy";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SpendApprovalCard from "./SpendApprovalCard.ts";

const PAID_SUBAGENT_GRANT_USD = 2;
const PAID_SUBAGENT_LARGE_GRANT_USD = 5;
const PAID_SUBAGENT_GRANT_MICRO_USD = PAID_SUBAGENT_GRANT_USD * 1_000_000;
const MAX_ANCESTOR_DEPTH = 16;
const utf8Encoder = new TextEncoder();

export interface PaidSubagentTarget {
  readonly driver: string;
  readonly model: string;
}

const FREE_OPENROUTER_MODELS = new Set(["openrouter/free", "openrouter/openrouter/free"]);

const MODEL_WORD_CASE: Readonly<Record<string, string>> = {
  deepseek: "DeepSeek",
  openai: "OpenAI",
  gpt: "GPT",
  qwen: "Qwen",
  claude: "Claude",
  gemini: "Gemini",
  glm: "GLM",
  llama: "Llama",
  mistral: "Mistral",
  kimi: "Kimi",
  minimax: "MiniMax",
};

/** Formats a raw OpenRouter slug (e.g. `openrouter/~deepseek/deepseek-flash-latest`) into a calm display name. */
function formatPaidModelName(rawModel: string): string {
  const trimmed = rawModel.trim();
  if (trimmed === "default") return "Pi default";
  const withoutOpenRouter = trimmed.replace(/^openrouter\//, "");
  const parts = withoutOpenRouter.split("/").map((segment) => segment.replace(/^~+/, ""));
  const slug = parts.at(-1) || withoutOpenRouter;
  const words = slug
    .replace(/:[^/]+$/, "")
    .split(/[-_]+/)
    .filter((word) => word.length > 0 && word.toLowerCase() !== "latest")
    .map((word) => {
      const lower = word.toLowerCase();
      if (lower in MODEL_WORD_CASE) return MODEL_WORD_CASE[lower]!;
      if (/^v\d/i.test(word) || /^\d/.test(word)) return word.toUpperCase();
      return `${word.charAt(0).toUpperCase()}${word.slice(1)}`;
    });
  return words.length > 0 ? words.join(" ") : slug;
}

/** OpenRouter paid models (and Pi default, which resolves to the configured OpenRouter model). */
export function isPaidSubagentTarget(target: PaidSubagentTarget): boolean {
  const model = target.model.trim();
  if (
    model.startsWith("openrouter/") &&
    !model.endsWith(":free") &&
    !FREE_OPENROUTER_MODELS.has(model)
  ) {
    return true;
  }
  return target.driver === "pi" && model === "default";
}

export class PaidSubagents extends Context.Service<
  PaidSubagents,
  {
    /** Gates a paid delegated sub-agent launch or follow-up; returns an error message if refused. */
    readonly gate: (input: {
      readonly callerThreadId: ThreadId;
      readonly target: PaidSubagentTarget;
      readonly title?: string;
    }) => Effect.Effect<void, string>;
    /** Starts the background reactor that stops running paid children once spend reaches the cap. */
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    /** Exposed for deterministic unit tests. */
    readonly handleEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }
>()("t3/mcp/PaidSubagents") {}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const spendCard = yield* SpendApprovalCard.SpendApprovalCard;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const digest = yield* Digest.Digest;
  const serverSettings = Option.getOrUndefined(
    yield* Effect.serviceOption(ServerSettings.ServerSettingsService),
  );

  const locks = new Map<ThreadId, Semaphore.Semaphore>();
  const queuedByOwner = new Map<ThreadId, Array<string>>();

  const ownerLock = (ownerThreadId: ThreadId) => {
    let lock = locks.get(ownerThreadId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      locks.set(ownerThreadId, lock);
    }
    return lock;
  };

  const readAutoApproveUsd = () =>
    serverSettings === undefined
      ? Effect.succeed(0)
      : serverSettings.getSettings.pipe(
          Effect.map((settings) => settings.paidSubagentAutoApproveUsd ?? 0),
          Effect.orElseSucceed(() => 0),
        );

  /** Walks sub-agent lineage up to the nearest non-subagent owner (forks keep their own budget). */
  const resolveBudgetOwner = Effect.fn("PaidSubagents.resolveBudgetOwner")(function* (
    threadId: ThreadId,
  ) {
    let currentId = threadId;
    for (let depth = 0; depth < MAX_ANCESTOR_DEPTH; depth += 1) {
      const thread = yield* projections
        .getThread(currentId)
        .pipe(Effect.orElseSucceed(() => undefined));
      if (
        thread === undefined ||
        thread.lineage.relationshipToParent !== "subagent" ||
        thread.lineage.parentThreadId === null
      ) {
        return currentId;
      }
      currentId = thread.lineage.parentThreadId;
    }
    return currentId;
  });

  const gate: PaidSubagents["Service"]["gate"] = Effect.fn("PaidSubagents.gate")(function* (input) {
    if (!isPaidSubagentTarget(input.target)) return;
    const ownerThreadId = yield* resolveBudgetOwner(input.callerThreadId);
    const label = input.title?.trim() || "";
    const queued = queuedByOwner.get(ownerThreadId) ?? [];
    queued.push(label);
    queuedByOwner.set(ownerThreadId, queued);

    yield* ownerLock(ownerThreadId)
      .withPermits(1)(
        Effect.gen(function* () {
          const budget = yield* projections.getPaidSubagentBudgetState(ownerThreadId);
          const autoApproveUsd = yield* readAutoApproveUsd();
          const effectiveCapUsd = Math.max(budget.approvedCapUsd, autoApproveUsd);
          const hasCap = budget.approvedGrants > 0 || autoApproveUsd > 0;
          if (hasCap && budget.spentUsd < effectiveCapUsd) return;

          if (input.callerThreadId !== ownerThreadId) {
            return yield* Effect.fail(
              `Paid sub-agent budget ($${effectiveCapUsd.toFixed(2)}) is exhausted ($${budget.spentUsd.toFixed(2)} spent). Return your findings to the main thread so the user can approve more budget.`,
            );
          }

          const running = yield* projections.getRunningTurnContext(ownerThreadId);
          const { run, providerThread, providerTurn } = running;
          if (
            run === undefined ||
            providerThread === undefined ||
            providerTurn === undefined ||
            providerThread.providerSessionId === null
          ) {
            return yield* Effect.fail(
              "No active turn is available to approve paid sub-agents for this thread.",
            );
          }

          // Base each new grant on actual spend so an earlier overshoot never buys $0 of headroom.
          const baseMicroUsd = Math.max(
            Math.ceil(budget.spentUsd * 1_000_000),
            Math.round(effectiveCapUsd * 1_000_000),
          );
          const nextCapMicroUsd = baseMicroUsd + PAID_SUBAGENT_GRANT_MICRO_USD;

          const hashBytes = yield* digest.digest(
            Digest.sha256,
            utf8Encoder.encode(`${ownerThreadId}\u0000${run.id}\u0000${budget.approvedGrants}`),
          );
          const requestId = RuntimeRequestId.make(
            `runtime-request:paid:agents:${budget.approvedGrants}:${nextCapMicroUsd}:${Hex.encode(hashBytes).slice(0, 24)}`,
          );

          const modelLabel = formatPaidModelName(input.target.model);
          const currentQueue = queuedByOwner.get(ownerThreadId) ?? [];
          const namedTasks = currentQueue.filter((entry) => entry.length > 0);
          const taskSummary =
            currentQueue.length > 1 ? `${currentQueue.length} sub-agents` : (namedTasks[0] ?? "");
          const subjectLine = taskSummary ? `${modelLabel} · ${taskSummary}` : modelLabel;
          const noteLine = hasCap
            ? `$${budget.spentUsd.toFixed(2)} spent in this thread. Adds to this thread's cap.`
            : "Billed per token. Running sub-agents stop when the thread cap is reached.";

          const options: ReadonlyArray<ProviderApprovalOption> = [
            { decision: "decline", label: "Decline" },
            {
              decision: "accept",
              label: hasCap
                ? `Allow +$${PAID_SUBAGENT_GRANT_USD}`
                : `Allow $${PAID_SUBAGENT_GRANT_USD}`,
            },
            {
              decision: "acceptForSession",
              label: hasCap
                ? `Allow +$${PAID_SUBAGENT_LARGE_GRANT_USD} in this thread`
                : `Allow $${PAID_SUBAGENT_LARGE_GRANT_USD} in this thread`,
            },
            ...(autoApproveUsd === 0 && serverSettings !== undefined
              ? [
                  {
                    decision: "acceptAlways" as const,
                    label: `Always allow $${PAID_SUBAGENT_GRANT_USD} per thread`,
                    scope: "project" as const,
                  },
                ]
              : []),
          ];

          const outcome = yield* spendCard.request({
            threadId: ownerThreadId,
            run,
            providerThread: {
              ...providerThread,
              providerSessionId: providerThread.providerSessionId,
            },
            providerTurn,
            requestId,
            heading: "Paid sub-agents",
            appName: "OpenRouter",
            prompt: `${subjectLine}\n\n${noteLine}`,
            options,
          });

          if (outcome.kind !== "approved") {
            return yield* Effect.fail(
              "The user declined paid sub-agents for this thread. Continue without spawning paid sub-agents.",
            );
          }

          if (outcome.decision === "acceptAlways" && serverSettings !== undefined) {
            yield* serverSettings
              .updateSettings({ paidSubagentAutoApproveUsd: PAID_SUBAGENT_GRANT_USD })
              .pipe(Effect.ignore);
          }
        }).pipe(
          Effect.catchIf(
            (error): error is Exclude<typeof error, string> => typeof error !== "string",
            (error) =>
              Effect.logWarning("paid-subagents.gate-failed", {
                ownerThreadId,
                error,
              }).pipe(
                Effect.andThen(
                  Effect.fail(
                    "Could not confirm approval for paid sub-agents. No sub-agent was started.",
                  ),
                ),
              ),
          ),
        ),
      )
      .pipe(
        Effect.ensuring(
          Effect.sync(() => {
            const list = queuedByOwner.get(ownerThreadId);
            if (!list) return;
            const idx = list.indexOf(label);
            if (idx >= 0) list.splice(idx, 1);
            if (list.length === 0) queuedByOwner.delete(ownerThreadId);
          }),
        ),
      );
  });

  const handleEvent: PaidSubagents["Service"]["handleEvent"] = Effect.fnUntraced(function* (event) {
    if (event.type !== "provider-turn.updated") return;
    const costUsd = event.payload.turnTokenUsage?.cost?.usd;
    if (costUsd === undefined || costUsd <= 0) return;

    const ownerThreadId = yield* resolveBudgetOwner(event.threadId);
    if (ownerThreadId === event.threadId) return;

    const budget = yield* projections
      .getPaidSubagentBudgetState(ownerThreadId)
      .pipe(Effect.orElseSucceed(() => undefined));
    if (budget === undefined) return;
    const autoApproveUsd = yield* readAutoApproveUsd();
    const effectiveCapUsd = Math.max(budget.approvedCapUsd, autoApproveUsd);
    if (budget.approvedGrants === 0 && autoApproveUsd === 0) return;
    if (budget.spentUsd < effectiveCapUsd || budget.runningPaidChildren.length === 0) return;

    // Keep spend amounts out of the stop reason so guest thread views never see dollar totals.
    const reason = "Paid sub-agent budget limit reached.";
    for (const child of budget.runningPaidChildren) {
      yield* orchestrator
        .dispatch({
          type: "thread.stop",
          commandId: CommandId.make(`server:paid-subagent-cap:${child.runId}`),
          threadId: child.threadId,
          stopDelegatedTasks: false,
          reason,
          stoppedBy: { threadId: ownerThreadId },
        })
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("paid-subagents.stop-failed", {
              ownerThreadId,
              childThreadId: child.threadId,
              runId: child.runId,
              cause,
            }),
          ),
        );
    }
  });

  const start: PaidSubagents["Service"]["start"] = Effect.fn("PaidSubagents.start")(function* () {
    const ownerReactions = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) => {
        if (
          event.type !== "provider-turn.updated" ||
          (event.payload.turnTokenUsage?.cost?.usd ?? 0) <= 0
        ) {
          return Effect.void;
        }
        return resolveBudgetOwner(event.threadId).pipe(
          Effect.flatMap((ownerThreadId) =>
            ownerThreadId === event.threadId
              ? Effect.void
              : ownerReactions.run(ownerThreadId, handleEvent(event)),
          ),
          Effect.catchCause((cause) =>
            Effect.logWarning("paid-subagents.reactor-failed", {
              threadId: event.threadId,
              cause,
            }),
          ),
        );
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("paid-subagents.event-stream-failed", { cause }),
        ),
      ),
    );
  });

  return PaidSubagents.of({ gate, start, handleEvent });
});

export const layer = Layer.effect(PaidSubagents, make);

export const layerNoop = Layer.succeed(
  PaidSubagents,
  PaidSubagents.of({
    gate: Effect.fn("PaidSubagents.noopGate")(() => Effect.void),
    start: Effect.fn("PaidSubagents.noopStart")(() => Effect.void),
    handleEvent: Effect.fn("PaidSubagents.noopHandleEvent")(() => Effect.void),
  }),
);
