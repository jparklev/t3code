import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import { resolveBudgetContext } from "../../../spend/budgetOwner.ts";
import * as TempoChannel from "../../../spend/TempoChannel.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as PaidToolApproval from "../../PaidToolApproval.ts";
import { ModelToolkit } from "./tools.ts";

const DEFAULT_CONCURRENCY = 8;

const handlers = {
  t3_run_model: McpToolAccess.actsAsCaller((input, activeRunId) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const { thread } = yield* McpInvocationContext.requireThreadScope(scope, "t3_run_model");
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const channel = yield* TempoChannel.TempoChannel;

      const prompts =
        input.prompts !== undefined
          ? input.prompts
          : input.prompt !== undefined
            ? [input.prompt]
            : undefined;
      if (
        !prompts ||
        prompts.length === 0 ||
        (input.prompt !== undefined && input.prompts !== undefined)
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Pass exactly one of prompt or prompts.",
        });
      }

      const reason = PaidToolApproval.validateSpendReason(input.reason);
      if (reason === null) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "Pass a concise non-empty 'reason' (1-200 chars, no control characters) explaining why paying is needed.",
        });
      }

      const { rootThreadId, originRunId } = yield* resolveBudgetContext(
        projections,
        thread.threadId,
        activeRunId ?? undefined,
      );
      const records = yield* projections
        .getThreadRecords(thread.threadId, ["providerTurns"])
        .pipe(Effect.orElseSucceed(() => undefined));
      const activeTurn =
        records?.providerTurns.findLast((t) => t.status === "running") ??
        records?.providerTurns.at(-1);
      const providerTurnId = activeTurn?.id;
      const concurrency = Math.min(input.concurrency ?? DEFAULT_CONCURRENCY, prompts.length);
      let resolvedSource: "tempo" | "openrouter" = "tempo";

      const results = yield* Effect.forEach(
        prompts.map((prompt, index) => ({ prompt, index })),
        ({ prompt, index }) =>
          channel
            .runModelCall({
              threadId: thread.threadId,
              rootThreadId,
              ...(providerTurnId !== undefined ? { providerTurnId } : {}),
              ...(originRunId !== undefined ? { runId: originRunId } : {}),
              model: input.model,
              prompt,
              reason,
              ...(input.system !== undefined ? { system: input.system } : {}),
              ...(input.maxTokens !== undefined ? { maxTokens: input.maxTokens } : {}),
              ...(input.temperature !== undefined ? { temperature: input.temperature } : {}),
            })
            .pipe(
              Effect.map((result) => {
                resolvedSource = result.source;
                return {
                  index,
                  text: result.text,
                  inputTokens: result.inputTokens,
                  outputTokens: result.outputTokens,
                  costUsd: result.costUsd,
                };
              }),
              Effect.catch((error) =>
                Effect.succeed({
                  index,
                  inputTokens: 0,
                  outputTokens: 0,
                  costUsd: 0,
                  error: error.message,
                }),
              ),
            ),
        { concurrency },
      );

      // If every single call failed (e.g. declined budget, paused, or wallet not connected), surface as tool error.
      const firstError = results.every((entry) => "error" in entry) ? results[0]?.error : undefined;
      if (firstError !== undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: firstError,
        });
      }

      const totalCostUsd = results.reduce((sum, entry) => sum + entry.costUsd, 0);
      return {
        model: input.model,
        source: resolvedSource,
        totalCostUsd,
        results,
      };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof ModelToolkit.tools>;

export const layer = McpToolAccess.toLayer(ModelToolkit, handlers);
