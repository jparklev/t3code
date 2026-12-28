import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as SpendReactor from "../../../spend/SpendReactor.ts";
import * as TempoChannel from "../../../spend/TempoChannel.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const NonEmptyText = Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200_000));

const RunModelTool = Tool.make("t3_run_model", {
  description:
    "Paid. Prefer built-in included tools first; use only when the user named a model, nothing included fits, or Boost is enabled. Runs 1 prompt or a parallel batch (up to 25) on OpenRouter/Tempo under the monthly T3 Wallet allowance. One-shot inference; no shell/files.",
  parameters: Schema.Struct({
    model: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200)).annotate({
      description: "Model ID, e.g. deepseek/deepseek-chat-v3.1.",
    }),
    reason: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200)).annotate({
      description: "Brief reason why paying for this model call is needed beyond included tools.",
    }),
    prompt: Schema.optional(NonEmptyText.annotate({ description: "Single prompt." })),
    prompts: Schema.optional(
      Schema.Array(NonEmptyText)
        .check(Schema.isMinLength(1), Schema.isMaxLength(25))
        .annotate({ description: "1-25 prompts to run in parallel." }),
    ),
    system: Schema.optional(NonEmptyText),
    maxTokens: Schema.optional(
      Schema.Int.check(Schema.isGreaterThan(0), Schema.isLessThanOrEqualTo(65_536)),
    ),
    temperature: Schema.optional(
      Schema.Number.check(Schema.isGreaterThanOrEqualTo(0), Schema.isLessThanOrEqualTo(2)),
    ),
    concurrency: Schema.optional(
      Schema.Int.check(Schema.isGreaterThan(0), Schema.isLessThanOrEqualTo(12)),
    ),
  }),
  success: Schema.Struct({
    model: Schema.String,
    source: Schema.Literals(["tempo", "openrouter"]),
    totalCostUsd: Schema.Number,
    results: Schema.Array(
      Schema.Struct({
        index: Schema.Int,
        text: Schema.optional(Schema.String),
        inputTokens: Schema.Int,
        outputTokens: Schema.Int,
        costUsd: Schema.Number,
        error: Schema.optional(Schema.String),
      }),
    ),
  }),
  failure: OrchestratorMcpFailure,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ProjectionStore.ProjectionStoreV2,
    ThreadManagementService.ThreadManagementService,
    TempoChannel.TempoChannel,
    SpendReactor.SpendReactor,
  ],
})
  .annotate(Tool.Title, "Run model")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutPaidModels);

export const ModelToolkit = Toolkit.make(RunModelTool);
