import type { ServerProviderModel } from "@t3tools/contracts/server";
import type { BoostSuggestion } from "@t3tools/contracts/spend";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";

export interface BoostAdvisorDecider {
  readonly decide: (input: {
    readonly userPrompt: string;
    readonly assistantReply: string;
    readonly toolErrors: readonly string[];
    readonly availableCapabilities: readonly BoostSuggestion[];
  }) => Effect.Effect<
    { readonly suggest: false } | { readonly suggest: true; readonly capabilityId: string }
  >;
}

export const silent: BoostAdvisorDecider = { decide: () => Effect.succeed({ suggest: false }) };

export class BoostAdvisor extends Context.Reference<BoostAdvisorDecider>("t3/spend/BoostAdvisor", {
  defaultValue: () => silent,
}) {}

export function capabilities(
  userPrompt: string,
  mercator: boolean,
  models: readonly Pick<ServerProviderModel, "slug" | "name">[],
): BoostSuggestion[] {
  if (
    /\b(free (?:tools )?only|no paid tools|don['’]t spend|default tools only)\b/i.test(userPrompt)
  )
    return [];
  const available: BoostSuggestion[] = [];
  if (mercator) {
    available.push({
      capabilityId: "mercator",
      label: "Search Mercator for a paid API",
      prompt:
        "Search Mercator for an API that can finish my request. Use it only if available and within my budget.",
    });
  }
  for (const { slug, name } of models) {
    if (!/^(boundless|openrouter)\/[\w.:/-]+$/.test(slug)) continue;
    const model = slug.replace(/^openrouter\//, "").replace(/^boundless\//, "boundless:");
    const sweep = /^(boundless:)?(deepseek\/)?deepseek[-\w.]+$/i.test(model);
    available.push({
      capabilityId: slug,
      label: sweep ? "Run a parallel DeepSeek sweep" : `Get a second opinion from ${name}`,
      prompt: sweep
        ? `Use t3_run_model with ${model} for three independent answers in parallel, then synthesize them.`
        : `Use t3_run_model with ${model} for a second opinion on my request and explain what changes.`,
    });
  }
  return available;
}
