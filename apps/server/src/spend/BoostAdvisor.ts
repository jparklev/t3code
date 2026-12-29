import type { ServerProviderModel } from "@t3tools/contracts/server";
import type { BoostSuggestion, SpendSnapshot } from "@t3tools/contracts/spend";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

type Capability = Omit<BoostSuggestion, "confidence">;

interface Input {
  readonly userPrompt: string;
  readonly assistantReply: string;
  readonly toolErrors: readonly string[];
  readonly availableCapabilities: readonly Capability[];
  readonly boostBlocked: boolean;
}

type Decision = { readonly suggest: false } | ({ readonly suggest: true } & BoostSuggestion);

export interface BoostAdvisorDecider {
  readonly decide: (input: Input) => Effect.Effect<Decision>;
}

const quiet = { suggest: false } as const;

export function eligible(
  wallet: Pick<
    SpendSnapshot,
    | "paused"
    | "currentThreadIncludedOnly"
    | "monthlyAllowanceUsd"
    | "monthlyHeldUsd"
    | "monthlyUsedUsd"
  >,
  run?: { readonly status: string; readonly boost?: boolean | undefined },
): boolean {
  return (
    (!run || (run.status === "completed" && !run.boost)) &&
    !wallet.paused &&
    !wallet.currentThreadIncludedOnly &&
    wallet.monthlyUsedUsd + wallet.monthlyHeldUsd < wallet.monthlyAllowanceUsd
  );
}

export function capabilities(
  userPrompt: string,
  mercator: boolean,
  models: readonly Pick<ServerProviderModel, "slug">[],
): Capability[] {
  const available: Capability[] = [];
  if (
    /\b(free (?:tools )?only|no paid tools|don['’]t spend|default tools only)\b/i.test(userPrompt)
  )
    return [];
  if (mercator) {
    const topic = /\b(tweets?|twitter|x\.com|posts? on X|X posts?|live X|X API)\b/i.test(userPrompt)
      ? "live X posts"
      : /\b(stock prices?|market data|financial data|stock quotes?)\b/i.test(userPrompt)
        ? "market data"
        : /\b(voiceover|text.to.speech|elevenlabs)\b/i.test(userPrompt)
          ? "speech synthesis"
          : /\b(virtual machines?|cloud VMs?)\b/i.test(userPrompt)
            ? "cloud compute"
            : undefined;
    if (topic)
      available.push({
        capabilityId: "mercator",
        label: `Find ${topic} via Mercator`,
        prompt: `Search Mercator for ${topic} to finish my request. Use a matching service only if available and within my budget.`,
      });
  }
  if (
    /\b(parallel (?:sweep|batch|answers|models|agents)|deepseek sweep|fan.out|second opinions?)\b/i.test(
      userPrompt,
    )
  ) {
    const model = models.find(({ slug }) =>
      /^(boundless|openrouter)\/(deepseek\/)?deepseek[-\w.]+$/i.test(slug),
    );
    if (model)
      available.push({
        capabilityId: model.slug,
        label: "Run a parallel DeepSeek sweep",
        prompt: `Use t3_run_model with ${model.slug.replace(/^openrouter\//, "").replace(/^boundless\//, "boundless:")} for three independent answers in parallel, then synthesize them.`,
      });
  }
  return available;
}

const wall =
  /\b(hit (?:a )?(?:paywall|rate limit)|access denied|missing credentials|rate limited|(?:cannot|can['’]t|could(?:n['’]t| not)|unable to) (?:access|fetch|retrieve|verify|run|reach|get|use))\b/i;

export class BoostAdvisor extends Context.Reference<BoostAdvisorDecider>("t3/spend/BoostAdvisor", {
  defaultValue: () => ({
    decide: ({ assistantReply, toolErrors, availableCapabilities, boostBlocked }) => {
      const match = availableCapabilities[0];
      return Effect.succeed(
        match &&
          (boostBlocked ||
            wall.test(assistantReply) ||
            toolErrors.some(
              (error) => /\b(401|403|429|paywall|rate limit)\b/i.test(error) || wall.test(error),
            ))
          ? { suggest: true, ...match, confidence: 1 }
          : quiet,
      );
    },
  }),
}) {}

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const decode = Schema.decodeUnknownSync(
  Schema.Struct({
    answers: Schema.Struct({
      boost: Schema.Struct({
        choice: Schema.String,
        confidence: Schema.Number.check(Schema.isBetween({ minimum: 0, maximum: 1 })),
      }),
    }),
  }),
);

export function httpDecider({
  endpoint,
  model,
  minConfidence,
  request = fetch,
}: {
  readonly endpoint: string;
  readonly model: string;
  readonly minConfidence: number;
  readonly request?: typeof fetch;
}): BoostAdvisorDecider {
  return {
    decide: ({ availableCapabilities, ...state }) => {
      if (!availableCapabilities.length) return Effect.succeed(quiet);
      const criteria = Object.fromEntries(
        availableCapabilities.map((c) => [c.capabilityId, c.label]),
      );
      const boost = {
        type: "choice",
        instructions:
          "Which paid follow-up would materially improve this incomplete answer? Prefer none if uncertain.",
        criteria: { none: "No useful paid follow-up", ...criteria },
      };
      return Effect.tryPromise({
        try: async (signal): Promise<Decision> => {
          const response = await request(endpoint, {
            method: "POST",
            signal,
            headers: { "Content-Type": "application/json" },
            body: encode({ model, state, questions: { boost } }),
          });
          if (!response.ok) return quiet;
          const { choice, confidence } = decode(await response.json()).answers.boost;
          const match = availableCapabilities.find((c) => c.capabilityId === choice);
          return match && confidence >= minConfidence
            ? { suggest: true, ...match, confidence }
            : quiet;
        },
        catch: () => undefined,
      }).pipe(
        Effect.timeout("3 seconds"),
        Effect.orElseSucceed(() => quiet),
      );
    },
  };
}
