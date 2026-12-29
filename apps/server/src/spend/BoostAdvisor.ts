import { DEFAULT_TEXT_GENERATION_MODEL } from "@t3tools/contracts/model";
import type { BoostSuggestion } from "@t3tools/contracts/spend";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ServerSettings from "../serverSettings.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import { GUIDE, pick, projectRule, SCHEMA, turnText } from "./BoostInstigator.ts";

type Decision =
  | { readonly suggest: false }
  | { readonly suggest: true; readonly capabilityId: string };

export interface BoostAdvisorDecider {
  readonly decide: (input: {
    readonly userPrompt: string;
    readonly assistantReply: string;
    readonly tools: readonly string[];
    readonly projectDir: string | undefined;
    readonly availableCapabilities: readonly BoostSuggestion[];
  }) => Effect.Effect<Decision>;
}

const nothing: Decision = { suggest: false };

export const silent: BoostAdvisorDecider = { decide: () => Effect.succeed(nothing) };

export class BoostAdvisor extends Context.Reference<BoostAdvisorDecider>("t3/spend/BoostAdvisor", {
  defaultValue: () => silent,
}) {}

const Answer = Schema.Struct({
  wanted: Schema.String,
  has: Schema.String,
  gap: Schema.String,
  offer: Schema.Literals(SCHEMA.properties.offer.enum),
  gain: Schema.Int,
  against: Schema.Literals(SCHEMA.properties.against.enum),
  show: Schema.Boolean,
  confidence: Schema.Int,
});

/** Asks GPT-6 Luna on the user's own login. The bars in `pick` are Luna's, so any other model stays silent. */
export const layerLuna = Layer.effect(
  BoostAdvisor,
  Effect.gen(function* () {
    const textGeneration = yield* TextGeneration.TextGeneration;
    const settings = yield* ServerSettings.ServerSettingsService;
    const fileSystem = yield* FileSystem.FileSystem;
    return {
      decide: Effect.fn("BoostAdvisor.decide")(
        function* ({ userPrompt, assistantReply, tools, projectDir }) {
          const { textGenerationModelSelection: modelSelection } = yield* settings.getSettings;
          if (modelSelection.model !== DEFAULT_TEXT_GENERATION_MODEL) return nothing;
          const files = yield* Effect.forEach(
            projectDir ? ["AGENTS.md", "CLAUDE.md"] : [],
            (name) =>
              fileSystem
                .readFileString(`${projectDir}/${name}`)
                .pipe(Effect.orElseSucceed(() => "")),
          );
          const turn = turnText({
            user: userPrompt,
            agent: assistantReply,
            tools,
            rule: projectRule(files),
          });
          const cwd = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-boost-" });
          const answer = yield* textGeneration.generateDecision({
            cwd,
            prompt: `${GUIDE}\n\n${turn}`,
            outputSchema: Answer,
            modelSelection,
            responseTimeout: "20 seconds",
          });
          const capabilityId = pick(answer, turn);
          yield* Effect.logInfo("boost.decision", {
            offer: answer.offer,
            gain: answer.gain,
            confidence: answer.confidence,
            against: answer.against,
            show: answer.show,
            shown: Boolean(capabilityId),
            ...(capabilityId ? { capabilityId } : {}),
          });
          return capabilityId ? { suggest: true as const, capabilityId } : nothing;
        },
        Effect.scoped,
        Effect.tapError((cause) => Effect.logWarning("boost decision failed", { cause })),
        Effect.orElseSucceed(() => nothing),
      ),
    } satisfies BoostAdvisorDecider;
  }),
);
