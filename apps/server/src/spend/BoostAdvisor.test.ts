import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { TextGenerationError } from "@t3tools/contracts/git";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerSettings from "../serverSettings.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as BoostAdvisor from "./BoostAdvisor.ts";
import { GUIDE, suggestions } from "./BoostInstigator.ts";

const prompts: string[] = [];
const decide = (confidence: number | undefined, model = "gpt-6-luna", projectDir?: string) =>
  Effect.gen(function* () {
    const advisor = yield* BoostAdvisor.BoostAdvisor;
    return yield* advisor.decide({
      userPrompt: "read script.txt aloud, warm voice",
      assistantReply: "Done, but it is a robotic system voice.",
      tools: ["bash x2 ok"],
      projectDir,
      availableCapabilities: suggestions("", "gpt-6.3-astra", true, []),
    });
  }).pipe(
    Effect.provide(
      BoostAdvisor.layerLuna.pipe(
        Layer.provide(
          Layer.succeed(TextGeneration.TextGeneration, {
            generateDecision: (input: { prompt: string }) => {
              prompts.push(input.prompt);
              return confidence === undefined
                ? Effect.fail(
                    new TextGenerationError({ operation: "generateDecision", detail: "" }),
                  )
                : Effect.succeed({ offer: "voice_speech", gain: 4, show: true, confidence });
            },
          } as never),
        ),
        Layer.provide(ServerSettings.layerTest({ textGenerationModelSelection: { model } })),
        Layer.provide(NodeServices.layer),
      ),
    ),
  );

it.effect("shows what Luna is sure of and stays silent for other models and failures", () =>
  Effect.gen(function* () {
    expect(yield* decide(90)).toEqual({ suggest: true, capabilityId: "voice_speech" });
    expect(prompts[0]).toBe(
      `${GUIDE}\n\nTURN\n{\n "user": "read script.txt aloud, warm voice",\n "agent": "Done, but it is a robotic system voice.",\n "tools": [\n  "bash x2 ok"\n ]\n}`,
    );
    expect(yield* decide(60)).toEqual({ suggest: false });
    expect(yield* decide(undefined)).toEqual({ suggest: false });
    expect(yield* decide(90, "gpt-6.3-astra")).toEqual({ suggest: false });
    expect(prompts).toHaveLength(3);
    const fileSystem = yield* FileSystem.FileSystem;
    const projectDir = yield* fileSystem.makeTempDirectoryScoped();
    yield* fileSystem.writeFileString(`${projectDir}/AGENTS.md`, "Use tabs.\nNo paid services.\n");
    yield* decide(90, "gpt-6-luna", projectDir);
    expect(prompts[3]).toContain(' ],\n "project_rule": "No paid services."\n}');
  }).pipe(Effect.provide(NodeServices.layer)),
);
