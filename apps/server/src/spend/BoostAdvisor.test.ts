import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import * as BoostAdvisor from "./BoostAdvisor.ts";

const models = [
  { slug: "boundless/deepseek/deepseek-v4.1-flash", name: "DeepSeek" },
  { slug: "openrouter/google/gemini-2.5-pro", name: "Gemini" },
];

it.effect("does not mistake coding errors for a reason to pay", () =>
  Effect.gen(function* () {
    const { decide } = yield* BoostAdvisor.BoostAdvisor;
    for (const [userPrompt, assistantReply, ...toolErrors] of [
      ["Fix the tweet component", "I fixed the type error.", "src/tweet.ts:403:12 - error TS2322"],
      ["Fix the Twitter login button", "I couldn't run the browser tests here"],
      ["Fix the race in the fan-out worker", "unable to run the integration suite"],
      ["Fix access denied on the market data page", "Fixed the access denied error"],
    ] as const) {
      expect(
        yield* decide({
          userPrompt,
          assistantReply,
          toolErrors,
          availableCapabilities: BoostAdvisor.capabilities(userPrompt, true, models),
        }),
      ).toEqual({ suggest: false });
    }
  }),
);

it("gives the model the connected catalog regardless of phrasing", () => {
  for (const prompt of [
    "What are people saying about Tempo on X today?",
    "get me AAPL price today",
    "scrape this LinkedIn page",
  ]) {
    const options = BoostAdvisor.capabilities(prompt, true, models);
    expect(options.map((c) => c.capabilityId)).toEqual(["mercator", ...models.map((m) => m.slug)]);
    expect(options[1]?.prompt).toContain("boundless:deepseek/deepseek-v4.1-flash");
    expect(options[2]?.prompt).toContain("google/gemini-2.5-pro");
  }
  expect(BoostAdvisor.capabilities("Default tools only", true, models)).toEqual([]);
  expect(BoostAdvisor.capabilities("Find tweets", false, [])).toEqual([]);
});
