import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import * as BoostAdvisor from "./BoostAdvisor.ts";

const userPrompt = "Check recent posts on X";
const input = {
  userPrompt,
  assistantReply: "I couldn't access those posts.",
  toolErrors: [],
  availableCapabilities: BoostAdvisor.capabilities(userPrompt, true, []),
  boostBlocked: false,
};
const quiet = { suggest: false };

it("requires a completed unboosted run and available spending", () => {
  const run = { status: "completed" };
  const wallet = { paused: false, monthlyAllowanceUsd: 10, monthlyHeldUsd: 0, monthlyUsedUsd: 0 };
  expect(BoostAdvisor.eligible(wallet, run)).toBe(true);
  expect(BoostAdvisor.eligible(wallet, { ...run, boost: true })).toBe(false);
  expect(BoostAdvisor.eligible(wallet, { ...run, status: "running" })).toBe(false);
  for (const patch of [
    { paused: true },
    { currentThreadIncludedOnly: true },
    { monthlyHeldUsd: 10 },
  ]) {
    expect(BoostAdvisor.eligible({ ...wallet, ...patch }, run)).toBe(false);
  }
});

it.effect("only offers matching connected tools after a wall or block", () =>
  Effect.gen(function* () {
    const { decide } = yield* BoostAdvisor.BoostAdvisor;
    const normal = { ...input, assistantReply: "Here are the posts." };
    expect(yield* decide(normal)).toEqual(quiet);
    expect(yield* decide(input)).toMatchObject({ suggest: true, capabilityId: "mercator" });
    expect(yield* decide({ ...normal, boostBlocked: true })).toMatchObject({ suggest: true });
    expect(yield* decide({ ...normal, toolErrors: ["Access denied"] })).toMatchObject({
      suggest: true,
    });
    const models = [{ slug: "boundless/deepseek-v4.1-flash" }];
    expect(
      yield* decide({
        ...input,
        availableCapabilities: BoostAdvisor.capabilities(userPrompt, false, models),
      }),
    ).toEqual(quiet);
    expect(BoostAdvisor.capabilities("Run a parallel sweep", false, [])).toEqual([]);
    expect(BoostAdvisor.capabilities("Run a parallel sweep", false, models)[0]?.prompt).toContain(
      "boundless:deepseek-v4.1-flash",
    );
  }),
);

const options = {
  endpoint: "https://example.test/alpha/decisions",
  model: "typesafe/jev-1.13",
  minConfidence: 0.9,
};

it.effect("accepts only typed choices at or above the threshold and keeps the local prompt", () =>
  Effect.gen(function* () {
    const decide = (choice: string, confidence: number) =>
      BoostAdvisor.httpDecider({
        ...options,
        request: async (_, init) => {
          expect(JSON.parse(String(init?.body)).questions.boost).toMatchObject({
            type: "choice",
            criteria: { none: expect.any(String), mercator: input.availableCapabilities[0]?.label },
          });
          return Response.json({ answers: { boost: { choice, confidence, prompt: "untrusted" } } });
        },
      }).decide(input);
    expect(yield* decide("mercator", 0.9)).toEqual({
      suggest: true,
      ...input.availableCapabilities[0],
      confidence: 0.9,
    });
    expect(yield* decide("mercator", 0.89)).toEqual(quiet);
    expect(yield* decide("mercator", 1.1)).toEqual(quiet);
    expect(yield* decide("invented", 1)).toEqual(quiet);
    expect(yield* decide("none", 1)).toEqual(quiet);
  }),
);

it.effect("stays quiet on a failed or slow decision request", () =>
  Effect.gen(function* () {
    const failed = BoostAdvisor.httpDecider({ ...options, request: async () => Response.error() });
    expect(yield* failed.decide(input)).toEqual(quiet);
    const slow = BoostAdvisor.httpDecider({
      ...options,
      request: () => new Promise<Response>(() => {}),
    });
    const fiber = yield* Effect.forkChild(slow.decide(input));
    yield* TestClock.adjust("4 seconds");
    expect(yield* Fiber.join(fiber)).toEqual(quiet);
  }),
);
