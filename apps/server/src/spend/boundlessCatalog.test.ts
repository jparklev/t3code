import { describe, expect, it } from "@effect/vitest";

import { toBoundlessServerModels } from "./boundlessCatalog.ts";

describe("toBoundlessServerModels", () => {
  it("exposes Pi thinking levels for reasoning models and none for non-reasoning models", () => {
    const models = toBoundlessServerModels([
      {
        id: "deepseek/deepseek-v4.1-flash-1214",
        name: "DeepSeek V4.1 Flash 1214",
        contextTokens: 1_048_576,
        inputPerMillionTokens: 0.098,
        outputPerMillionTokens: 0.29,
        cachedInputPerMillionTokens: 0.002,
        reasoning: true,
        vision: false,
      },
      {
        id: "example/non-reasoning",
        name: "Plain Model",
        contextTokens: 128_000,
        inputPerMillionTokens: 0.05,
        outputPerMillionTokens: 0.1,
        cachedInputPerMillionTokens: 0,
        reasoning: false,
        vision: false,
      },
    ]);

    expect(models[0]?.capabilities?.optionDescriptors).toEqual([
      {
        id: "thinking",
        label: "Thinking",
        type: "select",
        options: [
          { id: "off", label: "Off" },
          { id: "minimal", label: "Minimal" },
          { id: "low", label: "Low" },
          { id: "medium", label: "Medium" },
          { id: "high", label: "High" },
        ],
      },
    ]);
    expect(models[1]?.capabilities?.optionDescriptors).toEqual([]);
  });
});
