import { models as nanocode } from "nanocode-ts/models";
import { Plans } from "nanocode-ts/client";
import type { ModelSelection, ServerProviderModel } from "@t3tools/contracts";
import { cloud } from "./targets.ts";

const catalog = (harness: string) => nanocode.harnesses.find((h) => h.id === harness)!.models;
const builtInClaude = catalog("claude");
const builtInClaudeIds = new Set(builtInClaude.map((entry) => entry.id));
const claudeTemplate = builtInClaude[0]!;
const extraClaude = [
  { id: "claude-opus-5-6", name: "Claude Opus 5.6", priority: true },
  { id: "claude-sonnet-5-6", name: "Claude Sonnet 5.6", priority: false },
]
  .filter((entry) => !builtInClaudeIds.has(entry.id))
  .map((entry) => ({ ...claudeTemplate, ...entry }));

// T3 provider instances, with each default model first.
const providers: Record<
  string,
  { displayName: string; option: string; catalog: ReturnType<typeof catalog> }
> = {
  codex: {
    displayName: "Nanocode · Codex",
    option: "reasoningEffort",
    // Intersection of the pinned Codex WASM catalog and the subscription models.
    catalog: catalog("codex").filter(
      (entry) => entry.id !== "gpt-6.1-sol" && Plans.serves("codex", entry.id),
    ),
  },
  [cloud.modelSelection.instanceId]: {
    displayName: "Nanocode · Claude",
    option: "effort",
    catalog: [...extraClaude, ...builtInClaude],
  },
  antigravity: {
    displayName: "Nanocode · Antigravity",
    option: "reasoningEffort",
    catalog: catalog("antigravity"),
  },
};

export const claudeMaxTokens = (model: string): number | undefined =>
  builtInClaudeIds.has(model) ? undefined : 128_000;

export const provider = (instance: string) => {
  const { displayName, option, catalog } = providers[instance]!;
  const models = catalog.map(({ id: slug, name, effort: currentValue, efforts }, i) => {
    const options = efforts
      .filter((value) => value !== "none")
      .map((id) => ({
        id,
        label: id === "xhigh" ? "Extra high" : id[0]!.toUpperCase() + id.slice(1),
        isDefault: id === currentValue,
      }));
    return {
      slug,
      name: slug === "gemini-4-neon" ? "Gemini 4 Neon" : name,
      isDefault: i === 0,
      isCustom: false,
      capabilities: {
        optionDescriptors: options.length
          ? [
              {
                type: "select" as const,
                id: option,
                label: "Reasoning",
                currentValue,
                options,
              },
            ]
          : [],
      },
    };
  }) satisfies ServerProviderModel[];
  return { displayName, models };
};

export function modelName(selection: ModelSelection) {
  return (
    providers[selection.instanceId]?.catalog.find((m) => m.id === selection.model)?.name ??
    selection.model
  );
}

export function reasoning(selection: ModelSelection) {
  const provider = providers[selection.instanceId];
  const entry = provider?.catalog.find((m) => m.id === selection.model);
  if (!provider || !entry) return;
  const effort = selection.options?.find((o) => o.id === provider.option)?.value ?? entry.effort;
  return entry.efforts.find((value) => value !== "none" && value === effort);
}
