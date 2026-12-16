import type { ModelSelection, ServerProviderModel } from "@t3tools/contracts";

// Intersection of the pinned Codex WASM catalog and the subscription models.
export const model = "gpt-6-luna";
const standard = ["low", "medium", "high", "xhigh", "max"];
const extended = [...standard, "ultra"];
const catalog = [
  [model, "GPT-6 Luna", "medium", standard],
  ["gpt-6.3-astra", "GPT-6.3 Astra", "medium", [...extended, "persistent"]],
  ["gpt-6.2-astra", "GPT-6.2 Astra", "low", extended],
  ["gpt-6.2-sol", "GPT-6.2 Sol", "low", extended],
  ["gpt-6.1-terra", "GPT-6.1 Terra", "low", extended],
  ["gpt-6-astra", "GPT-6 Astra", "medium", extended],
] as const;

export const models: ServerProviderModel[] = catalog.map(([slug, name, currentValue, efforts]) => ({
  slug,
  name,
  isDefault: slug === model,
  isCustom: false,
  capabilities: {
    optionDescriptors: [
      {
        type: "select",
        id: "reasoningEffort",
        label: "Reasoning",
        currentValue,
        options: efforts.map((id) => ({
          id,
          label: id === "xhigh" ? "Extra high" : id[0]!.toUpperCase() + id.slice(1),
          isDefault: id === currentValue,
        })),
      },
    ],
  },
}));

export function reasoning(selection: ModelSelection) {
  const entry = catalog.find(([slug]) => slug === selection.model);
  if (!entry || selection.instanceId !== "codex") return;
  const effort =
    selection.options?.find((option) => option.id === "reasoningEffort")?.value ?? entry[2];
  return entry[3].find((value) => value === effort);
}
