import { models as nanocode } from "nanocode-ts/models";
import { Plans } from "nanocode-ts/client";
import type { ModelSelection, ServerProviderModel } from "@t3tools/contracts";

// Intersection of the pinned Codex WASM catalog and the subscription models.
export const model = "gpt-6-luna";
const catalog = nanocode.harnesses
  .find((h) => h.id === "codex")!
  .models.filter((entry) => entry.id !== "gpt-6.1-sol" && Plans.serves("codex", entry.id))
  .sort((a, b) => Number(b.id === model) - Number(a.id === model));

export const models: ServerProviderModel[] = catalog.map(
  ({ id: slug, name, effort: currentValue, efforts }) => ({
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
          options: efforts
            .filter((value) => value !== "none")
            .map((id) => ({
              id,
              label: id === "xhigh" ? "Extra high" : id[0]!.toUpperCase() + id.slice(1),
              isDefault: id === currentValue,
            })),
        },
      ],
    },
  }),
);

export function reasoning(selection: ModelSelection) {
  const entry = catalog.find((m) => m.id === selection.model);
  if (!entry || selection.instanceId !== "codex") return;
  const effort =
    selection.options?.find((option) => option.id === "reasoningEffort")?.value ?? entry.effort;
  return entry.efforts.find((value) => value !== "none" && value === effort);
}
