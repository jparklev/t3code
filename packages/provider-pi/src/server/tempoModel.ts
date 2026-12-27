import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { createModelCapabilities, getModelSelectionStringOptionValue } from "@t3tools/shared/model";

export const tempoModelId = "deepseek/deepseek-v4.1-flash-1214";
export const tempoRegistrationRequired = "Tempo key registration required.";
const budgets = ["0.00012", "0.001", "0.005", "0.01"];
const defaultBudget = "0.001";
const outputs = ["128", "512", "1024", "2048", "4096"];
const defaultOutput = "1024";

export const tempoModel = {
  slug: `t3-tempo/${tempoModelId}`,
  name: "DeepSeek 4.1 Flash 1214 · Tempo",
  isCustom: false,
  capabilities: createModelCapabilities({
    optionDescriptors: [
      {
        id: "tempoBudget",
        label: "Thread budget",
        type: "select",
        options: budgets.map((id) => ({
          id,
          label: `${id} MACH`,
          isDefault: id === defaultBudget,
        })),
      },
      {
        id: "tempoOutput",
        label: "Output per call",
        type: "select",
        options: outputs.map((id) => ({
          id,
          label: `${id} tokens`,
          isDefault: id === defaultOutput,
        })),
      },
    ],
  }),
};

export function tempoLimits(selection: ModelSelection) {
  const budget = getModelSelectionStringOptionValue(selection, "tempoBudget") ?? defaultBudget;
  const output = getModelSelectionStringOptionValue(selection, "tempoOutput") ?? defaultOutput;
  if (
    selection.model !== tempoModel.slug ||
    !budgets.includes(budget) ||
    !outputs.includes(output)
  ) {
    return undefined;
  }
  return { cap: Math.round(Number(budget) * 1_000_000), tokens: Number(output) };
}
