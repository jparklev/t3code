import { describe, expect, it } from "vite-plus/test";

import {
  formatModelPricing,
  formatReceiptTotal,
  summarizeTurnSpend,
  tempoForecast,
  tempoRegistrationAction,
} from "./turnSpend.ts";

it("offers retry without payment after another thread registered the key", async () => {
  let retries = 0;
  const action = tempoRegistrationAction(
    false,
    "idle",
    () => {},
    () => {
      throw new Error("already paid");
    },
    async () => {
      retries++;
    },
    true,
  );
  expect(action.visible).toBe(true);
  await action.pay();
  expect(retries).toBe(1);
});

it("warns before a shared key runs out without blocking the next prompt", () => {
  const window = { registered: true, remaining: 200, typicalDeposit: 120 };
  expect(tempoForecast(window)).toBeTruthy();
  expect(tempoForecast({ ...window, remaining: 0 })).toBeNull();
  expect(tempoForecast({ ...window, remaining: 890 })).toBeNull();
});

const SHARE_URL =
  "https://mercator.sh/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f";

describe("summarizeTurnSpend", () => {
  it("groups model and tool payments by unit without also billing token estimates", () => {
    const tool = {
      url: SHARE_URL,
      usd: 0.00012,
      services: ["exa"],
      transactionUrls: [],
      unit: "MACH" as const,
    };
    const model = {
      url: "tx",
      usd: 0.00036,
      services: ["OpenRouter"],
      transactionUrls: [],
      tempo: { deposit: 500, remaining: 140 },
    };
    const spend = summarizeTurnSpend([
      {
        paymentReceipts: [tool, model, tool],
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "complete",
          inputTokens: 200,
          outputTokens: 40,
          hasSubagents: false,
          cost: { usd: 0.00036, source: "estimated" },
        },
      },
    ]);
    expect(formatReceiptTotal(spend)).toBe("0.000480 MACH");
    expect(spend.cost).toBeNull();
    const mixed = summarizeTurnSpend([
      {
        paymentReceipts: [model, { url: SHARE_URL, usd: 0.01, services: [], transactionUrls: [] }],
      },
    ]);
    expect(formatReceiptTotal(mixed, "en")).toBe("0.000360 MACH + $0.01");
  });
  it("sums billed costs across turns and deduplicates receipts by url", () => {
    const summary = summarizeTurnSpend([
      {
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "complete",
          inputTokens: 100,
          outputTokens: 50,
          hasSubagents: false,
          cost: { usd: 0.0012, source: "billed" },
        },
        paymentReceipts: [{ url: SHARE_URL, usd: 0.00188, services: ["exa"], transactionUrls: [] }],
      },
      {
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "complete",
          inputTokens: 200,
          outputTokens: 80,
          hasSubagents: false,
          cost: { usd: 0.0018, source: "billed" },
        },
        paymentReceipts: [{ url: SHARE_URL, usd: 0.00188, services: ["exa"], transactionUrls: [] }],
      },
    ]);

    expect(summary.cost?.source).toBe("billed");
    expect(summary.cost?.usd).toBeCloseTo(0.003, 9);
    expect(summary.receipts).toHaveLength(1);
    expect(summary.receiptsUsd).toBeCloseTo(0.00188, 9);
  });

  it("hides total cost when any usage turn is unpriced, and downgrades partial usage to estimated", () => {
    const unpriced = summarizeTurnSpend([
      {
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "complete",
          inputTokens: 100,
          outputTokens: 50,
          hasSubagents: false,
          cost: { usd: 0.0012, source: "billed" },
        },
      },
      {
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "complete",
          inputTokens: 100,
          outputTokens: 50,
          hasSubagents: false,
        },
      },
    ]);
    expect(unpriced.cost).toBeNull();

    const partial = summarizeTurnSpend([
      {
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "partial",
          inputTokens: 100,
          outputTokens: 50,
          hasSubagents: false,
          cost: { usd: 0.0012, source: "billed" },
        },
      },
    ]);
    expect(partial.cost).toEqual({ usd: 0.0012, source: "estimated" });
  });
});

describe("formatModelPricing", () => {
  it("preserves sub-cent precision without misrounding", () => {
    expect(formatModelPricing({ input: 0.075, output: 0.3 })).toBe("$0.075 / $0.30");
    expect(formatModelPricing({ input: 0.028, output: 0.14 })).toBe("$0.028 / $0.14");
    expect(formatModelPricing({ input: 2.5, output: 10 })).toBe("$2.50 / $10");
    expect(formatModelPricing({ input: 0.00001, output: 0 })).toBe("<$0.0001 / $0");
  });
});
