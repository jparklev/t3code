import { describe, expect, it } from "vite-plus/test";

import { formatModelPricing, summarizeTurnSpend } from "./turnSpend.ts";

const SHARE_URL =
  "https://mercator.sh/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f";

describe("summarizeTurnSpend", () => {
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
