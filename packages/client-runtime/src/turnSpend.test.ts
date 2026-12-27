import { mSource } from "gt-i18n";
import { describe, expect, it } from "vite-plus/test";

import {
  formatModelPricing,
  formatReceiptTotal,
  INITIAL_TEMPO_REGISTRATION_STATE,
  summarizeTurnSpend,
  tempoDetails,
  tempoForecast,
  tempoRegistrationAction,
  tempoThreadBudget,
  type TempoRegistrationState,
} from "./turnSpend.ts";

it("offers retry without payment after another thread registered the key", async () => {
  let retries = 0;
  const action = tempoRegistrationAction(
    false,
    INITIAL_TEMPO_REGISTRATION_STATE,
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

it("keeps Try again visible with the server message when registration fails", async () => {
  let state: TempoRegistrationState = INITIAL_TEMPO_REGISTRATION_STATE;
  let attempts = 0;
  const runAction = () =>
    tempoRegistrationAction(
      true,
      state,
      (next) => {
        state = next;
      },
      async () => {
        attempts += 1;
        return attempts === 1
          ? ({
              _tag: "Success",
              value: {
                phase: "failed",
                message: "Not enough pathUSD for registration.",
              },
            } as never)
          : ({ _tag: "Success", value: { phase: "succeeded" } } as never);
      },
      async () => {},
      false,
    );

  await runAction().pay();
  const failed = runAction();
  expect(failed.visible).toBe(true);
  expect(failed.label).toBe("Try again");
  expect(failed.detail).toContain("Not enough pathUSD for registration.");
  expect(failed.detail).toContain("0.006 pathUSD");

  await failed.pay();
  expect(attempts).toBe(2);
  expect(state).toEqual({ phase: "done" });
});

it("falls back to the confirmation warning when registration times out in a non-failed phase", async () => {
  let state: TempoRegistrationState = INITIAL_TEMPO_REGISTRATION_STATE;
  const runAction = () =>
    tempoRegistrationAction(
      true,
      state,
      (next) => {
        state = next;
      },
      async () =>
        ({
          _tag: "Success",
          value: { phase: "starting", message: "Starting sign-in." },
        }) as never,
      async () => {},
      false,
    );

  await runAction().pay();
  const failed = runAction();
  expect(failed.visible).toBe(true);
  expect(failed.label).toBe("Try again");
  expect(failed.detail).not.toContain("Starting sign-in.");
  expect(failed.detail).toContain("Check your Tempo activity");
  expect(failed.detail).toContain("0.006 pathUSD");
});

it("warns quietly before a shared key runs out and clears after reset", () => {
  const window = {
    tempo: { registered: true, remaining: 200, typicalDeposit: 120 },
    resetsAt: "2026-12-28T17:00:00.000Z",
  };
  const before = Date.parse("2026-12-28T16:00:00.000Z");
  const after = Date.parse("2026-12-28T17:00:01.000Z");
  const warning = tempoForecast(window, before, "5:00 PM", "en");
  expect(warning).toBeTruthy();
  expect(mSource(warning!)).toBe("0.0002 MACH of Tempo deposits left today · Resets 5:00 PM");
  expect(tempoForecast(window, after, "5:00 PM", "en")).toBeNull();
  expect(tempoForecast({ ...window, tempo: { ...window.tempo, remaining: 0 } }, before)).toBeNull();
  expect(
    tempoForecast({ ...window, tempo: { ...window.tempo, remaining: 890 } }, before),
  ).toBeNull();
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
      tempo: { deposit: 500, remaining: 140, allowance: 9500 },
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
    expect(formatReceiptTotal(spend)).toBe("0.00048 MACH");
    expect(spend.cost).toBeNull();
    expect(tempoDetails(model, "en").map((row) => [mSource(row.label), row.value])).toEqual([
      ["Deposit", "0.0005 MACH"],
      ["Refunded", "0.00014 MACH"],
    ]);
    const budget = tempoThreadBudget(spend.receipts, "en");
    expect(budget && [mSource(budget.label), budget.value]).toEqual([
      "Thread budget left",
      "0.00014 MACH",
    ]);
    const mixed = summarizeTurnSpend([
      {
        paymentReceipts: [model, { url: SHARE_URL, usd: 0.01, services: [], transactionUrls: [] }],
      },
    ]);
    expect(formatReceiptTotal(mixed, "en")).toBe("0.00036 MACH + $0.01");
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
