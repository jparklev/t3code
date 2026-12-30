import { IsoDateTime, ProviderTurnId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it } from "vite-plus/test";

import { createBoostArms } from "./boostArms.ts";
import {
  boostSuggestionDismissedAtom,
  visibleBoostSuggestion,
  canUseBoost,
  formatBalanceAmount,
  formatChargeAmountLabel,
  formatChargeLabel,
  formatModelPricing,
  formatQuietTurnSpendSubject,
  formatShortUsd,
  formatTurnSpendTotalLabel,
  resolveRetryWithBoostState,
  selectVisibleThreadBudgets,
  shouldShowAddFunds,
  shouldShowThreadSpendBar,
  summarizeThreadRetryContext,
  summarizeUnifiedTurnSpend,
} from "./turnSpend.ts";

const SHARE_URL =
  "https://mercator.sh/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f";

describe("createBoostArms", () => {
  it("arms, reads, and disarms only the matching arm token", () => {
    const registry = AtomRegistry.make();
    const arms = createBoostArms(registry, "test:boost");

    expect(arms.read("env:t1")).toBeUndefined();
    arms.arm("env:t1");
    const firstArm = arms.read("env:t1");
    expect(firstArm).toBeTypeOf("number");

    // Disarming with a stale token MUST leave a newly armed state intact.
    arms.disarm("env:t1", (firstArm ?? 0) - 1);
    expect(arms.read("env:t1")).toBe(firstArm);

    arms.disarm("env:t1", firstArm);
    expect(arms.read("env:t1")).toBeUndefined();
  });

  it("keeps mobile/Nitro spend bar visible when lastConnectError is set even with zero funding", () => {
    expect(
      shouldShowThreadSpendBar(
        {
          paused: false,
          tempoWalletConnected: false,
          lastConnectError: "Passkey verification failed.",
          monthlyAllowanceUsd: 20,
          monthlyUsedUsd: 0,
          monthlyHeldUsd: 0,
          monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
          approvalMode: "included_first",
          balances: [],
          budgets: [],
          charges: [],
        },
        { boostArmed: false, expiresSoon: false },
      ),
    ).toBe(true);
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

describe("summarizeUnifiedTurnSpend", () => {
  it("prefers ledger charges over duplicate model cost + receipt rows", () => {
    const turnId = ProviderTurnId.make("turn-1");
    const threadId = ThreadId.make("thread-1");
    const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");
    const summary = summarizeUnifiedTurnSpend(
      [
        {
          id: turnId,
          model: "deepseek/deepseek-chat-v3.1",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            inputTokens: 100,
            outputTokens: 50,
            hasSubagents: false,
            cost: { usd: 0.0042, source: "billed" },
          },
          paymentReceipts: [
            {
              url: "https://explore.testnet.tempo.xyz/tx/0xabc",
              usd: 0.0042,
              services: ["OpenRouter · Tempo"],
              transactionUrls: [],
            },
          ],
        },
      ],
      [
        {
          id: "model:turn-1",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "tempo",
          label: "deepseek/deepseek-chat-v3.1",
          heldUsd: 0,
          spentUsd: 0.0042,
          confirmed: false,
          createdAt: now,
          updatedAt: now,
        },
      ],
    );

    expect(summary).not.toBeNull();
    expect(summary?.totalUsd).toBeCloseTo(0.0042, 9);
    expect(summary?.isSettling).toBe(true);
    expect(summary?.items).toHaveLength(1);
  });

  it("omits estimated included subscription turns while keeping billed provider cost additive alongside tool charges", () => {
    const turnId = ProviderTurnId.make("turn-mixed");
    const threadId = ThreadId.make("thread-1");
    const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");

    // Ordinary included subscription turn (estimated cost only, no ledger charges/receipts) stays quiet (null)!
    const includedOnly = summarizeUnifiedTurnSpend([
      {
        id: turnId,
        model: "claude-opus-5-6",
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "complete",
          inputTokens: 10_000,
          outputTokens: 2_000,
          hasSubagents: false,
          cost: { usd: 0.25, source: "estimated" },
        },
      },
    ]);
    expect(includedOnly).toBeNull();

    // Billed provider cost + Mercator + t3_run_model tool charges all appear additively with tokens!
    const summary = summarizeUnifiedTurnSpend(
      [
        {
          id: turnId,
          model: "openrouter/anthropic/claude-sonnet-4.5",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            inputTokens: 10_000,
            outputTokens: 2_000,
            hasSubagents: false,
            cost: { usd: 0.25, source: "billed" },
          },
        },
      ],
      [
        {
          id: "mercator:thread-1:req-1",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "mercator",
          label: "Exa search",
          heldUsd: 0,
          spentUsd: 0.1,
          confirmed: true,
          url: SHARE_URL,
          createdAt: now,
          updatedAt: now,
        },
        {
          id: "model:tool:turn-mixed:abc123",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "tempo",
          label: "deepseek/deepseek-chat-v3.1",
          heldUsd: 0,
          spentUsd: 0.02,
          inputTokens: 500,
          outputTokens: 150,
          confirmed: true,
          url: "https://explore.testnet.tempo.xyz/tx/0x123",
          createdAt: now,
          updatedAt: now,
        },
      ],
    );

    expect(summary).not.toBeNull();
    expect(summary?.totalUsd).toBeCloseTo(0.37, 9);
    expect(summary?.items).toHaveLength(3);
    expect(summary?.items.find((i) => i.id.startsWith("model:tool:"))?.inputTokens).toBe(500);
  });

  it("deduplicates per provider turn and keeps unrelated turns and legacy receipts intact", () => {
    const t1 = ProviderTurnId.make("turn-gateway");
    const t2 = ProviderTurnId.make("turn-direct");
    const threadId = ThreadId.make("thread-1");
    const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");
    const summary = summarizeUnifiedTurnSpend(
      [
        {
          id: t1,
          model: "deepseek/deepseek-chat-v3.1",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            inputTokens: 100,
            outputTokens: 50,
            hasSubagents: false,
            cost: { usd: 0.04, source: "billed" },
          },
        },
        {
          id: t2,
          model: "claude-opus-5-6",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            inputTokens: 1000,
            outputTokens: 500,
            hasSubagents: false,
            cost: { usd: 0.3, source: "billed" },
          },
          paymentReceipts: [{ url: SHARE_URL, usd: 0.05, services: ["exa"], transactionUrls: [] }],
        },
      ],
      [
        {
          id: "model:turn-gateway:abc",
          rootThreadId: threadId,
          threadId,
          providerTurnId: t1,
          source: "tempo",
          label: "deepseek/deepseek-chat-v3.1",
          heldUsd: 0,
          spentUsd: 0.04,
          confirmed: true,
          createdAt: now,
          updatedAt: now,
        },
      ],
    );

    expect(summary).not.toBeNull();
    expect(summary?.totalUsd).toBeCloseTo(0.39, 9);
    expect(summary?.items).toHaveLength(3);
  });

  it("pins the active thread budget first ahead of the 6-entry cap", () => {
    const activeId = ThreadId.make("thread-active");
    const budgets = Array.from({ length: 8 }, (_, idx) => ({
      rootThreadId: ThreadId.make(`thread-${idx}`),
      heldUsd: 0,
      spentUsd: 0.1 * idx,
      activePaidRuns: 0,
      includedOnly: false,
    }));
    const visible = selectVisibleThreadBudgets(
      {
        paused: false,
        tempoWalletConnected: false,
        monthlyAllowanceUsd: 20,
        monthlyUsedUsd: 3.5,
        monthlyHeldUsd: 0,
        monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
        approvalMode: "included_first",
        currentThreadBudget: {
          rootThreadId: activeId,
          heldUsd: 0,
          spentUsd: 1,
          activePaidRuns: 0,
          includedOnly: false,
        },
        balances: [],
        budgets,
        charges: [],
      },
      activeId,
      6,
    );
    expect(visible).toHaveLength(6);
    expect(visible[0]?.rootThreadId).toBe(activeId);
  });

  it("formats quiet turn spend subjects and preserves charge reason", () => {
    const turnId = ProviderTurnId.make("turn-quiet");
    const threadId = ThreadId.make("thread-quiet");
    const now = IsoDateTime.make("2026-12-28T00:00:00.000Z");

    const single = summarizeUnifiedTurnSpend(
      [{ id: turnId, model: "claude-opus-5-6" }],
      [
        {
          id: "mercator:1",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "mercator",
          label: "exa · POST /search",
          reason: "Find primary citations on TIP-1034",
          heldUsd: 0,
          spentUsd: 0.015,
          confirmed: true,
          url: SHARE_URL,
          createdAt: now,
          updatedAt: now,
        },
      ],
    );
    expect(single).not.toBeNull();
    expect(single?.items[0]?.reason).toBe("Find primary citations on TIP-1034");
    expect(formatQuietTurnSpendSubject(single!)).toEqual({
      kind: "single",
      name: "exa",
      count: 1,
    });

    const multi = summarizeUnifiedTurnSpend(
      [{ id: turnId, model: "claude-opus-5-6" }],
      [
        {
          id: "mercator:1",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "mercator",
          label: "exa · POST /search",
          heldUsd: 0,
          spentUsd: 0.015,
          confirmed: true,
          createdAt: now,
          updatedAt: now,
        },
        {
          id: "model:tool:turn-quiet:1",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "tempo",
          label: "deepseek/deepseek-chat-v3.1",
          heldUsd: 0,
          spentUsd: 0.004,
          confirmed: true,
          createdAt: now,
          updatedAt: now,
        },
      ],
    );
    expect(formatQuietTurnSpendSubject(multi!)).toEqual({
      kind: "multi",
      name: "exa, DeepSeek Chat V3.1",
      count: 2,
    });

    expect(formatChargeLabel("~deepseek/deepseek-flash-latest")).toBe("DeepSeek Flash");
    expect(formatChargeLabel("t3-tempo/deepseek/deepseek-flash-latest")).toBe("DeepSeek Flash");
    expect(formatChargeLabel("openrouter/~deepseek/deepseek-flash-latest")).toBe("DeepSeek Flash");
    expect(formatChargeLabel("deepseek/deepseek-chat-v3.1")).toBe("DeepSeek Chat V3.1");
    expect(formatChargeLabel("anthropic/claude-sonnet-4.5:nitro")).toBe("Claude Sonnet 4.5");
    expect(formatChargeLabel("exa · POST /search")).toBe("exa · search");
    expect(formatChargeLabel("x402-x402-apidirect-io-0ed3742f · GET /v1/twitter/posts")).toBe(
      "apidirect.io · twitter/posts",
    );
    expect(
      formatChargeLabel("x402-x402-apidirect-io-0ed3742f · GET /v1/twitter/posts (+2 more)"),
    ).toBe("apidirect.io · twitter/posts (+2)");
    expect(formatChargeLabel("openrouter · POST /v1/chat/completions")).toBe(
      "openrouter · chat/completions",
    );
    expect(formatChargeLabel("glim-sh · POST /api/v1/twitter/tweets/search")).toBe(
      "glim.sh · twitter/tweets/search",
    );
    expect(formatChargeLabel("orth-scrapecreators · GET /v1/youtube/video/transcript")).toBe(
      "scrapecreators · youtube/video/transcript",
    );
    expect(formatChargeLabel("x402-x402-apidirect-io-0ed3742f")).toBe("apidirect.io");

    expect(
      formatChargeAmountLabel(
        { spentUsd: 0, heldUsd: 0.03, confirmed: false },
        { settling: "Settling", estimated: "Est." },
        "en-US",
      ),
    ).toBe("Settling");
    expect(
      formatChargeAmountLabel(
        { spentUsd: 0.0004, heldUsd: 0, confirmed: false },
        { settling: "Settling", estimated: "Est." },
        "en-US",
      ),
    ).toBe("$0.0004 · Settling");
    expect(
      formatChargeAmountLabel(
        { spentUsd: 0.02, heldUsd: 0, confirmed: true },
        { settling: "Settling", estimated: "Est." },
        "en-US",
      ),
    ).toBe("$0.02");

    // Turn spend items format provider-billed slugs and keep held-only charges flicker-free.
    const heldTurn = summarizeUnifiedTurnSpend(
      [
        {
          id: turnId,
          model: "~deepseek/deepseek-flash-latest",
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            inputTokens: 100,
            outputTokens: 50,
            hasSubagents: false,
            cost: { usd: 0.001, source: "billed" },
          },
        },
      ],
      [
        {
          id: "model:tool:held:1",
          rootThreadId: threadId,
          threadId,
          providerTurnId: turnId,
          source: "tempo",
          label: "~deepseek/deepseek-flash-latest",
          heldUsd: 0.03,
          spentUsd: 0,
          confirmed: false,
          createdAt: now,
          updatedAt: now,
        },
      ],
    );
    expect(heldTurn?.items[0]?.label).toBe("DeepSeek Flash");
    expect(
      formatChargeAmountLabel(
        heldTurn!.items[1]!,
        { settling: "Settling", estimated: "Est." },
        "en-US",
      ),
    ).toBe("Settling");
    expect(formatTurnSpendTotalLabel(heldTurn!, "Settling", "en-US")).toBe("Settling");

    // Partial provider-billed cost marks both summary and item as estimated.
    const partialTurn = summarizeUnifiedTurnSpend([
      {
        id: turnId,
        model: "t3-tempo/deepseek/deepseek-flash-latest",
        turnTokenUsage: {
          usageScope: "main_agent",
          usageStatus: "partial",
          inputTokens: 100,
          outputTokens: 50,
          hasSubagents: false,
          cost: { usd: 0.02, source: "billed" },
        },
      },
    ]);
    expect(partialTurn?.isEstimated).toBe(true);
    expect(partialTurn?.items[0]?.label).toBe("DeepSeek Flash");
    expect(partialTurn?.items[0]?.confirmed).toBe(false);
    expect(partialTurn?.items[0]?.estimated).toBe(true);
    expect(
      formatChargeAmountLabel(
        partialTurn!.items[0]!,
        { settling: "Settling", estimated: "Est." },
        "en-US",
      ),
    ).toBe("$0.02 · Est.");
    expect(formatTurnSpendTotalLabel(partialTurn!, "Settling", "en-US")).toBe("≈$0.02");

    expect(
      canUseBoost({
        paused: false,
        tempoWalletConnected: true,
        monthlyAllowanceUsd: 20,
        monthlyUsedUsd: 0,
        monthlyHeldUsd: 0,
        monthResetsAt: now,
        approvalMode: "included_first",
        currentThreadIncludedOnly: false,
        balances: [],
        budgets: [],
        charges: [],
      }),
    ).toBe(true);
    expect(
      canUseBoost({
        paused: false,
        tempoWalletConnected: true,
        monthlyAllowanceUsd: 20,
        monthlyUsedUsd: 0,
        monthlyHeldUsd: 0,
        monthResetsAt: now,
        approvalMode: "included_first",
        currentThreadIncludedOnly: true,
        balances: [],
        budgets: [],
        charges: [],
      }),
    ).toBe(false);

    expect(formatShortUsd(0, "en-US")).toBe("$0");
    expect(formatShortUsd(20, "en-US")).toBe("$20");
    expect(formatShortUsd(20, "sv-SE")).toContain("US$");
    expect(formatBalanceAmount(12.5, "pathUSD", "en-US")).toBe("12.50 pathUSD");
    expect(formatBalanceAmount(12.5, "OUSD", "en-US")).toBe("12.50 OUSD");
    expect(formatBalanceAmount(16.92, "USD", "en-US")).toBe("$16.92");

    // Add funds shows only when Tempo mainnet addFundsUrl is set and balance < $5.
    expect(
      shouldShowAddFunds({
        source: "tempo",
        label: "Tempo",
        availableUsd: 2.5,
        unit: "OUSD",
        addFundsUrl: "https://id.tempo.xyz/deposit?address=0x1&chain=mainnet&amount=5.00",
      }),
    ).toBe(true);
    expect(
      shouldShowAddFunds({
        source: "tempo",
        label: "Tempo",
        availableUsd: 5,
        unit: "OUSD",
        addFundsUrl: "https://id.tempo.xyz/deposit?address=0x1&chain=mainnet&amount=5.00",
      }),
    ).toBe(false);
    expect(
      shouldShowAddFunds({
        source: "tempo",
        label: "Tempo (Moderato testnet)",
        availableUsd: 1,
        unit: "pathUSD",
      }),
    ).toBe(false);

    // Retry with Boost: prominent when latest unboosted run hit boost_only, subtle otherwise, hidden on older/boosted/busy runs.
    const baseSnapshot = {
      paused: false,
      tempoWalletConnected: true,
      monthlyAllowanceUsd: 20,
      monthlyUsedUsd: 0,
      monthlyHeldUsd: 0,
      monthResetsAt: now,
      approvalMode: "boost_only" as const,
      currentThreadIncludedOnly: false,
      boostBlockedRunId: "run-2",
      balances: [],
      budgets: [],
      charges: [],
    };
    expect(
      resolveRetryWithBoostState({
        snapshot: baseSnapshot,
        runId: "run-2",
        latestRunId: "run-2",
        runWasBoosted: false,
        canOperate: true,
        isWorking: false,
      }),
    ).toBe("prominent");
    const { boostBlockedRunId: _omitBoostBlocked, ...unblockedSnapshot } = baseSnapshot;
    const offer = {
      runId: "run-2",
      capabilityId: "mercator",
      label: "Search Mercator",
      prompt: "Search Mercator for an API.",
    };
    const snapshot = { ...unblockedSnapshot, boostSuggestion: offer };
    const completed = { id: "run-2", ordinal: 2, status: "completed" };
    expect(visibleBoostSuggestion(snapshot, [completed], true)).toBe(offer);
    expect(visibleBoostSuggestion(snapshot, [completed], false)).toBeUndefined();
    expect(
      visibleBoostSuggestion({ ...baseSnapshot, boostSuggestion: offer }, [completed], true),
    ).toBeUndefined();
    for (const status of ["running", "cancelled", "failed", "interrupted", "rolled_back"]) {
      expect(visibleBoostSuggestion(snapshot, [{ ...completed, status }], true)).toBeUndefined();
    }
    expect(visibleBoostSuggestion(snapshot, [{ ...completed, boost: true }], true)).toBeUndefined();
    expect(
      visibleBoostSuggestion(
        snapshot,
        [completed, { id: "new", ordinal: 3, status: "completed" }],
        true,
      ),
    ).toBeUndefined();
    const registry = AtomRegistry.make();
    registry.set(boostSuggestionDismissedAtom("env", "run-2"), true);
    expect(registry.get(boostSuggestionDismissedAtom("env", "run-2"))).toBe(true);
    expect(registry.get(boostSuggestionDismissedAtom("other", "run-2"))).toBe(false);
    expect(registry.get(boostSuggestionDismissedAtom("env", "new"))).toBe(false);
    expect(
      resolveRetryWithBoostState({
        snapshot: unblockedSnapshot,
        runId: "run-2",
        latestRunId: "run-2",
        runWasBoosted: false,
        canOperate: true,
        isWorking: false,
      }),
    ).toBe("subtle");
    expect(
      resolveRetryWithBoostState({
        snapshot: baseSnapshot,
        runId: "run-2",
        latestRunId: "run-2",
        runWasBoosted: true,
        canOperate: true,
        isWorking: false,
      }),
    ).toBe("hidden");
    expect(
      resolveRetryWithBoostState({
        snapshot: baseSnapshot,
        runId: "run-1",
        latestRunId: "run-2",
        runWasBoosted: false,
        canOperate: true,
        isWorking: false,
      }),
    ).toBe("hidden");

    expect(
      summarizeThreadRetryContext(
        [
          { id: "run-1", ordinal: 1, status: "completed", boost: true },
          { id: "run-2", ordinal: 2, status: "completed" },
        ],
        "run-2",
      ),
    ).toEqual({ latestRunId: "run-2", runWasBoosted: false, isWorking: false });
    expect(
      summarizeThreadRetryContext(
        [
          { id: "run-1", ordinal: 1, status: "completed", boost: true },
          { id: "run-2", ordinal: 2, status: "running" },
        ],
        "run-1",
      ),
    ).toEqual({ latestRunId: "run-2", runWasBoosted: true, isWorking: true });
    // Rolled-back runs are ignored for both isWorking and latestRunId (before or after a completed run).
    expect(
      summarizeThreadRetryContext(
        [
          { id: "run-0", ordinal: 1, status: "rolled_back" },
          { id: "run-1", ordinal: 2, status: "completed" },
          { id: "run-2", ordinal: 3, status: "rolled_back" },
        ],
        "run-1",
      ),
    ).toEqual({ latestRunId: "run-1", runWasBoosted: false, isWorking: false });
  });
});
