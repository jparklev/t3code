import { EnvironmentId, IsoDateTime, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  resolveRetryWithBoostState,
  summarizeThreadRetryContext,
} from "@t3tools/client-runtime/turn-spend";
import { expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../../test/render";
import { BoostAdvisorPillView } from "./BoostAdvisorPill";
import { SpendWalletView } from "./SpendWallet";
import { useStableHandoffRuns } from "./useTimelineRows";

it("shows monthly allowance, pending hold, mode description, Included only switch, Disconnect confirmation, and triggers pause and preset changes", async () => {
  const onUpdateSettings = vi.fn();
  const onOpenThread = vi.fn();
  const setThreadIncludedOnly = vi.fn(async () => {});
  const disconnectTempo = vi.fn(async () => {});

  await using screen = await render(
    <SpendWalletView
      threadId={ThreadId.make("thread-child")}
      boostArmed={false}
      onUpdateSettings={onUpdateSettings}
      onOpenThread={onOpenThread}
      spend={{
        isSupported: true,
        canOperate: true,
        canManageWallet: true,
        setThreadIncludedOnly,
        connectTempo: async () => ({
          verificationUrl: "https://id.tempo.xyz/device",
          userCode: "ABCD-1234",
        }),
        cancelConnectTempo: async () => {},
        disconnectTempo,
        data: {
          paused: false,
          tempoWalletConnected: true,
          monthlyAllowanceUsd: 20,
          monthlyUsedUsd: 1.42,
          monthlyHeldUsd: 0.25,
          monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
          approvalMode: "included_first",
          currentThreadIncludedOnly: false,
          unsettledChannelCount: 1,
          lastConnectError: "Tempo key verification failed.",
          currentThreadBudget: {
            rootThreadId: ThreadId.make("thread-root"),
            title: "DeepSeek research",
            heldUsd: 0.25,
            spentUsd: 0.42,
            activePaidRuns: 1,
            includedOnly: false,
          },
          balances: [
            {
              source: "tempo",
              label: "Tempo",
              availableUsd: 2.5,
              unit: "OUSD",
              dailyRemainingUsd: 19.5,
              dailyLimitUsd: 20,
              manageUrl: "https://wallet.tempo.xyz",
              addFundsUrl:
                "https://id.tempo.xyz/deposit?address=0x0000000000000000000000000000000000000001&chain=mainnet&amount=5.00",
            },
            {
              source: "openrouter",
              label: "OpenRouter credits",
              availableUsd: 4.25,
              unit: "USD",
            },
          ],
          budgets: [
            {
              rootThreadId: ThreadId.make("thread-root"),
              title: "DeepSeek research",
              heldUsd: 0.25,
              spentUsd: 0.42,
              activePaidRuns: 1,
              includedOnly: false,
            },
          ],
          charges: [
            {
              id: "model:turn-1",
              rootThreadId: ThreadId.make("thread-root"),
              threadId: ThreadId.make("thread-child"),
              providerTurnId: "turn-1",
              threadTitle: "DeepSeek research",
              source: "tempo",
              label: "deepseek/deepseek-chat-v3.1",
              reason: "Parallel literature sweep requested by user",
              heldUsd: 0,
              spentUsd: 0.42,
              inputTokens: 800,
              outputTokens: 320,
              confirmed: true,
              url: "https://explore.testnet.tempo.xyz/tx/0xabc",
              createdAt: IsoDateTime.make("2026-12-28T00:00:00.000Z"),
              updatedAt: IsoDateTime.make("2026-12-28T00:00:00.000Z"),
            },
          ],
        },
      }}
    />,
  );

  const trigger = screen.getByRole("button", { name: /^Wallet$/i });
  await expect.element(trigger).toBeVisible();
  const triggerEl = trigger.element();
  const iconEl = triggerEl.querySelector("svg")!;
  const btnRect = triggerEl.getBoundingClientRect();
  const iconRect = iconEl.getBoundingClientRect();
  expect(triggerEl.scrollWidth).toBeLessThanOrEqual(triggerEl.clientWidth);
  expect(
    Math.abs(iconRect.left + iconRect.width / 2 - (btnRect.left + btnRect.width / 2)),
  ).toBeLessThanOrEqual(1);
  await userEvent.click(trigger);

  await expect.element(screen.getByText("$1.42 used of $20")).toBeVisible();
  await expect.element(screen.getByText("$0.25 pending")).toBeVisible();
  await expect
    .element(screen.getByText("Prefer default tools; pay when needed or Boosted."))
    .toBeVisible();
  await expect.element(screen.getByText("Tempo")).toBeVisible();
  await expect.element(screen.getByText("2.50 OUSD")).toBeVisible();
  await expect.element(screen.getByRole("link", { name: "Add funds" })).toBeVisible();
  await expect.element(screen.getByText("OpenRouter credits")).toBeVisible();
  await expect.element(screen.getByText(/still settling/i)).toBeVisible();
  await expect.element(screen.getByText("Tempo key verification failed.")).toBeVisible();
  await expect.element(screen.getByText("DeepSeek Chat V3.1")).toBeVisible();
  await expect
    .element(screen.getByText("Parallel literature sweep requested by user"))
    .toBeVisible();

  const suggestions = screen.getByRole("switch", { name: "Boost suggestions" });
  await expect.element(suggestions).toBeChecked();
  await userEvent.click(suggestions);
  expect(onUpdateSettings).toHaveBeenCalledWith({ boostSuggestionsEnabled: false });

  const includedSwitch = screen.getByRole("switch", { name: "Default tools only" });
  await expect.element(includedSwitch).not.toBeChecked();
  await userEvent.click(includedSwitch);
  expect(setThreadIncludedOnly).toHaveBeenCalledWith(ThreadId.make("thread-child"), true);

  await userEvent.click(screen.getByRole("button", { name: "$50" }));
  expect(onUpdateSettings).toHaveBeenCalledWith({ monthlySpendAllowanceUsd: 50 });

  await userEvent.click(screen.getByRole("button", { name: "Pause spending" }));
  expect(onUpdateSettings).toHaveBeenCalledWith({ spendingPaused: true });

  // Disconnect keeps the trigger disabled in place (no layout shift), focuses Cancel, and restores focus on Cancel
  const disconnectTrigger = screen.getByRole("button", { name: "Disconnect" });
  await userEvent.click(disconnectTrigger);
  expect(disconnectTempo).not.toHaveBeenCalled();
  await expect.element(screen.getByRole("button", { name: "Disconnect" }).first()).toBeDisabled();
  await expect.element(screen.getByText("Disconnect Tempo wallet?")).toBeVisible();
  await expect
    .element(screen.getByText("Active paid runs will stop and settle any open Tempo channels."))
    .toBeVisible();
  const cancelBtn = screen.getByRole("button", { name: "Cancel" });
  await expect.element(cancelBtn).toHaveFocus();
  await userEvent.click(cancelBtn);
  await expect.element(screen.getByRole("button", { name: "Disconnect" })).toHaveFocus();

  await userEvent.click(screen.getByRole("button", { name: "Disconnect" }));
  await userEvent.click(screen.getByRole("button", { name: "Disconnect" }).last());
  expect(disconnectTempo).toHaveBeenCalledTimes(1);
});

it("shows Est. and Settling badges, Show all (4) toggle, allowance-reached note, and Disconnected Connect-first state", async () => {
  await using screen = await render(
    <SpendWalletView
      threadId={ThreadId.make("thread-root")}
      boostArmed={false}
      onUpdateSettings={vi.fn()}
      onOpenThread={vi.fn()}
      spend={{
        isSupported: true,
        canOperate: true,
        canManageWallet: true,
        setThreadIncludedOnly: async () => {},
        connectTempo: async () => ({
          verificationUrl: "https://id.tempo.xyz/device",
          userCode: "WXYZ-5678",
        }),
        cancelConnectTempo: async () => {},
        disconnectTempo: async () => {},
        data: {
          paused: false,
          tempoWalletConnected: false,
          monthlyAllowanceUsd: 10,
          monthlyUsedUsd: 10,
          monthlyHeldUsd: 0,
          monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
          approvalMode: "included_first",
          currentThreadIncludedOnly: false,
          balances: [],
          budgets: [],
          charges: [
            {
              id: "c1",
              rootThreadId: ThreadId.make("thread-root"),
              threadId: ThreadId.make("thread-root"),
              providerTurnId: "t1",
              threadTitle: "Research",
              source: "openrouter",
              label: "deepseek/deepseek-chat-v3.1",
              reason: "Interrupted before first byte",
              heldUsd: 0,
              spentUsd: 0.04,
              confirmed: false,
              estimated: true,
              createdAt: IsoDateTime.make("2026-12-28T00:00:00.000Z"),
              updatedAt: IsoDateTime.make("2026-12-28T00:00:00.000Z"),
            },
            {
              id: "c2",
              rootThreadId: ThreadId.make("thread-root"),
              threadId: ThreadId.make("thread-root"),
              providerTurnId: "t2",
              threadTitle: "Research",
              source: "tempo",
              label: "~deepseek/deepseek-flash-latest",
              heldUsd: 0.03,
              spentUsd: 0,
              confirmed: false,
              createdAt: IsoDateTime.make("2026-12-28T00:01:00.000Z"),
              updatedAt: IsoDateTime.make("2026-12-28T00:01:00.000Z"),
            },
            {
              id: "c3",
              rootThreadId: ThreadId.make("thread-root"),
              threadId: ThreadId.make("thread-root"),
              providerTurnId: "t3",
              threadTitle: "Research",
              source: "mercator",
              label: "exa · search",
              heldUsd: 0,
              spentUsd: 0.01,
              confirmed: true,
              createdAt: IsoDateTime.make("2026-12-28T00:02:00.000Z"),
              updatedAt: IsoDateTime.make("2026-12-28T00:02:00.000Z"),
            },
            {
              id: "c4",
              rootThreadId: ThreadId.make("thread-root"),
              threadId: ThreadId.make("thread-root"),
              providerTurnId: "t4",
              threadTitle: "Research",
              source: "mercator",
              label: "firecrawl · scrape",
              heldUsd: 0,
              spentUsd: 0.03,
              confirmed: true,
              createdAt: IsoDateTime.make("2026-12-28T00:03:00.000Z"),
              updatedAt: IsoDateTime.make("2026-12-28T00:03:00.000Z"),
            },
          ],
        },
      }}
    />,
  );

  await userEvent.click(screen.getByRole("button", { name: /^Wallet/i }));
  await expect.element(screen.getByRole("button", { name: "Connect passkey" })).toBeVisible();
  await expect
    .element(screen.getByText("Monthly allowance reached. Raise the cap or wait for reset."))
    .toBeVisible();
  await expect.element(screen.getByText("$0.04 · Est.")).toBeVisible();
  await expect.element(screen.getByText("DeepSeek Flash")).toBeVisible();
  await expect.element(screen.getByText("Settling")).toBeVisible();

  const showAll = screen.getByRole("button", { name: "Show all (4)" });
  await expect.element(showAll).toBeVisible();
  await userEvent.click(showAll);
  await expect.element(screen.getByText("firecrawl · scrape")).toBeVisible();
  await expect.element(screen.getByRole("button", { name: "Show fewer" })).toBeVisible();
});

it("preserves run status through useStableHandoffRuns so Retry with Boost stays prominent on web after rollback", async () => {
  const instanceId = ProviderInstanceId.make("codex");
  const baseRuns = [
    {
      id: RunId.make("run-1"),
      ordinal: 1,
      providerInstanceId: instanceId,
      modelSelection: { instanceId, model: "gpt-6.3-astra" },
      status: "completed" as const,
    },
    {
      id: RunId.make("run-2"),
      ordinal: 2,
      providerInstanceId: instanceId,
      modelSelection: { instanceId, model: "gpt-6.3-astra" },
      status: "rolled_back" as const,
    },
  ];
  const snapshot = {
    paused: false,
    tempoWalletConnected: true,
    monthlyAllowanceUsd: 20,
    monthlyUsedUsd: 0,
    monthlyHeldUsd: 0,
    monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
    approvalMode: "boost_only" as const,
    currentThreadIncludedOnly: false,
    boostBlockedRunId: "run-1",
    balances: [],
    budgets: [],
    charges: [],
  };

  function Harness() {
    const stableRuns = useStableHandoffRuns(baseRuns);
    const { latestRunId, runWasBoosted, isWorking } = summarizeThreadRetryContext(
      stableRuns,
      "run-1",
    );
    const state = resolveRetryWithBoostState({
      snapshot,
      runId: "run-1",
      latestRunId,
      runWasBoosted,
      canOperate: true,
      isWorking,
    });
    return <div data-testid="retry-state">{`${latestRunId}:${state}:${String(isWorking)}`}</div>;
  }

  await using screen = await render(<Harness />);
  await expect
    .element(screen.getByTestId("retry-state"))
    .toHaveTextContent("run-1:prominent:false");
});

it("dismisses a Boost suggestion for one run and sends the next as a boosted follow-up", async () => {
  const onSend = vi.fn(async () => {});
  const prompt = "Check Mercator for an API that can retrieve the requested posts.";
  const pill = (runId: string, enabled = true, blocked = false) => {
    const snapshot = {
      paused: false,
      tempoWalletConnected: true,
      monthlyAllowanceUsd: 20,
      monthlyUsedUsd: 0,
      monthlyHeldUsd: 0,
      monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
      approvalMode: "boost_only" as const,
      balances: [],
      budgets: [],
      charges: [],
      ...(blocked ? { boostBlockedRunId: runId } : {}),
      boostSuggestion: {
        runId,
        capabilityId: "mercator",
        label: "Search Mercator for a paid API",
        prompt,
        estimatedUsd: 0.007,
      },
    };
    return (
      <BoostAdvisorPillView
        environmentId={EnvironmentId.make("env:test")}
        snapshot={snapshot}
        enabled={enabled}
        runs={[{ id: runId, ordinal: 1, status: "completed" }]}
        onSend={onSend}
      />
    );
  };
  await using screen = await render(pill("first"));
  const action = screen.getByRole("button", { name: /Send with Boost.*Search Mercator/ });
  await expect.element(action).toBeVisible();
  expect(action.element().getAttribute("title")).toBeNull();
  expect(action.element().textContent).toContain("$0.007");
  await userEvent.tab();
  await expect.element(action).toHaveFocus();
  await userEvent.click(screen.getByRole("button", { name: "Dismiss Boost suggestion" }));
  await screen.rerender(pill("first"));
  await expect.element(action).not.toBeInTheDocument();
  await screen.rerender(pill("next", false));
  await expect.element(action).not.toBeInTheDocument();
  await screen.rerender(pill("next", true, true));
  await expect.element(action).not.toBeInTheDocument();
  expect(onSend).not.toHaveBeenCalled();
  await screen.rerender(pill("next"));
  await userEvent.click(action);
  expect(onSend).toHaveBeenCalledExactlyOnceWith(prompt, { boost: true });
  await expect.element(action).not.toBeInTheDocument();
});
