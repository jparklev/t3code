import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
  OPENROUTER_CREDITS_CODE,
  TEMPO_DAILY_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import type { ReactNode } from "react";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";

type ButtonProps = { label: string; disabled?: boolean; onPress: () => void };

vi.mock("react-native", () => ({
  Linking: { openURL: vi.fn() },
  Pressable: ({ children, disabled, onPress }: ButtonProps & { children: ReactNode }) => (
    <button type="button" disabled={disabled} onClick={onPress}>
      {children}
    </button>
  ),
  View: ({ children }: { children: ReactNode }) => <div>{children}</div>,
}));
vi.mock("expo-clipboard", () => ({ setStringAsync: vi.fn() }));
vi.mock("../../components/ProviderIcon", () => ({ ProviderIcon: () => null }));
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children }: { children: ReactNode }) => <span>{children}</span>,
}));
vi.mock("../../components/ui/Button", () => ({
  Button: ({ label, disabled, onPress }: ButtonProps) => (
    <button type="button" disabled={disabled} onClick={onPress}>
      {label}
    </button>
  ),
}));
vi.mock("../../state/threads", () => ({ threadEnvironment: { updateMetadata: {} } }));
vi.mock("../../state/server", () => ({ serverEnvironment: {} }));
vi.mock("../../state/use-atom-command", () => ({ useAtomCommand: () => vi.fn() }));
vi.mock("../../i18n/formattingLocale", () => ({ useFormattingLocale: () => "en" }));

import { UsageLimitRecoveryCard } from "./UsageLimitRecoveryCard";

const DAY_MS = 24 * 60 * 60 * 1000;

function failedThread(
  resetAt: string | null,
  lastErrorCode?: string,
  lastErrorClass = "usage_limit",
  lastError?: string,
): EnvironmentThreadShell {
  return {
    id: "thread-1",
    updatedAt: new Date(0).toISOString(),
    snoozedUntil: null,
    latestRun: { runId: "run-1", completedAt: new Date(0).toISOString() },
    limitRecovery: null,
    runtime: {
      status: "failed",
      lastErrorClass,
      lastErrorCode,
      lastError,
      usageLimitResetAt: resetAt,
    },
  } as unknown as EnvironmentThreadShell;
}

describe("UsageLimitRecoveryCard", () => {
  // Older servers report ChatGPT sharing limits as provider errors and may store a reset.
  it.each([
    [
      CHATGPT_USAGE_LIMIT_CODE,
      "usage_limit",
      null,
      "ChatGPT usage limit reached",
      ["Manage usage"],
    ],
    [
      CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
      "usage_limit",
      null,
      "ChatGPT usage limit reached",
      ["Copy request for admin"],
    ],
    [
      CHATGPT_USAGE_LIMIT_CODE,
      "usage_limit",
      new Date(DAY_MS).toISOString(),
      "ChatGPT usage limit reached",
      ["Manage usage", "Resume at reset", "Snooze until reset"],
    ],
    [OPENROUTER_CREDITS_CODE, "usage_limit", null, "OpenRouter is out of credits", ["Add credits"]],
  ])(
    "shows one named notice for %s (%s, reset %s)",
    (code, errorClass, resetAt, heading, actions) => {
      using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
      vi.useFakeTimers({ now: 0 });
      const container = document.createElement("div");
      const root = createRoot(container);
      using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
      act(() =>
        root.render(
          <UsageLimitRecoveryCard
            thread={failedThread(resetAt, code, errorClass)}
            environmentId={"env-1" as EnvironmentId}
          />,
        ),
      );
      expect(container.textContent).toContain(heading);
      expect(container.textContent).not.toContain("did not report a reset time");
      expect([...container.querySelectorAll("button")].map((button) => button.textContent)).toEqual(
        actions,
      );
    },
  );

  it("shows Manage limit and Switch model on a Tempo daily deposits recovery card", () => {
    using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
    vi.useFakeTimers({ now: 0 });
    const container = document.createElement("div");
    const root = createRoot(container);
    using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
    act(() =>
      root.render(
        <UsageLimitRecoveryCard
          thread={failedThread(
            null,
            TEMPO_DAILY_LIMIT_CODE,
            "usage_limit",
            "Tempo needs a 0.0003 deposit. You have 0.0001 MACH left today.",
          )}
          environmentId={"env-1" as EnvironmentId}
          onManageTempo={() => {}}
          onSwitchModel={() => {}}
        />,
      ),
    );
    expect(container.textContent).toContain("Tempo daily deposits");
    expect(container.textContent).toContain("0.0001 MACH left today");
    expect([...container.querySelectorAll("button")].map((button) => button.textContent)).toEqual([
      "Manage limit",
      "Switch model",
    ]);
  });
});
