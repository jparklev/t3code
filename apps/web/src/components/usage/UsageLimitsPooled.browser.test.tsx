import { RegistryContext } from "@effect/atom-react";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../../test/render";
import {
  deriveProviderInstanceEntries,
  resolveProviderInstanceInitials,
} from "~/providerInstances";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { UsageLimitsPooled } from "./UsageLimitsPooled";

const now = Date.parse("2026-01-01T00:00:00.000Z");

function claude(instanceId: string, usedPercent: number, resetsAt: string): ServerProvider {
  return {
    instanceId: ProviderInstanceId.make(instanceId),
    driver: ProviderDriverKind.make("claudeAgent"),
    displayName: "Claude",
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated", email: `${instanceId}@example.com` },
    checkedAt: "2026-01-01T00:00:00.000Z",
    models: [],
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt: "2026-01-01T00:00:00.000Z",
      windows: [
        {
          id: "seven_day",
          kind: "weekly",
          label: "Weekly",
          usedPercent,
          resetsAt,
          windowDurationMins: 7 * 24 * 60,
        },
      ],
    },
  };
}

it.each([
  ["default account resets first", "2026-01-03T00:00:00.000Z", "2026-01-07T00:00:00.000Z"],
  ["second account resets first", "2026-01-07T00:00:00.000Z", "2026-01-03T00:00:00.000Z"],
])("popover badges match the model picker when the %s", async (_, defaultReset, secondReset) => {
  const providers = [
    claude("claudeAgent", 88, defaultReset),
    claude("claudeAgent_2", 0, secondReset),
  ];
  const entries = deriveProviderInstanceEntries(providers);
  const [defaultBadge, secondBadge] = entries.map((entry) =>
    resolveProviderInstanceInitials(entry, entries),
  );
  expect(defaultBadge).not.toBe(secondBadge);

  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <UsageLimitsPooled
        now={now}
        presentations={
          new Map([
            [
              EnvironmentId.make("primary"),
              { entry: { target: { label: "Local" } }, serverConfig: { providers } },
            ],
          ])
        }
      />
    </RegistryContext.Provider>,
  );

  const popoverBadge = async (segment: RegExp, left: string) => {
    await screen.getByRole("button", { name: segment }).first().hover();
    // The outgoing segment's panel stays mounted while the shared popover moves.
    const panel = () => page.getByRole("dialog").query()?.querySelector("[data-current]");
    await expect.poll(() => panel()?.textContent).toContain(left);
    return panel()?.querySelector("[aria-hidden]:not(svg)")?.textContent;
  };
  expect({
    default: await popoverBadge(/12% left/, "12%"),
    second: await popoverBadge(/100% left/, "100%"),
  }).toEqual({ default: defaultBadge, second: secondBadge });
});

it("renders Mercator wallet and OpenRouter balance cards with cap bars and expiry", async () => {
  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <UsageLimitsPooled
        now={now}
        presentations={
          new Map([
            [
              EnvironmentId.make("primary"),
              {
                entry: { target: { label: "Local" } },
                serverConfig: {
                  providers: [],
                  usageLimitSources: [
                    {
                      id: UsageLimitSourceId.make("mcp:mercator"),
                      kind: "http",
                      label: "Mercator",
                      checkedAt: "2026-01-01T00:00:00.000Z",
                      accounts: [],
                      quotaAccounts: [
                        {
                          id: "wallet",
                          label: "0x3b09…d33f",
                          manageUrl: "https://mercator.sh/account",
                          expiresAt: "2027-01-25T03:38:48.000Z",
                          balances: [
                            { unit: "MACH", amount: 4.99 },
                            { unit: "USDC.e", amount: 0.5 },
                          ],
                          windows: [
                            {
                              id: "mercator:mach",
                              kind: "other",
                              label: "50 MACH limit",
                              usedPercent: 1,
                              resetsAt: "2027-01-25T03:38:48.000Z",
                            },
                          ],
                        },
                      ],
                    },
                    {
                      id: UsageLimitSourceId.make("http-openrouter"),
                      kind: "http",
                      label: "OpenRouter",
                      checkedAt: "2026-01-01T00:00:00.000Z",
                      accounts: [],
                      quotaAccounts: [
                        {
                          id: "openrouter",
                          label: "Credits",
                          manageUrl: "https://openrouter.ai/settings/credits",
                          balances: [{ unit: "USD", amount: 7.42 }],
                          windows: [
                            {
                              id: "openrouter:limit",
                              kind: "other",
                              label: "$20 limit",
                              usedPercent: 25,
                            },
                          ],
                        },
                      ],
                    },
                  ],
                },
              },
            ],
          ])
        }
      />
    </RegistryContext.Provider>,
  );

  await expect.element(screen.getByText("Mercator")).toBeVisible();
  await expect.element(screen.getByText("0x3b09…d33f")).toBeVisible();
  await expect.element(screen.getByText("4.99 MACH · 0.50 USDC.e")).toBeVisible();
  await expect.element(screen.getByText("50 MACH limit")).toBeVisible();
  await expect.element(screen.getByText(/Access expires/)).toBeVisible();
  await expect.element(screen.getByText("OpenRouter")).toBeVisible();
  await expect.element(screen.getByText("$7.42")).toBeVisible();
  await expect.element(screen.getByText("$20 limit")).toBeVisible();
});

it("renders Pi Tempo daily deposits with formatted remaining MACH and wallet balance", async () => {
  const piTempo: ServerProvider = {
    instanceId: ProviderInstanceId.make("pi"),
    driver: ProviderDriverKind.make("pi"),
    displayName: "Pi",
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated", type: "Tempo", label: "Tempo · 0.01 MACH/day" },
    checkedAt: "2026-01-01T00:00:00.000Z",
    models: [],
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt: "2026-01-01T00:00:00.000Z",
      windows: [
        {
          id: "tempo_daily_deposits",
          kind: "other",
          label: "Tempo daily deposits",
          usedPercent: 20,
          resetsAt: "2026-01-02T00:00:00.000Z",
          windowDurationMins: 1440,
          tempo: { registered: true, remaining: 8_000, balance: 34_000 },
        },
      ],
    },
  };

  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <UsageLimitsPooled
        now={now}
        presentations={
          new Map([
            [
              EnvironmentId.make("primary"),
              { entry: { target: { label: "Local" } }, serverConfig: { providers: [piTempo] } },
            ],
          ])
        }
      />
    </RegistryContext.Provider>,
  );

  await expect.element(screen.getByText("Tempo daily deposits")).toBeVisible();
  await expect.element(screen.getByText("80%").first()).toBeVisible();
  await expect.element(screen.getByText("0.008 MACH left today · Wallet 0.034 MACH")).toBeVisible();
});
