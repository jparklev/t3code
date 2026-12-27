import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { mSource } from "gt-i18n";
import { describe, expect, it } from "vite-plus/test";

import {
  accessExpiry,
  balanceAccounts,
  formatAccessExpiryText,
  formatUsageBalances,
} from "./usageBalances.ts";

describe("usageBalances", () => {
  it("formats USD, token, negative, tiny, and unreadable balances without converting units", () => {
    expect(
      formatUsageBalances(
        [
          { unit: "USD", amount: 7.42 },
          { unit: "USD", amount: -1.25 },
          { unit: "USD", amount: 0.004 },
          { unit: "MACH", amount: 4.997 },
          { unit: "MACH", amount: 0.009 },
          { unit: "OUSD", amount: 0.002 },
          { unit: "USDC.e", amount: null },
        ],
        "en-US",
      ),
    ).toBe("$7.42 · -$1.25 · <$0.01 · 4.997 MACH · 0.009 MACH · <0.01 OUSD · - USDC.e");
  });

  it("collects only balance-bearing HTTP quota accounts and preserves source errors", () => {
    const sources: ReadonlyArray<UsageLimitSourceSnapshot> = [
      {
        id: UsageLimitSourceId.make("mcp:mercator"),
        kind: "http",
        label: "Mercator",
        checkedAt: "2026-12-26T00:00:00.000Z",
        accounts: [],
        error: "Mercator access ended. Sign in again.",
        quotaAccounts: [
          {
            id: "wallet",
            label: "0x3b09…d33f",
            windows: [],
            balances: [{ unit: "MACH", amount: 4.99 }],
          },
        ],
      },
      {
        id: UsageLimitSourceId.make("http-quota"),
        kind: "http",
        label: "Custom quota",
        checkedAt: "2026-12-26T00:00:00.000Z",
        accounts: [],
        quotaAccounts: [
          {
            id: "plan",
            label: "Monthly",
            windows: [{ id: "m", kind: "monthly", label: "Monthly", usedPercent: 20 }],
          },
        ],
      },
    ];
    const accounts = balanceAccounts(sources);
    expect(accounts).toHaveLength(1);
    expect(accounts[0]?.name).toBe("Mercator");
    expect(accounts[0]?.error).toBe("Mercator access ended. Sign in again.");
  });

  it("classifies expiry soon/expired and includes year when different from now", () => {
    const now = Date.parse("2026-12-26T12:00:00.000Z");
    const soon = accessExpiry({ expiresAt: "2026-12-30T12:00:00.000Z" }, now);
    expect(soon).toMatchObject({ soon: true, expired: false });
    expect(formatAccessExpiryText(soon!, mSource, "en-US", now)).toBe("Access expires Dec 30");

    const nextYear = accessExpiry({ expiresAt: "2027-01-25T12:00:00.000Z" }, now);
    expect(nextYear).toMatchObject({ soon: false, expired: false });
    expect(formatAccessExpiryText(nextYear!, mSource, "en-US", now)).toBe(
      "Access expires Jan 25, 2027",
    );

    const expired = accessExpiry({ expiresAt: "2026-12-20T12:00:00.000Z" }, now);
    expect(expired).toMatchObject({ soon: true, expired: true });
    expect(formatAccessExpiryText(expired!, mSource, "en-US", now)).toBe("Access expired Dec 20");
  });
});
