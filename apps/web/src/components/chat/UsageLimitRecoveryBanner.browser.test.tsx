import { RunId } from "@t3tools/contracts/baseSchemas";
import { mSource } from "gt-react";
import { expect, it, vi } from "vite-plus/test";

import "~/index.css";
import { render } from "../../../test/render";
import { ComposerBannerStack } from "./ComposerBannerStack";
import { tempoLimitBanner, useUsageLimitRecoveryBannerItem } from "./UsageLimitRecoveryBanner";

function RecoveryHarness({
  onManage,
  onSwitch,
}: {
  readonly onManage: () => void;
  readonly onSwitch: () => void;
}) {
  const item = useUsageLimitRecoveryBannerItem({
    runId: RunId.make("run-1"),
    errorCode: "tempo_daily_deposits",
    tempoDetail: "Tempo needs a 0.0003 MACH deposit. You have 0.0001 MACH left today.",
    onManageTempo: onManage,
    onSwitchModel: onSwitch,
    resetAt: null,
    isRetry: false,
    stoppedAt: "2026-12-27T12:00:00.000Z",
    settled: false,
    requestPending: false,
    snoozedUntil: null,
    recovery: null,
    timestampFormat: "12-hour",
    onChange: async () => {},
  });
  return item ? <ComposerBannerStack items={[item]} /> : null;
}

it("renders a quiet forecast without action buttons and a blocked warning with both actions", async () => {
  const onManage = vi.fn();
  const onSwitch = vi.fn();
  const forecast = tempoLimitBanner(
    null,
    "0.0002 MACH of Tempo deposits left today · Resets 5:00 PM",
    "12-hour",
    onSwitch,
    onManage,
    mSource,
  );
  await using forecastScreen = await render(<ComposerBannerStack items={[forecast]} />);
  await expect
    .element(forecastScreen.getByText("0.0002 MACH of Tempo deposits left today · Resets 5:00 PM"))
    .toBeVisible();
  expect(forecastScreen.container.querySelectorAll("button")).toHaveLength(0);

  const blocked = tempoLimitBanner(
    Date.parse("2026-12-28T17:00:00.000Z"),
    null,
    "12-hour",
    onSwitch,
    onManage,
    mSource,
  );
  await using blockedScreen = await render(<ComposerBannerStack items={[blocked]} />);
  await expect.element(blockedScreen.getByText("Tempo daily deposits")).toBeVisible();
  await expect.element(blockedScreen.getByRole("button", { name: "Manage limit" })).toBeVisible();
  await expect.element(blockedScreen.getByRole("button", { name: "Switch model" })).toBeVisible();
});

it("offers Manage limit and Switch model on a Tempo daily deposits recovery banner", async () => {
  const onManage = vi.fn();
  const onSwitch = vi.fn();
  await using screen = await render(<RecoveryHarness onManage={onManage} onSwitch={onSwitch} />);

  await expect.element(screen.getByText("Tempo daily deposits")).toBeVisible();
  await expect
    .element(
      screen.getByText("Tempo needs a 0.0003 MACH deposit. You have 0.0001 MACH left today."),
    )
    .toBeVisible();
  await screen.getByRole("button", { name: "Manage limit" }).click();
  await screen.getByRole("button", { name: "Switch model" }).click();
  expect(onManage).toHaveBeenCalledTimes(1);
  expect(onSwitch).toHaveBeenCalledTimes(1);
});
