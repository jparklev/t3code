import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import {
  SPEND_ALLOWANCE_PRESETS,
  SPEND_APPROVAL_MODES,
  canUseBoost,
  formatBalanceAmount,
  formatChargeAmountLabel,
  formatChargeLabel,
  formatShortUsd,
  isTempoKeyExpiringSoon,
  isTempoTransactionUrl,
  selectVisibleThreadBudgets,
  shouldShowAddFunds,
  turnSpendCopy,
} from "@t3tools/client-runtime/turn-spend";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { SpendApprovalMode, SpendSource } from "@t3tools/contracts/spend";
import { formatCostUsd } from "@t3tools/shared/usageFormat";
import { useNavigate } from "@tanstack/react-router";
import { T, useGT, useMessages, Var } from "gt-react";
import {
  AlertTriangleIcon,
  CheckIcon,
  ChevronDownIcon,
  ExternalLinkIcon,
  KeyRoundIcon,
  PauseIcon,
  PlayIcon,
  WalletIcon,
} from "lucide-react";
import { useRef, useState } from "react";

import { useEnvironmentSettings, useUpdateEnvironmentSettings } from "../../hooks/useSettings";
import { useFormattingLocale } from "../../i18n/I18nProvider";
import { type EnvironmentSpendState, useEnvironmentSpend } from "../../lib/spendState";
import { buildThreadRouteParams } from "../../threadRoutes";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { Switch } from "../ui/switch";
import { Toggle } from "../ui/toggle";
import { ToggleGroup, ToggleGroupItem } from "../ui/toggle-group";
import { disarmBoost, useBoostArmed } from "./boostArms";

function sourceName(source: SpendSource): string {
  switch (source) {
    case "tempo":
      // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
      return "Tempo";
    case "openrouter":
      return "OpenRouter";
    case "mercator":
      // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
      return "Mercator";
  }
}

export function SpendWallet({
  environmentId,
  threadId,
  isServerThread = true,
}: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly isServerThread?: boolean;
}) {
  const navigate = useNavigate();
  const spend = useEnvironmentSpend(environmentId, isServerThread ? threadId : undefined);
  const updateSettings = useUpdateEnvironmentSettings(environmentId);
  const boostSuggestionsEnabled = useEnvironmentSettings(
    environmentId,
    (settings) => settings.boostSuggestionsEnabled,
  );
  const threadKey = scopedThreadKey(scopeThreadRef(environmentId, threadId));
  const boostArmed = useBoostArmed(threadKey);

  return (
    <SpendWalletView
      threadId={threadId}
      isServerThread={isServerThread}
      spend={spend}
      boostArmed={boostArmed}
      boostSuggestionsEnabled={boostSuggestionsEnabled}
      onDisarmBoost={() => disarmBoost(threadKey)}
      onUpdateSettings={(patch) => void updateSettings(patch)}
      onOpenThread={(targetThreadId) =>
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(scopeThreadRef(environmentId, targetThreadId)),
        })
      }
    />
  );
}

export function SpendWalletView({
  threadId,
  isServerThread = true,
  spend,
  boostArmed,
  boostSuggestionsEnabled = true,
  onDisarmBoost,
  onUpdateSettings,
  onOpenThread,
}: {
  readonly threadId: ThreadId;
  readonly isServerThread?: boolean;
  readonly spend: EnvironmentSpendState;
  readonly boostArmed: boolean;
  readonly boostSuggestionsEnabled?: boolean;
  readonly onDisarmBoost?: () => void;
  readonly onUpdateSettings: (patch: {
    readonly spendingPaused?: boolean;
    readonly boostSuggestionsEnabled?: boolean;
    readonly monthlySpendAllowanceUsd?: number;
    readonly spendApprovalMode?: SpendApprovalMode;
  }) => void;
  readonly onOpenThread: (targetThreadId: ThreadId) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const locale = useFormattingLocale();
  const [open, setOpen] = useState(false);
  const [connecting, setConnecting] = useState(false);
  const [disconnecting, setDisconnecting] = useState(false);
  const [confirmingDisconnect, setConfirmingDisconnect] = useState(false);
  const [showAllCharges, setShowAllCharges] = useState(false);
  const [togglingId, setTogglingId] = useState<ThreadId | null>(null);
  const [nowMs] = useState(() => Date.now());
  const disconnectButtonRef = useRef<HTMLButtonElement>(null);

  if (!spend.isSupported) return null;

  const data = spend.data;
  const paused = data?.paused === true;
  const pendingConnect = data?.pendingTempoConnect;
  const lastConnectError = data?.lastConnectError;
  const unsettledCount = data?.unsettledChannelCount ?? 0;
  const recoveryWarning =
    unsettledCount > 0
      ? m(
          unsettledCount === 1
            ? turnSpendCopy.unsettledChannelOne
            : turnSpendCopy.unsettledChannelsMany,
        )
      : undefined;
  const visibleBudgets = selectVisibleThreadBudgets(data, threadId, 6);
  const tempoBalance = data?.balances.find((b) => b.source === "tempo");
  const expiresSoon = isTempoKeyExpiringSoon(tempoBalance, nowMs);
  const monthlyAllowanceUsd = data?.monthlyAllowanceUsd ?? 20;
  const monthlyUsedUsd = data?.monthlyUsedUsd ?? 0;
  const monthlyHeldUsd = data?.monthlyHeldUsd ?? 0;
  const monthlyRatio =
    monthlyAllowanceUsd > 0
      ? Math.min(1, (monthlyUsedUsd + monthlyHeldUsd) / monthlyAllowanceUsd)
      : 1;
  const allowanceReached =
    monthlyAllowanceUsd > 0 && monthlyUsedUsd + monthlyHeldUsd >= monthlyAllowanceUsd;
  const includedOnly = data?.currentThreadIncludedOnly === true;
  const approvalMode = data?.approvalMode ?? "included_first";
  const boostEligible = canUseBoost(data);

  const modeLabel =
    approvalMode === "boost_only"
      ? gt`Boost only`
      : approvalMode === "ask"
        ? gt`Ask first`
        : gt`Default tools first`;

  const modeDescription = m(
    approvalMode === "boost_only"
      ? turnSpendCopy.modeBoostOnlyDesc
      : approvalMode === "ask"
        ? turnSpendCopy.modeAskDesc
        : turnSpendCopy.modeIncludedFirstDesc,
  );

  const triggerLabel = pendingConnect
    ? gt`Confirm passkey`
    : paused
      ? gt`Paused`
      : boostArmed && boostEligible
        ? gt`Boost`
        : includedOnly
          ? gt`Default only`
          : null;

  const isWarningState = Boolean(
    paused ||
    allowanceReached ||
    pendingConnect ||
    lastConnectError ||
    recoveryWarning ||
    expiresSoon,
  );

  const handleConnectTempo = () => {
    setConnecting(true);
    void spend
      .connectTempo({ allowanceUsd: monthlyAllowanceUsd })
      .then((pending) => {
        window.open(pending.verificationUrl, "_blank", "noopener,noreferrer");
      })
      .catch(() => {
        // Error is surfaced by useAtomCommand toast + server lastConnectError.
      })
      .finally(() => {
        setConnecting(false);
      });
  };

  const handleDisconnectTempo = () => {
    setDisconnecting(true);
    void spend
      .disconnectTempo()
      .catch(() => {
        // Error is surfaced by useAtomCommand toast.
      })
      .finally(() => {
        setDisconnecting(false);
        setConfirmingDisconnect(false);
      });
  };

  const handleToggleIncludedOnly = (targetThreadId: ThreadId, next: boolean) => {
    setTogglingId(targetThreadId);
    void spend
      .setThreadIncludedOnly(targetThreadId, next)
      .then(() => {
        if (next && targetThreadId === threadId && boostArmed) {
          onDisarmBoost?.();
        }
      })
      .finally(() => {
        setTogglingId(null);
      });
  };

  const handleOpenThread = (targetThreadId: ThreadId) => {
    setOpen(false);
    onOpenThread(targetThreadId);
  };

  const allCharges = data?.charges ?? [];
  const visibleCharges = showAllCharges ? allCharges : allCharges.slice(0, 3);
  const otherBalances = (data?.balances ?? []).filter((b) => b.source !== "tempo");
  const isDisconnected = !data?.tempoWalletConnected && !pendingConnect;

  return (
    <Popover
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) setConfirmingDisconnect(false);
      }}
    >
      <PopoverTrigger
        render={
          !isWarningState && !triggerLabel ? (
            <Toggle pressed={open} variant="ghost" size="sm" aria-label={gt`Wallet`} />
          ) : (
            <Button
              type="button"
              size={triggerLabel ? "sm" : "icon-sm"}
              variant={isWarningState ? "ghost-warning" : "ghost"}
              className={!triggerLabel ? "relative" : undefined}
              aria-label={triggerLabel ? `${gt`Wallet`}: ${triggerLabel}` : gt`Wallet`}
            />
          )
        }
      >
        {paused || pendingConnect || lastConnectError || recoveryWarning || allowanceReached ? (
          <span
            aria-hidden
            className={
              triggerLabel
                ? "size-1.5 rounded-full bg-warning"
                : "pointer-events-none absolute top-1 right-1 size-1.5 rounded-full bg-warning"
            }
          />
        ) : null}
        <WalletIcon aria-hidden className="size-4" />
        {triggerLabel ? <span className="text-xs">{triggerLabel}</span> : null}
      </PopoverTrigger>
      <PopoverPopup align="end" side="bottom" className="w-[336px]">
        <div className="flex flex-col divide-y divide-border/60 text-xs">
          <div className="flex items-center justify-between gap-2 pb-2.5">
            <span className="font-medium text-foreground">
              <T>Wallet</T>
            </span>
            {spend.canManageWallet ? (
              <Button
                type="button"
                size="xs"
                variant={paused ? "warning-outline" : "ghost-muted"}
                onClick={() => onUpdateSettings({ spendingPaused: !paused })}
              >
                {paused ? (
                  <>
                    <PlayIcon aria-hidden className="size-3" />
                    <T>Resume spending</T>
                  </>
                ) : (
                  <>
                    <PauseIcon aria-hidden className="size-3" />
                    <T>Pause spending</T>
                  </>
                )}
              </Button>
            ) : null}
          </div>

          {recoveryWarning ? (
            <div className="flex items-start gap-2 py-2.5 text-warning-foreground">
              <AlertTriangleIcon aria-hidden className="mt-0.5 size-3.5 shrink-0" />
              <span className="text-2xs leading-snug">{recoveryWarning}</span>
            </div>
          ) : null}

          {lastConnectError && !pendingConnect ? (
            <div className="flex items-start gap-2 py-2.5 text-warning-foreground">
              <AlertTriangleIcon aria-hidden className="mt-0.5 size-3.5 shrink-0" />
              <span className="text-2xs leading-snug">{lastConnectError}</span>
            </div>
          ) : null}

          {pendingConnect ? (
            <div className="flex flex-col gap-2 py-2.5">
              <div className="flex items-center gap-1.5 font-medium text-warning-foreground">
                <KeyRoundIcon aria-hidden className="size-3.5" />
                {pendingConnect.kind === "budget" ? (
                  <T>Key confirmation waiting</T>
                ) : (
                  <T>Passkey confirmation waiting</T>
                )}
              </div>
              {pendingConnect.userCode ? (
                <div className="font-mono text-xs tracking-wider text-foreground">
                  {pendingConnect.userCode}
                </div>
              ) : null}
              <div className="flex items-center justify-between gap-2">
                <a
                  href={pendingConnect.verificationUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 font-medium text-foreground underline underline-offset-2"
                >
                  <T>Open Tempo passkey</T>
                  <ExternalLinkIcon aria-hidden className="size-3" />
                </a>
                <Button
                  type="button"
                  size="xs"
                  variant="ghost-muted"
                  onClick={() => void spend.cancelConnectTempo()}
                >
                  <T>Cancel</T>
                </Button>
              </div>
            </div>
          ) : null}

          {isDisconnected && spend.canManageWallet ? (
            <div className="flex items-center justify-between gap-2 py-2.5">
              <div className="min-w-0">
                <div className="font-medium text-foreground">
                  <T>Tempo wallet</T>
                </div>
                <div className="text-2xs text-muted-foreground">
                  <T>Connect with a passkey to fund paid tools.</T>
                </div>
              </div>
              <Button
                type="button"
                size="xs"
                variant="default"
                disabled={connecting}
                onClick={() => void handleConnectTempo()}
              >
                <KeyRoundIcon aria-hidden className="size-3" />
                <T>Connect passkey</T>
              </Button>
            </div>
          ) : null}

          <div className="flex flex-col gap-2 py-2.5">
            <div className="flex items-baseline justify-between gap-2">
              <span className="text-2xs font-medium text-muted-foreground">
                <T>Monthly allowance</T>
              </span>
              <span className="font-medium text-foreground tabular-nums">
                <T>
                  <Var>{formatShortUsd(monthlyUsedUsd, locale)}</Var> used of{" "}
                  <Var>{formatShortUsd(monthlyAllowanceUsd, locale)}</Var>
                </T>
              </span>
            </div>
            {monthlyHeldUsd > 0 ? (
              <div className="text-right text-2xs text-muted-foreground tabular-nums">
                <T>
                  <Var>{formatCostUsd(monthlyHeldUsd, locale)}</Var> pending
                </T>
              </div>
            ) : null}
            <div className="h-1.5 w-full overflow-hidden rounded-full bg-muted">
              <div
                className={
                  allowanceReached
                    ? "h-full rounded-full bg-warning"
                    : "h-full rounded-full bg-foreground/75"
                }
                style={{ width: `${Math.round(monthlyRatio * 100)}%` }}
              />
            </div>
            {allowanceReached ? (
              <p className="text-2xs leading-snug text-warning-foreground">
                {m(turnSpendCopy.allowanceReachedNote)}
              </p>
            ) : null}
            {spend.canManageWallet ? (
              <ToggleGroup
                variant="segmented"
                value={[String(monthlyAllowanceUsd)]}
                onValueChange={(values) => {
                  const next = Number(values[0]);
                  if (Number.isFinite(next) && next > 0 && next !== monthlyAllowanceUsd) {
                    onUpdateSettings({ monthlySpendAllowanceUsd: next });
                  }
                }}
                className="grid w-full grid-cols-4"
              >
                {SPEND_ALLOWANCE_PRESETS.map((preset) => (
                  <ToggleGroupItem key={preset} value={String(preset)} className="w-full">
                    {formatShortUsd(preset, locale)}
                  </ToggleGroupItem>
                ))}
              </ToggleGroup>
            ) : null}
          </div>

          {spend.canManageWallet ? (
            <div className="flex flex-col gap-1.5 py-2.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-2xs font-medium text-muted-foreground">
                  <T>Paid tools</T>
                </span>
                <Menu>
                  <MenuTrigger
                    render={
                      <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        aria-label={gt`Paid tools mode`}
                      />
                    }
                  >
                    <span>{modeLabel}</span>
                    <ChevronDownIcon aria-hidden className="size-3" />
                  </MenuTrigger>
                  <MenuPopup align="end">
                    {SPEND_APPROVAL_MODES.map((mode) => (
                      <MenuItem
                        key={mode}
                        onClick={() => onUpdateSettings({ spendApprovalMode: mode })}
                      >
                        <span className="flex flex-1 items-center justify-between gap-3">
                          <span>
                            {mode === "boost_only"
                              ? gt`Boost only`
                              : mode === "ask"
                                ? gt`Ask first`
                                : gt`Default tools first`}
                          </span>
                          {approvalMode === mode ? (
                            <CheckIcon aria-hidden className="size-3.5 text-foreground" />
                          ) : null}
                        </span>
                      </MenuItem>
                    ))}
                  </MenuPopup>
                </Menu>
              </div>
              <p className="text-2xs leading-snug text-muted-foreground">{modeDescription}</p>
              <label className="mt-1 flex items-center justify-between gap-2 text-xs text-foreground">
                <T>Boost suggestions</T>
                <Switch
                  checked={boostSuggestionsEnabled}
                  onCheckedChange={(checked) =>
                    onUpdateSettings({ boostSuggestionsEnabled: checked })
                  }
                />
              </label>
            </div>
          ) : null}

          {spend.canOperate && isServerThread ? (
            <div className="flex flex-col gap-1.5 py-2.5">
              <span className="text-2xs font-medium text-muted-foreground">
                <T>This thread</T>
              </span>
              <label className="flex items-center justify-between gap-2 text-xs text-foreground">
                <span>
                  <T>Default tools only</T>
                </span>
                <Switch
                  aria-label={gt`Default tools only`}
                  checked={includedOnly}
                  disabled={togglingId === threadId}
                  onCheckedChange={(checked) => void handleToggleIncludedOnly(threadId, checked)}
                />
              </label>
            </div>
          ) : null}

          {data?.tempoWalletConnected || otherBalances.length > 0 ? (
            <div className="flex flex-col gap-2 py-2.5">
              <div className="text-2xs font-medium text-muted-foreground">
                <T>Balances</T>
              </div>
              {data?.tempoWalletConnected ? (
                <div className="flex flex-col gap-1.5">
                  <div className="flex items-baseline justify-between gap-3">
                    <span className="min-w-0 truncate font-medium text-foreground">
                      {tempoBalance?.label ??
                        // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
                        "Tempo"}
                    </span>
                    <span className="shrink-0 whitespace-nowrap text-right font-medium text-foreground tabular-nums">
                      {tempoBalance?.availableUsd != null
                        ? formatBalanceAmount(tempoBalance.availableUsd, tempoBalance.unit, locale)
                        : gt`Unavailable`}
                    </span>
                  </div>
                  <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-1 text-2xs text-muted-foreground">
                    <span>
                      <T>Passkey connected</T>
                    </span>
                    <div className="flex flex-wrap items-center gap-1">
                      {shouldShowAddFunds(tempoBalance) ? (
                        <Button
                          type="button"
                          size="xs"
                          variant="ghost-muted"
                          render={
                            <a
                              href={tempoBalance!.addFundsUrl!}
                              target="_blank"
                              rel="noopener noreferrer"
                            />
                          }
                        >
                          {m(turnSpendCopy.addFunds)}
                          <ExternalLinkIcon aria-hidden className="size-2.5" />
                        </Button>
                      ) : null}
                      {tempoBalance?.manageUrl ? (
                        <Button
                          type="button"
                          size="xs"
                          variant="ghost-muted"
                          render={
                            <a
                              href={tempoBalance.manageUrl}
                              target="_blank"
                              rel="noopener noreferrer"
                            />
                          }
                        >
                          <T>Manage</T>
                          <ExternalLinkIcon aria-hidden className="size-2.5" />
                        </Button>
                      ) : null}
                      {spend.canManageWallet ? (
                        <Button
                          ref={disconnectButtonRef}
                          type="button"
                          size="xs"
                          variant="ghost-muted"
                          disabled={confirmingDisconnect || disconnecting}
                          onClick={() => setConfirmingDisconnect(true)}
                        >
                          <T>Disconnect</T>
                        </Button>
                      ) : null}
                    </div>
                  </div>
                  {confirmingDisconnect && spend.canManageWallet ? (
                    <div className="flex flex-col gap-2 rounded-md border border-border/70 bg-muted/40 px-2.5 py-2">
                      <div className="flex flex-col gap-0.5">
                        <span className="text-2xs font-medium text-foreground">
                          <T>Disconnect Tempo wallet?</T>
                        </span>
                        <span className="text-2xs leading-snug text-muted-foreground">
                          <T>Active paid runs will stop and settle any open Tempo channels.</T>
                        </span>
                      </div>
                      <div className="flex items-center justify-end gap-1">
                        <Button
                          ref={(node) => {
                            node?.focus();
                          }}
                          type="button"
                          size="xs"
                          variant="ghost-muted"
                          disabled={disconnecting}
                          onClick={() => {
                            if (disconnectButtonRef.current) {
                              disconnectButtonRef.current.disabled = false;
                              disconnectButtonRef.current.focus();
                            }
                            setConfirmingDisconnect(false);
                          }}
                        >
                          <T>Cancel</T>
                        </Button>
                        <Button
                          type="button"
                          size="xs"
                          variant="destructive-outline"
                          disabled={disconnecting}
                          onClick={handleDisconnectTempo}
                        >
                          {disconnecting ? <T>Disconnecting…</T> : <T>Disconnect</T>}
                        </Button>
                      </div>
                    </div>
                  ) : null}
                  {expiresSoon ? (
                    <div className="flex items-center justify-between gap-2 text-2xs text-warning-foreground">
                      <T>Tempo access key expires soon</T>
                      {spend.canManageWallet ? (
                        <Button
                          type="button"
                          size="xs"
                          variant="ghost-warning"
                          disabled={connecting}
                          onClick={() => void handleConnectTempo()}
                        >
                          <T>Reconnect</T>
                        </Button>
                      ) : null}
                    </div>
                  ) : null}
                </div>
              ) : null}

              {otherBalances.map((balance) => (
                <div
                  key={`${balance.source}:${balance.label}`}
                  className="flex items-baseline justify-between gap-3"
                >
                  <span className="min-w-0 truncate text-muted-foreground">{balance.label}</span>
                  <span className="shrink-0 whitespace-nowrap text-right text-foreground tabular-nums">
                    {balance.availableUsd != null
                      ? formatBalanceAmount(balance.availableUsd, balance.unit, locale)
                      : gt`Unavailable`}
                  </span>
                </div>
              ))}
            </div>
          ) : null}

          {visibleBudgets.length > 0 ? (
            <div className="flex flex-col gap-1.5 py-2.5">
              <div className="text-2xs font-medium text-muted-foreground">
                <T>This month by thread</T>
              </div>
              {visibleBudgets.map((budget) => (
                <div key={budget.rootThreadId} className="flex items-center justify-between gap-2">
                  <button
                    type="button"
                    onClick={() => handleOpenThread(budget.rootThreadId)}
                    className="min-w-0 flex-1 truncate text-left text-foreground hover:underline"
                  >
                    {budget.title ?? gt`Untitled thread`}
                  </button>
                  <span className="shrink-0 text-muted-foreground tabular-nums">
                    {formatShortUsd(budget.spentUsd, locale)}
                  </span>
                  {spend.canOperate ? (
                    <Button
                      type="button"
                      size="xs"
                      variant="ghost-muted"
                      disabled={togglingId === budget.rootThreadId}
                      onClick={() =>
                        void handleToggleIncludedOnly(budget.rootThreadId, !budget.includedOnly)
                      }
                    >
                      {budget.includedOnly ? <T>Allow paid</T> : <T>Default only</T>}
                    </Button>
                  ) : null}
                </div>
              ))}
            </div>
          ) : null}

          {visibleCharges.length > 0 ? (
            <div className="flex flex-col gap-1.5 py-2.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-2xs font-medium text-muted-foreground">
                  <T>Recent charges</T>
                </span>
                {allCharges.length > 3 ? (
                  <button
                    type="button"
                    onClick={() => setShowAllCharges((v) => !v)}
                    className="text-2xs text-muted-foreground hover:text-foreground hover:underline"
                  >
                    {showAllCharges ? (
                      <T>Show fewer</T>
                    ) : (
                      <T>
                        Show all (<Var>{allCharges.length}</Var>)
                      </T>
                    )}
                  </button>
                ) : null}
              </div>
              {visibleCharges.map((charge) => {
                const amountLabel = formatChargeAmountLabel(
                  charge,
                  {
                    settling: m(turnSpendCopy.settlingLabel),
                    estimated: m(turnSpendCopy.estimatedShortLabel),
                  },
                  locale,
                );
                return (
                  <div key={charge.id} className="flex items-start justify-between gap-2">
                    <button
                      type="button"
                      onClick={() => handleOpenThread(charge.threadId)}
                      className="min-w-0 flex-1 text-left hover:underline"
                    >
                      <div className="truncate text-foreground">
                        {formatChargeLabel(charge.label)}
                      </div>
                      {charge.reason ? (
                        <div className="truncate text-2xs text-muted-foreground">
                          {charge.reason}
                        </div>
                      ) : null}
                      <div className="truncate text-2xs text-muted-foreground">
                        {sourceName(charge.source)}
                        {charge.threadTitle ? ` · ${charge.threadTitle}` : ""}
                      </div>
                    </button>
                    <div className="flex shrink-0 items-center gap-1.5">
                      <span className="text-foreground tabular-nums">{amountLabel}</span>
                      {charge.url ? (
                        <a
                          href={charge.url}
                          target="_blank"
                          rel="noopener noreferrer"
                          aria-label={m(
                            isTempoTransactionUrl(charge.url)
                              ? turnSpendCopy.viewTransaction
                              : turnSpendCopy.viewReceipt,
                          )}
                          className="text-muted-foreground hover:text-foreground"
                        >
                          <ExternalLinkIcon aria-hidden className="size-3" />
                        </a>
                      ) : null}
                    </div>
                  </div>
                );
              })}
            </div>
          ) : null}

          <div className="pt-2 text-2xs text-muted-foreground">
            <T>Covers paid tools routed through T3.</T>
          </div>
        </div>
      </PopoverPopup>
    </Popover>
  );
}
