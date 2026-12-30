import { RegistryContext, useAtom, useAtomValue } from "@effect/atom-react";
import { createBoostArms } from "@t3tools/client-runtime/boost-arms";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { isAtomCommandInterrupted, runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  RETRY_WITH_BOOST_PROMPT,
  SPEND_ALLOWANCE_PRESETS,
  SPEND_APPROVAL_MODES,
  boostSuggestionDismissedAtom,
  boostSuggestionLabel,
  visibleBoostSuggestion,
  canUseBoost,
  formatBalanceAmount,
  formatChargeAmountLabel,
  formatChargeLabel,
  formatShortUsd,
  isTempoKeyExpiringSoon,
  resolveRetryWithBoostState,
  selectVisibleThreadBudgets,
  shouldShowAddFunds,
  shouldShowThreadSpendBar,
  summarizeThreadRetryContext,
  turnSpendCopy,
} from "@t3tools/client-runtime/turn-spend";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSettingsWriteScope,
} from "@t3tools/contracts/auth";
import { type EnvironmentId, MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProjectedTurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { DEFAULT_RUNTIME_MODE } from "@t3tools/contracts/providerPolicy";
import type { SpendApprovalMode, SpendCharge, SpendSnapshot } from "@t3tools/contracts/spend";
import { formatCostUsd } from "@t3tools/shared/usageFormat";
import { T3UIKit } from "app-t3uikit";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { msg } from "gt-i18n";
import { memo, useState } from "react";
import { renderRoot, Text, View, ViewController } from "nitro-ui-renderer";

import {
  m as mNow,
  type MessageResolver,
  useFormattingLocale,
  useMessages,
} from "../../i18n/messages.ts";
import { openUrl, randomUUID } from "../../platform/native.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { serverEnvironment, useEnvironmentScope } from "../../state/server.ts";
import { environmentThreadDetails, threadEnvironment } from "../../state/threads.ts";
import { ActivityIndicator } from "../../ui/ActivityIndicator.tsx";
import { Button } from "../../ui/Button.tsx";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { ScrollPage } from "../../ui/ScrollPage.tsx";
import { useTheme } from "../../ui/theme.ts";
import { confirmAlert, impactHaptic, showAlert } from "../../ui/uikit.ts";

const NO_SPEND_ATOM = Atom.make(AsyncResult.initial<SpendSnapshot>()).pipe(
  Atom.withLabel("nitro:spend:none"),
);

const nitroBoostArms = createBoostArms(appAtomRegistry, "nitro:spend:boost-arms");

const armNitroBoost = nitroBoostArms.arm;
export const disarmNitroBoost = nitroBoostArms.disarm;
export const readNitroBoostArm = nitroBoostArms.read;

function useNitroBoostArmed(threadKey: string | null | undefined): boolean {
  const arms = useAtomValue(nitroBoostArms.atom);
  return threadKey != null && arms[threadKey] !== undefined;
}

function useSpendSupported(environmentId: EnvironmentId | null): boolean {
  return useAtomValue(
    environmentId === null
      ? serverEnvironment.configValueAtom(null as unknown as EnvironmentId)
      : serverEnvironment.configValueAtom(environmentId),
    (config) => environmentId !== null && config?.environment.capabilities?.spendLedger === true,
  );
}

export function useThreadSpendCharges(
  environmentId: EnvironmentId,
  threadId: ThreadId,
): ReadonlyArray<SpendCharge> | undefined {
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  return useAtomValue(
    supported && canRead
      ? serverEnvironment.spend({ environmentId, input: { threadId } })
      : NO_SPEND_ATOM,
    (result) => AsyncResult.getOrElse(result, () => null)?.charges,
  );
}

const RETRY_ICON_LAYOUT = {
  width: 30,
  height: 30,
  alignItems: "center",
  justifyContent: "center",
} as const;

const RETRY_SPINNER_LAYOUT = { width: 14, height: 14 } as const;

function useBoostSend(environmentId: EnvironmentId, threadId: ThreadId) {
  const [busy, setBusy] = useState(false);

  const send = (
    threadInfo: Pick<OrchestrationV2AppThread, "runtimeMode" | "interactionMode">,
    advice?: { prompt: string; dismiss: () => void },
  ) => {
    if (busy) return;
    setBusy(true);
    impactHaptic();
    void runAtomCommand(appAtomRegistry, threadEnvironment.startTurn, {
      environmentId,
      input: {
        threadId,
        message: {
          messageId: MessageId.make(randomUUID()),
          role: "user",
          text: advice?.prompt ?? RETRY_WITH_BOOST_PROMPT,
          attachments: [],
        },
        runtimeMode: threadInfo.runtimeMode,
        interactionMode: threadInfo.interactionMode,
        dispatchMode: "queue",
        boost: true,
      },
    })
      .then((result) => {
        if (result._tag === "Success") advice?.dismiss();
        if (result._tag !== "Success" && !isAtomCommandInterrupted(result)) {
          void showAlert(
            mNow(advice ? turnSpendCopy.boostSuggestionFailure : msg("Could not retry with Boost")),
            mNow(msg("Please try again.")),
          );
        }
      })
      .finally(() => setBusy(false));
  };

  return { busy, send };
}

function BoostAdvisorPill({
  environmentId,
  threadId,
  data,
}: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly data: SpendSnapshot;
}) {
  const m = useMessages();
  const locale = useFormattingLocale();
  const theme = useTheme();
  const enabled = useAtomValue(
    serverEnvironment.settingsValueAtom(environmentId),
    (s) => s?.boostSuggestionsEnabled,
  );
  const projection = useAtomValue(
    environmentThreadDetails.quietThreadAtom({ environmentId, threadId }),
    (s) => s?.projection,
  );
  const [dismissed, setDismissed] = useAtom(
    boostSuggestionDismissedAtom(environmentId, data.boostSuggestion?.runId),
  );
  const { busy, send } = useBoostSend(environmentId, threadId);
  if (!projection || dismissed) return null;
  const suggestion = visibleBoostSuggestion(data, projection.runs, enabled === true);
  if (!suggestion) return null;
  const label = boostSuggestionLabel(suggestion, locale);
  const accessibilityLabel = m(turnSpendCopy.boostAction) + " · " + label;
  const dismiss = () => setDismissed(true);
  const onSend = () => send(projection.thread, { prompt: suggestion.prompt, dismiss });
  return (
    <View
      layout={{
        flexDirection: "row",
        alignSelf: "flex-start",
        alignItems: "center",
        marginBottom: 6,
        maxWidth: "100%",
      }}
      style={{ background: theme.subtle, cornerRadius: 20 }}
    >
      <Pressable
        onPress={onSend}
        disabled={busy}
        accessibilityTitle={accessibilityLabel}
        layout={{
          flexDirection: "row",
          alignItems: "center",
          gap: 6,
          paddingLeft: 12,
          minHeight: 38,
          flexShrink: 1,
        }}
      >
        <Icon name="bolt.circle" size={14} color={theme.iconSubtle} />
        <Text fontSize={13} color={theme.foreground} numberOfLines={1} layout={{ flexShrink: 1 }}>
          {label}
        </Text>
      </Pressable>
      <Pressable
        onPress={dismiss}
        accessibilityTitle={m(turnSpendCopy.dismissBoostSuggestion)}
        layout={{ width: 38, height: 38, alignItems: "center", justifyContent: "center" }}
      >
        <Icon name="xmark" size={12} color={theme.muted} />
      </Pressable>
    </View>
  );
}

export const AssistantRetryWithBoostButton = memo(function AssistantRetryWithBoostButton(props: {
  readonly threadRef: ScopedThreadRef;
  readonly projectedItem: OrchestrationV2ProjectedTurnItem;
}) {
  const { threadRef, projectedItem } = props;
  const { environmentId, threadId } = threadRef;
  const theme = useTheme();
  const m = useMessages();
  const { busy, send } = useBoostSend(environmentId, threadId);
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);

  const runId = projectedItem.item.runId ?? undefined;
  const threadInfo = useAtomValue(environmentThreadDetails.quietThreadAtom(threadRef), (scoped) => {
    if (!scoped) return null;
    const summary = summarizeThreadRetryContext(scoped.projection.runs, runId);
    return {
      ...summary,
      runtimeMode: scoped.projection.thread.runtimeMode ?? DEFAULT_RUNTIME_MODE,
      interactionMode: scoped.projection.thread.interactionMode ?? "default",
    };
  });

  const shouldQuerySpend =
    supported &&
    canRead &&
    projectedItem.item.type === "assistant_message" &&
    projectedItem.item.status === "completed" &&
    runId !== undefined &&
    threadInfo !== null &&
    runId === threadInfo.latestRunId;

  const snapshot = useAtomValue(
    shouldQuerySpend
      ? serverEnvironment.spend({ environmentId, input: { activeThreadId: threadId } })
      : NO_SPEND_ATOM,
    (result) => AsyncResult.getOrElse(result, () => null),
  );

  if (!shouldQuerySpend || !threadInfo) return null;

  const state = resolveRetryWithBoostState({
    snapshot,
    runId,
    latestRunId: threadInfo.latestRunId,
    runWasBoosted: threadInfo.runWasBoosted,
    canOperate,
    isWorking: threadInfo.isWorking,
  });
  if (state === "hidden") return null;

  const label = m(turnSpendCopy.retryWithBoost);
  const handleRetry = () => send(threadInfo);

  if (state === "prominent") {
    return <Button label={label} tone="secondary" compact disabled={busy} onPress={handleRetry} />;
  }

  return (
    <Pressable
      onPress={handleRetry}
      disabled={busy}
      accessibilityTitle={label}
      layout={RETRY_ICON_LAYOUT}
    >
      {busy ? (
        <ActivityIndicator layout={RETRY_SPINNER_LAYOUT} />
      ) : (
        <Icon name="bolt.circle" size={13} color={theme.iconSubtle} />
      )}
    </Pressable>
  );
});

function approvalModeLabel(mode: SpendApprovalMode, m: MessageResolver): string {
  switch (mode) {
    case "boost_only":
      return m(msg("Boost only"));
    case "ask":
      return m(msg("Ask first"));
    case "included_first":
      return m(msg("Default tools first"));
  }
}

interface WalletSheetTarget {
  readonly environmentId: EnvironmentId;
  readonly threadId?: ThreadId;
  readonly canOperateThread: boolean;
  readonly canManageWallet: boolean;
}

const walletTargetAtom = Atom.make<(WalletSheetTarget & { readonly session: number }) | null>(
  null,
).pipe(Atom.withLabel("nitro:spend:wallet-sheet-target"));

let walletKit: T3UIKit | undefined;
let walletSheet: ViewController | undefined;
let walletSheetSessions = 0;

function WalletSectionHeader(props: { readonly title: string }) {
  const theme = useTheme();
  return (
    <Text fontSize={12} fontWeight="medium" color={theme.muted}>
      {props.title}
    </Text>
  );
}

function WalletSheetRoot() {
  const target = useAtomValue(walletTargetAtom);
  if (!target) return null;
  return <WalletSheetContent key={target.session} target={target} />;
}

function WalletSheetContent(props: { readonly target: WalletSheetTarget }) {
  const { target } = props;
  const suggestions = useAtomValue(
    serverEnvironment.settingsValueAtom(target.environmentId),
    (s) => s?.boostSuggestionsEnabled ?? true,
  );
  const theme = useTheme();
  const m = useMessages();
  const locale = useFormattingLocale();
  const [nowMs] = useState(() => Date.now());
  const [showAllCharges, setShowAllCharges] = useState(false);
  const [disconnecting, setDisconnecting] = useState(false);

  const data = useAtomValue(
    serverEnvironment.spend({
      environmentId: target.environmentId,
      input: target.threadId ? { activeThreadId: target.threadId } : {},
    }),
    (result) => AsyncResult.getOrElse(result, () => null),
  );

  if (!data) return null;

  const { environmentId, threadId, canOperateThread, canManageWallet } = target;
  const threadKey = threadId ? scopedThreadKey(scopeThreadRef(environmentId, threadId)) : null;
  const paused = data.paused;
  const includedOnly = data.currentThreadIncludedOnly === true;
  const pendingConnect = data.pendingTempoConnect;
  const tempoBalance = data.balances.find((entry) => entry.source === "tempo");
  const expiresSoon = isTempoKeyExpiringSoon(tempoBalance, nowMs);
  const unsettledCount = data.unsettledChannelCount ?? 0;
  const recoveryWarning =
    unsettledCount > 0
      ? m(
          unsettledCount === 1
            ? turnSpendCopy.unsettledChannelOne
            : turnSpendCopy.unsettledChannelsMany,
        )
      : undefined;
  const allowanceReached =
    data.monthlyAllowanceUsd > 0 &&
    data.monthlyUsedUsd + data.monthlyHeldUsd >= data.monthlyAllowanceUsd;
  const isDisconnected = !data.tempoWalletConnected && !pendingConnect;
  const visibleBudgets = selectVisibleThreadBudgets(data, threadId, 6);
  const modeDescription = m(
    data.approvalMode === "boost_only"
      ? turnSpendCopy.modeBoostOnlyDesc
      : data.approvalMode === "ask"
        ? turnSpendCopy.modeAskDesc
        : turnSpendCopy.modeIncludedFirstDesc,
  );
  const usedSummary = m(
    msg`${{ used: formatShortUsd(data.monthlyUsedUsd, locale) }} used of ${{ limit: formatShortUsd(data.monthlyAllowanceUsd, locale) }}`,
  );
  const pendingSummary =
    data.monthlyHeldUsd > 0
      ? m(msg`${{ amount: formatCostUsd(data.monthlyHeldUsd, locale) }} pending`)
      : null;

  const handleConnect = () => {
    void runAtomCommand(appAtomRegistry, serverEnvironment.connectTempoWallet, {
      environmentId,
      input: { allowanceUsd: data.monthlyAllowanceUsd },
    }).then((result) => {
      if (result._tag === "Success") void openUrl(result.value.verificationUrl);
    });
  };

  const handleConfirmDisconnect = () => {
    if (disconnecting) return;
    void confirmAlert({
      title: m(msg("Disconnect Tempo wallet?")),
      message: m(msg("Active paid runs will stop and settle any open Tempo channels.")),
      confirmTitle: m(msg("Disconnect")),
      destructive: true,
    }).then((confirmed) => {
      if (!confirmed) return;
      setDisconnecting(true);
      void runAtomCommand(appAtomRegistry, serverEnvironment.disconnectTempoWallet, {
        environmentId,
        input: {},
      }).finally(() => setDisconnecting(false));
    });
  };

  return (
    <ScrollPage paddingTop={16} paddingBottom={32} gap={18}>
      {recoveryWarning ? (
        <Text fontSize={13} color={theme.warning}>
          {recoveryWarning}
        </Text>
      ) : null}

      {data.lastConnectError && !pendingConnect ? (
        <Text fontSize={13} color={theme.warning}>
          {data.lastConnectError}
        </Text>
      ) : null}

      {pendingConnect ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("Passkey confirmation"))} />
          {pendingConnect.userCode ? (
            <Text fontSize={14} fontWeight="semibold" color={theme.foreground}>
              {pendingConnect.userCode}
            </Text>
          ) : null}
          <View layout={{ flexDirection: "row", gap: 8 }}>
            <Button
              label={m(msg("Open Tempo passkey"))}
              tone="primary"
              onPress={() => void openUrl(pendingConnect.verificationUrl)}
            />
            <Button
              label={m(msg("Cancel"))}
              tone="secondary"
              onPress={() =>
                void runAtomCommand(appAtomRegistry, serverEnvironment.cancelConnectTempoWallet, {
                  environmentId,
                  input: {},
                })
              }
            />
          </View>
        </View>
      ) : null}

      {isDisconnected && canManageWallet ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("Tempo wallet"))} />
          <Text fontSize={13} color={theme.muted}>
            {m(msg("Connect with a passkey to fund paid tools."))}
          </Text>
          <Button label={m(msg("Connect Tempo passkey"))} tone="primary" onPress={handleConnect} />
        </View>
      ) : null}

      <View layout={{ gap: 8 }}>
        <View
          layout={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}
        >
          <WalletSectionHeader title={m(msg("Monthly allowance"))} />
          <Text fontSize={14} fontWeight="medium" color={theme.foreground}>
            {pendingSummary ? `${usedSummary} · ${pendingSummary}` : usedSummary}
          </Text>
        </View>
        {allowanceReached ? (
          <Text fontSize={12} color={theme.warning}>
            {m(turnSpendCopy.allowanceReachedNote)}
          </Text>
        ) : null}
        {canManageWallet ? (
          <>
            <View layout={{ flexDirection: "row", gap: 8 }}>
              {SPEND_ALLOWANCE_PRESETS.map((preset) => (
                <Button
                  key={preset}
                  label={formatShortUsd(preset, locale)}
                  tone={data.monthlyAllowanceUsd === preset ? "primary" : "secondary"}
                  compact
                  onPress={() =>
                    void runAtomCommand(appAtomRegistry, serverEnvironment.updateSettings, {
                      environmentId,
                      input: { patch: { monthlySpendAllowanceUsd: preset } },
                    })
                  }
                />
              ))}
            </View>
            <Button
              label={paused ? m(msg("Resume spending")) : m(msg("Pause spending"))}
              tone={paused ? "primary" : "secondary"}
              onPress={() =>
                void runAtomCommand(appAtomRegistry, serverEnvironment.updateSettings, {
                  environmentId,
                  input: { patch: { spendingPaused: !paused } },
                })
              }
            />
          </>
        ) : null}
      </View>

      {canManageWallet ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("Paid tools"))} />
          <Text fontSize={12} color={theme.muted}>
            {modeDescription}
          </Text>
          <View layout={{ flexDirection: "row", gap: 8 }}>
            {SPEND_APPROVAL_MODES.map((mode) => (
              <Button
                key={mode}
                label={approvalModeLabel(mode, m)}
                tone={data.approvalMode === mode ? "primary" : "secondary"}
                compact
                onPress={() =>
                  void runAtomCommand(appAtomRegistry, serverEnvironment.updateSettings, {
                    environmentId,
                    input: { patch: { spendApprovalMode: mode } },
                  })
                }
              />
            ))}
          </View>
          <View
            layout={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between" }}
          >
            <Text fontSize={14} color={theme.foreground}>
              {m(turnSpendCopy.boostSuggestions)}
            </Text>
            <Button
              label={suggestions ? m(msg("On")) : m(msg("Off"))}
              compact
              tone={suggestions ? "primary" : "secondary"}
              onPress={() =>
                void runAtomCommand(appAtomRegistry, serverEnvironment.updateSettings, {
                  environmentId,
                  input: { patch: { boostSuggestionsEnabled: !suggestions } },
                })
              }
            />
          </View>
        </View>
      ) : null}

      {threadId && threadKey && canOperateThread ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("This thread"))} />
          <View
            layout={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}
          >
            <Text fontSize={14} color={theme.foreground}>
              {m(msg("Default tools only"))}
            </Text>
            <Button
              label={includedOnly ? m(msg("On")) : m(msg("Off"))}
              tone={includedOnly ? "primary" : "secondary"}
              compact
              onPress={() => {
                if (!includedOnly && readNitroBoostArm(threadKey) !== undefined) {
                  disarmNitroBoost(threadKey);
                }
                void runAtomCommand(appAtomRegistry, serverEnvironment.setSpendThreadIncludedOnly, {
                  environmentId,
                  input: { threadId, includedOnly: !includedOnly },
                });
              }}
            />
          </View>
        </View>
      ) : null}

      {data.tempoWalletConnected || data.balances.some((entry) => entry.source !== "tempo") ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("Balances"))} />
          {data.tempoWalletConnected ? (
            <View layout={{ gap: 6 }}>
              <View
                layout={{
                  flexDirection: "row",
                  justifyContent: "space-between",
                  alignItems: "center",
                  gap: 8,
                }}
              >
                <Text fontSize={14} fontWeight="medium" color={theme.foreground}>
                  {tempoBalance?.label ??
                    // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
                    "Tempo"}
                </Text>
                <Text fontSize={14} fontWeight="medium" color={theme.foreground}>
                  {tempoBalance?.availableUsd != null
                    ? formatBalanceAmount(tempoBalance.availableUsd, tempoBalance.unit, locale)
                    : m(msg("Unavailable"))}
                </Text>
              </View>
              {expiresSoon ? (
                <Text fontSize={12} color={theme.warning}>
                  {m(msg("Tempo access key expires soon"))}
                </Text>
              ) : null}
              <View layout={{ flexDirection: "row", gap: 8 }}>
                {shouldShowAddFunds(tempoBalance) ? (
                  <Button
                    label={m(turnSpendCopy.addFunds)}
                    tone="secondary"
                    compact
                    onPress={() => void openUrl(tempoBalance!.addFundsUrl!)}
                  />
                ) : null}
                {tempoBalance?.manageUrl ? (
                  <Button
                    label={m(msg("Manage"))}
                    tone="secondary"
                    compact
                    onPress={() => void openUrl(tempoBalance.manageUrl!)}
                  />
                ) : null}
                {expiresSoon && canManageWallet ? (
                  <Button
                    label={m(msg("Reconnect"))}
                    tone="secondary"
                    compact
                    onPress={handleConnect}
                  />
                ) : null}
                {canManageWallet ? (
                  <Button
                    label={disconnecting ? m(msg("Disconnecting…")) : m(msg("Disconnect"))}
                    tone="secondary"
                    compact
                    disabled={disconnecting}
                    onPress={handleConfirmDisconnect}
                  />
                ) : null}
              </View>
            </View>
          ) : null}
          {data.balances
            .filter((entry) => entry.source !== "tempo")
            .map((balance) => (
              <View
                key={`${balance.source}:${balance.label}`}
                layout={{
                  flexDirection: "row",
                  justifyContent: "space-between",
                  alignItems: "center",
                  gap: 8,
                }}
              >
                <Text fontSize={14} color={theme.muted}>
                  {balance.label}
                </Text>
                <Text fontSize={14} color={theme.foreground}>
                  {balance.availableUsd != null
                    ? formatBalanceAmount(balance.availableUsd, balance.unit, locale)
                    : m(msg("Unavailable"))}
                </Text>
              </View>
            ))}
        </View>
      ) : null}

      {visibleBudgets.length > 0 ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("This month by thread"))} />
          {visibleBudgets.map((item) => (
            <View
              key={item.rootThreadId}
              layout={{
                flexDirection: "row",
                justifyContent: "space-between",
                alignItems: "center",
                gap: 8,
              }}
            >
              <View layout={{ flex: 1, minWidth: 0 }}>
                <Text fontSize={14} color={theme.foreground} numberOfLines={1} iosRenderer="label">
                  {item.title ?? m(msg("Untitled thread"))}
                </Text>
                <Text fontSize={12} color={theme.muted}>
                  {item.includedOnly
                    ? `${formatShortUsd(item.spentUsd, locale)} · ${m(msg("Default only"))}`
                    : formatShortUsd(item.spentUsd, locale)}
                </Text>
              </View>
              {canOperateThread ? (
                <Button
                  label={item.includedOnly ? m(msg("Allow paid")) : m(msg("Default only"))}
                  tone="text"
                  compact
                  onPress={() =>
                    void runAtomCommand(
                      appAtomRegistry,
                      serverEnvironment.setSpendThreadIncludedOnly,
                      {
                        environmentId,
                        input: { threadId: item.rootThreadId, includedOnly: !item.includedOnly },
                      },
                    )
                  }
                />
              ) : null}
            </View>
          ))}
        </View>
      ) : null}

      {data.charges.length > 0 ? (
        <View layout={{ gap: 8 }}>
          <WalletSectionHeader title={m(msg("Recent charges"))} />
          {(showAllCharges ? data.charges : data.charges.slice(0, 3)).map((charge) => {
            const amountLabel = formatChargeAmountLabel(
              charge,
              {
                settling: m(turnSpendCopy.settlingLabel),
                estimated: m(turnSpendCopy.estimatedShortLabel),
              },
              locale,
            );
            return (
              <View
                key={charge.id}
                layout={{
                  flexDirection: "row",
                  justifyContent: "space-between",
                  alignItems: "center",
                  gap: 8,
                }}
              >
                <View layout={{ flex: 1, minWidth: 0 }}>
                  <Text
                    fontSize={13}
                    color={theme.foreground}
                    numberOfLines={1}
                    iosRenderer="label"
                  >
                    {formatChargeLabel(charge.label)}
                  </Text>
                  {charge.reason ? (
                    <Text fontSize={12} color={theme.muted} numberOfLines={1} iosRenderer="label">
                      {charge.reason}
                    </Text>
                  ) : null}
                </View>
                {charge.url ? (
                  <Button
                    label={amountLabel}
                    tone="text"
                    compact
                    onPress={() => void openUrl(charge.url!)}
                  />
                ) : (
                  <Text fontSize={13} color={theme.foreground}>
                    {amountLabel}
                  </Text>
                )}
              </View>
            );
          })}
          {data.charges.length > 3 ? (
            <Button
              label={
                showAllCharges
                  ? m(msg("Show fewer"))
                  : m(msg`Show all (${{ count: data.charges.length }})`)
              }
              tone="text"
              compact
              onPress={() => setShowAllCharges((v) => !v)}
            />
          ) : null}
        </View>
      ) : null}
    </ScrollPage>
  );
}

function openNitroWalletSheet(target: WalletSheetTarget): void {
  const session = ++walletSheetSessions;
  appAtomRegistry.set(walletTargetAtom, { ...target, session });
  if (walletSheet === undefined) {
    walletSheet = new ViewController();
    renderRoot(
      <RegistryContext.Provider value={appAtomRegistry}>
        <WalletSheetRoot />
      </RegistryContext.Provider>,
      walletSheet,
    );
  }
  walletKit ??= new T3UIKit();
  walletKit.presentSheet(
    walletSheet,
    mNow(msg("Wallet")),
    "",
    false,
    () => {},
    () => {
      if (appAtomRegistry.get(walletTargetAtom)?.session === session) {
        appAtomRegistry.set(walletTargetAtom, null);
      }
    },
  );
}

export function UsageWalletRow(props: { readonly environmentId: EnvironmentId | null }) {
  const { environmentId } = props;
  const theme = useTheme();
  const m = useMessages();
  const locale = useFormattingLocale();
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canManageWallet = useEnvironmentScope(environmentId, AuthSettingsWriteScope);

  const data = useAtomValue(
    environmentId !== null && supported && canRead
      ? serverEnvironment.spend({ environmentId, input: {} })
      : NO_SPEND_ATOM,
    (result) => AsyncResult.getOrElse(result, () => null),
  );
  if (environmentId === null || !supported || !data) return null;

  const statusText = data.pendingTempoConnect
    ? m(msg("Confirm passkey"))
    : data.paused
      ? m(msg("Spending paused"))
      : data.tempoWalletConnected
        ? m(
            msg`${{ used: formatShortUsd(data.monthlyUsedUsd, locale) }} used of ${{ limit: formatShortUsd(data.monthlyAllowanceUsd, locale) }}`,
          )
        : m(msg("Connect Tempo passkey"));

  return (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        gap: 8,
        paddingTop: 12,
        paddingBottom: 12,
      }}
    >
      <Icon name="creditcard" size={14} color={theme.muted} />
      <Text
        fontSize={14}
        color={theme.foreground}
        numberOfLines={1}
        iosRenderer="label"
        layout={{ flex: 1, minWidth: 0 }}
      >
        {m(msg("Wallet"))} · {statusText}
      </Text>
      <Button
        label={m(msg("Manage"))}
        tone="text"
        compact
        onPress={() =>
          openNitroWalletSheet({
            environmentId,
            canOperateThread: canOperate,
            canManageWallet,
          })
        }
      />
    </View>
  );
}

export function ThreadSpendBar(props: {
  readonly threadRef: ScopedThreadRef;
  readonly canOperateThread: boolean;
}) {
  const { threadRef, canOperateThread } = props;
  const { environmentId, threadId } = threadRef;
  const theme = useTheme();
  const m = useMessages();
  const [nowMs] = useState(() => Date.now());
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canManageWallet = useEnvironmentScope(environmentId, AuthSettingsWriteScope);

  const threadKey = scopedThreadKey(threadRef);
  const boostArmed = useNitroBoostArmed(threadKey);

  const data = useAtomValue(
    supported && canRead
      ? serverEnvironment.spend({ environmentId, input: { activeThreadId: threadId } })
      : NO_SPEND_ATOM,
    (result) => AsyncResult.getOrElse(result, () => null),
  );

  if (!supported || !data) return null;

  const pendingConnect = data.pendingTempoConnect;
  const paused = data.paused;
  const includedOnly = data.currentThreadIncludedOnly === true;
  const boostEligible = canUseBoost(data);
  const unsettledCount = data.unsettledChannelCount ?? 0;
  const recoveryWarning =
    unsettledCount > 0
      ? m(
          unsettledCount === 1
            ? turnSpendCopy.unsettledChannelOne
            : turnSpendCopy.unsettledChannelsMany,
        )
      : undefined;
  const tempoBalance = data.balances.find((entry) => entry.source === "tempo");
  const expiresSoon = isTempoKeyExpiringSoon(tempoBalance, nowMs);

  if (!shouldShowThreadSpendBar(data, { boostArmed, expiresSoon })) {
    return null;
  }

  const connectError = data.lastConnectError && !pendingConnect ? data.lastConnectError : undefined;
  const summaryLabel = pendingConnect
    ? pendingConnect.userCode
      ? `${m(msg("Confirm passkey"))} · ${pendingConnect.userCode}`
      : m(msg("Confirm passkey"))
    : paused
      ? m(msg("Spending paused"))
      : connectError
        ? connectError
        : recoveryWarning
          ? recoveryWarning
          : expiresSoon
            ? m(msg("Tempo access key expires soon"))
            : boostArmed && boostEligible
              ? m(msg("Boost on for next message"))
              : includedOnly
                ? m(msg("Default tools only"))
                : m(msg("Wallet"));

  const bar = (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        gap: 8,
        paddingLeft: 4,
        paddingRight: 4,
        paddingBottom: 4,
      }}
    >
      <Icon
        name={
          paused || pendingConnect || connectError || recoveryWarning || expiresSoon
            ? "exclamationmark.triangle"
            : "creditcard"
        }
        size={12}
        color={theme.muted}
      />
      <Text
        fontSize={12}
        color={theme.muted}
        numberOfLines={1}
        iosRenderer="label"
        layout={{ flex: 1, minWidth: 0 }}
      >
        {summaryLabel}
      </Text>
      {pendingConnect ? (
        <>
          <Button
            label={m(msg("Open"))}
            tone="text"
            compact
            onPress={() => void openUrl(pendingConnect.verificationUrl)}
          />
          <Button
            label={m(msg("Cancel"))}
            tone="text"
            compact
            onPress={() =>
              void runAtomCommand(appAtomRegistry, serverEnvironment.cancelConnectTempoWallet, {
                environmentId,
                input: {},
              })
            }
          />
        </>
      ) : (
        <>
          {canOperateThread && boostEligible ? (
            <Button
              label={boostArmed ? m(msg("Boost on")) : m(msg("Boost"))}
              tone="text"
              compact
              onPress={() => (boostArmed ? disarmNitroBoost(threadKey) : armNitroBoost(threadKey))}
            />
          ) : null}
          <Button
            label={m(msg("Wallet"))}
            tone="text"
            compact
            onPress={() =>
              openNitroWalletSheet({
                environmentId,
                threadId,
                canOperateThread,
                canManageWallet,
              })
            }
          />
        </>
      )}
    </View>
  );
  return (
    <>
      {bar}
      {data.boostSuggestion && canOperateThread ? (
        <BoostAdvisorPill environmentId={environmentId} threadId={threadId} data={data} />
      ) : null}
    </>
  );
}
