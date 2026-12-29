import { useAtom, useAtomValue } from "@effect/atom-react";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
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
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProjectedTurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { DEFAULT_RUNTIME_MODE } from "@t3tools/contracts/providerPolicy";
import type { SpendApprovalMode, SpendCharge, SpendSnapshot } from "@t3tools/contracts/spend";
import { formatCostUsd } from "@t3tools/shared/usageFormat";
import { useGT, useMessages } from "gt-react-native";
import { useState } from "react";
import {
  Alert,
  type ColorValue,
  Linking,
  Platform,
  Pressable,
  ScrollView,
  View,
} from "react-native";

import { AppActivityIndicator } from "../../components/ui/AppActivityIndicator";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import * as Dialog from "../../components/ui/Dialog";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListSection } from "../../components/ui/ListSection";
import { Sheet } from "../../components/ui/Sheet";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { uuidv4 } from "../../lib/uuid";
import { armMobileBoost, disarmMobileBoost, mobileBoostArmsAtom } from "../../state/boostArms";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { environmentThreadDetails, threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";

function useMobileBoostArmed(threadKey: string | null | undefined): boolean {
  const arms = useAtomValue(mobileBoostArmsAtom);
  return threadKey != null && arms[threadKey] !== undefined;
}

function StaticInfoRow(props: { readonly label: string; readonly detail: string }) {
  return (
    <View className="flex-row items-center justify-between gap-2 px-4 py-3">
      <Text className="min-w-0 flex-1 text-sm text-foreground" numberOfLines={1}>
        {props.label}
      </Text>
      <Text className="shrink-0 text-sm text-foreground-secondary tabular-nums">
        {props.detail}
      </Text>
    </View>
  );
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
  const query = useEnvironmentQuery(
    supported && canRead ? serverEnvironment.spend({ environmentId, input: { threadId } }) : null,
  );
  return query.data?.charges;
}

function useBoostSend(environmentId: EnvironmentId, threadId: ThreadId) {
  const [busy, setBusy] = useState(false);
  const gt = useGT();
  const m = useMessages();
  const startTurn = useAtomCommand(threadEnvironment.startTurn, { reportFailure: false });
  const send = (
    threadInfo: Pick<OrchestrationV2AppThread, "runtimeMode" | "interactionMode">,
    advice?: { prompt: string; dismiss: () => void },
  ) => {
    if (busy) return;
    setBusy(true);
    void startTurn({
      environmentId,
      input: {
        threadId,
        message: {
          messageId: MessageId.make(uuidv4()),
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
        if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
          Dialog.alert(
            advice ? m(turnSpendCopy.boostSuggestionFailure) : gt`Could not retry with Boost`,
            errorDisplayMessage(squashAtomCommandFailure(result), m) ?? gt`Please try again.`,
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
    <View className="mx-4 mb-2 flex-row items-center self-start rounded-full border border-border">
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={accessibilityLabel}
        onPress={onSend}
        disabled={busy}
        className="min-h-10 shrink flex-row items-center gap-1.5 pl-3 active:opacity-60 disabled:opacity-40"
      >
        <SymbolView name="bolt.circle" size={14} tintColorClassName="accent-foreground-muted" />
        <Text className="shrink text-xs text-foreground" numberOfLines={1}>
          {label}
        </Text>
      </Pressable>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={m(turnSpendCopy.dismissBoostSuggestion)}
        onPress={dismiss}
        className="size-10 items-center justify-center active:opacity-60"
      >
        <SymbolView name="xmark" size={12} tintColorClassName="accent-foreground-muted" />
      </Pressable>
    </View>
  );
}

export function AssistantRetryWithBoostButton(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly iconColor: ColorValue;
  readonly buttonSize: number;
  readonly iconSize: number;
  readonly projectedItem: OrchestrationV2ProjectedTurnItem;
}) {
  const { environmentId, threadId, iconColor, buttonSize, iconSize, projectedItem } = props;
  const m = useMessages();
  const { busy, send } = useBoostSend(environmentId, threadId);
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);

  const runId = projectedItem.item.runId ?? undefined;
  const threadInfo = useAtomValue(
    environmentThreadDetails.quietThreadAtom({ environmentId, threadId }),
    (scoped) => {
      if (!scoped) return null;
      const summary = summarizeThreadRetryContext(scoped.projection.runs, runId);
      return {
        ...summary,
        runtimeMode: scoped.projection.thread.runtimeMode ?? DEFAULT_RUNTIME_MODE,
        interactionMode: scoped.projection.thread.interactionMode ?? "default",
      };
    },
  );

  const shouldQuerySpend =
    supported &&
    canRead &&
    projectedItem.item.type === "assistant_message" &&
    projectedItem.item.status === "completed" &&
    runId !== undefined &&
    threadInfo !== null &&
    runId === threadInfo.latestRunId;

  const query = useEnvironmentQuery(
    shouldQuerySpend
      ? serverEnvironment.spend({ environmentId, input: { activeThreadId: threadId } })
      : null,
  );

  if (!shouldQuerySpend || !threadInfo) return null;

  const state = resolveRetryWithBoostState({
    snapshot: query.data,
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
    return (
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={label}
        disabled={busy}
        onPress={handleRetry}
        className="flex-row items-center gap-1 rounded-md border border-border px-2 py-1 active:opacity-60 disabled:opacity-40"
      >
        {busy ? (
          <AppActivityIndicator size="small" />
        ) : (
          <SymbolView name="bolt.circle" size={12} tintColor={iconColor} type="monochrome" />
        )}
        <Text className="font-t3-medium text-xs text-foreground">{label}</Text>
      </Pressable>
    );
  }

  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={label}
      disabled={busy}
      onPress={handleRetry}
      className="h-7 w-7 items-center justify-center disabled:opacity-40"
      style={Platform.OS === "android" ? { width: buttonSize, height: buttonSize } : undefined}
    >
      {busy ? (
        <AppActivityIndicator size="small" />
      ) : (
        <SymbolView name="bolt.circle" size={iconSize} tintColor={iconColor} type="monochrome" />
      )}
    </Pressable>
  );
}

function WalletSheet(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId?: ThreadId;
  readonly data: SpendSnapshot;
  readonly canOperateThread: boolean;
  readonly canManageWallet: boolean;
  readonly onClose: () => void;
}) {
  const { environmentId, threadId, data, canOperateThread, canManageWallet, onClose } = props;
  const suggestions = useAtomValue(
    serverEnvironment.settingsValueAtom(environmentId),
    (s) => s?.boostSuggestionsEnabled ?? true,
  );
  const gt = useGT();
  const m = useMessages();
  const locale = useFormattingLocale();
  const [nowMs] = useState(() => Date.now());
  const [showAllCharges, setShowAllCharges] = useState(false);
  const [disconnecting, setDisconnecting] = useState(false);

  const threadKey = threadId ? scopedThreadKey(scopeThreadRef(environmentId, threadId)) : null;
  const boostArmed = useMobileBoostArmed(threadKey);

  const updateSettings = useAtomCommand(serverEnvironment.updateSettings, "update spend settings");
  const setIncludedOnly = useAtomCommand(
    serverEnvironment.setSpendThreadIncludedOnly,
    "update thread paid tools",
  );
  const connectTempo = useAtomCommand(serverEnvironment.connectTempoWallet, "connect Tempo wallet");
  const cancelConnectTempo = useAtomCommand(
    serverEnvironment.cancelConnectTempoWallet,
    "cancel passkey confirmation",
  );
  const disconnectTempo = useAtomCommand(
    serverEnvironment.disconnectTempoWallet,
    "disconnect Tempo wallet",
  );

  const pendingConnect = data.pendingTempoConnect;
  const paused = data.paused;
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
  const visibleBudgets = selectVisibleThreadBudgets(data, threadId, 6);
  const includedOnly = data.currentThreadIncludedOnly === true;
  const allowanceReached =
    data.monthlyAllowanceUsd > 0 &&
    data.monthlyUsedUsd + data.monthlyHeldUsd >= data.monthlyAllowanceUsd;
  const isDisconnected = !data.tempoWalletConnected && !pendingConnect;

  const modeLabel = (mode: SpendApprovalMode) =>
    mode === "boost_only"
      ? gt`Boost only`
      : mode === "ask"
        ? gt`Ask first`
        : gt`Default tools first`;
  const modeDescription = m(
    data.approvalMode === "boost_only"
      ? turnSpendCopy.modeBoostOnlyDesc
      : data.approvalMode === "ask"
        ? turnSpendCopy.modeAskDesc
        : turnSpendCopy.modeIncludedFirstDesc,
  );
  const modeOptions = SPEND_APPROVAL_MODES.map((mode) => ({ mode, label: modeLabel(mode) }));
  const usedSummary = gt`${{ used: formatShortUsd(data.monthlyUsedUsd, locale) }} used of ${{ limit: formatShortUsd(data.monthlyAllowanceUsd, locale) }}`;
  const pendingSummary =
    data.monthlyHeldUsd > 0
      ? gt`${{ amount: formatCostUsd(data.monthlyHeldUsd, locale) }} pending`
      : null;

  const handleConnect = () => {
    void connectTempo({
      environmentId,
      input: { allowanceUsd: data.monthlyAllowanceUsd },
    }).then((result) => {
      if (result._tag === "Success") {
        void Linking.openURL(result.value.verificationUrl);
      }
    });
  };

  const handleConfirmDisconnect = () => {
    if (disconnecting) return;
    Alert.alert(
      gt`Disconnect Tempo wallet?`,
      gt`Active paid runs will stop and settle any open Tempo channels.`,
      [
        { text: gt`Cancel`, style: "cancel" },
        {
          text: gt`Disconnect`,
          style: "destructive",
          onPress: () => {
            setDisconnecting(true);
            void disconnectTempo({ environmentId, input: {} }).finally(() =>
              setDisconnecting(false),
            );
          },
        },
      ],
    );
  };

  return (
    <Sheet title={gt`Wallet`} onClose={onClose}>
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        contentContainerStyle={{ padding: 20, gap: 16 }}
      >
        {recoveryWarning ? (
          <ListSection title={gt`Channel recovery`}>
            <Text className="px-4 py-3 text-xs text-foreground-secondary">{recoveryWarning}</Text>
          </ListSection>
        ) : null}

        {data.lastConnectError && !pendingConnect ? (
          <ListSection title={gt`Tempo connection`}>
            <Text className="px-4 py-3 text-xs text-foreground-secondary">
              {data.lastConnectError}
            </Text>
          </ListSection>
        ) : null}

        {pendingConnect ? (
          <ListSection title={gt`Passkey confirmation`}>
            <ListActionRow
              label={
                pendingConnect.userCode
                  ? `${gt`Open Tempo passkey`} (${pendingConnect.userCode})`
                  : gt`Open Tempo passkey`
              }
              onPress={() => void Linking.openURL(pendingConnect.verificationUrl)}
            />
            <ListActionRow
              label={gt`Cancel`}
              onPress={() => void cancelConnectTempo({ environmentId, input: {} })}
            />
          </ListSection>
        ) : null}

        {isDisconnected && canManageWallet ? (
          <ListSection title={gt`Tempo wallet`}>
            <ListActionRow label={gt`Connect Tempo passkey`} onPress={handleConnect} />
          </ListSection>
        ) : null}

        <ListSection title={gt`Monthly allowance`}>
          <StaticInfoRow
            label={gt`This month`}
            detail={pendingSummary ? `${usedSummary} · ${pendingSummary}` : usedSummary}
          />
          {allowanceReached ? (
            <Text className="px-4 pb-3 text-xs text-foreground-secondary">
              {m(turnSpendCopy.allowanceReachedNote)}
            </Text>
          ) : null}
          {canManageWallet ? (
            <>
              {SPEND_ALLOWANCE_PRESETS.map((preset) => (
                <ListActionRow
                  key={preset}
                  label={gt`${{ amount: formatShortUsd(preset, locale) }} / month`}
                  detail={data.monthlyAllowanceUsd === preset ? gt`Selected` : ""}
                  onPress={() =>
                    void updateSettings({
                      environmentId,
                      input: { patch: { monthlySpendAllowanceUsd: preset } },
                    })
                  }
                />
              ))}
              <ListActionRow
                label={paused ? gt`Resume spending` : gt`Pause spending`}
                onPress={() =>
                  void updateSettings({
                    environmentId,
                    input: { patch: { spendingPaused: !paused } },
                  })
                }
              />
            </>
          ) : null}
        </ListSection>

        {canManageWallet ? (
          <ListSection title={gt`Paid tools`}>
            <Text className="px-4 pt-3 pb-1 text-xs text-foreground-secondary">
              {modeDescription}
            </Text>
            {modeOptions.map((option) => (
              <ListActionRow
                key={option.mode}
                label={option.label}
                detail={data.approvalMode === option.mode ? gt`Selected` : ""}
                onPress={() =>
                  void updateSettings({
                    environmentId,
                    input: { patch: { spendApprovalMode: option.mode } },
                  })
                }
              />
            ))}
            <ListActionRow
              label={m(turnSpendCopy.boostSuggestions)}
              detail={suggestions ? gt`On` : gt`Off`}
              onPress={() =>
                void updateSettings({
                  environmentId,
                  input: { patch: { boostSuggestionsEnabled: !suggestions } },
                })
              }
            />
          </ListSection>
        ) : null}

        {threadId && threadKey && canOperateThread ? (
          <ListSection title={gt`This thread`}>
            <ListActionRow
              label={gt`Default tools only`}
              detail={includedOnly ? gt`On` : gt`Off`}
              onPress={() => {
                if (!includedOnly && boostArmed) disarmMobileBoost(threadKey);
                void setIncludedOnly({
                  environmentId,
                  input: { threadId, includedOnly: !includedOnly },
                });
              }}
            />
          </ListSection>
        ) : null}

        {data.tempoWalletConnected || data.balances.some((entry) => entry.source !== "tempo") ? (
          <ListSection title={gt`Balances`}>
            {data.tempoWalletConnected ? (
              <>
                {tempoBalance?.manageUrl ? (
                  <ListActionRow
                    label={
                      tempoBalance.label ??
                      // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
                      "Tempo"
                    }
                    detail={
                      tempoBalance.availableUsd != null
                        ? formatBalanceAmount(tempoBalance.availableUsd, tempoBalance.unit, locale)
                        : gt`Unavailable`
                    }
                    onPress={() => void Linking.openURL(tempoBalance.manageUrl!)}
                  />
                ) : (
                  <StaticInfoRow
                    label={
                      tempoBalance?.label ??
                      // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
                      "Tempo"
                    }
                    detail={
                      tempoBalance?.availableUsd != null
                        ? formatBalanceAmount(tempoBalance.availableUsd, tempoBalance.unit, locale)
                        : gt`Unavailable`
                    }
                  />
                )}
                {shouldShowAddFunds(tempoBalance) ? (
                  <ListActionRow
                    label={m(turnSpendCopy.addFunds)}
                    onPress={() => void Linking.openURL(tempoBalance!.addFundsUrl!)}
                  />
                ) : null}
                {expiresSoon ? (
                  canManageWallet ? (
                    <ListActionRow
                      label={gt`Tempo access key expires soon`}
                      detail={gt`Reconnect`}
                      onPress={handleConnect}
                    />
                  ) : (
                    <StaticInfoRow label={gt`Tempo access key expires soon`} detail="" />
                  )
                ) : null}
                {canManageWallet ? (
                  <ListActionRow
                    label={disconnecting ? gt`Disconnecting…` : gt`Disconnect Tempo`}
                    disabled={disconnecting}
                    onPress={handleConfirmDisconnect}
                  />
                ) : null}
              </>
            ) : null}
            {data.balances
              .filter((entry) => entry.source !== "tempo")
              .map((entry) => (
                <StaticInfoRow
                  key={`${entry.source}:${entry.label}`}
                  label={entry.label}
                  detail={
                    entry.availableUsd != null
                      ? formatBalanceAmount(entry.availableUsd, entry.unit, locale)
                      : gt`Unavailable`
                  }
                />
              ))}
          </ListSection>
        ) : null}

        {visibleBudgets.length > 0 ? (
          <ListSection title={gt`This month by thread`}>
            {visibleBudgets.map((entry) => {
              const title = entry.title ?? gt`Untitled thread`;
              const detail = entry.includedOnly
                ? `${formatShortUsd(entry.spentUsd, locale)} · ${gt`Default only`}`
                : formatShortUsd(entry.spentUsd, locale);
              return (
                <View
                  key={entry.rootThreadId}
                  className="flex-row items-center justify-between gap-2 px-4 py-3"
                >
                  <View className="min-w-0 flex-1">
                    <Text className="text-sm text-foreground" numberOfLines={1}>
                      {title}
                    </Text>
                    <Text className="text-xs text-foreground-secondary tabular-nums">{detail}</Text>
                  </View>
                  {canOperateThread ? (
                    <Button
                      label={entry.includedOnly ? gt`Allow paid` : gt`Default only`}
                      tone="text"
                      onPress={() =>
                        void setIncludedOnly({
                          environmentId,
                          input: {
                            threadId: entry.rootThreadId,
                            includedOnly: !entry.includedOnly,
                          },
                        })
                      }
                    />
                  ) : null}
                </View>
              );
            })}
          </ListSection>
        ) : null}

        {data.charges.length > 0 ? (
          <ListSection title={gt`Recent charges`}>
            {(showAllCharges ? data.charges : data.charges.slice(0, 3)).map((charge) => {
              const detail = formatChargeAmountLabel(
                charge,
                {
                  settling: m(turnSpendCopy.settlingLabel),
                  estimated: m(turnSpendCopy.estimatedShortLabel),
                },
                locale,
              );
              const displayLabel = formatChargeLabel(charge.label);
              const label = charge.reason ? `${displayLabel} · ${charge.reason}` : displayLabel;
              return charge.url ? (
                <ListActionRow
                  key={charge.id}
                  label={label}
                  detail={detail}
                  onPress={() => {
                    onClose();
                    void Linking.openURL(charge.url!);
                  }}
                />
              ) : (
                <StaticInfoRow key={charge.id} label={label} detail={detail} />
              );
            })}
            {data.charges.length > 3 ? (
              <ListActionRow
                label={
                  showAllCharges ? gt`Show fewer` : gt`Show all (${{ count: data.charges.length }})`
                }
                onPress={() => setShowAllCharges((v) => !v)}
              />
            ) : null}
          </ListSection>
        ) : null}
      </ScrollView>
    </Sheet>
  );
}

export function UsageWalletSection(props: { readonly environmentId: EnvironmentId | null }) {
  const { environmentId } = props;
  const gt = useGT();
  const locale = useFormattingLocale();
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canManageWallet = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const [walletOpen, setWalletOpen] = useState(false);

  const query = useEnvironmentQuery(
    environmentId !== null && supported && canRead
      ? serverEnvironment.spend({ environmentId, input: {} })
      : null,
  );
  const data = query.data;
  if (environmentId === null || !supported || !data) return null;

  const detail = data.pendingTempoConnect
    ? gt`Confirm passkey`
    : data.paused
      ? gt`Spending paused`
      : data.tempoWalletConnected
        ? gt`${{ used: formatShortUsd(data.monthlyUsedUsd, locale) }} used of ${{ limit: formatShortUsd(data.monthlyAllowanceUsd, locale) }}`
        : gt`Connect passkey`;

  return (
    <>
      <ListSection title={gt`Wallet`}>
        <ListActionRow
          label={gt`Monthly allowance`}
          detail={detail}
          onPress={() => setWalletOpen(true)}
        />
      </ListSection>
      {walletOpen ? (
        <WalletSheet
          environmentId={environmentId}
          data={data}
          canOperateThread={canOperate}
          canManageWallet={canManageWallet}
          onClose={() => setWalletOpen(false)}
        />
      ) : null}
    </>
  );
}

export function ThreadSpendBar(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly canOperateThread: boolean;
}) {
  const { environmentId, threadId, canOperateThread } = props;
  const gt = useGT();
  const m = useMessages();
  const supported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canManageWallet = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const [walletOpen, setWalletOpen] = useState(false);
  const [nowMs] = useState(() => Date.now());

  const threadKey = scopedThreadKey(scopeThreadRef(environmentId, threadId));
  const boostArmed = useMobileBoostArmed(threadKey);

  const query = useEnvironmentQuery(
    supported && canRead
      ? serverEnvironment.spend({ environmentId, input: { activeThreadId: threadId } })
      : null,
  );
  const cancelConnectTempo = useAtomCommand(
    serverEnvironment.cancelConnectTempoWallet,
    "cancel passkey confirmation",
  );

  const data: SpendSnapshot | null | undefined = query.data;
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
      ? `${gt`Confirm passkey`} · ${pendingConnect.userCode}`
      : gt`Confirm passkey`
    : paused
      ? gt`Spending paused`
      : connectError
        ? connectError
        : recoveryWarning
          ? recoveryWarning
          : expiresSoon
            ? gt`Tempo access key expires soon`
            : boostArmed && boostEligible
              ? gt`Boost on for next message`
              : includedOnly
                ? gt`Default tools only`
                : gt`Wallet`;

  return (
    <>
      <View className="flex-row items-center gap-2 px-4 pb-2">
        <SymbolView
          name={
            paused || pendingConnect || connectError || recoveryWarning || expiresSoon
              ? "exclamationmark.triangle"
              : "doc.text"
          }
          size={12}
          tintColorClassName="accent-foreground-muted"
        />
        <Text className="min-w-0 flex-1 text-xs text-foreground-muted" numberOfLines={1}>
          {summaryLabel}
        </Text>
        {pendingConnect ? (
          <>
            <Button
              label={gt`Open`}
              tone="text"
              onPress={() => void Linking.openURL(pendingConnect.verificationUrl)}
            />
            <Button
              label={gt`Cancel`}
              tone="text"
              onPress={() => void cancelConnectTempo({ environmentId, input: {} })}
            />
          </>
        ) : (
          <>
            {canOperateThread && boostEligible ? (
              <Button
                label={boostArmed ? gt`Boost on` : gt`Boost`}
                tone="text"
                onPress={() =>
                  boostArmed ? disarmMobileBoost(threadKey) : armMobileBoost(threadKey)
                }
              />
            ) : null}
            <Button label={gt`Wallet`} tone="text" onPress={() => setWalletOpen(true)} />
          </>
        )}
      </View>
      {data.boostSuggestion && canOperateThread ? (
        <BoostAdvisorPill environmentId={environmentId} threadId={threadId} data={data} />
      ) : null}

      {walletOpen ? (
        <WalletSheet
          environmentId={environmentId}
          threadId={threadId}
          data={data}
          canOperateThread={canOperateThread}
          canManageWallet={canManageWallet}
          onClose={() => setWalletOpen(false)}
        />
      ) : null}
    </>
  );
}
