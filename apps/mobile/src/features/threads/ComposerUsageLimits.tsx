import { providerClients } from "@t3tools/client-runtime/provider-clients";
import {
  accessExpiry,
  balanceAccounts,
  formatAccessExpiryText,
  formatUsageBalances,
} from "@t3tools/client-runtime/usage-balances";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type {
  UsageLimitSourceSnapshots,
  UsageLimitsReport,
} from "@t3tools/contracts/providerUsageLimits";
import { T, useGT, useMessages } from "gt-react-native";
import { Pressable, ScrollView, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { AccountLimits, ResetCredits } from "../usage/UsageLimitsSection";

export function ComposerUsageLimits({
  report,
  sources = [],
  environmentId,
  maxHeight,
  onClose,
}: {
  readonly report: UsageLimitsReport;
  readonly sources?: UsageLimitSourceSnapshots;
  readonly environmentId: EnvironmentId;
  readonly maxHeight: number;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const locale = useFormattingLocale();
  const balances = balanceAccounts(sources);
  const now = Date.parse(report.createdAt);
  const close = (
    <Pressable
      accessibilityLabel={gt`Dismiss usage limits`}
      accessibilityRole="button"
      hitSlop={12}
      onPress={onClose}
      className="-me-1 p-1 active:opacity-60"
    >
      <SymbolView name="xmark" size={14} tintColorClassName="accent-icon-muted" type="monochrome" />
    </Pressable>
  );
  return (
    <View className="overflow-hidden rounded-[20px] border-continuous bg-card">
      <ScrollView bounces={false} showsVerticalScrollIndicator={false} style={{ maxHeight }}>
        {report.accounts.map((account, index) => {
          const resetCreditInput =
            account.resetCreditInput ??
            (account.instanceId ? { instanceId: account.instanceId } : undefined);
          const driverLabel = providerClients.get(account.driver)?.label ?? account.driver;
          return (
            <AccountLimits
              key={account.id}
              dense
              first={index === 0}
              driver={account.driver}
              accentColor={account.accentColor}
              label={driverLabel}
              instanceLabel={
                account.instanceId
                  ? account.displayName?.trim() ||
                    (String(account.instanceId) !== String(account.driver)
                      ? account.instanceId
                      : driverLabel)
                  : account.label
              }
              detail={account.plan}
              limits={account.limits}
              now={now}
              trailing={index === 0 ? close : undefined}
              footer={
                resetCreditInput && account.limits.resetCredits ? (
                  <ResetCredits
                    dense
                    environmentId={environmentId}
                    input={resetCreditInput}
                    credits={account.limits.resetCredits}
                    now={now}
                  />
                ) : undefined
              }
            />
          );
        })}
        {report.accounts.length === 0 ? (
          <View className="flex-row items-center gap-3 px-4 pt-3">
            <Text className="min-w-0 flex-1 text-base text-foreground">
              <T>Usage limits</T>
            </Text>
            {close}
          </View>
        ) : null}
        {balances.length > 0 ? (
          <View
            className={
              report.accounts.length === 0
                ? "gap-1 px-4 py-3"
                : "gap-1 border-t border-border-subtle px-4 py-3"
            }
          >
            {balances.map((entry) => {
              const expiry = accessExpiry(entry.account, now);
              const expiryText = expiry ? formatAccessExpiryText(expiry, m, locale, now) : null;
              return (
                <View key={entry.key} className="gap-0.5">
                  <View className="flex-row items-baseline justify-between gap-3">
                    <Text numberOfLines={1} className="shrink text-xs text-foreground-muted">
                      {entry.name}
                    </Text>
                    <Text className="text-xs font-t3-medium tabular-nums text-foreground">
                      {formatUsageBalances(entry.account.balances ?? [], locale)}
                    </Text>
                  </View>
                  {entry.error ? (
                    <Text className="text-xs text-red-500">{entry.error}</Text>
                  ) : expiryText && (expiry?.expired || expiry?.soon) ? (
                    <Text
                      className={expiry.expired ? "text-xs text-red-500" : "text-xs text-amber-500"}
                    >
                      {expiryText}
                    </Text>
                  ) : null}
                </View>
              );
            })}
          </View>
        ) : null}
        {report.notices.map((notice) => (
          <Text
            key={notice}
            className={
              report.accounts.length === 0
                ? "px-4 py-3 text-xs text-foreground-muted"
                : "border-t border-border-subtle px-4 py-3 text-xs text-foreground-muted"
            }
          >
            {notice}
          </Text>
        ))}
      </ScrollView>
    </View>
  );
}
