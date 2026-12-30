import {
  type UsageSourceKind,
  usageSourceKindLabel,
  usageSourceKindOf,
  usageSourceName,
} from "@t3tools/client-runtime/usage-sources";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { UnifiedSettings } from "@t3tools/contracts/settings";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { T, useGT, useMessages, Var } from "gt-react";
import { CoinsIcon, LinkIcon, NetworkIcon, PlusIcon } from "lucide-react";
import { useState } from "react";

import { useUpdateEnvironmentSettings } from "../../hooks/useSettings";
import { useServerConfigs } from "../../state/entities";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { Switch } from "../ui/switch";
import { UsageLimitSourceDialog, type UsageSourceTarget } from "./AddUsageLimitSourceDialog";
import {
  RemoveSettingsItemDialog,
  SettingsItemRow,
  useSaveEnvironmentSettings,
} from "./SettingsItemRow";
import { useSearchableSetting } from "./settingsSearch";
import { SettingsRow, SettingsSection } from "./settingsLayout";

const KIND_ICONS: Record<UsageSourceKind, typeof NetworkIcon> = {
  cliproxy: NetworkIcon,
  openrouter: CoinsIcon,
  http: LinkIcon,
};

/** Rows that list, add, edit, and remove the places one environment reads usage limits from. */
export function UsageProviderSettings({
  environmentId,
  environmentLabel,
  sources,
  monthlySpendAllowanceUsd,
  spendApprovalMode,
  boostSuggestionsEnabled,
  spendingPaused,
  readOnly,
}: {
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string;
  readonly sources: UnifiedSettings["usageLimitSources"];
  readonly monthlySpendAllowanceUsd: UnifiedSettings["monthlySpendAllowanceUsd"];
  readonly spendApprovalMode: UnifiedSettings["spendApprovalMode"];
  readonly boostSuggestionsEnabled: boolean;
  readonly spendingPaused: UnifiedSettings["spendingPaused"];
  readonly readOnly: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  const searchableSetting = useSearchableSetting();
  const updateSettings = useUpdateEnvironmentSettings(environmentId);
  const saveSettings = useSaveEnvironmentSettings(environmentId);
  const readings = useServerConfigs().get(environmentId)?.usageLimitSources;
  const [editing, setEditing] = useState<UsageSourceTarget | null>(null);
  const [removing, setRemoving] = useState<{
    readonly id: UsageLimitSourceId;
    readonly name: string;
  } | null>(null);
  const kinds: ReadonlyArray<{ readonly kind: UsageSourceKind; readonly description: string }> = [
    { kind: "cliproxy", description: gt`Limits of every account a hub pools` },
    { kind: "openrouter", description: gt`Credit balance and key limit from OpenRouter` },
    { kind: "http", description: gt`Limits your own endpoint reports as JSON` },
  ];

  return (
    <>
      <SettingsSection
        {...searchableSetting("usage-providers")}
        description={gt`Other places to read subscription limits from. They show in Usage → Limits.`}
        headerAction={
          !readOnly ? (
            <Menu>
              <MenuTrigger render={<Button size="xs" variant="outline" />}>
                <PlusIcon className="size-3" aria-hidden />
                <T>Add source</T>
              </MenuTrigger>
              <MenuPopup align="end">
                {kinds.map(({ kind, description }) => {
                  const Icon = KIND_ICONS[kind];
                  return (
                    <MenuItem key={kind} onClick={() => setEditing({ kind, saved: null })}>
                      <Icon aria-hidden />
                      <span className="grid py-0.5">
                        <span>{usageSourceKindLabel(kind, m)}</span>
                        <span className="text-xs text-muted-foreground">{description}</span>
                      </span>
                    </MenuItem>
                  );
                })}
              </MenuPopup>
            </Menu>
          ) : null
        }
      >
        {Object.keys(sources).length === 0 ? (
          <SettingsRow title={gt`No usage sources yet`} />
        ) : null}
        <SettingsRow
          title={gt`Monthly paid allowance`}
          description={gt`Caps all paid tools and models routed through T3 each month.`}
          control={
            <Menu>
              <MenuTrigger disabled={readOnly} render={<Button size="xs" variant="outline" />}>
                {monthlySpendAllowanceUsd === 0
                  ? gt`Off ($0)`
                  : gt`$${{ amount: monthlySpendAllowanceUsd }} / month`}
              </MenuTrigger>
              <MenuPopup align="end">
                {([0, 10, 20, 50, 100] as const).map((amount) => (
                  <MenuItem
                    key={amount}
                    onClick={() => updateSettings({ monthlySpendAllowanceUsd: amount })}
                  >
                    {amount === 0 ? gt`Off ($0)` : gt`$${{ amount }} / month`}
                  </MenuItem>
                ))}
              </MenuPopup>
            </Menu>
          }
        />
        <SettingsRow
          title={gt`Paid tools mode`}
          description={gt`Default tools first lets agents pay only when named, required, or Boosted.`}
          control={
            <Menu>
              <MenuTrigger disabled={readOnly} render={<Button size="xs" variant="outline" />}>
                {spendApprovalMode === "boost_only"
                  ? gt`Boost only`
                  : spendApprovalMode === "ask"
                    ? gt`Ask first`
                    : gt`Default tools first`}
              </MenuTrigger>
              <MenuPopup align="end">
                {(
                  [
                    { mode: "included_first", label: gt`Default tools first` },
                    { mode: "boost_only", label: gt`Boost only` },
                    { mode: "ask", label: gt`Ask first` },
                  ] as const
                ).map(({ mode, label }) => (
                  <MenuItem key={mode} onClick={() => updateSettings({ spendApprovalMode: mode })}>
                    {label}
                  </MenuItem>
                ))}
              </MenuPopup>
            </Menu>
          }
        />
        <SettingsRow
          title={gt`Boost suggestions`}
          control={
            <Switch
              checked={boostSuggestionsEnabled}
              disabled={readOnly}
              onCheckedChange={(checked) => updateSettings({ boostSuggestionsEnabled: checked })}
            />
          }
        />
        <SettingsRow
          title={gt`Pause all spending`}
          description={gt`Immediately block new charges and settle open Tempo payment channels.`}
          control={
            <Switch
              checked={spendingPaused}
              disabled={readOnly}
              onCheckedChange={(checked) => updateSettings({ spendingPaused: checked })}
            />
          }
        />
        {Object.entries(sources).map(([key, source]) => {
          const id = UsageLimitSourceId.make(key);
          const kind = usageSourceKindOf(source);
          const name = usageSourceName(source);
          const Icon = KIND_ICONS[kind];
          return (
            <SettingsItemRow
              key={id}
              environmentId={environmentId}
              settingPath={`usageLimitSources.${id}`}
              icon={<Icon aria-hidden />}
              name={name}
              detail={
                kind === "openrouter" ? (
                  usageSourceKindLabel(kind, m)
                ) : (
                  <>
                    {usageSourceKindLabel(kind, m)} · <bdi dir="ltr">{source.url}</bdi>
                  </>
                )
              }
              problem={
                source.enabled ? readings?.find((reading) => reading.id === id)?.error : undefined
              }
              enabled={source.enabled}
              readOnly={readOnly}
              onEnabledChange={(enabled) =>
                updateSettings({ usageLimitSources: { [id]: { ...source, enabled } } })
              }
              onEdit={() => setEditing({ kind, saved: { id, source } })}
              onRemove={() => setRemoving({ id, name })}
            />
          );
        })}
      </SettingsSection>
      {editing !== null && !readOnly ? (
        <UsageLimitSourceDialog
          target={editing}
          environmentId={environmentId}
          environmentLabel={environmentLabel}
          sources={sources}
          // A save that finishes after another dialog opened leaves that one open.
          onClose={() => setEditing((current) => (current === editing ? null : current))}
        />
      ) : null}
      {removing !== null && !readOnly ? (
        <RemoveSettingsItemDialog
          name={removing.name}
          description={
            <T>
              Its limits no longer show in Usage. Any key stored on <Var>{environmentLabel}</Var> is
              deleted.
            </T>
          }
          onRemove={() => saveSettings({ usageLimitSources: { [removing.id]: null } })}
          onClose={() => setRemoving((current) => (current === removing ? null : current))}
        />
      ) : null}
    </>
  );
}
