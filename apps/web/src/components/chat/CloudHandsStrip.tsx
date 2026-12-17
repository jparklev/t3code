import type {
  CloudProjectConnector,
  CloudProjectTarget,
  EnvironmentId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { useAtom } from "@effect/atom-react";
import { T, part, plural, useGT } from "gt-react";
import {
  BotIcon,
  BoxIcon,
  LaptopIcon,
  PlugIcon,
  ServerIcon,
  Settings2Icon,
  XIcon,
} from "lucide-react";
import { memo, type ReactNode } from "react";
import { cn } from "~/lib/utils";
import { cloudProjectEnvironment } from "../../state/cloudProject";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { formatResourceLabel, selectCloudStripTargets } from "./cloudHandsUi.logic";
import { pinnedResource } from "./resourceFocus";

function targetIcon(target: CloudProjectTarget) {
  if (target.kind === "container") return BoxIcon;
  if (target.kind === "agent") return BotIcon;
  const lower = target.id.toLowerCase();
  return lower.includes("mac") || lower.includes("com-") ? LaptopIcon : ServerIcon;
}

function formatHeaderSummary(
  targets: readonly CloudProjectTarget[],
  connectors: readonly CloudProjectConnector[],
  containerLabel: string,
  fallbackLabel: string,
): string {
  const display = (t: CloudProjectTarget) => (t.kind === "container" ? containerLabel : t.label);
  const onlineMachines = targets.filter((t) => t.kind === "machine" && t.status !== "offline");
  if (onlineMachines.length === 1) return onlineMachines[0]!.label;
  if (onlineMachines.length === 2)
    return `${onlineMachines[0]!.label}, ${onlineMachines[1]!.label}`;
  if (onlineMachines.length > 2)
    return `${onlineMachines[0]!.label}, ${onlineMachines[1]!.label} +${onlineMachines.length - 2}`;
  const onlineAny = targets.filter((t) => t.status !== "offline");
  if (onlineAny.length > 0) return display(onlineAny[0]!);
  if (targets.length > 0) return display(targets[0]!);
  if (connectors.length > 0) return connectors[0]!.name;
  return fallbackLabel;
}

function LedgerSection({ title, children }: { title: ReactNode; children: ReactNode }) {
  return (
    <div className="space-y-0.5">
      <div className="px-1.5 pt-1 text-2xs font-medium text-muted-foreground/75">{title}</div>
      {children}
    </div>
  );
}

const CloudHandsStripBody = memo(function CloudHandsStripBody({
  environmentId,
  projectId,
  threadId,
  onOpenProjectSettings,
}: {
  environmentId: EnvironmentId;
  projectId: ProjectId;
  threadId: ThreadId;
  onOpenProjectSettings?: (() => void) | undefined;
}) {
  const gt = useGT();
  const threadKey = scopedThreadKey(scopeThreadRef(environmentId, threadId));
  const [pinned, setPinned] = useAtom(pinnedResource(threadKey));
  const query = useEnvironmentQuery(
    cloudProjectEnvironment.resources({ environmentId, input: { projectId } }),
  );
  const targets = query.data ? selectCloudStripTargets(query.data.targets) : [];
  const connectors = query.data?.connectors ?? [];
  if (targets.length === 0 && connectors.length === 0) return null;

  const containerLabel = gt`Cloudflare`;
  const summary = formatHeaderSummary(targets, connectors, containerLabel, gt`Resources`);
  const machines = targets.filter((t) => t.kind === "machine");
  const containers = targets.filter((t) => t.kind === "container");
  const agents = targets.filter((t) => t.kind === "agent");
  const togglePin = (key: string) => setPinned((prev) => (prev === key ? null : key));

  const renderTargetRow = (target: CloudProjectTarget, focusKey: string | null) => {
    const Icon = targetIcon(target);
    const online = target.status !== "offline";
    const key = `${target.kind}:${target.id}`;
    const name = target.kind === "container" ? containerLabel : target.label;
    const sub =
      target.models.length > 0
        ? target.models.join(", ")
        : target.kind === "container"
          ? gt`Isolated container`
          : target.kind === "agent"
            ? gt`Linked agent`
            : gt`Hand`;
    const inner = (
      <>
        <div className="flex min-w-0 items-center gap-2">
          <Icon
            aria-hidden
            className={cn(
              "size-3.5 shrink-0",
              online ? "text-muted-foreground" : "text-muted-foreground/45",
            )}
          />
          <div className="min-w-0 text-left">
            <div
              className={cn(
                "truncate font-medium leading-tight",
                online ? "text-foreground" : "text-muted-foreground",
              )}
            >
              {name}
            </div>
            <div className="truncate text-2xs text-muted-foreground/75">{sub}</div>
          </div>
        </div>
        <span className="inline-flex shrink-0 items-center gap-1.5 text-2xs text-muted-foreground">
          <span
            aria-hidden
            className={cn(
              "size-1.5 rounded-full",
              online ? "bg-success/80" : "bg-muted-foreground/30",
            )}
          />
          {online ? <T>Online</T> : <T>Offline</T>}
        </span>
      </>
    );

    if (focusKey === null) {
      return (
        <div
          key={key}
          data-cloud-target={key}
          className="flex items-center justify-between gap-2 rounded-sm px-1.5 py-1 text-xs"
        >
          {inner}
        </div>
      );
    }

    const pressed = pinned === focusKey;
    return (
      <button
        key={key}
        type="button"
        data-cloud-target={key}
        aria-pressed={pressed}
        onClick={() => togglePin(focusKey)}
        className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-sm px-1.5 py-1 text-xs transition-colors hover:bg-accent/50 aria-pressed:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring/70"
      >
        {inner}
      </button>
    );
  };

  return (
    <div className="hidden shrink-0 items-center gap-1 md:flex" data-cloud-hands-strip>
      {pinned !== null ? (
        <Button
          type="button"
          size="micro"
          variant="ghost-muted"
          onClick={() => setPinned(null)}
          aria-label={gt`Clear highlight: ${{ resource: formatResourceLabel(pinned) }}`}
          data-resource-pin-clear
        >
          <span className="max-w-28 truncate">{formatResourceLabel(pinned)}</span>
          <XIcon aria-hidden className="size-3 shrink-0" />
        </Button>
      ) : null}
      <Popover>
        <PopoverTrigger
          render={
            <Button
              type="button"
              size="xs"
              variant="ghost-muted"
              aria-label={gt`Cloud resources: ${{ summary }}`}
              className="max-w-52"
            />
          }
        >
          <ServerIcon aria-hidden className="size-3.5 shrink-0" />
          <span className="truncate">{summary}</span>
        </PopoverTrigger>
        <PopoverPopup align="end" width="sm" padding="compact">
          <div className="space-y-1.5">
            <div className="flex items-center justify-between px-1">
              <span className="text-2xs font-medium text-muted-foreground">
                <T>Resources</T>
              </span>
              {onOpenProjectSettings ? (
                <Button
                  type="button"
                  size="micro"
                  variant="ghost-muted"
                  onClick={onOpenProjectSettings}
                >
                  <Settings2Icon aria-hidden className="size-3" />
                  <T>Settings</T>
                </Button>
              ) : null}
            </div>
            {machines.length > 0 ? (
              <LedgerSection title={<T>Machines</T>}>
                {machines.map((t) => renderTargetRow(t, `hand:${t.id}`))}
              </LedgerSection>
            ) : null}
            {containers.length > 0 ? (
              <LedgerSection title={<T>Container</T>}>
                {containers.map((t) => renderTargetRow(t, `hand:${t.id}`))}
              </LedgerSection>
            ) : null}
            {agents.length > 0 ? (
              <LedgerSection title={<T>Linked agents</T>}>
                {agents.map((t) => renderTargetRow(t, null))}
              </LedgerSection>
            ) : null}
            {connectors.length > 0 ? (
              <LedgerSection title={<T>MCP</T>}>
                {connectors.map((connector) => {
                  const focusKey = `connector:${connector.name}`;
                  const enabledCount = connector.tools.filter((tool) => tool.enabled).length;
                  const count = enabledCount > 0 ? enabledCount : connector.tools.length;
                  return (
                    <button
                      key={focusKey}
                      type="button"
                      data-cloud-target={focusKey}
                      aria-pressed={pinned === focusKey}
                      onClick={() => togglePin(focusKey)}
                      className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-sm px-1.5 py-1 text-xs transition-colors hover:bg-accent/50 aria-pressed:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring/70"
                    >
                      <div className="flex min-w-0 items-center gap-2">
                        <PlugIcon aria-hidden className="size-3.5 shrink-0 text-muted-foreground" />
                        <span className="truncate font-medium text-foreground">
                          {connector.name}
                        </span>
                      </div>
                      <span className="shrink-0 text-2xs tabular-nums text-muted-foreground">
                        {gt`${plural({ count }, { one: part`${{ count }} tool`, other: part`${{ count }} tools` })}`}
                      </span>
                    </button>
                  );
                })}
              </LedgerSection>
            ) : null}
          </div>
        </PopoverPopup>
      </Popover>
    </div>
  );
});

export const CloudHandsStrip = memo(function CloudHandsStrip({
  environmentId,
  projectId,
  threadId,
  onOpenProjectSettings,
}: {
  environmentId: EnvironmentId;
  projectId: ProjectId | null;
  threadId: ThreadId;
  onOpenProjectSettings?: (() => void) | undefined;
}) {
  const { presentationById } = useEnvironments();
  const hasCloudResources =
    presentationById.get(environmentId)?.serverConfig?.environment.capabilities
      .cloudProjectResources === true;
  if (!hasCloudResources || projectId === null) return null;
  return (
    <CloudHandsStripBody
      environmentId={environmentId}
      projectId={projectId}
      threadId={threadId}
      onOpenProjectSettings={onOpenProjectSettings}
    />
  );
});
