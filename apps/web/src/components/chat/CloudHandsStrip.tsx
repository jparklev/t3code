import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { CloudProjectTarget } from "@t3tools/contracts/cloudProject";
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
  type LucideIcon,
} from "lucide-react";
import { memo, type ReactNode } from "react";
import { cn } from "~/lib/utils";
import { cloudProjectEnvironment } from "../../state/cloudProject";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { formatResourceLabel, pinnedResource, selectCloudStripTargets } from "./cloudHandsUi.logic";

function targetIcon(target: CloudProjectTarget): LucideIcon {
  if (target.kind === "container") return BoxIcon;
  if (target.kind === "agent") return BotIcon;
  return /mac|com-/i.test(target.id) ? LaptopIcon : ServerIcon;
}

function LedgerRow({
  targetKey,
  icon: Icon,
  name,
  sub,
  trailing,
  muted,
  pressed,
  onClick,
}: {
  targetKey: string;
  icon: LucideIcon;
  name: string;
  sub?: string | undefined;
  trailing: ReactNode;
  muted?: boolean | undefined;
  pressed?: boolean | undefined;
  onClick?: (() => void) | undefined;
}) {
  const inner = (
    <>
      <div className="flex min-w-0 items-center gap-2">
        <Icon
          aria-hidden
          className={cn(
            "size-3.5 shrink-0",
            muted ? "text-muted-foreground/45" : "text-muted-foreground",
          )}
        />
        <div className="min-w-0 text-left">
          <div
            className={cn(
              "truncate font-medium leading-tight",
              muted ? "text-muted-foreground" : "text-foreground",
            )}
          >
            {name}
          </div>
          {sub ? <div className="truncate text-2xs text-muted-foreground/75">{sub}</div> : null}
        </div>
      </div>
      {trailing}
    </>
  );
  const base = "flex w-full items-center justify-between gap-2 rounded-sm px-1.5 py-1 text-xs";
  return onClick ? (
    <button
      type="button"
      data-cloud-target={targetKey}
      aria-pressed={pressed}
      onClick={onClick}
      className={cn(
        base,
        "cursor-pointer transition-colors hover:bg-accent/50 aria-pressed:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring/70",
      )}
    >
      {inner}
    </button>
  ) : (
    <div data-cloud-target={targetKey} className={base}>
      {inner}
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
  const [pinned, setPinned] = useAtom(
    pinnedResource(scopedThreadKey(scopeThreadRef(environmentId, threadId))),
  );
  const query = useEnvironmentQuery(
    cloudProjectEnvironment.resources({ environmentId, input: { projectId } }),
  );
  const targets = query.data ? selectCloudStripTargets(query.data.targets) : [];
  const connectors = query.data?.connectors ?? [];
  if (targets.length === 0 && connectors.length === 0) return null;

  const containerLabel = gt`Cloudflare`;
  const onlineMachines = targets.filter((t) => t.kind === "machine" && t.status !== "offline");
  const summary =
    onlineMachines.length === 1
      ? onlineMachines[0]!.label
      : onlineMachines.length === 2
        ? `${onlineMachines[0]!.label}, ${onlineMachines[1]!.label}`
        : onlineMachines.length > 2
          ? `${onlineMachines[0]!.label}, ${onlineMachines[1]!.label} +${onlineMachines.length - 2}`
          : targets.length > 0
            ? (targets.find((t) => t.status !== "offline") ?? targets[0]!).kind === "container"
              ? containerLabel
              : (targets.find((t) => t.status !== "offline") ?? targets[0]!).label
            : connectors[0]!.name;

  const toggle = (key: string) => setPinned((prev) => (prev === key ? null : key));
  const targetRow = (t: CloudProjectTarget, focusKey: string | null) => {
    const online = t.status !== "offline";
    const busy = t.status === "busy";
    return (
      <LedgerRow
        key={`${t.kind}:${t.id}`}
        targetKey={`${t.kind}:${t.id}`}
        icon={targetIcon(t)}
        name={t.kind === "container" ? containerLabel : t.label}
        sub={
          t.models.length > 0
            ? t.models.join(", ")
            : t.kind === "container"
              ? gt`Isolated container`
              : t.kind === "agent"
                ? gt`Remote T3 agent`
                : gt`Shell & files`
        }
        muted={!online}
        pressed={focusKey !== null ? pinned === focusKey : undefined}
        onClick={focusKey !== null ? () => toggle(focusKey) : undefined}
        trailing={
          <span className="inline-flex shrink-0 items-center gap-1.5 text-2xs text-muted-foreground">
            <span
              aria-hidden
              className={cn(
                "size-1.5 rounded-full",
                busy ? "bg-warning" : online ? "bg-success/80" : "bg-muted-foreground/30",
              )}
            />
            {busy ? <T>Busy</T> : online ? <T>Online</T> : <T>Offline</T>}
          </span>
        }
      />
    );
  };

  const groups = [
    {
      key: "machines",
      title: <T>Machines</T>,
      rows: targets.filter((t) => t.kind === "machine").map((t) => targetRow(t, `hand:${t.id}`)),
    },
    {
      key: "containers",
      title: <T>Container</T>,
      rows: targets.filter((t) => t.kind === "container").map((t) => targetRow(t, `hand:${t.id}`)),
    },
    {
      key: "agents",
      title: <T>Linked agents</T>,
      rows: targets.filter((t) => t.kind === "agent").map((t) => targetRow(t, null)),
    },
    {
      key: "mcp",
      title: <T>MCP</T>,
      rows: connectors.map((c) => {
        const focusKey = `connector:${c.name}`;
        const count = c.tools.filter((tool) => tool.enabled).length || c.tools.length;
        return (
          <LedgerRow
            key={focusKey}
            targetKey={focusKey}
            icon={PlugIcon}
            name={c.name}
            pressed={pinned === focusKey}
            onClick={() => toggle(focusKey)}
            trailing={
              <span className="shrink-0 text-2xs tabular-nums text-muted-foreground">
                {gt`${plural({ count }, { one: part`${{ count }} tool`, other: part`${{ count }} tools` })}`}
              </span>
            }
          />
        );
      }),
    },
  ].filter((g) => g.rows.length > 0);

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
            {groups.map((group) => (
              <div key={group.key} className="space-y-0.5">
                <div className="px-1.5 pt-1 text-2xs font-medium text-muted-foreground/75">
                  {group.title}
                </div>
                {group.rows}
              </div>
            ))}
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
