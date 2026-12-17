import type { CloudProjectTarget, EnvironmentId, ProjectId } from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import { BotIcon, BoxIcon, LaptopIcon, ServerIcon, Settings2Icon } from "lucide-react";
import { memo } from "react";
import { cn } from "~/lib/utils";
import { cloudProjectEnvironment } from "../../state/cloudProject";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { selectCloudStripTargets } from "./cloudHandsUi.logic";

function targetIcon(target: CloudProjectTarget) {
  if (target.kind === "container") return BoxIcon;
  if (target.kind === "agent") return BotIcon;
  const lower = target.id.toLowerCase();
  return lower.includes("mac") || lower.includes("com-") ? LaptopIcon : ServerIcon;
}

function formatHeaderSummary(
  targets: readonly CloudProjectTarget[],
  containerLabel: string,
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
  return display(targets[0]!);
}

const CloudHandsStripBody = memo(function CloudHandsStripBody({
  environmentId,
  projectId,
  onOpenProjectSettings,
}: {
  environmentId: EnvironmentId;
  projectId: ProjectId;
  onOpenProjectSettings?: (() => void) | undefined;
}) {
  const gt = useGT();
  const query = useEnvironmentQuery(
    cloudProjectEnvironment.resources({ environmentId, input: { projectId } }),
  );
  const targets = query.data ? selectCloudStripTargets(query.data.targets) : [];
  if (targets.length === 0) return null;

  const containerLabel = gt`Cloudflare`;
  const summary = formatHeaderSummary(targets, containerLabel);
  const displayName = (target: CloudProjectTarget) =>
    target.kind === "container" ? containerLabel : target.label;
  const kindLabel = (target: CloudProjectTarget) =>
    target.kind === "container"
      ? gt`Container`
      : target.kind === "agent"
        ? gt`Linked agent`
        : gt`Hand`;

  return (
    <div className="hidden shrink-0 items-center md:flex" data-cloud-hands-strip>
      <Popover>
        <PopoverTrigger
          render={
            <Button
              type="button"
              size="xs"
              variant="ghost-muted"
              aria-label={gt`Cloud machines: ${{ summary }}`}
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
                <T>Compute</T>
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
            <div className="space-y-0.5">
              {targets.map((target) => {
                const Icon = targetIcon(target);
                const online = target.status !== "offline";
                const key = `${target.kind}:${target.id}`;
                const sub = target.models.length ? target.models.join(", ") : kindLabel(target);
                return (
                  <div
                    key={key}
                    data-cloud-target={key}
                    className="flex items-center justify-between gap-2 rounded-sm px-1.5 py-1 text-xs"
                  >
                    <div className="flex min-w-0 items-center gap-2">
                      <Icon
                        aria-hidden
                        className={cn(
                          "size-3.5 shrink-0",
                          online ? "text-muted-foreground" : "text-muted-foreground/45",
                        )}
                      />
                      <div className="min-w-0">
                        <div
                          className={cn(
                            "truncate font-medium leading-tight",
                            online ? "text-foreground" : "text-muted-foreground",
                          )}
                        >
                          {displayName(target)}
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
                  </div>
                );
              })}
            </div>
          </div>
        </PopoverPopup>
      </Popover>
    </div>
  );
});

export const CloudHandsStrip = memo(function CloudHandsStrip({
  environmentId,
  projectId,
  onOpenProjectSettings,
}: {
  environmentId: EnvironmentId;
  projectId: ProjectId | null;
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
      onOpenProjectSettings={onOpenProjectSettings}
    />
  );
});
