import type { CloudProjectTarget, EnvironmentId, ProjectId } from "@t3tools/contracts";
import { T, useGT, Var } from "gt-react";
import { BotIcon, BoxIcon, LaptopIcon, ServerIcon } from "lucide-react";
import { memo } from "react";
import { cn } from "~/lib/utils";
import { cloudProjectEnvironment } from "../../state/cloudProject";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { selectCloudStripTargets } from "./cloudHandsUi.logic";

const MAX_VISIBLE_PILLS = 4;

function targetIcon(target: CloudProjectTarget) {
  if (target.kind === "container") return BoxIcon;
  if (target.kind === "agent") return BotIcon;
  const lower = target.id.toLowerCase();
  return lower.includes("mac") || lower.includes("com-") ? LaptopIcon : ServerIcon;
}

function targetPillText(target: CloudProjectTarget): string {
  if (target.kind === "container") return "cloudflare";
  if (target.kind === "agent") return `${target.label} · peer`;
  return target.label;
}

function TargetTooltip({
  target,
  hasSettingsAction,
}: {
  target: CloudProjectTarget;
  hasSettingsAction: boolean;
}) {
  const detail = [
    target.status,
    target.access,
    target.models.length ? target.models.join(", ") : target.capabilities.join(", "),
  ]
    .filter(Boolean)
    .join(" · ");
  return (
    <div className="space-y-0.5 text-xs">
      <div className="font-medium text-foreground">
        {target.kind === "machine" ? (
          <T>
            Hand: <Var>{target.label}</Var>
          </T>
        ) : target.kind === "agent" ? (
          <T>
            Linked agent: <Var>{target.label}</Var>
          </T>
        ) : (
          target.label
        )}
      </div>
      <div className="text-muted-foreground">{detail}</div>
      {hasSettingsAction ? (
        <div className="text-2xs text-muted-foreground/80">
          <T>Click to open cloud settings</T>
        </div>
      ) : null}
    </div>
  );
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

  const visible = targets.slice(0, MAX_VISIBLE_PILLS);
  const overflow = targets.slice(MAX_VISIBLE_PILLS);
  const hasSettings = Boolean(onOpenProjectSettings);

  return (
    <div
      className="hidden shrink-0 items-center gap-1.5 md:flex"
      aria-label={gt`Cloud compute targets`}
      data-cloud-hands-strip
    >
      {visible.map((target) => {
        const Icon = targetIcon(target);
        const online = target.status !== "offline";
        const key = `${target.kind}:${target.id}`;
        const pillClass = cn(
          "inline-flex h-6 items-center gap-1.5 rounded-full border px-2 text-2xs font-medium tracking-tight transition-colors",
          online
            ? "border-border/70 bg-background/70 text-foreground/85 hover:border-border hover:text-foreground"
            : "border-border/45 bg-transparent text-muted-foreground/65 hover:border-border/70 hover:text-muted-foreground",
          hasSettings &&
            "cursor-pointer focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
        );
        return (
          <SharedTooltipTrigger
            key={key}
            label={<TargetTooltip target={target} hasSettingsAction={hasSettings} />}
            render={
              hasSettings ? (
                <button
                  type="button"
                  onClick={onOpenProjectSettings}
                  className={pillClass}
                  data-cloud-target={key}
                />
              ) : (
                <span className={pillClass} data-cloud-target={key} />
              )
            }
          >
            <span
              aria-hidden
              className={cn(
                "size-1.5 shrink-0 rounded-full",
                online ? "bg-success" : "bg-muted-foreground/35",
              )}
            />
            <Icon aria-hidden className="size-3 shrink-0 text-muted-foreground" />
            <span className="max-w-28 truncate font-mono text-2xs">{targetPillText(target)}</span>
          </SharedTooltipTrigger>
        );
      })}
      {overflow.length > 0 ? (
        <SharedTooltipTrigger
          label={
            <div className="space-y-0.5 text-xs">
              {overflow.map((target) => (
                <div key={`${target.kind}:${target.id}`}>
                  {targetPillText(target)} ({target.status})
                </div>
              ))}
            </div>
          }
          render={
            hasSettings ? (
              <button
                type="button"
                onClick={onOpenProjectSettings}
                className="inline-flex h-6 cursor-pointer items-center rounded-full border border-border/60 px-2 font-mono text-2xs text-muted-foreground transition-colors hover:border-border hover:text-foreground focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
              />
            ) : (
              <span className="inline-flex h-6 items-center rounded-full border border-border/60 px-2 font-mono text-2xs text-muted-foreground" />
            )
          }
        >
          +{overflow.length}
        </SharedTooltipTrigger>
      ) : null}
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
  const { environments } = useEnvironments();
  if (!projectId) return null;
  const isCloudProjectHost = environments.some(
    (environment) =>
      environment.environmentId === environmentId &&
      environment.connection.phase === "connected" &&
      environment.serverConfig?.environment.capabilities.cloudProjectResources === true,
  );
  if (!isCloudProjectHost) return null;
  return (
    <CloudHandsStripBody
      environmentId={environmentId}
      projectId={projectId}
      onOpenProjectSettings={onOpenProjectSettings}
    />
  );
});
