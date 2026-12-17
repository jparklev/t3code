import {
  ProjectId,
  type CloudProjectArtifact,
  type EnvironmentId,
  type ThreadId,
} from "@t3tools/contracts";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import {
  HTML_RENDER_FULLSCREEN_PARAM,
  htmlRenderFileName,
  type HtmlRenderReference,
} from "@t3tools/shared/htmlRender";
import { T, useGT } from "gt-react";
import { BarChart3Icon, ExternalLinkIcon, RefreshCwIcon } from "lucide-react";
import { useState } from "react";

import { resolveAssetUrl } from "~/assets/assetUrls";
import { cn } from "~/lib/utils";
import { readLocalApi } from "~/localApi";
import { assetEnvironment } from "~/state/assets";
import { cloudProjectEnvironment } from "~/state/cloudProject";
import { useEnvironments } from "~/state/environments";
import { useEnvironmentQuery } from "~/state/query";
import { usePreparedConnection } from "~/state/session";
import { useAtomCommand } from "~/state/use-atom-command";
import { useAtomQueryRunner } from "~/state/use-atom-query-runner";
import { textDirection } from "~/textDirection";

import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { toastManager } from "../ui/toast";
import { HtmlRenderDialog } from "./HtmlRenderDialog";
import { ThreadDetailsControl } from "./ThreadDetailsControl";
import {
  THREAD_DETAILS_PANEL_ICON_CLASS,
  THREAD_DETAILS_PANEL_ROW_CONTENT_CLASS,
} from "./threadDetailsPanelStyles";
import { ThreadDetailsSection } from "./ThreadDetailsSection";

function ThreadArtifactsPanelBody(props: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
  readonly threadId: ThreadId;
}) {
  const gt = useGT();
  const query = useEnvironmentQuery(
    cloudProjectEnvironment.resources({
      environmentId: props.environmentId,
      input: { projectId: props.projectId },
    }),
  );
  const connection = usePreparedConnection(props.environmentId);
  const httpBaseUrl = connection._tag === "Some" ? connection.value.httpBaseUrl : null;
  const mintUrl = useAtomQueryRunner(assetEnvironment.createUrl, {
    reportFailure: false,
    refresh: true,
  });
  const runArtifactQuery = useAtomCommand(cloudProjectEnvironment.queryArtifact, {
    reportFailure: false,
  });
  const [opened, setOpened] = useState<{
    src: string;
    externalHref: string;
    htmlRender: HtmlRenderReference;
  } | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);

  const artifacts = query.data?.artifacts ?? [];
  if (artifacts.length === 0) return null;

  const signArtifact = async (artifact: CloudProjectArtifact) => {
    if (httpBaseUrl === null) return null;
    const attachmentId = `artifact:${props.projectId}:${artifact.artifactId}`;
    const result = await mintUrl({
      environmentId: props.environmentId,
      input: {
        resource: {
          _tag: "attachment",
          attachmentId,
          fileName: htmlRenderFileName(artifact.title),
          mimeType: "text/html",
          disposition: "inline",
        },
      },
    });
    if (result._tag === "Failure") return null;
    return resolveAssetUrl(httpBaseUrl, result.value.relativeUrl);
  };

  const openExternalHref = async (href: string) => {
    const localApi = readLocalApi();
    if (localApi) {
      await localApi.shell.openExternal(href).catch(() => {
        window.open(href, "_blank", "noopener,noreferrer");
      });
    } else {
      window.open(href, "_blank", "noopener,noreferrer");
    }
  };

  const openDialog = async (artifact: CloudProjectArtifact) => {
    if (busyId !== null) return;
    setBusyId(artifact.artifactId);
    const url = await signArtifact(artifact);
    setBusyId(null);
    if (url === null) {
      toastManager.add({
        type: "error",
        title: gt`Artifact unavailable`,
        description: gt`Reconnect to the environment and try again.`,
      });
      return;
    }
    const externalUrl = new URL(url, window.location.href);
    const fullscreenUrl = new URL(externalUrl.href);
    fullscreenUrl.searchParams.set(HTML_RENDER_FULLSCREEN_PARAM, "");
    setOpened({
      src: fullscreenUrl.href,
      externalHref: externalUrl.href,
      htmlRender: {
        attachmentId: `artifact:${props.projectId}:${artifact.artifactId}`,
        title: artifact.title,
        height: artifact.height,
        artifact: { projectId: props.projectId, artifactId: artifact.artifactId },
      },
    });
  };

  const openExternal = async (artifact: CloudProjectArtifact) => {
    if (busyId !== null) return;
    setBusyId(artifact.artifactId);
    const url = await signArtifact(artifact);
    setBusyId(null);
    if (url === null) {
      toastManager.add({
        type: "error",
        title: gt`Artifact unavailable`,
        description: gt`Reconnect to the environment and try again.`,
      });
      return;
    }
    await openExternalHref(new URL(url, window.location.href).href);
  };

  return (
    <>
      <ThreadDetailsSection
        headingId="thread-details-artifacts-heading"
        title={gt`Artifacts`}
        data-thread-artifacts-panel
        actions={
          <SharedTooltipTrigger
            render={
              <ThreadDetailsControl
                size="icon-xs"
                variant="ghost"
                part="icon"
                aria-label={gt`Refresh artifacts`}
                onClick={() => query.refresh()}
              >
                <RefreshCwIcon className="size-3.5" />
              </ThreadDetailsControl>
            }
            label={
              <>
                <T>Refresh artifacts</T>
              </>
            }
          />
        }
      >
        <ul className="m-0 max-h-[13.5rem] list-none overflow-y-auto p-0">
          {artifacts.map((artifact) => (
            <li
              key={artifact.artifactId}
              className={cn(
                "group flex items-center rounded-lg py-1",
                THREAD_DETAILS_PANEL_ROW_CONTENT_CLASS,
              )}
            >
              <button
                type="button"
                disabled={busyId !== null}
                onClick={() => void openDialog(artifact)}
                className="flex min-w-0 flex-1 cursor-pointer items-center gap-2 rounded-md py-0.5 text-left transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring/70"
              >
                <BarChart3Icon className={THREAD_DETAILS_PANEL_ICON_CLASS} aria-hidden />
                <div className="min-w-0 flex-1">
                  <span
                    className="block truncate text-sm font-medium text-foreground/80 group-hover:text-foreground"
                    dir={textDirection(artifact.title)}
                  >
                    {artifact.title}
                  </span>
                  <p className="truncate text-2xs text-muted-foreground">
                    {artifact.hasQueries ? <T>Live</T> : <T>Static</T>}
                  </p>
                </div>
              </button>
              <SharedTooltipTrigger
                render={
                  <ThreadDetailsControl
                    size="icon-xs"
                    variant="ghost"
                    part="icon"
                    aria-label={gt`Open ${{ title: artifact.title }} in browser`}
                    disabled={busyId !== null}
                    onClick={() => void openExternal(artifact)}
                  >
                    <ExternalLinkIcon className="size-3.5" />
                  </ThreadDetailsControl>
                }
                label={
                  <>
                    <T>Open in browser</T>
                  </>
                }
              />
            </li>
          ))}
        </ul>
      </ThreadDetailsSection>
      {opened !== null ? (
        <HtmlRenderDialog
          src={opened.src}
          htmlRender={opened.htmlRender}
          threadRef={{ environmentId: props.environmentId, threadId: props.threadId }}
          onQuery={
            opened.htmlRender.artifact
              ? async (name, params) => {
                  const result = await runArtifactQuery({
                    environmentId: props.environmentId,
                    input: {
                      projectId: ProjectId.make(opened.htmlRender.artifact!.projectId),
                      artifactId: opened.htmlRender.artifact!.artifactId,
                      name,
                      params,
                    },
                  });
                  if (result._tag === "Failure") {
                    const failure = squashAtomCommandFailure(result);
                    throw failure instanceof Error ? failure : new Error("Artifact query failed.");
                  }
                  return result.value.data;
                }
              : undefined
          }
          onOpenExternal={() => void openExternalHref(opened.externalHref)}
          onClose={() => setOpened(null)}
        />
      ) : null}
    </>
  );
}

export function ThreadArtifactsPanel(props: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
  readonly threadId: ThreadId;
}) {
  const { presentationById } = useEnvironments();
  const hasCloudResources =
    presentationById.get(props.environmentId)?.serverConfig?.environment.capabilities
      .cloudProjectResources === true;
  if (!hasCloudResources) return null;
  return <ThreadArtifactsPanelBody {...props} />;
}
