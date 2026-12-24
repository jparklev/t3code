import { useAtomValue } from "@effect/atom-react";
import { ProjectId, type EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { CloudProjectArtifact } from "@t3tools/contracts/cloudProject";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import {
  HTML_RENDER_FULLSCREEN_PARAM,
  htmlRenderFileName,
  type HtmlRenderReference,
} from "@t3tools/shared/htmlRender";
import { T, useGT } from "gt-react";
import { BarChart3Icon, ExternalLinkIcon, RefreshCwIcon } from "lucide-react";
import { type MouseEvent, useState } from "react";

import { resolveAssetUrl } from "~/assets/assetUrls";
import { readLocalApi } from "~/localApi";
import { assetEnvironment } from "~/state/assets";
import { cloudProjectEnvironment } from "~/state/cloudProject";
import { useEnvironments } from "~/state/environments";
import { useEnvironmentQuery } from "~/state/query";
import { usePreparedConnection } from "~/state/session";
import { environmentThreadShells } from "~/state/threads";
import { useAtomCommand } from "~/state/use-atom-command";
import { useAtomQueryRunner } from "~/state/use-atom-query-runner";
import { textDirection } from "~/textDirection";

import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { toastManager } from "../ui/toast";
import { scopeCloudArtifacts } from "./cloudHandsUi.logic";
import { HtmlRenderDialog } from "./HtmlRenderDialog";
import { ThreadDetailsControl } from "./ThreadDetailsControl";
import { THREAD_DETAILS_PANEL_ICON_CLASS } from "./threadDetailsPanelStyles";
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
  const [scopeOverride, setScopeOverride] = useState<{ threadId: ThreadId; all: boolean } | null>(
    null,
  );
  const threadShells = useAtomValue(environmentThreadShells.threadShellsAtom);
  const currentThread = threadShells.find(
    (t) => t.environmentId === props.environmentId && t.id === props.threadId,
  );
  const groupId = currentThread?.group?.id;
  const groupThreadIds = groupId
    ? new Set(
        threadShells
          .filter((t) => t.environmentId === props.environmentId && t.group?.id === groupId)
          .map((t) => t.id),
      )
    : null;

  const artifacts = query.data?.artifacts ?? [];
  if (artifacts.length === 0) return null;

  const { scope, scoped, otherCount } = scopeCloudArtifacts(
    artifacts,
    props.threadId,
    groupThreadIds,
  );
  const showAll =
    otherCount > 0 && scopeOverride?.threadId === props.threadId ? scopeOverride.all : false;
  const visibleArtifacts = showAll ? artifacts : scoped;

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

  const handleRowClick = (artifact: CloudProjectArtifact, event: MouseEvent<HTMLElement>) => {
    if (event.button > 1) return;
    if (event.metaKey || event.ctrlKey || event.button === 1) {
      event.preventDefault();
      void openExternal(artifact);
      return;
    }
    void openDialog(artifact);
  };

  return (
    <>
      <ThreadDetailsSection
        headingId="thread-details-artifacts-heading"
        title={gt`Artifacts`}
        data-thread-artifacts-panel
        actions={
          <>
            {otherCount > 0 ? (
              <button
                type="button"
                className="cursor-pointer rounded-md px-1.5 py-0.5 text-2xs font-medium text-muted-foreground outline-none transition-colors hover:bg-accent/70 hover:text-foreground focus-visible:ring-1 focus-visible:ring-inset focus-visible:ring-ring"
                onClick={() => setScopeOverride({ threadId: props.threadId, all: !showAll })}
              >
                {showAll
                  ? scope === "group"
                    ? gt`Group (${scoped.length})`
                    : gt`Thread (${scoped.length})`
                  : gt`All (${artifacts.length})`}
              </button>
            ) : null}
            <SharedTooltipTrigger
              render={
                <ThreadDetailsControl
                  size="icon-xs"
                  variant="ghost"
                  part="icon"
                  aria-label={gt`Refresh artifacts`}
                  onClick={() => query.refresh()}
                >
                  <RefreshCwIcon className="size-3" />
                </ThreadDetailsControl>
              }
              label={
                <>
                  <T>Refresh artifacts</T>
                </>
              }
            />
          </>
        }
      >
        {visibleArtifacts.length === 0 ? (
          <p className="m-0 px-2.5 py-1.5 text-xs text-muted-foreground">
            {scope === "group" ? <T>None in this group</T> : <T>None in this thread</T>}
          </p>
        ) : (
          <ul className="m-0 max-h-[11rem] list-none overflow-y-auto p-0">
            {visibleArtifacts.map((artifact) => (
              <li key={artifact.artifactId} className="group relative flex items-center rounded-lg">
                <ThreadDetailsControl
                  size="sm"
                  variant="ghost"
                  part="row"
                  disabled={busyId !== null}
                  title={artifact.title}
                  onClick={(event) => handleRowClick(artifact, event)}
                  onAuxClick={(event) => handleRowClick(artifact, event)}
                >
                  <BarChart3Icon className={THREAD_DETAILS_PANEL_ICON_CLASS} aria-hidden />
                  <span
                    className={
                      artifact.hasQueries
                        ? "min-w-0 flex-1 truncate"
                        : "min-w-0 flex-1 truncate pe-6"
                    }
                    dir={textDirection(artifact.title)}
                  >
                    {artifact.title}
                  </span>
                  {artifact.hasQueries ? (
                    <span className="shrink-0 text-2xs font-normal text-muted-foreground transition-opacity group-hover:opacity-0 group-focus-within:opacity-0">
                      <T>Live</T>
                    </span>
                  ) : null}
                </ThreadDetailsControl>
                <div className="pointer-events-none absolute right-1 top-1/2 -translate-y-1/2 opacity-0 transition-opacity group-hover:pointer-events-auto group-hover:opacity-100 group-focus-within:pointer-events-auto group-focus-within:opacity-100 pointer-coarse:pointer-events-auto pointer-coarse:opacity-100 [@media(hover:none)]:pointer-events-auto [@media(hover:none)]:opacity-100">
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
                </div>
              </li>
            ))}
          </ul>
        )}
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
