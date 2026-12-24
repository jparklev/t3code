import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import { settlePromise, squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { AuthFilesystemWriteScope, AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import {
  CLOUD_PROJECT_TIMEOUT,
  type CloudProjectChange,
  type CloudProjectConnector,
  type CloudProjectResources,
  type CloudProjectTarget,
} from "@t3tools/contracts/cloudProject";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { parseThreadLinkHref } from "@t3tools/shared/threadLinks";
import { msg, part, plural, T, useGT, useMessages, type Msg } from "gt-react";
import { useState } from "react";

import { useClientSettings } from "../../hooks/useSettings";
import { ensureLocalApi } from "../../localApi";
import type { SidebarProjectGroupMember } from "../../sidebarProjectGrouping";
import { cloudProjectEnvironment } from "../../state/cloudProject";
import { useVisibleThreadShells } from "../../state/entities";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { useEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatDateTimeTimestamp } from "../../timestampFormat";
import { accessConfig } from "../auth/ConnectAgentSurface";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import {
  Combobox,
  ComboboxEmpty,
  ComboboxInput,
  ComboboxItem,
  ComboboxList,
  ComboboxPopup,
} from "../ui/combobox";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";
import { toastManager } from "../ui/toast";
import { IntervalSecondsField } from "./IntervalSecondsField";
import { SettingsRow, SettingsSection } from "./settingsLayout";

const KIND_LABELS: Record<CloudProjectConnector["kind"], string | Msg> = {
  remote: msg("Remote MCP server"),
  "linked-mcp": msg("Local data or MCP server"),
  "linked-t3": msg("T3 Code tools"),
};
const TARGET_KINDS: Record<CloudProjectTarget["kind"], string | Msg> = {
  workspace: msg("Durable Object"),
  container: msg("Container"),
  machine: msg({ context: "a computer that runs native commands" })`Hand`,
  agent: msg("T3 agent"),
};
const CAPABILITIES: Record<CloudProjectTarget["capabilities"][number], string | Msg> = {
  files: msg("edits files, virtual shell and Git"),
  commands: msg("runs native commands"),
  tasks: msg("takes tasks"),
  "project-files": msg("receives project files"),
  threads: msg("can share threads"),
};
const STATUSES: Record<
  CloudProjectTarget["status"],
  { label: string | Msg; variant: "success" | "warning" | "outline" }
> = {
  online: { label: msg("Online"), variant: "success" },
  busy: { label: msg({ context: "machine status" })`Busy`, variant: "warning" },
  offline: { label: msg("Offline"), variant: "outline" },
};
const PRIVATE_COPY = msg("Private copy");
const TIMEOUT_STEP_SECONDS = 30;
const PICKER_LIMIT = 50;

const refKey = ({ environmentId, threadId }: ScopedThreadRef) =>
  JSON.stringify([environmentId, threadId]);

/** Threads, data and machines a Cloudflare project may use. Absent on every other server. */
export function ProjectCloudSettings({
  members,
}: {
  members: ReadonlyArray<SidebarProjectGroupMember>;
}) {
  const { environments } = useEnvironments();
  return members
    .filter((member) =>
      environments.some(
        (environment) =>
          environment.environmentId === member.environmentId &&
          environment.connection.phase === "connected" &&
          environment.serverConfig?.environment.capabilities.cloudProjectResources === true,
      ),
    )
    .map((member) => <CloudProject key={member.physicalProjectKey} member={member} />);
}

function CloudProject({ member }: { member: SidebarProjectGroupMember }) {
  const gt = useGT();
  const m = useMessages();
  const { environmentId, id: projectId } = member;
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const query = useEnvironmentQuery(
    cloudProjectEnvironment.resources({ environmentId, input: { projectId } }),
  );
  const update = useAtomCommand(cloudProjectEnvironment.update, { reportFailure: false });
  const [saving, setSaving] = useState(false);
  // The command's answer stands in until the refreshed query lands, so a switch never flips back.
  const [answer, setAnswer] = useState<{ value: CloudProjectResources; after: number } | null>(
    null,
  );
  const resources =
    answer !== null && answer.after === query.dataUpdatedAt ? answer.value : query.data;

  const change = async (next: CloudProjectChange) => {
    setSaving(true);
    const after = query.dataUpdatedAt;
    const result = await update({ environmentId, input: { projectId, change: next } });
    setSaving(false);
    if (result._tag === "Success") {
      setAnswer({ value: result.value, after });
      return true;
    }
    const error = squashAtomCommandFailure(result);
    toastManager.add({
      type: "error",
      title: gt`Could not update this project`,
      ...(error instanceof Error ? { description: errorDisplayMessage(error, m) } : {}),
    });
    return false;
  };

  if (resources === null) {
    return (
      <SettingsSection id="project-cloud" title={gt`Cloud project`}>
        <SettingsRow
          title={query.error ? gt`Could not load this project` : gt`Loading…`}
          description={query.error}
          control={
            query.error ? (
              <Button size="xs" variant="outline" onClick={query.refresh}>
                <T>Retry</T>
              </Button>
            ) : undefined
          }
        />
      </SettingsSection>
    );
  }

  const { execution, targets, connectors, threadShares } = resources;
  const disabled = saving || !canOperate;
  const environmentLabel = (id: string) =>
    id === environmentId
      ? (member.environmentLabel ?? id)
      : (targets.find((target) => target.kind === "agent" && target.id === id)?.label ??
        gt`Offline machine`);
  const runners = new Map(
    targets
      .filter(({ capabilities }) => capabilities.includes("commands"))
      .map((target) => [target.id, target]),
  );
  const choices = [
    ...new Set([
      "auto",
      ...[...runners.values()].filter(({ status }) => status !== "offline").map(({ id }) => id),
      execution.target,
    ]),
  ];
  const choiceLabel = (id: string) => {
    if (id === "auto") return gt`Automatic`;
    const target = runners.get(id);
    const label = target?.label ?? id;
    return target === undefined || target.status === "offline"
      ? gt`${{ machine: label }} (offline)`
      : label;
  };

  return (
    <SettingsSection
      id="project-cloud"
      title={gt`Cloud project`}
      description={gt`What agents in this project can read, and where their native commands run.`}
    >
      {!canOperate ? (
        <p className="px-3 py-2 text-xs text-muted-foreground sm:px-4">
          <T>This connection cannot change this project.</T>
        </p>
      ) : null}
      <SettingsRow
        title={gt`Run native commands on`}
        description={gt`Automatic uses a connected machine, then Cloudflare.`}
        control={
          <Select
            value={execution.target}
            disabled={disabled}
            onValueChange={(target) => {
              if (target !== null && target !== execution.target)
                void change({ ...execution, type: "set-execution", target });
            }}
          >
            <SelectTrigger size="sm" aria-label={gt`Run native commands on`}>
              <SelectValue>{choiceLabel(execution.target)}</SelectValue>
            </SelectTrigger>
            <SelectPopup align="end" alignItemWithTrigger={false}>
              {choices.map((id) => (
                <SelectItem key={id} hideIndicator value={id}>
                  {choiceLabel(id)}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        }
      />
      <SettingsRow
        title={gt`Time limit`}
        description={gt`Seconds a native command may run unless the agent asks for another limit.`}
        control={
          // Keeps a half-typed number from being sent while another change is saving.
          <fieldset disabled={disabled}>
            <IntervalSecondsField
              labels={{
                decrease: gt`Decrease time limit`,
                input: gt`Time limit in seconds`,
                increase: gt`Increase time limit`,
              }}
              value={execution.timeoutSeconds}
              min={CLOUD_PROJECT_TIMEOUT.min}
              max={CLOUD_PROJECT_TIMEOUT.max}
              step={TIMEOUT_STEP_SECONDS}
              onCommit={(timeoutSeconds, { onFailed }) =>
                void change({ ...execution, type: "set-execution", timeoutSeconds }).then(
                  (saved) => {
                    if (!saved) onFailed();
                  },
                )
              }
            />
          </fieldset>
        }
      />
      <SettingsRow
        title={gt`Compute and agents`}
        description={gt`Where this project can send work. Linking a T3 agent does not let the project run commands on its computer.`}
        control={
          <Button size="xs" variant="ghost" disabled={query.isPending} onClick={query.refresh}>
            <T>Refresh</T>
          </Button>
        }
      >
        <ul className="space-y-1 py-2">
          {targets.map((target) => (
            <TargetRow key={JSON.stringify([target.kind, target.id])} target={target} />
          ))}
        </ul>
      </SettingsRow>
      <SettingsRow
        title={gt`Shared threads`}
        description={gt`Agents here can read these threads but cannot write to them.`}
        control={
          <ThreadSharePicker
            member={member}
            resources={resources}
            disabled={disabled}
            onShare={(ref, title) => void change({ type: "share-thread", ...ref, title })}
          />
        }
      >
        {threadShares.length > 0 ? (
          <ul className="space-y-1 py-2">
            {threadShares.map((share) => (
              <li key={refKey(share)} className="flex min-h-7 items-center gap-3 text-xs">
                <span className="min-w-0 flex-1 truncate" dir="auto">
                  {share.title}
                </span>
                <span className="max-w-40 shrink-0 truncate text-muted-foreground">
                  {environmentLabel(share.environmentId)}
                </span>
                {share.managed ? (
                  <Badge size="sm" variant="outline">
                    <T>Set at deploy</T>
                  </Badge>
                ) : (
                  <Button
                    size="xs"
                    variant="ghost"
                    disabled={disabled}
                    aria-label={gt`Stop sharing ${{ title: share.title }}`}
                    onClick={() =>
                      void change({
                        type: "unshare-thread",
                        environmentId: share.environmentId,
                        threadId: share.threadId,
                      })
                    }
                  >
                    {gt({ context: "verb, stops sharing a thread" })`Remove`}
                  </Button>
                )}
              </li>
            ))}
          </ul>
        ) : null}
      </SettingsRow>
      {connectors.length === 0 ? (
        <SettingsRow
          title={gt`MCP servers and data`}
          description={gt`None are configured for this project. Add them to the deployment's connector secret.`}
        />
      ) : (
        connectors.map((connector) => (
          <ConnectorRow
            key={connector.name}
            connector={connector}
            source={
              connector.environmentId === undefined
                ? null
                : environmentLabel(connector.environmentId)
            }
            disabled={disabled}
            onToggle={(tools, enabled) =>
              void change({ type: "set-tools", connector: connector.name, tools, enabled })
            }
          />
        ))
      )}
      <FileHistory member={member} />
    </SettingsSection>
  );
}

function TargetRow({ target }: { target: CloudProjectTarget }) {
  const m = useMessages();
  const { kind, label, access, capabilities, models } = target;
  const status = STATUSES[target.status];
  return (
    <li className="flex min-h-7 items-center gap-3 text-xs">
      <span className="flex min-w-0 flex-1 flex-col">
        <span className="truncate" dir="auto">
          {label}
        </span>
        <span className="text-muted-foreground">
          {[
            m(TARGET_KINDS[kind]),
            ...capabilities.map((capability) => m(CAPABILITIES[capability])),
            ...models,
          ].join(" · ")}
        </span>
      </span>
      <span className="shrink-0 text-muted-foreground">
        {m(access === "isolated" ? PRIVATE_COPY : accessConfig[access].label)}
      </span>
      <Badge size="sm" variant={status.variant}>
        {m(status.label)}
      </Badge>
    </li>
  );
}

function ConnectorRow({
  connector,
  source,
  disabled,
  onToggle,
}: {
  connector: CloudProjectConnector;
  source: string | null;
  disabled: boolean;
  onToggle: (tools: ReadonlyArray<string>, enabled: boolean) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const { name, kind, tools } = connector;
  const on = tools.filter((tool) => tool.enabled).length;
  const mixed = on > 0 && on < tools.length;
  return (
    <SettingsRow
      title={name}
      description={source === null ? m(KIND_LABELS[kind]) : `${m(KIND_LABELS[kind])} · ${source}`}
      control={
        <Switch
          checked={on > 0}
          mixed={mixed}
          disabled={disabled}
          aria-label={gt`Allow ${{ server: name }}`}
          onCheckedChange={() =>
            onToggle(
              tools.map((tool) => tool.name),
              on < tools.length,
            )
          }
        />
      }
    >
      <ul className="space-y-1 py-2">
        {tools.map((tool) => (
          <li key={tool.name} className="flex min-h-7 items-center justify-between gap-3">
            <code className="min-w-0 truncate text-xs text-muted-foreground">{tool.name}</code>
            <Switch
              size="sm"
              checked={tool.enabled}
              disabled={disabled}
              aria-label={gt`Allow ${{ tool: tool.name }} from ${{ server: name }}`}
              onCheckedChange={(enabled) => onToggle([tool.name], enabled)}
            />
          </li>
        ))}
      </ul>
    </SettingsRow>
  );
}

function ThreadSharePicker({
  member,
  resources,
  disabled,
  onShare,
}: {
  member: SidebarProjectGroupMember;
  resources: CloudProjectResources;
  disabled: boolean;
  onShare: (ref: ScopedThreadRef, title: string) => void;
}) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  const [text, setText] = useState("");
  // Thread rows change while agents stream, so they are read only while the list is open.
  const shells = useVisibleThreadShells(open);
  const labels = new Map<string, string>(
    resources.targets
      .filter((target) => target.kind === "agent")
      .map((target) => [target.id, target.label]),
  );
  labels.set(member.environmentId, member.environmentLabel ?? member.environmentId);
  const shared = new Set(resources.threadShares.map(refKey));
  const choices = new Map<string, { ref: ScopedThreadRef; title: string }>();
  const query = text.trim().toLowerCase();
  for (const { environmentId, id: threadId, projectId, title, archivedAt, lineage } of shells) {
    const ref = { environmentId, threadId };
    if (
      labels.has(environmentId) &&
      archivedAt === null &&
      lineage.relationshipToParent !== "subagent" &&
      (environmentId !== member.environmentId || projectId !== member.id) &&
      !shared.has(refKey(ref)) &&
      title.toLowerCase().includes(query)
    )
      choices.set(refKey(ref), { ref, title });
    if (choices.size >= PICKER_LIMIT) break;
  }
  // A machine this app is not connected to has no rows here, so its threads are shared by link.
  const link = parseThreadLinkHref(text.trim());
  if (link !== null) {
    const ref = {
      environmentId: link.environmentId ?? member.environmentId,
      threadId: link.threadId,
    };
    const label = labels.get(ref.environmentId);
    const title = shells.find(
      (shell) => shell.environmentId === ref.environmentId && shell.id === ref.threadId,
    )?.title;
    if (label !== undefined && !shared.has(refKey(ref)))
      choices.set(refKey(ref), { ref, title: title ?? gt`Thread on ${{ machine: label }}` });
  }
  return (
    <div className="w-full sm:w-64">
      <Combobox
        items={[...choices.keys()]}
        filter={null}
        value={null}
        open={open}
        inputValue={text}
        disabled={disabled}
        autoHighlight
        itemToStringLabel={(key: string) => choices.get(key)?.title ?? ""}
        onOpenChange={setOpen}
        onInputValueChange={setText}
        onValueChange={(key: string | null) => {
          const choice = key === null ? undefined : choices.get(key);
          if (choice === undefined) return;
          setText("");
          onShare(choice.ref, choice.title);
        }}
      >
        <ComboboxInput
          size="sm"
          aria-label={gt`Share a thread`}
          placeholder={gt`Search or paste a thread link`}
        />
        <ComboboxPopup>
          <ComboboxEmpty>
            <T>No other threads found.</T>
          </ComboboxEmpty>
          <ComboboxList scrollAreaClassName="max-h-64">
            {(key: string) => {
              const choice = choices.get(key);
              return choice === undefined ? null : (
                <ComboboxItem key={key} value={key}>
                  <span className="flex min-w-0 flex-col">
                    <span className="truncate" dir="auto">
                      {choice.title}
                    </span>
                    <span className="truncate text-xs text-muted-foreground">
                      {labels.get(choice.ref.environmentId)}
                    </span>
                  </span>
                </ComboboxItem>
              );
            }}
          </ComboboxList>
        </ComboboxPopup>
      </Combobox>
    </div>
  );
}

/** Opening this takes a checkpoint of the files, so it waits for a click. */
function FileHistory({ member }: { member: SidebarProjectGroupMember }) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  return (
    <SettingsRow
      title={gt`File history`}
      description={gt`Checkpoints of this project's files. Git, threads and notes are not part of them.`}
      control={
        <Button
          size="sm"
          variant="outline"
          aria-expanded={open}
          onClick={() => setOpen((current) => !current)}
        >
          {open ? <T>Hide history</T> : <T>Show history</T>}
        </Button>
      }
    >
      {open ? <Revisions member={member} /> : null}
    </SettingsRow>
  );
}

function Revisions({ member }: { member: SidebarProjectGroupMember }) {
  const gt = useGT();
  const m = useMessages();
  const { environmentId, id: projectId } = member;
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const canRestore = useEnvironmentScope(environmentId, AuthFilesystemWriteScope);
  const query = useEnvironmentQuery(
    cloudProjectEnvironment.revisions({ environmentId, input: { projectId } }),
  );
  const restore = useAtomCommand(cloudProjectEnvironment.restore, { reportFailure: false });
  const [restoring, setRestoring] = useState(false);
  const busy = useVisibleThreadShells().some(
    (thread) =>
      thread.environmentId === environmentId &&
      thread.projectId === projectId &&
      thread.latestRun?.status === "running",
  );
  if (query.data === null) {
    return (
      <div className="flex items-center gap-3 py-2 text-xs text-muted-foreground">
        <p role={query.error ? "alert" : "status"}>{query.error ?? gt`Loading…`}</p>
        {query.error ? (
          <Button size="xs" variant="outline" onClick={query.refresh}>
            <T>Retry</T>
          </Button>
        ) : null}
      </div>
    );
  }
  const { current, revisions } = query.data;

  const restoreTo = async (revision: string, time: string) => {
    const confirmed = await settlePromise(() =>
      ensureLocalApi().dialogs.confirm(
        gt`Restore this project's files to ${{ time }}? Files added since then are removed. The current files stay in the history, so you can undo this.`,
        { variant: "destructive" },
      ),
    );
    if (confirmed._tag === "Failure" || !confirmed.value) return;
    setRestoring(true);
    // `current` is what the user saw when they chose, so files changed since then stop the restore.
    const result = await restore({
      environmentId,
      input: { projectId, revision, expected: current },
    });
    setRestoring(false);
    if (result._tag === "Success") {
      toastManager.add({ type: "success", title: gt`Project files restored` });
      return;
    }
    const error = squashAtomCommandFailure(result);
    toastManager.add({
      type: "error",
      title: gt`Could not restore the files`,
      ...(error instanceof Error ? { description: errorDisplayMessage(error, m) } : {}),
    });
  };

  return (
    <div className="space-y-1 py-2">
      <div className="flex min-h-7 items-center justify-between gap-3 text-xs text-muted-foreground">
        <p role="status">
          {busy
            ? gt`Wait for this project's turns to finish before restoring.`
            : gt`${plural({ count: revisions.length }, { one: part`${{ count: revisions.length }} checkpoint`, other: part`${{ count: revisions.length }} checkpoints` })}`}
        </p>
        <Button size="xs" variant="ghost" disabled={query.isPending} onClick={query.refresh}>
          <T>Refresh</T>
        </Button>
      </div>
      <ul className="max-h-64 space-y-1 overflow-y-auto">
        {revisions.map(({ revision, recordedAt }) => {
          const time = formatDateTimeTimestamp(new Date(recordedAt).toISOString(), timestampFormat);
          return (
            <li key={revision} className="flex min-h-7 items-center gap-3 text-xs">
              <span className="min-w-0 flex-1 truncate tabular-nums">{time}</span>
              <code className="shrink-0 text-muted-foreground">{revision.slice(0, 8)}</code>
              {revision === current ? (
                <Badge size="sm" variant="success">
                  {gt({ context: "the file version in use now" })`Current`}
                </Badge>
              ) : (
                <Button
                  size="xs"
                  variant="ghost"
                  disabled={busy || restoring || query.isPending || !canRestore}
                  aria-label={gt`Restore files from ${{ time }}`}
                  onClick={() => void restoreTo(revision, time)}
                >
                  {gt({ context: "verb, restores files" })`Restore`}
                </Button>
              )}
            </li>
          );
        })}
      </ul>
      {query.error ? (
        <p role="alert" className="text-xs text-warning-foreground">
          {query.error}
        </p>
      ) : null}
    </div>
  );
}
