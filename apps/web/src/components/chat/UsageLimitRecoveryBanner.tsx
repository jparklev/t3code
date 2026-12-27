import { mSource, useMessages, T, msg, useGT } from "gt-react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import type { MessageResolver } from "~/i18n/messages";
import type { EnvironmentId, RunId } from "@t3tools/contracts/baseSchemas";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { useAtomValue } from "@effect/atom-react";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import type {
  OrchestrationV2LimitRecovery,
  OrchestrationV2LimitRecoveryUpdate,
} from "@t3tools/contracts/orchestrationV2";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { deadlineStore } from "@t3tools/client-runtime/clock";
import {
  INITIAL_TEMPO_REGISTRATION_STATE,
  tempoLimitCopy,
  tempoRegistrationAction,
  tempoAllowance,
  type TempoRegistrationState,
} from "@t3tools/client-runtime/turn-spend";
import { limitRecoveryOwnsSnooze } from "@t3tools/client-runtime/state/thread-execution";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
  OPENROUTER_CREDITS_CODE,
  OPENROUTER_CREDITS_URL,
} from "@t3tools/shared/usageLimits";
import { CoinsIcon, ExternalLinkIcon, GaugeIcon } from "lucide-react";
import { type ReactNode, useState } from "react";
import { useDeadlinePassed } from "../../hooks/useDeadline";
import { ensureLocalApi } from "../../localApi";
import { OpenAI } from "../Icons";
import { ChatGptUsageButton } from "../settings/ChatGptUsageButton";
import { Button, InlineButton } from "../ui/button";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { toastManager } from "../ui/toast";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { ComposerBanner } from "./ComposerBanner";
import { copyAdminRequest } from "./ThreadErrorBanner";

export function tempoLimitBanner(
  reset: number | null,
  forecast: string | null,
  format: TimestampFormat,
  onSwitch: () => void,
  onManage: (() => void) | null,
  resolve: MessageResolver,
): ComposerBannerStackItem {
  if (reset === null && forecast !== null) {
    return {
      id: "tempo-deposits",
      group: "environment",
      variant: "info",
      icon: <CoinsIcon />,
      title: forecast,
    };
  }
  const time =
    reset === null
      ? null
      : formatUpcomingTimestamp(
          new Date(reset).toISOString(),
          format,
          undefined,
          undefined,
          resolve,
        );
  return {
    id: "tempo-deposits",
    group: "environment",
    variant: "warning",
    icon: <CoinsIcon />,
    title: resolve(tempoLimitCopy.depositsTitle),
    actions: (
      <>
        {onManage && (
          <Button size="xs" variant="ghost" onClick={onManage}>
            {resolve(tempoLimitCopy.manage)}
          </Button>
        )}
        <Button size="xs" variant="ghost" onClick={onSwitch}>
          {resolve(tempoLimitCopy.switchModel)}
        </Button>
      </>
    ),
    children: (
      <ComposerBanner.Body>
        {time
          ? `${resolve(tempoLimitCopy.resets(time))} · ${resolve(tempoLimitCopy.explanation)}`
          : resolve(tempoLimitCopy.explanation)}
      </ComposerBanner.Body>
    ),
  };
}

export function TempoRegistration({
  environmentId,
  instanceId,
  onRetry,
}: {
  environmentId: EnvironmentId;
  instanceId: ProviderInstanceId;
  onRetry: (() => Promise<void>) | null;
}) {
  const m = useMessages();
  const allowed = useAtomValue(serverEnvironment.registerTempo.permissionAtom(environmentId));
  const provider = useAtomValue(serverEnvironment.providersValueAtom(environmentId))?.find(
    (p) => p.instanceId === instanceId,
  );
  const register = useAtomCommand(serverEnvironment.registerTempo, {
    reportFailure: false,
    reportDefect: false,
  });
  const [state, setState] = useState<TempoRegistrationState>(INITIAL_TEMPO_REGISTRATION_STATE);
  const action = tempoRegistrationAction(
    allowed,
    state,
    setState,
    () => register({ environmentId, input: { instanceId } }),
    onRetry,
    tempoAllowance(provider)?.registered === true,
    m,
  );
  return (
    <ComposerBanner.Body>
      <div className="flex flex-wrap items-center gap-2">
        <span className="min-w-40 flex-1">{action.detail}</span>
        {action.visible && (
          <Button size="xs" disabled={action.pending} onClick={() => void action.pay()}>
            {action.label}
          </Button>
        )}
      </div>
    </ComposerBanner.Body>
  );
}

type RecoveryProps = {
  runId: RunId;
  registration?: ReactNode;
  errorCode: string | null;
  tempoDetail?: string | null;
  onManageTempo?: (() => void) | null;
  onSwitchModel?: (() => void) | null;
  resetAt: string | null;
  isRetry: boolean;
  stoppedAt: string;
  settled: boolean;
  requestPending: boolean;
  snoozedUntil: string | null;
  recovery: OrchestrationV2LimitRecovery | null;
  timestampFormat: TimestampFormat;
  resetPassed?: boolean;
  displayPassed?: boolean;
  onChange: (recovery: OrchestrationV2LimitRecoveryUpdate) => Promise<void>;
};

function parseEpochMs(isoDate: string | null): number | null {
  if (isoDate === null) return null;
  const parsed = Date.parse(isoDate);
  return Number.isFinite(parsed) ? parsed : null;
}

function limitRecoveryScheduleState(
  props: Pick<
    RecoveryProps,
    "runId" | "resetAt" | "stoppedAt" | "settled" | "requestPending" | "recovery" | "snoozedUntil"
  >,
) {
  // The server refuses recovery changes while a request is pending.
  const canSchedule =
    !props.settled &&
    !props.requestPending &&
    props.resetAt !== null &&
    Date.parse(props.resetAt) > Date.parse(props.stoppedAt);
  const resumes =
    canSchedule &&
    props.recovery?.runId === props.runId &&
    props.recovery.resetAt === props.resetAt &&
    props.recovery.autoResume;
  const displayAt =
    resumes &&
    props.resetAt &&
    props.snoozedUntil &&
    Date.parse(props.snoozedUntil) > Date.parse(props.resetAt)
      ? props.snoozedUntil
      : props.resetAt;
  return { canSchedule, resumes, displayAt };
}

export function useUsageLimitRecoveryBannerItem(
  props: RecoveryProps | null,
  providedResolve?: MessageResolver,
): ComposerBannerStackItem | null {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  const displayAt = props === null ? null : limitRecoveryScheduleState(props).displayAt;
  const resetPassed = useDeadlinePassed(props === null ? null : parseEpochMs(props.resetAt));
  const displayPassed = useDeadlinePassed(parseEpochMs(displayAt));
  if (props === null) return null;
  return usageLimitRecoveryBannerItem({ ...props, resetPassed, displayPassed }, resolve);
}

function usageLimitRecoveryBannerItem(
  props: RecoveryProps,
  resolve: MessageResolver = mSource,
): ComposerBannerStackItem {
  const { runId, errorCode, resetAt, timestampFormat } = props;
  const { canSchedule, resumes, displayAt } = limitRecoveryScheduleState(props);
  const resetAtMs = parseEpochMs(resetAt);
  const displayAtMs = parseEpochMs(displayAt);
  const resetPassed = props.resetPassed ?? (resetAtMs !== null && resetAtMs <= Date.now());
  const displayPassed = props.displayPassed ?? (displayAtMs !== null && displayAtMs <= Date.now());
  const workspaceLimit = errorCode === CHATGPT_WORKSPACE_USAGE_LIMIT_CODE;
  const chatGptLimit = workspaceLimit || errorCode === CHATGPT_USAGE_LIMIT_CODE;
  const recoveryActions = canSchedule ? (
    <RecoveryActions key={`${runId}:${resetAt}`} {...props} />
  ) : null;
  const resumesUpcoming = resumes && !displayPassed;
  const shownAt = resumesUpcoming ? displayAt : resetAt;
  const formattedTime = shownAt
    ? formatUpcomingTimestamp(shownAt, timestampFormat, undefined, undefined, resolve)
    : null;
  const resetDescription =
    props.isRetry && displayPassed
      ? resolve(msg("Waiting to retry"))
      : formattedTime !== null
        ? resumesUpcoming
          ? resolve(msg`Resumes ${{ time: formattedTime }}`)
          : resetPassed
            ? resolve(msg`Reset ${{ time: formattedTime }}`)
            : resolve(msg`Resets ${{ time: formattedTime }}`)
        : resolve(msg("Reset time unavailable; retry manually"));
  if (props.registration) {
    return {
      id: `usage-limit-recovery:${runId}`,
      variant: "warning",
      group: "environment",
      icon: <CoinsIcon />,
      title: resolve(tempoLimitCopy.registration),
      children: props.registration,
    };
  }
  if (errorCode === OPENROUTER_CREDITS_CODE) {
    return {
      id: `usage-limit-recovery:${runId}`,
      variant: "warning",
      group: "environment",
      icon: <CoinsIcon aria-hidden="true" />,
      title: resolve(msg("OpenRouter is out of credits")),
      description: resolve(msg("Add credits, then try again.")),
      actions: (
        <>
          {recoveryActions}
          <Button
            size="xs"
            variant="ghost"
            onClick={() =>
              void ensureLocalApi()
                .shell.openExternal(OPENROUTER_CREDITS_URL)
                .catch(() => {
                  toastManager.add({
                    type: "error",
                    title: resolve(
                      msg("Could not open OpenRouter. Go to openrouter.ai/settings/credits."),
                    ),
                  });
                })
            }
          >
            <T>Add credits</T>
            <ExternalLinkIcon className="size-3.5" aria-hidden="true" />
          </Button>
        </>
      ),
    };
  }
  if (!chatGptLimit) {
    return {
      id: `usage-limit-recovery:${runId}`,
      variant: "warning",
      group: "environment",
      icon: props.tempoDetail ? <CoinsIcon /> : <GaugeIcon />,
      title: props.tempoDetail
        ? resolve(tempoLimitCopy.depositsTitle)
        : resolve(msg("Usage limit reached")),
      children: props.tempoDetail ? (
        <ComposerBanner.Body>
          <span>{props.tempoDetail}</span>
        </ComposerBanner.Body>
      ) : null,
      description: resetDescription,
      actions: (
        <>
          {recoveryActions}
          {props.tempoDetail && props.onManageTempo ? (
            <Button size="xs" variant="ghost" onClick={props.onManageTempo}>
              {resolve(tempoLimitCopy.manage)}
            </Button>
          ) : null}
          {props.tempoDetail && props.onSwitchModel ? (
            <Button size="xs" variant="ghost" onClick={props.onSwitchModel}>
              {resolve(tempoLimitCopy.switchModel)}
            </Button>
          ) : null}
        </>
      ),
    };
  }
  // OpenAI's partner guidelines specify this ChatGPT notice and its actions.
  return {
    id: `usage-limit-recovery:${runId}`,
    variant: "warning",
    group: "environment",
    icon: <OpenAI aria-hidden="true" />,
    title: resolve(msg("ChatGPT usage limit reached")),
    description: workspaceLimit
      ? resolve(
          msg("You've reached your workspace's limit for using your ChatGPT plan in other apps."),
        )
      : resetDescription,
    actions: (
      <>
        {workspaceLimit && props.isRetry && resumes ? (
          <span className="text-muted-foreground">{resetDescription}</span>
        ) : null}
        {recoveryActions}
        {workspaceLimit ? (
          <Button size="xs" variant="ghost" onClick={copyAdminRequest}>
            <T>Copy request for admin</T>
          </Button>
        ) : (
          <ChatGptUsageButton size="xs" variant="ghost" />
        )}
      </>
    ),
  };
}

function RecoveryActions({ runId, resetAt, recovery, snoozedUntil, onChange }: RecoveryProps) {
  const m = useMessages();
  const gt = useGT();
  const [pendingAction, setPendingAction] = useState<"resume" | "snooze" | null>(null);
  const pending = pendingAction !== null;

  const scheduled =
    recovery?.runId === runId && recovery.resetAt === resetAt && recovery.autoResume;
  // The server leaves snoozedUntil in place after the timer wakes the thread,
  // so a snooze whose reset has passed is no longer active.
  const resetPassed = useDeadlinePassed(resetAt === null ? null : Date.parse(resetAt));
  const snoozed =
    limitRecoveryOwnsSnooze({ runId, resetAt, recovery, snoozedUntil }) && !resetPassed;
  async function toggle(action: "resume" | "snooze") {
    if (resetAt === null) return;
    if (action === "snooze" && !snoozed && Date.parse(resetAt) <= Date.now()) {
      toastManager.add({
        type: "error",
        title: m(msg("Could not snooze thread")),
        description: m(msg("The reset time has passed. Retry the thread manually.")),
      });
      // The deadline timer can lag after a throttled tab or sleep; disable now.
      deadlineStore(Date.parse(resetAt)).refresh();
      return;
    }
    setPendingAction(action);
    try {
      await onChange({
        runId,
        resetAt,
        ...(action === "resume" ? { autoResume: !scheduled } : { snooze: !snoozed }),
      });
    } catch (cause) {
      toastManager.add({
        type: "error",
        title:
          action === "resume"
            ? m(msg("Could not change auto-resume"))
            : m(msg("Could not snooze thread")),
        description: thrownErrorMessage(cause, m) ?? m(msg("An error occurred.")),
      });
    }
    setPendingAction(null);
  }
  // Inline errors would widen the actions column and crush the title.
  return (
    <span className="flex flex-wrap items-center gap-x-3 gap-y-1 px-1">
      <InlineButton touchTarget="padded" disabled={pending} onClick={() => void toggle("resume")}>
        {pendingAction === "resume"
          ? gt`Saving...`
          : scheduled
            ? gt`Cancel auto-resume`
            : resetPassed
              ? gt`Resume now`
              : gt`Resume at reset`}
      </InlineButton>
      <InlineButton
        touchTarget="padded"
        disabled={pending || (!snoozed && resetPassed)}
        onClick={() => void toggle("snooze")}
      >
        {pendingAction === "snooze"
          ? gt`Saving...`
          : snoozed
            ? gt`Wake now`
            : gt`Snooze until reset`}
      </InlineButton>
    </span>
  );
}
