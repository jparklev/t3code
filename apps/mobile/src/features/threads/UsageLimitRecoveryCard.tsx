import {
  formatResetDate,
  INITIAL_TEMPO_REGISTRATION_STATE,
  tempoDepositRecovery,
  tempoRegistrationAction,
  tempoAllowance,
  tempoLimitCopy,
  type TempoRegistrationState,
} from "@t3tools/client-runtime/turn-spend";
import { useAtomValue } from "@effect/atom-react";
import { serverEnvironment } from "../../state/server";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  limitRecoveryOwnsSnooze,
  threadLimitNoticeResetAt,
} from "@t3tools/client-runtime/state/thread-execution";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_USAGE_URL,
  CHATGPT_WORKSPACE_ADMIN_REQUEST,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
  OPENROUTER_CREDITS_CODE,
  OPENROUTER_CREDITS_URL,
  TEMPO_REGISTRATION_CODE,
} from "@t3tools/shared/usageLimits";
import * as Clipboard from "expo-clipboard";
import { useMessages, T, useGT } from "gt-react-native";

import { useState } from "react";
import { Pressable, View } from "react-native";
import { tryOpenExternalUrl } from "../../lib/openExternalUrl";
import { ProviderIcon } from "../../components/ProviderIcon";
import { AppText as Text } from "../../components/ui/AppText";
import { useDeadlinePassed, useNowAfter } from "../../lib/clock";
import { notifyClipboardWriteStart } from "../../lib/clipboardWriteObserver";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";

export function UsageLimitRecoveryCard({
  thread,
  environmentId,
  onRetry,
  onManageTempo,
  onSwitchModel,
}: {
  thread: EnvironmentThreadShell;
  environmentId: EnvironmentId;
  onRetry?: (() => Promise<void>) | null;
  onManageTempo?: (() => void) | null;
  onSwitchModel?: (() => void) | null;
}) {
  const m = useMessages();
  const gt = useGT();
  const locale = useFormattingLocale();
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const runId = thread.latestRun?.runId;
  const recovery = thread.limitRecovery;
  const nowMs = useNowAfter(thread.snoozedUntil ? Date.parse(thread.snoozedUntil) : null);
  const resetAt = threadLimitNoticeResetAt(thread, nowMs);
  const canSchedule =
    thread.settledOverride !== "settled" &&
    resetAt !== null &&
    Date.parse(resetAt) >
      Date.parse(
        thread.latestRun?.completedAt ?? thread.latestRun?.requestedAt ?? thread.updatedAt,
      );
  const resetPassed = useDeadlinePassed(resetAt === null ? null : Date.parse(resetAt));
  const scheduled =
    recovery?.runId === runId && recovery?.resetAt === resetAt && recovery?.autoResume;
  const displayAt =
    canSchedule &&
    scheduled &&
    resetAt &&
    thread.snoozedUntil &&
    Date.parse(thread.snoozedUntil) > Date.parse(resetAt)
      ? thread.snoozedUntil
      : resetAt;
  const displayPassed = useDeadlinePassed(displayAt === null ? null : Date.parse(displayAt));
  const [copied, setCopied] = useState(false);
  const [actionPending, setActionPending] = useState(false);
  const code = thread.runtime?.lastErrorCode;
  // OpenAI's partner guidelines specify the ChatGPT notice and its action.
  const workspaceLimit = code === CHATGPT_WORKSPACE_USAGE_LIMIT_CODE;
  const chatGptLimit = workspaceLimit || code === CHATGPT_USAGE_LIMIT_CODE;
  const openRouterCredits = code === OPENROUTER_CREDITS_CODE;
  const tempo = tempoDepositRecovery(thread.runtime);
  const namedNotice = chatGptLimit || openRouterCredits || tempo !== null;
  if (
    thread.runtime?.status !== "failed" ||
    // Older servers report ChatGPT sharing limits as provider errors.
    (thread.runtime.lastErrorClass !== "usage_limit" && !chatGptLimit) ||
    !runId
  )
    return null;
  const resumes = canSchedule && scheduled;
  if (code === TEMPO_REGISTRATION_CODE) {
    const instanceId = thread.runtime.providerInstanceId;
    return (
      <TempoRegistration
        environmentId={environmentId}
        instanceId={instanceId}
        onRetry={thread.modelSelection.instanceId === instanceId ? (onRetry ?? null) : null}
      />
    );
  }
  const resumesUpcoming = resumes && !displayPassed;
  const isRetry = resetAt !== (thread.runtime.usageLimitResetAt ?? null);
  const retryPending = displayPassed && isRetry;
  const shownAt = resumesUpcoming ? displayAt : resetAt;
  const resetDate = shownAt ? formatResetDate(shownAt, locale) : null;
  const resetText = retryPending
    ? gt`Waiting to retry.`
    : resetDate === null
      ? null
      : resumesUpcoming
        ? gt`Resumes ${{ date: resetDate }}.`
        : resetPassed
          ? gt`Reset ${{ date: resetDate }}.`
          : gt`Resets ${{ date: resetDate }}.`;
  const snoozed =
    limitRecoveryOwnsSnooze({
      runId,
      resetAt,
      recovery,
      snoozedUntil: thread.snoozedUntil,
    }) && !resetPassed;
  async function toggle(action: "resume" | "snooze") {
    if (!resetAt || !runId || !canSchedule) return;
    if (action === "snooze" && !snoozed && Date.parse(resetAt) <= Date.now()) {
      setError(gt`The reset time has passed. Retry the thread manually.`);
      return;
    }
    setPending(true);
    setError(null);
    const result = await updateMetadata({
      environmentId,
      input: {
        threadId: thread.id,
        limitRecovery: {
          runId,
          resetAt,
          ...(action === "resume" ? { autoResume: !scheduled } : { snooze: !snoozed }),
        },
      },
    });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(errorDisplayMessage(cause, m) ?? gt`Could not change limit recovery.`);
    }
  }
  const action = openRouterCredits
    ? {
        label: gt`Add credits`,
        role: "link" as const,
        run: () => {
          setError(null);
          setActionPending(true);
          void tryOpenExternalUrl(OPENROUTER_CREDITS_URL)
            .then((opened) => {
              if (!opened)
                setError(gt`Could not open OpenRouter. Go to openrouter.ai/settings/credits.`);
            })
            .finally(() => setActionPending(false));
        },
      }
    : workspaceLimit
      ? {
          label: gt`Copy request for admin`,
          role: "button" as const,
          run: () => {
            setError(null);
            setCopied(false);
            setActionPending(true);
            notifyClipboardWriteStart();
            void Clipboard.setStringAsync(CHATGPT_WORKSPACE_ADMIN_REQUEST)
              .then(
                () => setCopied(true),
                () => setError(gt`Could not copy the request. Try again.`),
              )
              .finally(() => setActionPending(false));
          },
        }
      : {
          label: gt`Manage usage`,
          role: "link" as const,
          run: () => {
            setError(null);
            setActionPending(true);
            void tryOpenExternalUrl(CHATGPT_USAGE_URL)
              .then((opened) => {
                if (!opened)
                  setError(gt`Could not open ChatGPT. Go to chatgpt.com → Settings → Usage.`);
              })
              .finally(() => setActionPending(false));
          },
        };
  return (
    <View
      accessibilityRole={namedNotice ? "alert" : undefined}
      className="mx-3 mb-2 flex-row gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3"
    >
      {chatGptLimit ? (
        <View className="pt-0.5">
          <ProviderIcon provider="codex" size={16} />
        </View>
      ) : null}
      <View className="min-w-0 flex-1 gap-1">
        {namedNotice ? (
          <Text className="text-sm font-t3-medium text-foreground">
            {tempo ? (
              m(tempoLimitCopy.depositsTitle)
            ) : openRouterCredits ? (
              <T>OpenRouter is out of credits</T>
            ) : (
              <T>ChatGPT usage limit reached</T>
            )}
          </Text>
        ) : null}
        <Text
          className={
            namedNotice ? "text-sm text-foreground-muted" : "text-sm text-warning-foreground"
          }
        >
          {tempo
            ? [tempo, resetText].filter(Boolean).join(" ")
            : openRouterCredits
              ? gt`Add credits, then try again.`
              : workspaceLimit
                ? copied
                  ? gt`Request copied. Send it to your workspace admin.`
                  : gt`You've reached your workspace's limit for using your ChatGPT plan in other apps. Copy a request to ask your workspace admin for increased usage limits.`
                : chatGptLimit
                  ? (resetText ?? gt`Review your usage settings in ChatGPT.`)
                  : retryPending
                    ? gt`Usage limit reached. Waiting to retry.`
                    : resetDate !== null
                      ? resumesUpcoming
                        ? gt`Usage limit reached. Resumes ${{ date: resetDate }}.`
                        : resetPassed
                          ? gt`Usage limit reached. Reset ${{ date: resetDate }}.`
                          : gt`Usage limit reached. Resets ${{ date: resetDate }}.`
                      : gt`Usage limit reached. The provider did not report a reset time. Retry manually when your limit is available.`}
        </Text>
        {workspaceLimit && isRetry && resumes && resetText !== null ? (
          <Text className="text-sm text-foreground-muted">{resetText}</Text>
        ) : null}
        {chatGptLimit ||
        openRouterCredits ||
        (tempo && (onManageTempo || onSwitchModel)) ||
        canSchedule ? (
          // The margins cancel the 44pt touch height so the links sit 8pt under the text.
          <View className="-mb-3 -mt-2 flex-row flex-wrap gap-x-4">
            {chatGptLimit || openRouterCredits ? (
              <RecoveryAction
                label={action.label}
                role={action.role}
                disabled={actionPending}
                onPress={action.run}
              />
            ) : null}
            {tempo && onManageTempo ? (
              <RecoveryAction
                label={m(tempoLimitCopy.manage)}
                disabled={false}
                onPress={onManageTempo}
              />
            ) : null}
            {tempo && onSwitchModel ? (
              <RecoveryAction
                label={m(tempoLimitCopy.switchModel)}
                disabled={false}
                onPress={onSwitchModel}
              />
            ) : null}
            {canSchedule ? (
              <>
                <RecoveryAction
                  label={
                    scheduled
                      ? gt`Cancel auto-resume`
                      : resetPassed
                        ? gt`Resume now`
                        : gt`Resume at reset`
                  }
                  disabled={pending}
                  onPress={() => void toggle("resume")}
                />
                <RecoveryAction
                  label={snoozed ? gt`Wake now` : gt`Snooze until reset`}
                  disabled={pending || (!snoozed && resetPassed)}
                  onPress={() => void toggle("snooze")}
                />
              </>
            ) : null}
          </View>
        ) : null}
        {error ? (
          <Text accessibilityRole="alert" className="text-sm text-danger-foreground">
            {error}
          </Text>
        ) : null}
      </View>
    </View>
  );
}

function TempoRegistration({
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
    <View
      accessibilityRole="alert"
      className="mx-3 mb-2 gap-1 rounded-xl border border-warning-foreground/25 bg-screen p-3"
    >
      <Text className="text-sm font-t3-medium text-foreground">
        {m(tempoLimitCopy.registration)}
      </Text>
      <Text className="text-sm text-foreground-muted">{action.detail}</Text>
      {action.visible && (
        <View className="-mb-3 -mt-2 flex-row flex-wrap gap-x-4">
          <RecoveryAction
            label={action.label}
            disabled={action.pending}
            onPress={() => void action.pay()}
          />
        </View>
      )}
    </View>
  );
}

function RecoveryAction(props: {
  readonly label: string;
  readonly role?: "button" | "link";
  readonly disabled: boolean;
  readonly onPress: () => void;
}) {
  return (
    <Pressable
      accessibilityRole={props.role ?? "button"}
      accessibilityState={{ disabled: props.disabled }}
      disabled={props.disabled}
      hitSlop={{ left: 8, right: 8 }}
      onPress={props.onPress}
      className="min-h-11 justify-center active:opacity-70"
    >
      <Text
        className={
          props.disabled
            ? "text-sm font-t3-medium text-foreground-muted"
            : "text-sm font-t3-medium text-primary"
        }
      >
        {props.label}
      </Text>
    </Pressable>
  );
}
