import {
  formatShortUsd,
  resolveRetryWithBoostState,
  summarizeThreadRetryContext,
} from "@t3tools/client-runtime/turn-spend";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { SpendSnapshot } from "@t3tools/contracts/spend";
import { useGT } from "gt-react";
import { XIcon, ZapIcon } from "lucide-react";
import { useState } from "react";

import { useFormattingLocale } from "../../i18n/I18nProvider";
import { useThreadSpendSnapshot } from "../../lib/spendState";
import { Button } from "../ui/button";
import { toastManager } from "../ui/toast";

const dismissed = new Set<string>();

interface PillProps {
  readonly enabled: boolean;
  readonly environmentId: EnvironmentId;
  readonly runs: Parameters<typeof summarizeThreadRetryContext>[0];
  readonly onSend: (prompt: string, options: { boost: true }) => Promise<void>;
}

export function BoostAdvisorPill({
  threadId,
  ...props
}: PillProps & { readonly threadId: ThreadId }) {
  const snapshot = useThreadSpendSnapshot(props.environmentId, props.enabled ? threadId : null);
  return <BoostAdvisorPillView {...props} snapshot={snapshot} />;
}

export function BoostAdvisorPillView({
  enabled,
  environmentId,
  runs,
  onSend,
  snapshot,
}: PillProps & { readonly snapshot: SpendSnapshot | null }) {
  const suggestion = snapshot?.boostSuggestion;
  const gt = useGT();
  const locale = useFormattingLocale();
  const [hidden, setHidden] = useState<string | null>(null);
  if (!enabled || !suggestion) return null;
  const { runId, prompt, label, estimatedUsd } = suggestion;
  const key = `${environmentId}\0${runId}`;
  if (
    hidden === key ||
    dismissed.has(key) ||
    resolveRetryWithBoostState({
      snapshot,
      runId,
      canOperate: enabled,
      ...summarizeThreadRetryContext(runs, runId),
    }) !== "subtle"
  )
    return null;

  const dismiss = () => {
    dismissed.add(key);
    setHidden(key);
  };
  return (
    <div className="mb-1.5 flex w-fit max-w-full items-center rounded-full border bg-card text-muted-foreground">
      <Button
        type="button"
        variant="ghost"
        size="xs-pill"
        className="min-w-0 shrink"
        title={prompt}
        onClick={() => {
          dismiss();
          void onSend(prompt, { boost: true }).catch((error: unknown) => {
            dismissed.delete(key);
            setHidden(null);
            toastManager.add({
              type: "error",
              title: gt`Could not retry with Boost`,
              description: error instanceof Error ? error.message : gt`Please try again.`,
            });
          });
        }}
      >
        <ZapIcon aria-hidden className="size-3.5" />
        <span className="truncate">{label}</span>
        {estimatedUsd !== undefined && <span>(~{formatShortUsd(estimatedUsd, locale)})</span>}
      </Button>
      <Button
        type="button"
        variant="ghost-muted"
        size="icon-xs-pill"
        aria-label={gt`Dismiss Boost suggestion`}
        onClick={dismiss}
      >
        <XIcon aria-hidden className="size-3.5" />
      </Button>
    </div>
  );
}
