import {
  boostSuggestionDismissedAtom,
  boostSuggestionLabel,
  visibleBoostSuggestion,
  turnSpendCopy,
} from "@t3tools/client-runtime/turn-spend";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { SpendSnapshot } from "@t3tools/contracts/spend";
import { useGT, useMessages } from "gt-react";
import { XIcon, ZapIcon } from "lucide-react";
import { useAtom } from "@effect/atom-react";

import { useFormattingLocale } from "../../i18n/I18nProvider";
import { useThreadSpendSnapshot } from "../../lib/spendState";
import { Button } from "../ui/button";
import { toastManager } from "../ui/toast";

interface PillProps {
  readonly enabled: boolean;
  readonly environmentId: EnvironmentId;
  readonly runs: Parameters<typeof visibleBoostSuggestion>[1];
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
  const gt = useGT();
  const m = useMessages();
  const locale = useFormattingLocale();
  const suggestion = visibleBoostSuggestion(snapshot, runs, enabled);
  const [dismissed, dismiss] = useAtom(
    boostSuggestionDismissedAtom(environmentId, suggestion?.runId),
  );
  if (!suggestion || dismissed) return null;
  const { prompt } = suggestion;
  const label = boostSuggestionLabel(suggestion, locale);
  return (
    <div className="mb-1.5 flex w-fit max-w-full items-center rounded-full border bg-card text-muted-foreground">
      <Button
        type="button"
        variant="ghost"
        size="xs-pill"
        className="min-w-0 shrink"
        title={prompt}
        aria-label={m(turnSpendCopy.boostAction) + " · " + label}
        onClick={() => {
          dismiss(true);
          void onSend(prompt, { boost: true }).catch((error: unknown) => {
            dismiss(false);
            toastManager.add({
              type: "error",
              title: m(turnSpendCopy.boostSuggestionFailure),
              description: error instanceof Error ? error.message : gt`Please try again.`,
            });
          });
        }}
      >
        <ZapIcon aria-hidden className="size-3.5" />
        <span className="truncate">{label}</span>
      </Button>
      <Button
        type="button"
        variant="ghost-muted"
        size="icon-xs-pill"
        aria-label={m(turnSpendCopy.dismissBoostSuggestion)}
        onClick={() => dismiss(true)}
      >
        <XIcon aria-hidden className="size-3.5" />
      </Button>
    </div>
  );
}
