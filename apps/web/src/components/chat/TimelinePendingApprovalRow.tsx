import {
  FULL_ACCESS_OVERRIDE_QUESTION,
  fullAccessOverrideExplanation,
  parsePaidApprovalPrompt,
  PUSH_HOOKS_APPROVAL_LABEL,
  PUSH_HOOKS_APPROVAL_QUESTION,
} from "@t3tools/client-runtime/state/thread-requests";
import { msg, T, useMessages, type Msg } from "gt-react";
import { CoinsIcon, ShieldIcon } from "lucide-react";
import { memo, use } from "react";
import { type PendingApproval } from "../../session-logic";
import { InlineButton } from "../ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { ApprovalText } from "./ApprovalText";
import { ComposerPendingApprovalActions } from "./ComposerPendingApprovalActions";
import { PushHooksApprovalDetails } from "./PushHooksApprovalDetails";
import { TimelineRowCtx } from "./timelineRowContext";

const APPROVAL_PRESENTATION = {
  command: {
    label: msg("Command approval"),
    detailLabel: msg({ context: "noun, shell command awaiting approval" })`Command`,
  },
  "file-change": { label: msg("File change approval"), detailLabel: msg("File change") },
  "file-read": { label: msg("File read approval"), detailLabel: msg("File to read") },
  permission: { label: msg("App permission approval"), detailLabel: msg("Permission request") },
  "mcp-elicitation": { label: msg("App access approval"), detailLabel: msg("App access request") },
} satisfies Record<PendingApproval["requestKind"], { label: string; detailLabel: string | Msg }>;

/** A pending approval as one card: what is asked, the request itself, then the answers. */
export const TimelinePendingApprovalRow = memo(function TimelinePendingApprovalRow({
  approval,
}: {
  approval: PendingApproval;
}) {
  const { respondingRequestIds, canOperateThread, onRespondToApproval, activeThreadEnvironmentId } =
    use(TimelineRowCtx);
  const m = useMessages();
  const presentation = APPROVAL_PRESENTATION[approval.requestKind];
  // T3 Code's own question reads as the app asking: a plain sentence, then what it names.
  const { pushHooks } = approval;
  const paidPrompt = pushHooks
    ? null
    : parsePaidApprovalPrompt(approval.requestId, approval.detail);
  const heading = pushHooks
    ? m(PUSH_HOOKS_APPROVAL_LABEL)
    : (approval.heading ?? m(presentation.label));
  const canRespond = approval.responseCapability === "live";
  return (
    <div
      role="group"
      aria-label={heading}
      data-v2-item-type="approval_request"
      className="my-1.5 flex min-w-0 flex-col gap-2.5 rounded-xl border border-border/60 bg-card p-3 text-xs"
    >
      <div className="flex min-w-0 flex-wrap items-start gap-x-2 gap-y-1">
        <div className="flex min-w-0 flex-1 items-start gap-2">
          {paidPrompt ? (
            <CoinsIcon aria-hidden className="mt-0.5 size-4 shrink-0 text-muted-foreground" />
          ) : (
            <ShieldIcon aria-hidden className="mt-0.5 size-4 shrink-0 text-warning" />
          )}
          <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
            <span className="min-w-0 text-sm font-medium text-foreground wrap-anywhere">
              {heading}
            </span>
            {approval.appName ? (
              <span className="min-w-0 truncate text-muted-foreground">{approval.appName}</span>
            ) : null}
          </div>
        </div>
        {approval.fullAccessOverride ? (
          <span className="ms-auto">
            <Popover>
              <PopoverTrigger openOnHover render={<InlineButton tone="muted" />}>
                {m(FULL_ACCESS_OVERRIDE_QUESTION)}
              </PopoverTrigger>
              <PopoverPopup
                aria-label={m(FULL_ACCESS_OVERRIDE_QUESTION)}
                tooltipStyle
                side="top"
                className="max-w-[min(22rem,calc(100vw-2rem))] whitespace-normal"
              >
                {fullAccessOverrideExplanation(approval.fullAccessOverride, m)}
              </PopoverPopup>
            </Popover>
          </span>
        ) : null}
      </div>
      {paidPrompt ? (
        <div className="flex min-w-0 flex-col gap-1.5 pl-6">
          {paidPrompt.summaryLines.map((line, index) => (
            <p
              // oxlint-disable-next-line react/no-array-index-key -- static summary lines per card
              key={index}
              className="min-w-0 text-xs font-medium leading-5 text-foreground select-text! wrap-anywhere"
            >
              {line}
            </p>
          ))}
          {paidPrompt.bodyNote ? (
            <p className="min-w-0 text-xs leading-5 text-muted-foreground select-text! wrap-anywhere">
              {paidPrompt.bodyNote}
            </p>
          ) : null}
          {paidPrompt.requestPayload ? (
            <details className="mt-0.5 min-w-0">
              <summary className="cursor-pointer select-none text-xs text-muted-foreground hover:text-foreground">
                {m(presentation.detailLabel)}
              </summary>
              <div className="mt-1.5 rounded-lg border border-border/60 bg-background px-2.5 py-2">
                <ApprovalText
                  text={paidPrompt.requestPayload}
                  label={m(presentation.detailLabel)}
                />
              </div>
            </details>
          ) : null}
        </div>
      ) : (
        <div className="flex min-w-0 flex-col gap-2 rounded-lg border border-border bg-background px-2.5 py-2">
          {pushHooks ? (
            <>
              <span className="block min-w-0 text-foreground select-text! wrap-anywhere">
                {m(PUSH_HOOKS_APPROVAL_QUESTION)}
              </span>
              <PushHooksApprovalDetails pushHooks={pushHooks} />
            </>
          ) : (
            <ApprovalText
              text={approval.detail || m(presentation.label)}
              label={m(presentation.detailLabel)}
              {...(approval.requestKind === "command"
                ? {}
                : { className: "font-sans text-muted-foreground" })}
            />
          )}
        </div>
      )}
      {approval.reason ? (
        <p className="text-muted-foreground select-text wrap-anywhere">{approval.reason}</p>
      ) : null}
      {canRespond ? (
        onRespondToApproval ? (
          <div className="flex min-w-0 flex-wrap items-center justify-end gap-2">
            <ComposerPendingApprovalActions
              environmentId={activeThreadEnvironmentId}
              requestId={approval.requestId}
              disabled={!canOperateThread}
              isResponding={respondingRequestIds.includes(approval.requestId)}
              canRespond={canRespond}
              options={approval.options}
              onRespondToApproval={onRespondToApproval}
            />
          </div>
        ) : null
      ) : (
        <p className="text-warning-foreground">
          <T>Provider process is gone. Interrupt or restart the run to respond.</T>
        </p>
      )}
    </div>
  );
});
