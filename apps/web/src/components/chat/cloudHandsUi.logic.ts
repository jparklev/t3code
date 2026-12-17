import type { CloudProjectResources, OrchestrationV2TurnItem } from "@t3tools/contracts";

const HAND_PREFIX = /^([a-zA-Z0-9][a-zA-Z0-9._-]{0,31}) · (.+)$/;
const CODE_MODE_CHILD_ID = /\/code-\d+$/;

export type CloudTarget = CloudProjectResources["targets"][number];

export interface HandWorkLabel {
  readonly hand: string | null;
  readonly label: string;
}

function handFromInput(input: unknown): string | null {
  if (!input || typeof input !== "object") return null;
  const candidate = (input as { hand?: unknown }).hand;
  if (typeof candidate !== "string") return null;
  const trimmed = candidate.trim();
  return trimmed.length > 0 && trimmed !== "local" ? trimmed : null;
}

function splitHandPrefix(text: string | null | undefined): { hand: string; rest: string } | null {
  if (!text) return null;
  const match = HAND_PREFIX.exec(text.trim());
  if (!match) return null;
  const hand = match[1]!;
  const rest = match[2]!.trim();
  if (hand === "local" || !rest) return null;
  return { hand, rest };
}

/**
 * Splits a Nanocode Hand prefix (`lab-1 · …`, `com-0101 · …`, `cloudflare · …`)
 * from a timeline work row so the UI renders a dedicated machine badge.
 */
export function parseHandWorkLabel(
  previewText: string,
  item: OrchestrationV2TurnItem | undefined,
): HandWorkLabel {
  const fromPreview = splitHandPrefix(previewText);
  if (fromPreview) {
    if (
      item?.type === "command_execution" &&
      fromPreview.rest === "Command" &&
      item.input.trim().length > 0
    ) {
      return { hand: fromPreview.hand, label: item.input.trim() };
    }
    return { hand: fromPreview.hand, label: fromPreview.rest };
  }
  const itemTitle =
    item && (item.type === "command_execution" || item.type === "dynamic_tool") ? item.title : null;
  const fromTitle = splitHandPrefix(itemTitle);
  if (fromTitle) {
    return { hand: fromTitle.hand, label: previewText };
  }
  if (item?.type === "dynamic_tool") {
    const inputHand = handFromInput(item.input);
    if (inputHand) return { hand: inputHand, label: previewText };
  }
  return { hand: null, label: previewText };
}

/**
 * Nanocode Code Mode inner tool calls share the parent cell's ID with a `/code-<n>` suffix.
 */
export function isCodeModeChildItem(
  workEntryId: string,
  item: OrchestrationV2TurnItem | undefined,
): boolean {
  const candidate = item?.id ?? workEntryId;
  return CODE_MODE_CHILD_ID.test(candidate);
}

export function isCloudflareContainerHand(hand: string): boolean {
  return hand === "cloudflare";
}

/**
 * Orders Cloudflare project targets for a compact header strip:
 * online Hands first, then online linked agent peers, then the lazy cloud container, then offline Hands.
 */
export function selectCloudStripTargets(
  targets: ReadonlyArray<CloudTarget>,
): ReadonlyArray<CloudTarget> {
  const relevant = targets.filter(
    (target) =>
      target.kind === "machine" ||
      (target.kind === "container" && target.status !== "offline") ||
      (target.kind === "agent" && target.id !== "cloudflare" && target.status !== "offline"),
  );
  const rank = (target: CloudTarget): number => {
    if (target.kind === "machine" && target.status !== "offline") return 0;
    if (target.kind === "agent") return 1;
    if (target.kind === "container") return 2;
    return 3;
  };
  return relevant.toSorted((a, b) => rank(a) - rank(b) || a.label.localeCompare(b.label));
}
