import type { CloudProjectResources, OrchestrationV2TurnItem } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

const HAND_PREFIX = /^([a-zA-Z0-9][a-zA-Z0-9._-]{0,31}) · (.+)$/;
const CODE_MODE_CHILD_ID = /\/code-\d+$/;
const CONNECTOR_TOOL_NAME = /^([\w.-]+)__/;

export type CloudTarget = CloudProjectResources["targets"][number];

export interface HandWorkLabel {
  readonly hand: string | null;
  readonly label: string;
}

export interface CodeCellLane {
  readonly offset: number;
  readonly width: number;
  readonly ms: number | null;
  readonly failed: boolean;
}

export interface CodeCellMeta {
  readonly keys: readonly string[];
  readonly lane?: CodeCellLane;
  readonly wallMs?: number;
}

export interface CodeCellEntryLike {
  readonly id: string;
  readonly label: string;
  readonly projectedItem?: {
    readonly item: OrchestrationV2TurnItem;
  };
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
 * from a timeline work row so the UI renders a dedicated machine label.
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

export function formatResourceLabel(key: string): string {
  const idx = key.indexOf(":");
  return idx >= 0 ? key.slice(idx + 1) : key;
}

export function workEntryResourceKeys(entry: CodeCellEntryLike): readonly string[] {
  const item = entry.projectedItem?.item;
  const keys: string[] = [];
  const hand = parseHandWorkLabel(entry.label, item).hand;
  if (hand) keys.push(`hand:${hand}`);
  if (item?.type === "dynamic_tool" && item.toolName) {
    const connector = CONNECTOR_TOOL_NAME.exec(item.toolName)?.[1];
    if (connector) keys.push(`connector:${connector}`);
  }
  return keys;
}

function toMs(value: DateTime.Utc | null | undefined): number | null {
  return value ? DateTime.toEpochMillis(value) : null;
}

/**
 * Computes resource keys and parallel execution lanes for Code Mode `js` cells
 * and their `/code-<n>` children using existing `startedAt` / `completedAt` times.
 */
export function codeCells(
  entries: ReadonlyArray<CodeCellEntryLike>,
): ReadonlyMap<string, CodeCellMeta> {
  const result = new Map<string, CodeCellMeta>();
  const parents = new Map<string, CodeCellEntryLike>();
  const childrenByParent = new Map<string, CodeCellEntryLike[]>();

  for (const entry of entries) {
    const item = entry.projectedItem?.item;
    const itemId = item?.id ?? entry.id;
    const keys = workEntryResourceKeys(entry);
    result.set(entry.id, { keys });
    if (item?.type === "dynamic_tool" && item.toolName === "js") {
      parents.set(itemId, entry);
    }
    const codeMatch = /^(.+)\/code-\d+$/.exec(itemId);
    if (codeMatch) {
      const parentId = codeMatch[1]!;
      const list = childrenByParent.get(parentId) ?? [];
      list.push(entry);
      childrenByParent.set(parentId, list);
    }
  }

  for (const [parentId, children] of childrenByParent) {
    const parent = parents.get(parentId);
    const parentKeys = new Set(parent ? (result.get(parent.id)?.keys ?? []) : []);
    for (const child of children) {
      for (const k of result.get(child.id)?.keys ?? []) parentKeys.add(k);
    }

    if (children.length < 2) {
      if (parent) result.set(parent.id, { keys: Array.from(parentKeys) });
      continue;
    }

    let minStart = Number.POSITIVE_INFINITY;
    let maxEnd = Number.NEGATIVE_INFINITY;
    const spans = children.map((child) => {
      const item = child.projectedItem?.item;
      const start = toMs(item?.startedAt);
      const end = toMs(item?.completedAt);
      if (start !== null && start < minStart) minStart = start;
      if (end !== null && end > maxEnd) maxEnd = end;
      if (start !== null && start > maxEnd) maxEnd = start;
      return {
        child,
        start,
        end,
        failed: item?.status === "failed",
      };
    });

    if (parent) {
      const pStart = toMs(parent.projectedItem?.item.startedAt);
      const pEnd = toMs(parent.projectedItem?.item.completedAt);
      if (pStart !== null && pStart < minStart) minStart = pStart;
      if (pEnd !== null && pEnd > maxEnd) maxEnd = pEnd;
    }

    const validWindow = Number.isFinite(minStart) && Number.isFinite(maxEnd);
    const totalMs = validWindow ? Math.max(1, maxEnd - minStart) : 0;

    if (parent) {
      result.set(parent.id, {
        keys: Array.from(parentKeys),
        ...(validWindow ? { wallMs: Math.max(0, maxEnd - minStart) } : {}),
      });
    }

    if (!validWindow) continue;

    for (const { child, start, end, failed } of spans) {
      const s = start ?? minStart;
      const e = end ?? maxEnd;
      const offset = Math.max(0, Math.min(98, ((s - minStart) / totalMs) * 100));
      const width = Math.max(2, Math.min(100 - offset, (Math.max(0, e - s) / totalMs) * 100));
      const ms = start !== null && end !== null ? Math.max(0, end - start) : null;
      const prev = result.get(child.id);
      result.set(child.id, {
        keys: prev?.keys ?? [],
        lane: { offset, width, ms, failed },
      });
    }
  }

  return result;
}

/**
 * Orders Cloudflare project targets for the header ledger:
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
