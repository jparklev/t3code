import type { CloudProjectResources } from "@t3tools/contracts/cloudProject";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Atom from "effect/reactivity/Atom";

const HAND_PREFIX = /^([a-zA-Z0-9][a-zA-Z0-9._-]{0,31}) · (.+)$/;
const CODE_CHILD = /^(.+)\/code-\d+$/;
const CONNECTOR_TOOL = /^([\w.-]+)__/;

export type CloudTarget = CloudProjectResources["targets"][number];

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
  readonly projectedItem?: { readonly item: OrchestrationV2TurnItem };
}

export const pinnedResource = Atom.family((_threadKey: string) =>
  Atom.make<string | null>(null).pipe(Atom.keepAlive),
);

export const hoveredResource = Atom.family((_threadKey: string) =>
  Atom.make<string | null>(null).pipe(Atom.keepAlive),
);

export const activeResource = Atom.family((threadKey: string) =>
  Atom.make((get) => get(pinnedResource(threadKey)) ?? get(hoveredResource(threadKey))),
);

function splitHand(text: string | null | undefined) {
  const m = text ? HAND_PREFIX.exec(text.trim()) : null;
  const hand = m?.[1];
  const rest = m?.[2]?.trim();
  return hand && rest && hand !== "local" ? { hand, rest } : null;
}

export function parseHandWorkLabel(preview: string, item: OrchestrationV2TurnItem | undefined) {
  const fromPreview = splitHand(preview);
  if (fromPreview) {
    const useInput =
      item?.type === "command_execution" && fromPreview.rest === "Command" && item.input.trim();
    return { hand: fromPreview.hand, label: useInput || fromPreview.rest };
  }
  const title =
    item && (item.type === "command_execution" || item.type === "dynamic_tool") ? item.title : null;
  const fromTitle = splitHand(title);
  if (fromTitle) return { hand: fromTitle.hand, label: preview };
  const inputHand =
    item?.type === "dynamic_tool" && item.input && typeof item.input === "object"
      ? (item.input as { hand?: unknown }).hand
      : null;
  const hand = typeof inputHand === "string" ? inputHand.trim() : "";
  return { hand: hand && hand !== "local" ? hand : null, label: preview };
}

export function isCodeModeChildItem(id: string, item: OrchestrationV2TurnItem | undefined) {
  return CODE_CHILD.test(item?.id ?? id);
}

export function formatResourceLabel(key: string) {
  return key.slice(key.indexOf(":") + 1);
}

export function workEntryResourceKeys(entry: CodeCellEntryLike): readonly string[] {
  const item = entry.projectedItem?.item;
  const keys: string[] = [];
  const { hand } = parseHandWorkLabel(entry.label, item);
  if (hand) keys.push(`hand:${hand}`);
  const connector =
    item?.type === "dynamic_tool" && item.toolName ? CONNECTOR_TOOL.exec(item.toolName)?.[1] : null;
  if (connector) keys.push(`connector:${connector}`);
  return keys;
}

const toMs = (t: DateTime.Utc | null | undefined) => (t ? DateTime.toEpochMillis(t) : null);

export function codeCells(
  entries: ReadonlyArray<CodeCellEntryLike>,
): ReadonlyMap<string, CodeCellMeta> {
  const result = new Map<string, CodeCellMeta>();
  const parents = new Map<string, CodeCellEntryLike>();
  const grouped = new Map<string, CodeCellEntryLike[]>();

  for (const entry of entries) {
    const item = entry.projectedItem?.item;
    const itemId = item?.id ?? entry.id;
    result.set(entry.id, { keys: workEntryResourceKeys(entry) });
    if (item?.type === "dynamic_tool" && item.toolName === "js") parents.set(itemId, entry);
    const parentId = CODE_CHILD.exec(itemId)?.[1];
    if (parentId) {
      const list = grouped.get(parentId) ?? [];
      list.push(entry);
      grouped.set(parentId, list);
    }
  }

  for (const [parentId, children] of grouped) {
    const parent = parents.get(parentId);
    const parentKeys = new Set(parent ? (result.get(parent.id)?.keys ?? []) : []);
    for (const c of children) for (const k of result.get(c.id)?.keys ?? []) parentKeys.add(k);
    if (children.length < 2) {
      if (parent) result.set(parent.id, { keys: [...parentKeys] });
      continue;
    }

    let min = Infinity;
    let max = -Infinity;
    const include = (t: number | null) => {
      if (t !== null) {
        if (t < min) min = t;
        if (t > max) max = t;
      }
    };
    if (parent) {
      include(toMs(parent.projectedItem?.item.startedAt));
      include(toMs(parent.projectedItem?.item.completedAt));
    }
    const spans = children.map((child) => {
      const item = child.projectedItem?.item;
      const start = toMs(item?.startedAt);
      const end = toMs(item?.completedAt);
      include(start);
      include(end);
      return { child, start, end, failed: item?.status === "failed" };
    });

    const valid = Number.isFinite(min) && Number.isFinite(max);
    if (parent) {
      result.set(parent.id, {
        keys: [...parentKeys],
        ...(valid ? { wallMs: Math.max(0, max - min) } : {}),
      });
    }
    if (!valid) continue;

    const total = Math.max(1, max - min);
    for (const { child, start, end, failed } of spans) {
      const s = start ?? min;
      const e = end ?? max;
      const offset = Math.max(0, Math.min(98, ((s - min) / total) * 100));
      const width = Math.max(2, Math.min(100 - offset, (Math.max(0, e - s) / total) * 100));
      const ms = start !== null && end !== null ? Math.max(0, end - start) : null;
      result.set(child.id, {
        keys: result.get(child.id)?.keys ?? [],
        lane: { offset, width, ms, failed },
      });
    }
  }

  return result;
}

export function scopeCloudArtifacts<T extends { readonly threadId?: string }>(
  artifacts: ReadonlyArray<T>,
  threadId: string,
  groupThreadIds?: ReadonlySet<string> | null,
): {
  readonly scope: "group" | "thread";
  readonly scoped: ReadonlyArray<T>;
  readonly otherCount: number;
} {
  const useGroup = groupThreadIds != null && groupThreadIds.size > 1;
  const scoped = useGroup
    ? artifacts.filter((a) => a.threadId !== undefined && groupThreadIds.has(a.threadId))
    : artifacts.filter((a) => a.threadId === threadId);
  return {
    scope: useGroup ? "group" : "thread",
    scoped,
    otherCount: artifacts.length - scoped.length,
  };
}

export function selectCloudStripTargets(targets: ReadonlyArray<CloudTarget>) {
  const rank = (t: CloudTarget) =>
    t.kind === "machine" && t.status !== "offline"
      ? 0
      : t.kind === "agent"
        ? 1
        : t.kind === "container"
          ? 2
          : 3;
  return targets
    .filter(
      (t) =>
        t.kind === "machine" ||
        (t.kind === "container" && t.status !== "offline") ||
        (t.kind === "agent" && t.id !== "cloudflare" && t.status !== "offline"),
    )
    .toSorted((a, b) => rank(a) - rank(b) || a.label.localeCompare(b.label));
}
