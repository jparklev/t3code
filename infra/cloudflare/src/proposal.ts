import {
  EventId,
  RuntimeRequestId,
  ProviderSessionId,
  TurnItemId,
  type OrchestrationV2DomainEvent as Event,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import type { FileSystem } from "nanocode-ts/bash";
import type { Files, Replacements } from "./peerRpc.ts";
import { checkout } from "./machine.ts";

export type Edit = { path: string; before: string | null; after: string | null };
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const encoder = new TextEncoder();
export async function readTree(fs: FileSystem.FileSystem) {
  const files = await checkout(fs, (path, data) => ({ path, text: decoder.decode(data) }));
  validate(files);
  return files;
}
export function validate(files: Files) {
  if (files.length > 1024 || encoder.encode(JSON.stringify(files)).length > 512 * 1024)
    throw new Error("A project snapshot must fit in 512 KiB of JSON and 1,024 files.");
  const names = new Map<string, string>();
  const paths = new Set<string>();
  for (const { path, text } of files) {
    if (
      !path ||
      path.length > 512 ||
      !path.isWellFormed() ||
      path !== path.trim() ||
      /[\\:\p{Cc}]/u.test(path) ||
      text.includes("\0") ||
      !text.isWellFormed()
    )
      throw new Error("Unsafe project path or non-text file.");
    let current = "";
    for (const part of path.split("/")) {
      if (
        !part ||
        part.endsWith(".") ||
        part.endsWith(" ") ||
        [".", "..", ".git", "node_modules", "target"].includes(part.toLowerCase()) ||
        part.toLowerCase().startsWith(".env") ||
        /^(con|prn|aux|nul|com[1-9]|lpt[1-9])(\.|$)/i.test(part)
      )
        throw new Error("Unsafe project path.");
      current = current ? current + "/" + part : part;
      const key = current.normalize().toLowerCase();
      const name = names.get(key);
      if (name !== undefined && (name !== current || current === path))
        throw new Error("Ambiguous paths.");
      names.set(key, current);
      if (paths.has(current)) throw new Error("Conflicting paths.");
    }
    paths.add(path);
  }
}
export function overlay(base: Files, inputs: readonly Edit[][]) {
  if (!inputs.length) return base;
  const files = new Map(base.map((f) => [f.path, f.text]));
  for (const edits of inputs)
    for (const { path, before, after } of edits) {
      const actual = files.get(path) ?? null;
      if (actual !== before && actual !== after)
        throw new Error("Conflicting prerequisite edits to " + path);
      if (after === null) files.delete(path);
      else files.set(path, after);
    }
  const result = Array.from(files, ([path, text]) => ({ path, text }));
  validate(result);
  return result;
}
export function changes(base: Files, files: Replacements) {
  validate(files.map(({ path, text }) => ({ path, text: text ?? "" })));
  const original = new Map(base.map((f) => [f.path, f.text]));
  const edits = files
    .map(({ path, text }) => ({ path, before: original.get(path) ?? null, after: text }))
    .filter((edit) => edit.before !== edit.after);
  overlay(base, [edits]);
  if (edits.length > 32 || encoder.encode(JSON.stringify(edits)).length > 128 * 1024)
    throw new Error("Proposal exceeds 32 files or 128 KiB. Split the change.");
  return edits;
}

// Check every touched path before changing any. Unrelated parent edits are preserved.
export async function applyEdits(fs: FileSystem.FileSystem, edits: Edit[]) {
  for (const { path, before } of edits) {
    const parts = path.split("/");
    let dir = "/workspace";
    for (const part of parts.slice(0, -1)) {
      dir += "/" + part;
      const stat = await fs.lstat!(dir);
      if (stat && stat.kind !== "directory")
        throw new Error("Unsafe or conflicting directory: " + dir);
    }
    const full = "/workspace/" + path;
    const stat = await fs.lstat!(full);
    if (
      stat
        ? stat.kind !== "file" || before === null || decoder.decode(await fs.read(full)) !== before
        : before !== null
    )
      throw new Error("Parent changed at " + path + ". Review a fresh proposal.");
  }
  for (const { path, after } of edits) {
    const full = "/workspace/" + path;
    if (after === null) await fs.remove(full);
    else {
      let dir = "/workspace";
      for (const part of path.split("/").slice(0, -1)) {
        dir += "/" + part;
        if (!(await fs.stat(dir))) await fs.mkdir(dir);
      }
      await fs.write(full, encoder.encode(after));
    }
  }
}
export const proposalKey = (id: string) => "proposal:" + id;
export function proposalEvents(
  task: Pick<OrchestrationV2Subagent, "id" | "threadId" | "runId" | "updatedAt" | "title">,
  edits: Edit[],
): Event[] {
  if (!edits.length || !task.runId) return [];
  const { threadId, runId, updatedAt: at } = task;
  const requestId = RuntimeRequestId.make(proposalKey(task.id));
  const event = () => ({ id: EventId.make(SecureRandom.uuidV4Unsafe()), threadId, occurredAt: at });
  const item = {
    threadId,
    runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 0,
    startedAt: at,
    updatedAt: at,
  };
  const events: Event[] = edits.map(({ path, before, after }, i) => ({
    ...event(),
    type: "turn-item.updated",
    payload: {
      ...item,
      type: "file_change",
      id: TurnItemId.make(requestId + ":" + i),
      title: "Proposed by " + task.title,
      fileName: path,
      oldStr: before ?? "",
      newStr: after ?? "",
      changes: [
        { path, operation: before === null ? "add" : after === null ? "delete" : "update" },
      ],
      status: "completed",
      completedAt: at,
    },
  }));
  events.push(
    {
      ...event(),
      type: "runtime-request.updated",
      payload: {
        id: requestId,
        nodeId: task.id,
        providerTurnId: null,
        nativeRequestRef: null,
        kind: "file-change",
        status: "pending",
        responseCapability: { type: "live", providerSessionId: ProviderSessionId.make(runId) },
        createdAt: at,
        resolvedAt: null,
      },
    },
    {
      ...event(),
      type: "turn-item.updated",
      payload: {
        ...item,
        id: TurnItemId.make(requestId),
        type: "approval_request",
        requestId,
        requestKind: "file-change",
        title: task.title,
        prompt:
          String(task.id) === String(runId)
            ? "A concurrent edit prevented the merge. Replace the current files with the reviewed text?"
            : "Apply changes from “" + task.title + "” to this project?",
        reason: edits.map((edit) => edit.path).join("\n"),
        options: [
          { decision: "accept", label: "Apply changes" },
          { decision: "decline", label: "Discard" },
        ],
        status: "waiting",
        completedAt: null,
      },
    },
  );
  return events;
}
