import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { Contracts } from "nanocode-ts";
import { Bash, SqlFileSystem } from "nanocode-ts/bash";
import { Sql } from "nanocode-ts/cloudflare";
import psh from "nanocode-ts/psh.wasm";
import { runAgent } from "./agent.ts";
import { openRevision } from "./revisions.ts";
import { fork } from "./fork.ts";
import { cloud } from "./peerRpc.ts";
import { nativeTests } from "./machine.ts";
import type { Edit } from "./proposal.ts";
import type { Env } from "./worker.ts";

export type Assignment = {
  projectId: string;
  parentRun: string;
  id: string;
  threadId: string;
  needs: string[] | null;
  prompt: string;
};
export type ChildResult = {
  status: "completed" | "failed" | "interrupted";
  result: string;
  edits: Edit[];
};
export const interrupted: ChildResult = {
  status: "interrupted",
  result: "Child stopped.",
  edits: [],
};

// The parent Board retries the same assignment after an eviction. Each child
// object has its own SQL journal, workspace and stable Nanocode request ID.
export async function execute(
  env: Env,
  storage: DurableObjectStorage,
  task: Assignment,
  signal: AbortSignal,
  store: SqlFileSystem.BlobStore,
): Promise<ChildResult> {
  if (!env.T3_OPUS) throw new Error("Cloud Opus is unavailable.");
  const { kv } = storage;
  const sql = Sql.create(storage);
  let workspace;
  if (task.needs) {
    // Once seeded, both prerequisite edits and local changes live in child SQLite.
    const base = kv.get<string>("baseRevision");
    const { revision, edits } = base
      ? { revision: base, edits: [] }
      : await env.PROJECT.getByName(task.projectId).source(task.parentRun, task.id, task.needs);
    const { files, read } = await openRevision(store, revision, edits);
    workspace = await fork(sql, task.threadId, files, read);
    if (!base) kv.put("baseRevision", revision);
  }
  const fs = workspace?.fs ?? SqlFileSystem.create(sql, { scope: task.threadId });
  const shell = await Bash.create({ fs, cwd: "/workspace", psh });
  const host = env.ENVIRONMENT.getByName("default");
  const session = kv.get<string>("session") ?? Contracts.sessionUuid();
  kv.put("session", session);
  const result = await runAgent({
    sql,
    session,
    requestId: task.threadId,
    selection: cloud.modelSelection,
    prompt:
      task.prompt +
      "\n\n" +
      (workspace
        ? "Use the private /workspace snapshot. Make requested edits there, without committing. T3 will automatically return them as a proposal for review."
        : "This is a standalone investigation in an empty workspace. Only the answer returns."),
    inference: { opus: env.T3_OPUS, signal },
    workspace: nativeTests(shell.workspace(), fs, (command, files) =>
      host.nativeTest(command, files),
    ),
    progress: async (update) => host.progress(task.threadId, task.threadId, update),
  });
  if (signal.aborted) return interrupted;
  if (result === null) throw new Error("Child needs to resume.");
  return { status: "completed", result, edits: workspace ? await workspace.changes() : [] };
}
