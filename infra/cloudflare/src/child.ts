import type { DurableObjectStorage } from "@cloudflare/workers-types";
import type { ModelSelection } from "@t3tools/contracts";
import { Contracts } from "nanocode-ts";
import { SqlFileSystem } from "nanocode-ts/bash";
import { Sql } from "nanocode-ts/cloudflare";
import { runAgent, type Inference } from "./agent.ts";
import { planModel, type Hosted } from "./hosted.ts";
import { openRevision } from "./revisions.ts";
import { fork } from "./fork.ts";
import { cloud } from "./peerRpc.ts";
import { execution } from "./execution.ts";
import { resolveInstructions } from "./instructions.ts";
import { createShell } from "./shell.ts";
import type { Edit } from "./proposal.ts";
import type { Env } from "./worker.ts";

export type Assignment = {
  projectId: string;
  parentRun: string;
  id: string;
  threadId: string;
  needs: string[] | null;
  prompt: string;
  selection?: ModelSelection;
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
  const selection = task.selection ?? cloud.modelSelection;
  const childInference: Inference | undefined =
    selection.instanceId === "antigravity"
      ? env.T3_NEON
        ? { neon: env.T3_NEON, signal }
        : env.T3_ADMIN && env.T3_ANTIGRAVITY_PLAN === "1"
          ? { neonPlan: planModel(env as Hosted, "antigravity"), signal }
          : undefined
      : env.T3_OPUS
        ? { opus: env.T3_OPUS, signal }
        : env.T3_ADMIN && env.T3_CLAUDE_PLAN === "1"
          ? { claudePlan: planModel(env as Hosted, "claude"), signal }
          : undefined;
  if (!childInference) throw new Error(`Cloud model ${selection.model} is unavailable.`);
  const { kv } = storage;
  const sql = Sql.create(storage);
  let workspace;
  let native;
  if (task.needs) {
    const source =
      kv.get<{ revision: string; edits: Edit[][] }>("source") ??
      (await env.PROJECT.getByName(task.projectId).source(task.parentRun, task.id, task.needs));
    if (!kv.get("source")) kv.put("source", source);
    const { files, read } = await openRevision(store, source.revision, source.edits);
    const branch = await fork(sql, task.threadId, files, read);
    workspace = branch;
    if (env.T3_ADMIN) {
      const inherited = source.edits.flat().map(({ path, after }) => ({
        path: "/workspace/" + path,
        after: after === null ? null : new TextEncoder().encode(after),
        mode: files.find((file) => file.path === path)?.mode ?? 0o644,
      }));
      native = execution(env, task.projectId, source.revision, async () => [
        ...inherited,
        ...(await branch.updates()),
      ]);
    }
  }
  const fs = workspace?.fs ?? SqlFileSystem.create(sql, { scope: task.threadId });
  const host = env.ENVIRONMENT.getByName("default");
  const home = await host.home();
  const shell = await createShell(fs, { python: env.PYTHON, home });
  const projectInstructions = await resolveInstructions(fs, home);
  const session = kv.get<string>("session") ?? Contracts.sessionUuid();
  kv.put("session", session);
  const result = await runAgent({
    sql,
    session,
    requestId: task.threadId,
    selection,
    prompt:
      task.prompt +
      "\n\n" +
      (workspace
        ? "Use the private /workspace snapshot. Make requested edits there, without committing. T3 will automatically return them as a proposal for review."
        : "This is a standalone investigation in an empty workspace. Only the answer returns."),
    inference: childInference,
    ...(native ? { delegation: { tools: native.tools, host: { call: native.call } } } : {}),
    workspace: native ? native.workspace(shell.workspace()) : shell.workspace(),
    progress: async (update) => host.progress(task.threadId, task.threadId, update),
    projectInstructions,
  });
  if (signal.aborted) return interrupted;
  if (result === null) throw new Error("Child needs to resume.");
  return { status: "completed", result, edits: workspace ? await workspace.changes() : [] };
}
