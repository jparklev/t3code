import { execute, interrupted, type Assignment, type ChildResult } from "./child.ts";
import { openRevision, publish } from "./revisions.ts";
import { applyEdits, changes, proposalKey, validate, type Edit } from "./proposal.ts";
import { cloud, type Files, type Replacements } from "./peerRpc.ts";
import boardModule from "nanocode-ts/nanocode_board.wasm";
import { coordinate, delegation as makeDelegation } from "./delegate.ts";
import { Board, type Contracts } from "nanocode-ts";
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import type { DurableObjectStorage } from "@cloudflare/workers-types";
import type { ModelSelection } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { Bash, SqlFileSystem } from "nanocode-ts/bash";
import { Cas, Sql } from "nanocode-ts/cloudflare";
import psh from "nanocode-ts/psh.wasm";
import { runAgent, type Inference } from "./agent.ts";
import { codexSocket, type Hosted } from "./hosted.ts";
import { nativeTests } from "./machine.ts";
import type { Row } from "./timeline.ts";
import type { Env } from "./worker.ts";

export type Job = {
  threadId: string;
  requestId: string;
  session: string;
  prompt: string;
  selection: ModelSelection;
};
export type Answer = { ok: boolean; text: string };

// Inference by T3 provider instance. Each configured credential enables one.
export function inference(env: Env): Record<string, Inference> {
  const codex = env.T3_ADMIN
    ? { loader: (env as Hosted).LOADER, connect: codexSocket(env as Hosted) }
    : env.CODEX_RELAY_PORT && env.CODEX_RELAY_TOKEN
      ? { port: Number(env.CODEX_RELAY_PORT), token: env.CODEX_RELAY_TOKEN }
      : env.OPENAI_API_KEY
        ? { key: env.OPENAI_API_KEY }
        : undefined;
  return {
    ...(codex ? { codex } : {}),
    ...(env.T3_OPUS ? { [cloud.modelSelection.instanceId]: { opus: env.T3_OPUS } } : {}),
  };
}

const now = () => DateTime.toEpochMillis(DateTime.nowUnsafe());

// Copy the prototype's scoped SQL filesystem once, including virtual Git. Leave its original intact.
const tables = ["nanocode_files", "nanocode_file_chunks", "nanocode_file_sources"];
function legacy(storage: DurableObjectStorage, id: string) {
  const { sql } = storage;
  return tables.flatMap((table) =>
    sql.exec("SELECT 1 FROM sqlite_schema WHERE name=?", table).toArray().length
      ? [
          {
            table,
            rows: Array.from(sql.exec("SELECT * FROM " + table + " WHERE scope = ?", id).raw()),
          },
        ]
      : [],
  );
}

export async function openProject(storage: DurableObjectStorage, env: Env, id: string) {
  const project = env.PROJECT.getByName(id);
  const key = "project:" + id;
  if (!storage.kv.get(key)) {
    await project.initialize(id, legacy(storage, id));
    storage.kv.put(key, true);
  }
  return project;
}

const batchKey = (id: string) => "base:" + id.slice(0, id.lastIndexOf(":"));
// One writer per checkout. The T3 run ID is also Nanocode's durable request ID.
export class Project extends DurableObject<Env> {
  private readonly sql = Sql.create(this.ctx.storage, {
    observe: ({ operation, rows_written }) => {
      if (rows_written && operation.startsWith("files.")) {
        const { kv } = this.ctx.storage;
        kv.put("revision", (kv.get<number>("revision") ?? 0) + 1);
      }
    },
  });
  private store(project = this.ctx.storage.kv.get<string>("projectId")!) {
    const bucket = this.env.REVISIONS;
    return Cas.r2(
      {
        get: (key) => bucket.get(key),
        put: (key, data) => bucket.put(key, data, { onlyIf: { etagDoesNotMatch: "*" } }),
      },
      { prefix: "v1/" + encodeURIComponent(project) + "/" },
    );
  }

  private filesystem() {
    const scope = this.ctx.storage.kv.get<string>("projectId");
    if (!scope) throw new Error("Missing project");
    return SqlFileSystem.create(this.sql, { scope });
  }
  private shell() {
    return Bash.create({ fs: this.filesystem(), cwd: "/workspace", psh });
  }
  async initialize(id: string, seed: ReturnType<typeof legacy>) {
    if (this.ctx.storage.kv.get("initialized")) return;
    this.ctx.storage.kv.put("projectId", id);
    const shell = await this.shell();
    await shell.fs.stat("/workspace");
    this.ctx.storage.transactionSync(() => {
      for (const { table, rows } of seed) {
        if (!tables.includes(table)) throw new Error("Invalid project table");
        for (const row of rows)
          this.ctx.storage.sql.exec(
            "INSERT OR REPLACE INTO " + table + " VALUES (" + row.map(() => "?").join(",") + ")",
            ...row,
          );
      }
      this.ctx.storage.kv.put("initialized", true);
    });
  }
  async exec(command: string) {
    const { exitCode, stdout } = await (await this.shell()).exec(command);
    return { exitCode, stdout };
  }
  async entries(prefix: string) {
    const { fs } = await this.shell();
    const entries = [];
    for (const name of await fs.list("/workspace/" + prefix)) {
      if (name === ".git") continue;
      const path = prefix + name;
      const stat = await fs.stat("/workspace/" + path);
      if (stat) entries.push({ path, kind: stat.kind });
    }
    return { entries, truncated: false };
  }
  async read(path: string, allowMissing: boolean) {
    const { fs } = await this.shell();
    if (allowMissing && !(await fs.stat(path))) return null;
    return fs.read(path);
  }
  async writeFile(path: string, contents: string) {
    await (await this.shell()).writeFile(path, contents);
  }
  // A cloud child is a separate instance in the PROJECT namespace, never the
  // parent's object. Its only access to parent data is through the lazy source.
  private childRun: Promise<ChildResult> | undefined;
  private readonly controller = new AbortController();
  async runChild(input: Assignment): Promise<ChildResult> {
    const { kv } = this.ctx.storage;
    const saved = kv.get<ChildResult>("result");
    if (saved) return saved;
    this.childRun ??= execute(
      this.env,
      this.ctx.storage,
      input,
      this.controller.signal,
      this.store(input.projectId),
    )
      .then((result) => {
        if (this.controller.signal.aborted) return interrupted;
        kv.put("result", result);
        return result;
      })
      .finally(() => {
        this.childRun = undefined;
      });
    return this.childRun;
  }
  async stopChild() {
    this.ctx.storage.kv.put("result", interrupted);
    this.controller.abort();
  }
  private publishing: { version: number; result: Promise<string> } | undefined;
  private assertActive(run: string) {
    if (this.ctx.storage.kv.get<Job>("job")?.requestId !== run) throw new Error("Inactive parent.");
  }
  // Pin one immutable revision per Board call, even across evictions. Reuse the
  // latest published revision across calls while the SQL checkout is unchanged.
  async source(run: string, id: string, needs: string[]) {
    this.assertActive(run);
    const { kv } = this.ctx.storage;
    const key = batchKey(id);
    let revision = kv.get<string>(key);
    if (!revision) {
      const version = kv.get<number>("revision") ?? 0;
      const head = kv.get<{ version: number; revision: string }>("head");
      if (head?.version === version) revision = head.revision;
      else {
        if (this.publishing?.version !== version) {
          const result = publish(this.store(), this.filesystem()).finally(() => {
            if (this.publishing?.version === version) this.publishing = undefined;
          });
          this.publishing = { version, result };
        }
        revision = await this.publishing.result;
        this.assertActive(run);
        if ((kv.get<number>("revision") ?? 0) !== version)
          throw new Error("Project changed during snapshot.");
        kv.put("head", { version, revision });
      }
      kv.put(key, revision);
    }
    return { revision, edits: needs.map((need) => kv.get<Edit[]>(proposalKey(need)) ?? []) };
  }
  async saveChildEdits(run: string, id: string, edits: Edit[]) {
    this.assertActive(run);
    if (edits.length) this.ctx.storage.kv.put(proposalKey(id), edits);
  }
  // Linked machines receive a bounded UTF-8 copy of the same base and overlays.
  async checkout(run: string, id: string, needs: string[]): Promise<Files> {
    const { revision, edits } = await this.source(run, id, needs);
    const { files, read, links } = await openRevision(this.store(), revision, edits);
    if (links || files.length > 1024 || files.reduce((n, f) => n + f.size, 0) > 512 * 1024)
      throw new Error("Project exceeds linked machine limits.");
    const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    const result = await Promise.all(
      files.map(async ({ path, text }) => ({
        path,
        text: text ?? decoder.decode(await read(path)),
      })),
    );
    validate(result);
    return result;
  }
  async propose(run: string, id: string, needs: string[], files: Replacements) {
    const key = proposalKey(id);
    const { kv } = this.ctx.storage;
    const saved = kv.get<Edit[]>(key);
    if (saved) return saved;
    const edits = changes(await this.checkout(run, id, needs), files);
    if (edits.length) kv.put(key, edits);
    return edits;
  }
  async decide(key: string, accept: boolean) {
    if (!key.startsWith("proposal:")) return "Unknown proposal.";
    const storage = this.ctx.storage;
    try {
      return await storage.transaction(async (txn) => {
        const saved = await txn.get<Edit[] | boolean>(key);
        if (typeof saved === "boolean")
          return saved === accept ? null : "Proposal already resolved.";
        if (!Array.isArray(saved) || !saved.length) return "Unknown proposal.";
        if (accept) await applyEdits((await this.shell()).fs, saved);
        await txn.put(key, accept);
        return null;
      });
    } catch (error) {
      return error instanceof Error ? error.message : "Could not apply this proposal.";
    }
  }
  // A restarted model can generate a fresh tool ID and reword the whole plan.
  // Finish the outstanding Board batch before accepting another one for this run.
  private coordinating = false;
  async delegate(run: string, call: string, input: unknown) {
    this.assertActive(run);
    if (this.coordinating)
      return { error: "A delegation is already running. Group parallel tasks in one call." };
    const { kv } = this.ctx.storage;
    const { threadId } = kv.get<Job>("job")!;
    const key = "batch:" + run;
    const pending = kv.get<{ call: string; input: unknown }>(key) ?? { call, input };
    kv.put(key, pending);
    this.coordinating = true;
    try {
      const board = await Board.open({
        module: boardModule,
        sql: this.sql,
        scope: "agents",
        actor: "agent:coordinator",
      });
      try {
        const host = this.env.ENVIRONMENT.getByName("default");
        const result = await coordinate(
          board,
          "delegate:" + run + ":" + pending.call,
          pending.input,
          async (id, task, needs) => host.delegate(threadId, run, id, task, needs),
        );
        kv.delete(key);
        return pending.call === call
          ? result
          : {
              note: "Recovered the interrupted delegation. Your new plan was not started. Check these results before requesting more work.",
              result,
            };
      } finally {
        await board.close();
      }
    } finally {
      this.coordinating = false;
    }
  }
  private driving = false;
  transaction(
    id: string,
    kind: Contracts.SqlKind,
    operation: string,
    statements: Contracts.Statement[],
    access?: Contracts.SqlAccess,
  ) {
    if (this.ctx.storage.kv.get<Job>("job")?.requestId !== id) throw new Error("Superseded turn");
    return this.sql.transaction(kind, operation, statements, access);
  }
  async start(job: Job) {
    const { storage } = this.ctx;
    if (this.driving && storage.kv.get<Job>("job")?.requestId === job.requestId) return;
    storage.kv.put("job", job);
    await this.resume(job);
  }
  private async resume(job: Job) {
    const { storage } = this.ctx;
    await storage.setAlarm(now() + (this.env.T3_ADMIN ? 30000 : 5000));
    if (this.driving) return;
    this.driving = true;
    this.ctx.waitUntil(
      this.drive(job).finally(() => {
        this.driving = false;
      }),
    );
  }
  override async alarm() {
    const job = this.ctx.storage.kv.get<Job>("job");
    if (job) await this.resume(job);
  }
  private async drive(job: Job) {
    const { storage } = this.ctx;
    const projectId = storage.kv.get<string>("projectId")!;
    const attempts = storage.kv.get<number>("attempts") ?? 0;
    storage.kv.put("attempts", attempts + 1);
    const result =
      attempts >= 4
        ? { ok: false, text: "Nanocode could not recover this turn after four attempts." }
        : await this.env.RUNNER.run(projectId, job);
    if (!result) return;
    const pending = storage.kv.get<{ call: string; input: unknown }>("batch:" + job.requestId);
    if (pending && attempts < 4) await this.delegate(job.requestId, pending.call, pending.input);
    storage.kv.delete("batch:" + job.requestId);
    await this.env.ENVIRONMENT.getByName("default").finish(job.threadId, job.requestId, result);
    for (const [key] of storage.kv.list({ prefix: "base:delegate:" + job.requestId + ":" }))
      storage.kv.delete(key);
    storage.kv.delete("attempts");
    if (storage.kv.get<Job>("job")?.requestId === job.requestId) {
      storage.kv.delete("job");
      await storage.deleteAlarm();
    } else {
      await storage.setAlarm(now());
    }
  }
}

export type Progress = { type: "ready" } | { type: "rows"; rows: Row[] };

// A service binding keeps inference off the scheduler and out of project alarm handlers.
// Only an active run can access its project's Nanocode journal and workspace.
export class TurnRunner extends WorkerEntrypoint<Env> {
  async run(projectId: string, job: Job): Promise<Answer | null> {
    const project = this.env.PROJECT.getByName(projectId);
    const sql: Contracts.SqlHost = {
      sole_writer: true,
      value_limit: Sql.valueLimitBytes,
      // Nanocode distinguishes a native Promise from the Workers RPC thenable.
      transaction: async (kind, operation, statements, access) =>
        project.transaction(job.requestId, kind, operation, statements, access),
    };
    const shell = await Bash.create({
      fs: SqlFileSystem.create(sql, { scope: projectId }),
      cwd: "/workspace",
      psh,
    });
    const host = this.env.ENVIRONMENT.getByName("default");
    const auth = inference(this.env)[job.selection.instanceId];
    if (!auth) throw new Error("Missing inference credentials");
    const progress = async (update: Progress) => {
      await host.progress(job.threadId, job.requestId, update);
    };
    const workspace = this.env.T3_ADMIN
      ? nativeTests(shell.workspace(), shell.fs, (command, files) =>
          host.nativeTest(command, files),
        )
      : shell.workspace();
    const targets = this.env.T3_PEER || this.env.T3_OPUS ? await host.targets() : [];
    const delegation = makeDelegation(targets, async (call, input) =>
      project.delegate(job.requestId, call, input),
    );
    try {
      const text = await runAgent({
        ...job,
        sql,
        workspace,
        inference: auth,
        progress,
        ...(delegation ? { delegation } : {}),
      });
      return text === null ? null : { ok: true, text };
    } catch (error) {
      const cause = error instanceof Error ? error.name : "Unknown";
      return {
        ok: false,
        text: "Nanocode could not complete the turn (" + cause + "). Check the model connection.",
      };
    }
  }
}
