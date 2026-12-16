import { execute, interrupted, type Assignment, type ChildResult } from "./child.ts";
import { excluded, manifest, type Manifest } from "./fork.ts";
import { applyEdits, changes, overlay, proposalKey, readTree, type Edit } from "./proposal.ts";
import type { Files, Replacements } from "./peerRpc.ts";
import boardModule from "nanocode-ts/nanocode_board.wasm";
import { delegation as makeDelegation } from "./delegate.ts";
import type { Contracts } from "nanocode-ts";
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import type { DurableObjectStorage } from "@cloudflare/workers-types";
import type { ModelSelection } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { Bash, SqlFileSystem } from "nanocode-ts/bash";
import { Sql } from "nanocode-ts/cloudflare";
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

export const inference = (env: Env): Inference | undefined =>
  env.T3_ADMIN
    ? { loader: (env as Hosted).LOADER, connect: codexSocket(env as Hosted) }
    : env.CODEX_RELAY_PORT && env.CODEX_RELAY_TOKEN
      ? { port: Number(env.CODEX_RELAY_PORT), token: env.CODEX_RELAY_TOKEN }
      : env.OPENAI_API_KEY
        ? { key: env.OPENAI_API_KEY }
        : undefined;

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
  private readonly sql = Sql.create(this.ctx.storage);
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
    this.childRun ??= execute(this.env, this.ctx.storage, input, this.controller.signal)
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
  private checkSource(run: string, id: string) {
    const { kv } = this.ctx.storage;
    const version = kv.get<number>("revision") ?? 0;
    const key = batchKey(id) + ":revision";
    const pinned = kv.get<number>(key);
    if (kv.get<Job>("job")?.requestId !== run || (pinned ?? version) !== version)
      throw new Error("The parent snapshot has changed.");
    if (pinned === undefined) kv.put(key, version);
  }
  async source(run: string, id: string, needs: string[]): Promise<Manifest> {
    this.checkSource(run, id);
    const { kv } = this.ctx.storage;
    const fs = this.filesystem();
    const files = await manifest(
      fs,
      needs.map((need) => kv.get<Edit[]>(proposalKey(need)) ?? []),
    );
    this.checkSource(run, id);
    return files;
  }
  async sourceFile(run: string, id: string, path: string): Promise<Uint8Array> {
    this.checkSource(run, id);
    if (path.split("/").some((part) => !part || part === "." || part === ".." || excluded(part)))
      throw new Error("Invalid snapshot path.");
    const bytes = await this.filesystem().read("/workspace/" + path);
    this.checkSource(run, id);
    return bytes;
  }
  async saveChildEdits(run: string, id: string, edits: Edit[]) {
    this.checkSource(run, id);
    if (edits.length) this.ctx.storage.kv.put(proposalKey(id), edits);
  }
  // All children of a call share one immutable base. Store only changed paths per child.
  async checkout(run: string, id: string, needs: string[]): Promise<Files> {
    const { kv } = this.ctx.storage;
    if (kv.get<Job>("job")?.requestId !== run) throw new Error("Inactive parent.");
    const key = batchKey(id);
    let base = kv.get<Files>(key);
    if (!base) {
      base = await this.ctx.blockConcurrencyWhile(async () => {
        try {
          const snapshot = await readTree((await this.shell()).fs);
          kv.put(key, snapshot);
          return snapshot;
        } catch {
          return undefined;
        }
      });
      if (!base) throw new Error("Could not read project snapshot.");
    }
    return overlay(
      base,
      needs.map((need) => kv.get<Edit[]>(proposalKey(need)) ?? []),
    );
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
  private driving = false;
  transaction(
    id: string,
    kind: Contracts.SqlKind,
    operation: string,
    statements: Contracts.Statement[],
    access?: Contracts.SqlAccess,
  ) {
    if (this.ctx.storage.kv.get<Job>("job")?.requestId !== id) throw new Error("Superseded turn");
    if (access === "write" && operation.startsWith("files.")) {
      const { kv } = this.ctx.storage;
      kv.put("revision", (kv.get<number>("revision") ?? 0) + 1);
    }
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
    const auth = inference(this.env);
    if (!auth) throw new Error("Missing inference credentials");
    const progress = async (update: Progress) => {
      await host.progress(job.threadId, job.requestId, update);
    };
    const workspace =
      "loader" in auth
        ? nativeTests(shell.workspace(), shell.fs, (command, files) =>
            host.nativeTest(command, files),
          )
        : shell.workspace();
    const targets = this.env.T3_PEER || this.env.T3_OPUS ? await host.targets() : [];
    const delegation = makeDelegation(
      boardModule,
      sql,
      targets,
      job.requestId,
      (id, input, dependencies) =>
        host.delegate(job.threadId, job.requestId, id, input, dependencies),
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
