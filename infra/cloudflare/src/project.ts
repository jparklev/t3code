import * as NodeBuffer from "node:buffer";
import { unpack } from "../cloud-test/commands.ts";
import { checkoutStream, withOverlay } from "./checkout.ts";
import { feedbackTool, fleetBoardTool, parseFeedbackInput } from "./feedback.ts";
import {
  appendEvent,
  buildClimbArtifactHtml,
  climbDoName,
  climbLegDoName,
  climbStartTool,
  climbStatusTool,
  climbStopTool,
  evaluateCandidate,
  isBetter,
  isClimbId,
  keepEdits,
  latestClimbId,
  loadClimbState,
  newClimbId,
  parseClimbStartInput,
  runClimbLeg,
  saveClimbState,
  type ClimbSpec,
  type ClimbState,
} from "./climb.ts";
import { watchSetTool } from "./schedule.ts";
import {
  chatAttachmentKey,
  copyFromHand,
  copyFromHandTool,
  makeParents,
  isChatAttachmentId,
  publishArtifact,
  publishArtifactTool,
} from "./artifacts.ts";
import { PUBLISH_ARTIFACT_TOOL_NAME } from "../../../packages/shared/src/htmlRender.ts";
import { threadTools } from "./threads.ts";
import { History } from "./history.ts";
import { fork, merge, type Update } from "./fork.ts";
import { projectTools, memory } from "./memory.ts";
import { execute, interrupted, type Assignment, type ChildResult } from "./child.ts";
import { openRevision, publish } from "./revisions.ts";
import { applyEdits, changes, proposalKey, validate, type Edit } from "./proposal.ts";
import { cloud, type Files, type Replacements, type Target } from "./peerRpc.ts";
import boardModule from "nanocode-ts/nanocode_board.wasm";
import nanocode from "nanocode-ts/nanocode_wasm.wasm";
import { coordinate, delegation as makeDelegation } from "./delegate.ts";
import { Board, type Contracts } from "nanocode-ts";
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import type { DurableObjectStorage } from "@cloudflare/workers-types";
import {
  PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
  type ChatAttachment,
  type ModelSelection,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { Bash, SqlFileSystem } from "nanocode-ts/bash";
import { Cas, Sql } from "nanocode-ts/cloudflare";
import psh from "nanocode-ts/psh.wasm";
import { isTerminalTurnError, runAgent, type Inference } from "./agent.ts";
import {
  RPC_DIRECT_LIMIT,
  bytesToStream,
  decodeRpcStream,
  encodeRpcStream,
  estimateBytes,
  readRpcBytes,
} from "./rpcStream.ts";
import { codexSocket, planModel, type Hosted } from "./hosted.ts";
import { execution } from "./execution.ts";
import { connectHands, createLocalHand, type HandExecutor } from "./machine.ts";
import { discoverProjectSkills, resolveInstructions, type HomeBundle } from "./instructions.ts";
import { createShell } from "./shell.ts";
import type { Row } from "./timeline.ts";
import type { Env } from "./worker.ts";

export type Job = {
  projectId: string;
  threadId: string;
  requestId: string;
  launchSeq?: number;
  session: string;
  prompt: string;
  attachments?: readonly ChatAttachment[];
  fromAgent?: boolean;
  selection: ModelSelection;
};
export type Answer = { ok: boolean; text: string; conflict?: Edit[] };
export type RunOutcome = Answer | { continue: true } | null;

const MAX_CONSECUTIVE_FAILURES = 6;
const STALL_TIMEOUT_MS = 90_000;
const MAX_RUNNER_SLICE_MS = 13 * 60_000;
const COOP_SLICE_MS = 10 * 60_000;

function isMergeRejection(error: unknown) {
  return (
    error instanceof Error &&
    /^(Another turn changed |Cannot merge |Unsafe parent |Invalid checkout path|Turn changes exceed |Proposal exceeds |Conflicting |Inactive parent|Workspace recovery required)/.test(
      error.message,
    )
  );
}

function clearTurnTables(storage: DurableObjectStorage, requestId: string) {
  for (const table of ["t3_overlay", "t3_staged", "t3_progress"]) {
    if (storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name=?", table).toArray().length)
      storage.sql.exec(`DELETE FROM ${table} WHERE scope=?`, requestId);
  }
}

// Inference by T3 provider instance. Each configured credential enables one.
export function inference(env: Env): Record<string, Inference> {
  const codex = env.T3_ADMIN
    ? {
        loader: (env as Hosted).LOADER,
        connect: codexSocket(env as Hosted),
        dispatch: planModel(env as Hosted, "codex"),
      }
    : env.CODEX_RELAY_PORT && env.CODEX_RELAY_TOKEN
      ? { port: Number(env.CODEX_RELAY_PORT), token: env.CODEX_RELAY_TOKEN }
      : env.OPENAI_API_KEY
        ? { key: env.OPENAI_API_KEY }
        : undefined;
  const claude = env.T3_OPUS
    ? { opus: env.T3_OPUS, ...(env.LOADER ? { loader: env.LOADER } : {}) }
    : env.T3_ADMIN && env.T3_CLAUDE_PLAN === "1"
      ? {
          claudePlan: planModel(env as Hosted, "claude"),
          ...(env.LOADER ? { loader: env.LOADER } : {}),
        }
      : undefined;
  const neon = env.T3_NEON
    ? { neon: env.T3_NEON, ...(env.LOADER ? { loader: env.LOADER } : {}) }
    : env.T3_ADMIN && env.T3_ANTIGRAVITY_PLAN === "1"
      ? {
          neonPlan: planModel(env as Hosted, "antigravity"),
          ...(env.LOADER ? { loader: env.LOADER } : {}),
        }
      : undefined;
  return {
    ...(codex ? { codex } : {}),
    ...(claude ? { [cloud.modelSelection.instanceId]: claude } : {}),
    ...(neon ? { antigravity: neon } : {}),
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

type Snapshot = { revision: string; git: string; version: number };
type Running = { threadId: string; base: Snapshot; gen?: number };
type PendingFinish = {
  projectId: string;
  threadId: string;
  requestId: string;
  result: Answer;
  exhausted: boolean;
  delivered?: boolean;
};
function revisionStore(env: Env, project: string) {
  const bucket = env.REVISIONS;
  return Cas.r2(
    {
      get: (key) => bucket.get(key),
      put: (key, data) => bucket.put(key, data, { onlyIf: { etagDoesNotMatch: "*" } }),
    },
    { prefix: "v1/" + encodeURIComponent(project) + "/" },
  );
}
export const threadObject = (env: Env, id: string) => env.PROJECT.getByName("thread:" + id);
const batchKey = (id: string) => "base:" + id.slice(0, id.lastIndexOf(":"));
// One namespace, disjoint IDs. Project UUIDs own checkouts, thread: IDs own
// their journals and alarms, and child: IDs own one delegated assignment.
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
    return revisionStore(this.env, project);
  }
  // Git includes historical and excluded content. It stays in project SQLite.
  private gitStore(): SqlFileSystem.BlobStore {
    const fs = SqlFileSystem.create(this.sql, { scope: "git-packs" });
    return {
      get: async (key) => fs.read("/" + key.replace("/", "-")),
      put: async (key, data) => {
        const path = "/" + key.replace("/", "-");
        if (!(await fs.stat(path))) await fs.write(path, data);
      },
    };
  }
  async gitObject(key: string): Promise<Uint8Array | ReadableStream<Uint8Array> | null> {
    const data = await this.gitStore().get(key);
    return data && data.byteLength > RPC_DIRECT_LIMIT ? bytesToStream(data) : data;
  }
  async memory(run: string, input: unknown, gen?: number) {
    this.assertActive(run, gen);
    return memory(this.ctx.storage, input);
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
  async read(
    path: string,
    allowMissing: boolean,
  ): Promise<Uint8Array | ReadableStream<Uint8Array> | null> {
    const { fs } = await this.shell();
    const stat = await fs.stat(path);
    if (allowMissing && stat?.kind !== "file") return null;
    const data = await fs.read(path);
    return data.byteLength > RPC_DIRECT_LIMIT ? bytesToStream(data) : data;
  }
  async seed(bytes: Uint8Array) {
    return this.exclusive(async () => {
      const fs = this.filesystem();
      if (!this.idle() || (await fs.list("/workspace")).some((name) => name !== ".git"))
        throw new Error("Seed requires an empty, idle project.");
      const { files } = await unpack(bytes);
      const dirs = new Set<string>();
      const writes = Array.from(files, (file) => {
        const path = "/workspace/" + file.path;
        for (let i = path.indexOf("/", 11); i >= 0; i = path.indexOf("/", i + 1))
          dirs.add(path.slice(0, i));
        return { path, mtime: now(), data: file.bytes, mode: file.mode & 0o111 ? 0o755 : 0o644 };
      });
      await this.ctx.storage.transaction(async () => {
        if ((await fs.writeMany([...dirs], writes)).length)
          throw new Error("Invalid project tree.");
      });
      return { count: writes.length };
    });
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
        if (
          this.ctx.storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name='t3_overlay'").toArray()
            .length
        )
          this.ctx.storage.sql.exec("DELETE FROM t3_overlay WHERE scope=?", input.threadId);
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
  // Durable /climb coordinator & disposable leg methods on disjoint climb: / climb-leg: DOs.
  private readonly climbActive = new Set<number>();
  async climbStart(
    spec: ClimbSpec,
    baseFiles: Record<string, string>,
    baselineScore: number | null,
  ) {
    const startedAt = now();
    const state: ClimbState = {
      spec,
      status: "running",
      startedAt,
      updatedAt: startedAt,
      baselineScore,
      bestScore: baselineScore,
      baseFiles,
      bestFiles: { ...baseFiles },
      legsLaunched: 0,
      legsCompleted: 0,
      activeSlots: {},
      events: [],
    };
    if (baselineScore !== null) {
      appendEvent(state, {
        ts: startedAt,
        kind: "baseline",
        score: baselineScore,
        best: baselineScore,
        note: "Initial baseline evaluation",
      });
    }
    this.ctx.storage.kv.put("climb", state);
    await saveClimbState(this.env.REVISIONS, state);
    await this.ctx.storage.setAlarm(now() + 15_000);
    await this.climbTick();
    return {
      status: state.status,
      baselineScore: state.baselineScore,
      bestScore: state.bestScore,
    };
  }
  async climbRead(): Promise<ClimbState | null> {
    return this.ctx.storage.kv.get<ClimbState>("climb") ?? null;
  }
  async climbReportEval(
    slot: number,
    leg: number,
    model: string,
    candidateFiles: Record<string, string>,
    score: number | null,
    ok: boolean,
  ): Promise<{ bestScore: number | null; promoted: boolean }> {
    const state = this.ctx.storage.kv.get<ClimbState>("climb");
    if (!state) return { bestScore: null, promoted: false };
    let promoted = false;
    const ts = now();
    if (ok && score !== null && isBetter(score, state.bestScore, state.spec.direction)) {
      state.bestScore = score;
      state.bestFiles = { ...candidateFiles };
      promoted = true;
      appendEvent(state, {
        ts,
        kind: "promote",
        slot,
        leg,
        model,
        score,
        best: state.bestScore,
        note: "New global best",
      });
    } else {
      appendEvent(state, {
        ts,
        kind: "eval",
        slot,
        leg,
        model,
        ...(score !== null ? { score } : {}),
        ...(state.bestScore !== null ? { best: state.bestScore } : {}),
        ...(ok ? {} : { note: "Eval failed" }),
      });
    }
    this.ctx.storage.kv.put("climb", state);
    await saveClimbState(this.env.REVISIONS, state);
    return { bestScore: state.bestScore, promoted };
  }
  private async maybeEmitClimbProposal(state: ClimbState) {
    if (state.proposalEmitted) return;
    const edits = keepEdits(state.baseFiles, state.bestFiles);
    if (!edits.length) return;
    if (
      state.baselineScore !== null &&
      state.bestScore !== null &&
      !isBetter(state.bestScore, state.baselineScore, state.spec.direction)
    )
      return;
    state.proposalEmitted = true;
    const unit = state.spec.unit ? ` ${state.spec.unit}` : "";
    const title = `Climb best: ${state.baselineScore ?? "—"} → ${state.bestScore ?? "—"}${unit}`;
    await this.env.ENVIRONMENT.getByName("default")
      .emitClimbProposal(
        state.spec.projectId,
        state.spec.threadId,
        state.spec.runId,
        state.spec.climbId,
        title,
        edits,
      )
      .catch(() => {});
  }
  async climbStop() {
    const state = this.ctx.storage.kv.get<ClimbState>("climb");
    if (!state) return { error: "Unknown climb." };
    if (state.status === "running") {
      state.status = "stopped";
      appendEvent(state, { ts: now(), kind: "stop", note: "Stopped by request" });
    }
    const active = Object.values(state.activeSlots);
    state.activeSlots = {};
    this.climbActive.clear();
    await this.maybeEmitClimbProposal(state);
    this.ctx.storage.kv.put("climb", state);
    await saveClimbState(this.env.REVISIONS, state);
    await this.ctx.storage.deleteAlarm();
    await Promise.allSettled(active.map((s) => this.env.PROJECT.getByName(s.legId).stopClimbLeg()));
    return {
      ok: true,
      status: state.status,
      baselineScore: state.baselineScore,
      bestScore: state.bestScore,
      legsCompleted: state.legsCompleted,
      proposalEmitted: Boolean(state.proposalEmitted),
    };
  }
  private async climbLegDone(
    slot: number,
    leg: number,
    model: string,
    outcome: {
      status: "completed" | "reset" | "timeout" | "stopped" | "failed";
      evals: number;
      bestScore: number | null;
      note: string;
    },
  ) {
    this.climbActive.delete(slot);
    const state = this.ctx.storage.kv.get<ClimbState>("climb");
    if (!state) return;
    delete state.activeSlots[String(slot)];
    state.legsCompleted++;
    appendEvent(state, {
      ts: now(),
      kind: outcome.status === "reset" ? "reset" : "leg_end",
      slot,
      leg,
      model,
      ...(state.bestScore !== null ? { best: state.bestScore } : {}),
      note: `${outcome.status} (${outcome.evals} evals): ${outcome.note}`.slice(0, 200),
    });
    const done =
      state.status !== "running" ||
      (state.legsLaunched >= state.spec.maxLegs && Object.keys(state.activeSlots).length === 0);
    if (done && state.status === "running") {
      state.status = "completed";
      appendEvent(state, {
        ts: now(),
        kind: "complete",
        ...(state.bestScore !== null ? { best: state.bestScore } : {}),
        note: `Completed ${state.legsCompleted} legs`,
      });
      await this.maybeEmitClimbProposal(state);
      await this.ctx.storage.deleteAlarm();
    }
    this.ctx.storage.kv.put("climb", state);
    await saveClimbState(this.env.REVISIONS, state);
    if (state.status === "running") await this.climbTick();
  }
  private async climbTick() {
    const state = this.ctx.storage.kv.get<ClimbState>("climb");
    if (!state || state.status !== "running") return;
    // Clear stale slots after DO eviction.
    for (const key of Object.keys(state.activeSlots)) {
      const slotNum = Number(key);
      if (!this.climbActive.has(slotNum)) delete state.activeSlots[key];
    }
    const { spec } = state;
    let launched = false;
    for (let slot = 0; slot < spec.workers; slot++) {
      if (state.legsLaunched >= spec.maxLegs) break;
      if (this.climbActive.has(slot) || state.activeSlots[String(slot)]) continue;
      const leg = ++state.legsLaunched;
      const selection = spec.models[(slot + leg - 1) % spec.models.length]!;
      const legId = climbLegDoName(spec.climbId, slot, leg);
      const startedAt = now();
      state.activeSlots[String(slot)] = { leg, legId, model: selection.model, startedAt };
      this.climbActive.add(slot);
      appendEvent(state, {
        ts: startedAt,
        kind: "leg_start",
        slot,
        leg,
        model: selection.model,
        ...(state.bestScore !== null ? { best: state.bestScore } : {}),
      });
      launched = true;
      const seedFiles = { ...state.bestFiles };
      const seedScore = state.bestScore;
      const baseFiles = state.baseFiles;
      this.ctx.waitUntil(
        this.env.PROJECT.getByName(legId)
          .runClimbLeg({
            spec,
            slot,
            leg,
            legId,
            selection,
            baseFiles,
            seedFiles,
            seedScore,
          })
          .then((outcome) => this.climbLegDone(slot, leg, selection.model, outcome))
          .catch((error) =>
            this.climbLegDone(slot, leg, selection.model, {
              status: "failed",
              evals: 0,
              bestScore: seedScore,
              note: error instanceof Error ? error.message : "Leg crashed.",
            }),
          ),
      );
    }
    if (launched) {
      this.ctx.storage.kv.put("climb", state);
      await saveClimbState(this.env.REVISIONS, state);
    }
    if (state.status === "running") await this.ctx.storage.setAlarm(now() + 20_000);
  }
  async runClimbLeg(input: {
    spec: ClimbSpec;
    slot: number;
    leg: number;
    legId: string;
    selection: ModelSelection;
    baseFiles: Record<string, string>;
    seedFiles: Record<string, string>;
    seedScore: number | null;
  }) {
    const inf = inference(this.env);
    const legAuth = inf[input.selection.instanceId];
    if (!legAuth) throw new Error(`Model ${input.selection.model} is unavailable.`);
    const refSelection = input.selection;
    const refAuth = legAuth;
    const coord = this.env.PROJECT.getByName(climbDoName(input.spec.climbId));
    return runClimbLeg(
      this.env,
      this.ctx.storage,
      Sql.create(this.ctx.storage),
      runAgent,
      createShell,
      this.store(input.spec.projectId),
      {
        ...input,
        inference: legAuth,
        refereeInference: refAuth,
        refereeSelection: refSelection,
        onEval: (candidateFiles, score, ok) =>
          coord.climbReportEval(
            input.slot,
            input.leg,
            input.selection.model,
            candidateFiles,
            score,
            ok,
          ),
        isStopped: async () => (await coord.climbRead())?.status !== "running",
        signal: this.controller.signal,
      },
    );
  }
  async stopClimbLeg() {
    this.controller.abort();
  }
  private assertActive(run: string, gen?: number) {
    const running = this.ctx.storage.kv.get<Running>("active:" + run);
    if (!running) throw new Error("Inactive parent.");
    if (gen !== undefined && running.gen !== undefined && running.gen > gen)
      throw new Error("Superseded turn");
    return running;
  }
  private history() {
    return new History(
      this.ctx.storage,
      this.env.REVISIONS,
      this.ctx.storage.kv.get<string>("projectId")!,
      this.store(),
    );
  }
  private idle() {
    return !Array.from(this.ctx.storage.kv.list({ prefix: "active:" })).length;
  }
  // Serialize publication, restore and GC without holding a DO input gate across R2.
  // The environment already serializes desktop edits and excludes them during turns.
  private maintenance: Promise<unknown> = Promise.resolve();
  private exclusive<T>(work: () => Promise<T>) {
    const next = this.maintenance.then(work);
    this.maintenance = next.catch(() => {});
    return next;
  }
  async listHistory(run: string, gen?: number) {
    const { base } = this.assertActive(run, gen);
    return { base: base.revision, revisions: this.history().list().slice(0, 100) };
  }
  async skills() {
    if (!this.ctx.storage.kv.get("initialized")) return [];
    return discoverProjectSkills(this.filesystem());
  }
  async runGate(script: string): Promise<{ ok: boolean; exitCode: number; output: string }> {
    if (!this.ctx.storage.kv.get("initialized"))
      return { ok: false, exitCode: 1, output: "Project not initialized." };
    const shell = await createShell(this.filesystem(), { python: this.env.PYTHON });
    const controller = new AbortController();
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound gate script execution inside WASM sandbox.
    const timer = setTimeout(() => controller.abort(), 15_000);
    try {
      const result = await shell
        .workspace()
        .run({ command: script, cwd: "/workspace", timeout_ms: 15_000 }, controller.signal);
      return {
        ok: result.exit_code === 0,
        exitCode: result.exit_code,
        output: [result.stdout, result.stderr].filter(Boolean).join("\n").slice(0, 4000),
      };
    } catch (error) {
      return {
        ok: false,
        exitCode: 1,
        output: error instanceof Error ? error.message : "Gate script failed.",
      };
    } finally {
      clearTimeout(timer);
    }
  }
  async headRevision(): Promise<string | null> {
    if (!this.ctx.storage.kv.get("initialized")) return null;
    return this.exclusive(async () => (await this.snapshot()).revision);
  }
  async revisions(restore?: { revision: string; expected: string }) {
    if (!this.ctx.storage.kv.get("initialized")) throw new Error("Unknown project.");
    return this.exclusive(async () => {
      try {
        const history = this.history();
        if (restore && !this.idle()) return { error: "Wait for active turns to finish." };
        const current = await this.snapshot();
        if (restore) {
          if (current.revision !== restore.expected)
            return { error: "Project changed. Refresh the revision list." };
          await history.restore(this.filesystem(), restore.revision);
          this.ctx.storage.kv.delete("head");
        }
        return { current: restore?.revision ?? current.revision, revisions: history.list() };
      } catch {
        return { error: "Unable to read or restore this project revision." };
      }
    });
  }
  // Git cache entries are private to active roots. Only the current pin survives idle time.
  private async pruneGit() {
    const head = this.ctx.storage.kv.get<Snapshot>("head");
    if (!head?.git) return;
    const index = await this.gitStore().get("revision/" + head.git);
    if (!index) return;
    const { packs } = JSON.parse(new TextDecoder().decode(index)) as { packs: { hash: string }[] };
    const keep = new Set(["revision-" + head.git, ...packs.map((p) => "pack-" + p.hash)]);
    const fs = SqlFileSystem.create(this.sql, { scope: "git-packs" });
    for (const name of await fs.list("/")) if (!keep.has(name)) await fs.remove("/" + name);
  }
  private async snapshot() {
    const { kv } = this.ctx.storage;
    const version = kv.get<number>("revision") ?? 0;
    const head = kv.get<Snapshot>("head");
    if (head?.version === version && head.git) return head;
    const fs = this.filesystem();
    const revision = await publish(this.store(), fs);
    const git = await publish(this.gitStore(), fs, true);
    const next = { revision, git, version: kv.get<number>("revision") ?? 0 };
    this.history().record(revision);
    if (!(await this.ctx.storage.getAlarm())) await this.ctx.storage.setAlarm(now() + 86400000);
    kv.put("head", next);
    return next;
  }
  async begin(run: string, threadId: string, gen?: number) {
    return this.exclusive(async () => {
      const { kv } = this.ctx.storage;
      if (kv.get("released:" + run)) throw new Error("Superseded turn");
      const key = "active:" + run;
      const current = kv.get<Running>(key);
      if (current) {
        if (gen !== undefined && current.gen !== undefined && gen < current.gen) {
          throw new Error("Superseded turn");
        }
        if (gen !== undefined && (current.gen === undefined || gen > current.gen)) {
          kv.put(key, { ...current, gen });
        }
        return current.base;
      }
      const base = await this.snapshot();
      kv.put(key, { threadId, base, ...(gen !== undefined ? { gen } : {}) });
      return base;
    });
  }
  async conflict(run: string, edits: Edit[], gen?: number) {
    this.assertActive(run, gen);
    const fs = this.filesystem();
    const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    const rebased: Edit[] = [];
    for (const { path, after } of edits) {
      const full = "/workspace/" + path;
      let dir = "/workspace";
      for (const part of path.split("/").slice(0, -1)) {
        dir += "/" + part;
        const st = await fs.lstat(dir);
        if (st && st.kind !== "directory") return [];
      }
      const stat = await fs.lstat(full);
      if (stat && stat.kind !== "file") return [];
      const before = stat ? decoder.decode(await fs.read(full)) : null;
      if (before !== after) rebased.push({ path, before, after });
    }
    if (new TextEncoder().encode(JSON.stringify(rebased)).length > 128 * 1024) return [];
    await this.saveChildEdits(run, run, rebased);
    return rebased;
  }
  async commit(run: string, updates: Update[], gen?: number) {
    this.assertActive(run, gen);
    const storage = this.ctx.storage;
    if (!updates.length || storage.kv.get("merged:" + run)) return;
    await this.exclusive(() =>
      storage.transaction(async (txn) => {
        this.assertActive(run, gen);
        if (await txn.get("merged:" + run)) return;
        await merge(this.filesystem(), updates);
        await txn.put("merged:" + run, true);
      }),
    );
  }
  async commitStream(run: string, stream: ReadableStream<Uint8Array>, gen?: number) {
    this.assertActive(run, gen);
    const updates = await decodeRpcStream<Update[]>(stream);
    return this.commit(run, updates, gen);
  }
  async release(run: string) {
    return this.exclusive(async () => {
      const { kv } = this.ctx.storage;
      kv.put("released:" + run, true);
      for (const [key] of kv.list({ prefix: "base:delegate:" + run + ":" })) kv.delete(key);
      kv.delete("batch:" + run);
      kv.delete("active:" + run);
      kv.delete("merged:" + run);
    });
  }
  async source(run: string, id: string, needs: string[]) {
    const { base } = this.assertActive(run);
    const { kv } = this.ctx.storage;
    const parent = kv.get<Edit[]>(batchKey(id));
    if (!parent) throw new Error("Missing project revision.");
    return {
      revision: base.revision,
      edits: [parent, ...needs.map((need) => kv.get<Edit[]>(proposalKey(need)) ?? [])],
    };
  }
  async saveChildEdits(run: string, id: string, edits: Edit[]) {
    this.assertActive(run);
    if (edits.length) this.ctx.storage.kv.put(proposalKey(id), edits);
  }
  async saveProposal(id: string, edits: Edit[]) {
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
      return await this.exclusive(() =>
        storage.transaction(async (txn) => {
          const saved = await txn.get<Edit[] | boolean>(key);
          if (typeof saved === "boolean")
            return saved === accept ? null : "Proposal already resolved.";
          if (!Array.isArray(saved) || !saved.length) return "Unknown proposal.";
          if (accept) await applyEdits((await this.shell()).fs, saved);
          await txn.put(key, accept);
          return null;
        }),
      );
    } catch (error) {
      return error instanceof Error ? error.message : "Could not apply this proposal.";
    }
  }
  // A restarted model can generate a fresh tool ID and reword the whole plan.
  // Finish the outstanding Board batch before accepting another one for this run.
  private readonly coordinating = new Set<string>();
  async delegate(run: string, call: string, input: unknown, edits: Edit[], gen?: number) {
    if (this.coordinating.has(run))
      return { error: "A delegation is already running. Group parallel tasks in one call." };
    const { kv } = this.ctx.storage;
    const { threadId } = this.assertActive(run, gen);
    const key = "batch:" + run;
    const pending = kv.get<{ call: string; input: unknown; edits: Edit[] }>(key) ?? {
      call,
      input,
      edits,
    };
    kv.put(key, pending);
    this.coordinating.add(run);
    try {
      const board = await Board.open({
        module: boardModule,
        sql: this.sql,
        scope: "agents",
        actor: "agent:coordinator",
      });
      try {
        const host = this.env.ENVIRONMENT.getByName("default");
        const batch = "delegate:" + run + ":" + pending.call;
        const result = await coordinate(
          board,
          batch,
          pending.input,
          async (id, task, needs) => host.delegate(threadId, run, id, task, needs),
          async () => {
            if (!kv.get("base:" + batch)) kv.put("base:" + batch, pending.edits);
          },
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
      this.coordinating.delete(run);
    }
  }
  async recover(run: string) {
    const pending = this.ctx.storage.kv.get<{ call: string; input: unknown; edits: Edit[] }>(
      "batch:" + run,
    );
    if (pending) await this.delegate(run, pending.call, pending.input, pending.edits);
  }
  private drivingId: string | null = null;
  private drivingGen = 0;
  private driveStarted = 0;
  private lastActivity = 0;
  private assertActiveGen(id: string, gen?: number) {
    const { kv } = this.ctx.storage;
    if (kv.get<Job>("job")?.requestId !== id) throw new Error("Superseded turn");
    if (gen !== undefined && (kv.get<number>("gen") ?? 0) !== gen)
      throw new Error("Superseded turn");
  }
  private async runTransaction(
    id: string,
    gen: number | undefined,
    kind: Contracts.SqlKind,
    operation: string,
    statements: Contracts.Statement[],
    access?: Contracts.SqlAccess,
  ): Promise<Contracts.SqlValue[][][] | ReadableStream<Uint8Array>> {
    this.assertActiveGen(id, gen);
    this.lastActivity = now();
    const result = await this.sql.transaction(kind, operation, statements, access);
    return estimateBytes(result) > RPC_DIRECT_LIMIT ? encodeRpcStream(result) : result;
  }
  async transaction(
    id: string,
    kind: Contracts.SqlKind,
    operation: string,
    statements: Contracts.Statement[],
    access?: Contracts.SqlAccess,
    gen?: number,
  ): Promise<Contracts.SqlValue[][][] | ReadableStream<Uint8Array>> {
    return this.runTransaction(id, gen, kind, operation, statements, access);
  }
  async transactionStream(
    id: string,
    kind: Contracts.SqlKind,
    operation: string,
    stream: ReadableStream<Uint8Array>,
    access?: Contracts.SqlAccess,
    gen?: number,
  ): Promise<Contracts.SqlValue[][][] | ReadableStream<Uint8Array>> {
    this.assertActiveGen(id, gen);
    const statements = await decodeRpcStream<Contracts.Statement[]>(stream);
    return this.runTransaction(id, gen, kind, operation, statements, access);
  }
  noteProgress(requestId: string, gen: number, marks: string[]) {
    const { kv, sql } = this.ctx.storage;
    if (kv.get<Job>("job")?.requestId !== requestId || (kv.get<number>("gen") ?? 0) !== gen) return;
    this.lastActivity = now();
    if (!marks.length) return;
    sql.exec(
      "CREATE TABLE IF NOT EXISTS t3_progress (scope TEXT, mark TEXT, PRIMARY KEY (scope, mark))",
    );
    let advanced = false;
    for (const mark of marks) {
      if (!mark) continue;
      const cur = sql.exec(
        "INSERT OR IGNORE INTO t3_progress(scope, mark) VALUES(?, ?)",
        requestId,
        mark,
      );
      if (cur.rowsWritten > 0) advanced = true;
    }
    if (advanced) {
      kv.put("failures", 0);
      kv.delete("lastFailure");
    }
  }
  saveCompletedReply(requestId: string, gen: number | undefined, text: string) {
    this.assertActiveGen(requestId, gen);
    this.lastActivity = now();
    this.ctx.storage.kv.put("reply:" + requestId, text);
  }
  completedReply(requestId: string, gen?: number): string | null {
    this.assertActiveGen(requestId, gen);
    this.lastActivity = now();
    return this.ctx.storage.kv.get<string>("reply:" + requestId) ?? null;
  }
  noteFailure(requestId: string, gen: number, reason: string) {
    const { kv } = this.ctx.storage;
    if (kv.get<Job>("job")?.requestId !== requestId || (kv.get<number>("gen") ?? 0) !== gen) return;
    this.lastActivity = now();
    kv.put("lastFailure", reason.slice(0, 300));
  }
  async start(job: Job) {
    const { storage } = this.ctx;
    if (this.migrateLegacyAnswers(job)) {
      await this.drainFinishes();
    }
    if (
      storage.kv.get("cancelled:" + job.requestId) ||
      storage.kv.get("done:" + job.requestId) ||
      storage.kv.get<PendingFinish[]>("pendingFinishes")?.some((e) => e.requestId === job.requestId)
    )
      return;
    const cur = storage.kv.get<Job>("job");
    const maxSeq = storage.kv.get<number>("maxLaunchSeq") ?? 0;
    if (job.launchSeq !== undefined && cur?.requestId !== job.requestId && job.launchSeq <= maxSeq)
      return;
    if (cur && cur.requestId !== job.requestId) {
      // Reject stale or unversioned starts while another job is active; only a strictly newer
      // launch sequence (for example after a failed cancel RPC) may supersede it.
      if (
        job.launchSeq === undefined ||
        (cur.launchSeq !== undefined && job.launchSeq <= cur.launchSeq)
      )
        return;
      storage.kv.put("cancelled:" + cur.requestId, true);
      storage.kv.delete("answer:" + cur.requestId);
      storage.kv.delete("steers:" + cur.requestId);
      storage.kv.delete("reply:" + cur.requestId);
      clearTurnTables(storage, cur.requestId);
      if (this.drivingId === cur.requestId) {
        this.drivingId = null;
        this.drivingGen = 0;
      }
    }
    if (this.drivingId === job.requestId && cur?.requestId === job.requestId) return;
    if (job.launchSeq !== undefined && job.launchSeq > maxSeq) {
      storage.kv.put("maxLaunchSeq", job.launchSeq);
    }
    if (cur?.requestId !== job.requestId) {
      storage.kv.put("job", job);
      storage.kv.delete("failures");
      storage.kv.delete("lastFailure");
      storage.kv.delete("reply:" + job.requestId);
    }
    await this.resume(job);
  }
  async cancel(requestId: string) {
    const { storage } = this.ctx;
    storage.kv.put("cancelled:" + requestId, true);
    storage.kv.delete("answer:" + requestId);
    storage.kv.delete("steers:" + requestId);
    storage.kv.delete("reply:" + requestId);
    if (this.drivingId === requestId) {
      this.drivingId = null;
      this.drivingGen = 0;
    }
    if (storage.kv.get<Job>("job")?.requestId === requestId) {
      storage.kv.put("gen", (storage.kv.get<number>("gen") ?? 0) + 1);
      storage.kv.delete("job");
      storage.kv.delete("failures");
      storage.kv.delete("lastFailure");
      if (!storage.kv.get<PendingFinish[]>("pendingFinishes")?.length) {
        await storage.deleteAlarm();
      }
    }
    clearTurnTables(storage, requestId);
  }
  async steer(requestId: string, id: string, text: string) {
    const { storage } = this.ctx;
    if (storage.kv.get("cancelled:" + requestId) || storage.kv.get("done:" + requestId)) return;
    const key = "steers:" + requestId;
    const list = storage.kv.get<{ id: string; text: string }[]>(key) ?? [];
    if (!list.some((item) => item.id === id)) storage.kv.put(key, [...list, { id, text }]);
  }
  async poll(
    requestId: string,
    gen?: number,
  ): Promise<{ cancelled: boolean; steers: { id: string; text: string }[] }> {
    const { storage } = this.ctx;
    const cancelled =
      Boolean(storage.kv.get("cancelled:" + requestId)) ||
      storage.kv.get<Job>("job")?.requestId !== requestId ||
      (gen !== undefined && (storage.kv.get<number>("gen") ?? 0) !== gen);
    if (cancelled) return { cancelled: true, steers: [] };
    this.lastActivity = now();
    const key = "steers:" + requestId;
    const steers = storage.kv.get<{ id: string; text: string }[]>(key) ?? [];
    return { cancelled: false, steers };
  }
  ackSteer(requestId: string, gen: number | undefined, steerId: string) {
    const { storage } = this.ctx;
    if (
      storage.kv.get("cancelled:" + requestId) ||
      storage.kv.get<Job>("job")?.requestId !== requestId ||
      (gen !== undefined && (storage.kv.get<number>("gen") ?? 0) !== gen)
    )
      return;
    const key = "steers:" + requestId;
    const list = storage.kv.get<{ id: string; text: string }[]>(key);
    if (!list?.length) return;
    const next = list.filter((item) => item.id !== steerId);
    if (next.length) storage.kv.put(key, next);
    else storage.kv.delete(key);
  }
  private async resume(job: Job) {
    const { storage } = this.ctx;
    await storage.setAlarm(now() + (this.env.T3_ADMIN ? 30_000 : 5_000));
    if (this.drivingId === job.requestId) {
      const t = now();
      const stalled = t - this.lastActivity > STALL_TIMEOUT_MS;
      const expired = t - this.driveStarted > MAX_RUNNER_SLICE_MS;
      if (!stalled && !expired) return;
      if (!storage.kv.get<string>("lastFailure")) {
        storage.kv.put(
          "lastFailure",
          stalled ? "runner stalled (no heartbeat)" : "runner exceeded 13m slice limit",
        );
      }
      this.drivingId = null;
      this.drivingGen = 0;
    }
    const gen = (storage.kv.get<number>("gen") ?? 0) + 1;
    storage.kv.put("gen", gen);
    this.drivingId = job.requestId;
    this.drivingGen = gen;
    this.driveStarted = now();
    this.lastActivity = this.driveStarted;
    this.ctx.waitUntil(
      this.drive(job, gen).finally(() => {
        if (this.drivingGen === gen) {
          this.drivingId = null;
          this.drivingGen = 0;
        }
      }),
    );
  }
  private drainingFinishes: Promise<void> | undefined;
  private drainRequested = false;
  private enqueueFinish(entry: PendingFinish) {
    const { kv } = this.ctx.storage;
    const list = kv.get<PendingFinish[]>("pendingFinishes") ?? [];
    if (!list.some((item) => item.requestId === entry.requestId)) {
      kv.put("pendingFinishes", [...list, entry]);
    }
  }
  private finalizeJob(job: Job, result: Answer, exhausted: boolean, clearGen?: number) {
    const { storage } = this.ctx;
    this.enqueueFinish({
      projectId: job.projectId,
      threadId: job.threadId,
      requestId: job.requestId,
      result,
      exhausted,
    });
    storage.kv.put("done:" + job.requestId, true);
    if (
      job.launchSeq !== undefined &&
      job.launchSeq > (storage.kv.get<number>("maxLaunchSeq") ?? 0)
    ) {
      storage.kv.put("maxLaunchSeq", job.launchSeq);
    }
    storage.kv.delete("answer:" + job.requestId);
    storage.kv.delete("reply:" + job.requestId);
    storage.kv.delete("steers:" + job.requestId);
    clearTurnTables(storage, job.requestId);
    if (storage.kv.get<Job>("job")?.requestId === job.requestId) {
      storage.kv.delete("failures");
      storage.kv.delete("attempts");
      storage.kv.delete("totalAttempts");
      storage.kv.delete("lastFailure");
      storage.kv.delete("job");
    }
    if (clearGen !== undefined ? this.drivingGen === clearGen : this.drivingId === job.requestId) {
      this.drivingId = null;
      this.drivingGen = 0;
    }
  }
  // Migrate legacy pre-deploy `answer:<requestId>` records into `pendingFinishes` before running.
  private migrateLegacyAnswers(incoming?: Job): boolean {
    const { storage } = this.ctx;
    let migrated = false;
    const legacyExhausted = (ans: Answer) =>
      !ans.ok ||
      (storage.kv.get<number>("attempts") ?? 0) >= MAX_CONSECUTIVE_FAILURES ||
      (storage.kv.get<number>("totalAttempts") ?? 0) >= 256 ||
      (storage.kv.get<number>("failures") ?? 0) >= MAX_CONSECUTIVE_FAILURES;
    const cur = storage.kv.get<Job>("job");
    for (const candidate of [cur, incoming]) {
      if (!candidate) continue;
      const saved = storage.kv.get<Answer>("answer:" + candidate.requestId);
      if (!saved) continue;
      if (storage.kv.get("cancelled:" + candidate.requestId)) {
        storage.kv.delete("answer:" + candidate.requestId);
        continue;
      }
      this.finalizeJob(candidate, saved, legacyExhausted(saved));
      migrated = true;
    }
    const meta = cur ?? incoming ?? storage.kv.get<PendingFinish[]>("pendingFinishes")?.[0];
    if (meta && typeof storage.kv.list === "function") {
      for (const [key, ans] of storage.kv.list<Answer>({ prefix: "answer:" })) {
        const requestId = key.slice("answer:".length);
        if (!requestId || !ans) continue;
        if (storage.kv.get("cancelled:" + requestId)) {
          storage.kv.delete(key);
          continue;
        }
        this.enqueueFinish({
          projectId: meta.projectId,
          threadId: meta.threadId,
          requestId,
          result: ans,
          exhausted: !ans.ok,
        });
        storage.kv.put("done:" + requestId, true);
        storage.kv.delete(key);
        storage.kv.delete("reply:" + requestId);
        storage.kv.delete("steers:" + requestId);
        clearTurnTables(storage, requestId);
        migrated = true;
      }
    }
    return migrated;
  }
  private async drainFinishes() {
    this.drainRequested = true;
    if (this.drainingFinishes) return this.drainingFinishes;
    this.drainingFinishes = (async () => {
      const { storage } = this.ctx;
      const retryMs = this.env.T3_ADMIN ? 30_000 : 5_000;
      while (this.drainRequested) {
        this.drainRequested = false;
        for (;;) {
          const snapshot = storage.kv.get<PendingFinish[]>("pendingFinishes");
          if (!snapshot?.length) break;
          // Keep an alarm armed throughout finalization RPCs so eviction/errors never strand cleanup.
          if (!(await storage.getAlarm())) await storage.setAlarm(now() + retryMs);
          let progressed = false;
          for (const item of snapshot) {
            let delivered = Boolean(item.delivered);
            if (!delivered) {
              try {
                if (!item.exhausted)
                  await this.env.PROJECT.getByName(item.projectId).recover(item.requestId);
                await this.env.ENVIRONMENT.getByName("default").finish(
                  item.threadId,
                  item.requestId,
                  item.result,
                );
                delivered = true;
                const cur = storage.kv.get<PendingFinish[]>("pendingFinishes") ?? [];
                storage.kv.put(
                  "pendingFinishes",
                  cur.map((e) => (e.requestId === item.requestId ? { ...e, delivered: true } : e)),
                );
                progressed = true;
              } catch {
                continue;
              }
            }
            if (delivered) {
              try {
                await this.env.PROJECT.getByName(item.projectId).release(item.requestId);
                const cur = storage.kv.get<PendingFinish[]>("pendingFinishes") ?? [];
                const next = cur.filter((e) => e.requestId !== item.requestId);
                if (next.length) storage.kv.put("pendingFinishes", next);
                else storage.kv.delete("pendingFinishes");
                progressed = true;
              } catch {
                continue;
              }
            }
          }
          const remaining = storage.kv.get<PendingFinish[]>("pendingFinishes");
          if (!remaining?.length || !progressed) break;
        }
      }
      const remaining = storage.kv.get<PendingFinish[]>("pendingFinishes");
      if (remaining?.length) {
        if (!(await storage.getAlarm())) await storage.setAlarm(now() + retryMs);
      } else if (
        !storage.kv.get("job") &&
        storage.kv.get<ClimbState>("climb")?.status !== "running" &&
        !storage.kv.get("initialized")
      ) {
        await storage.deleteAlarm();
      }
    })().finally(() => {
      this.drainingFinishes = undefined;
    });
    return this.drainingFinishes;
  }
  override async alarm() {
    this.migrateLegacyAnswers();
    await this.drainFinishes();
    const climb = this.ctx.storage.kv.get<ClimbState>("climb");
    if (climb?.status === "running") return this.climbTick();
    const job = this.ctx.storage.kv.get<Job>("job");
    if (job) return this.resume(job);
    if (this.ctx.storage.kv.get("initialized")) {
      await this.ctx.storage.setAlarm(now() + 86400000);
      await this.exclusive(async () => {
        if (this.idle()) {
          await this.pruneGit();
          await this.history().collect();
        }
      });
    }
  }
  private async drive(job: Job, gen: number) {
    const { storage } = this.ctx;
    const isCurrent = () =>
      !storage.kv.get("cancelled:" + job.requestId) &&
      storage.kv.get<Job>("job")?.requestId === job.requestId &&
      (storage.kv.get<number>("gen") ?? 0) === gen;
    if (!isCurrent()) return;
    if (this.migrateLegacyAnswers(job)) {
      await this.drainFinishes();
      if (!isCurrent()) return;
    }

    const failureAnswer = (): Answer => {
      const detail = storage.kv.get<string>("lastFailure");
      return {
        ok: false,
        text: `Nanocode could not recover this turn after ${MAX_CONSECUTIVE_FAILURES} consecutive failures${detail ? ` (${detail})` : ""}.`,
      };
    };

    let result: Answer | null = null;
    let exhausted = false;
    const failures = storage.kv.get<number>("failures") ?? 0;
    if (failures >= MAX_CONSECUTIVE_FAILURES) {
      exhausted = true;
      result = failureAnswer();
    } else {
      // Pre-charge 1 failure; noteProgress resets it to 0 on genuinely new durable work.
      storage.kv.put("failures", failures + 1);
      let outcome: RunOutcome;
      try {
        outcome = await this.env.RUNNER.run(job, gen);
      } catch (error) {
        if (!isCurrent()) return;
        const msg =
          error instanceof Error ? `${error.name}: ${error.message}` : String(error ?? "unknown");
        storage.kv.put("lastFailure", `runner: ${msg}`.slice(0, 300));
        outcome = null;
      }
      if (!isCurrent()) return;
      if (outcome && "continue" in outcome) {
        // Only treat a cooperative slice yield as productive if noteProgress reset failures to 0.
        if ((storage.kv.get<number>("failures") ?? 0) === 0) {
          if (this.drivingGen === gen) {
            this.drivingId = null;
            this.drivingGen = 0;
          }
          await storage.setAlarm(now() + 50);
          return;
        }
        if (!storage.kv.get<string>("lastFailure")) {
          storage.kv.put("lastFailure", "runner slice timed out without durable progress");
        }
        outcome = null;
      }
      if (!outcome) {
        if ((storage.kv.get<number>("failures") ?? 0) >= MAX_CONSECUTIVE_FAILURES) {
          exhausted = true;
          result = failureAnswer();
        } else {
          return;
        }
      } else {
        result = outcome;
      }
    }
    if (!result || !isCurrent()) return;
    // Persist finalization work independently BEFORE calling finish() so promoted queued turns,
    // lost finish RPC responses, or transient release failures can never strand delivery or cleanup.
    this.finalizeJob(job, result, exhausted, gen);
    await this.drainFinishes();
  }
}

export type Progress = { type: "ready" } | { type: "rows"; rows: Row[] };

// A service binding keeps inference off the scheduler and out of project alarm handlers.
// Only an active run can access its project's Nanocode journal and workspace.
export class TurnRunner extends WorkerEntrypoint<Env> {
  async run(job: Job, gen?: number): Promise<RunOutcome> {
    const { projectId } = job;
    const thread = threadObject(this.env, job.threadId);
    const project = this.env.PROJECT.getByName(projectId);
    let lastSqlError = "";
    const sql: Contracts.SqlHost = {
      sole_writer: true,
      value_limit: Sql.valueLimitBytes,
      // Nanocode distinguishes a native Promise from the Workers RPC thenable.
      transaction: async (kind, operation, statements, access) => {
        try {
          const raw =
            estimateBytes(statements) > RPC_DIRECT_LIMIT
              ? await thread.transactionStream(
                  job.requestId,
                  kind,
                  operation,
                  encodeRpcStream(statements),
                  access,
                  gen,
                )
              : await thread.transaction(job.requestId, kind, operation, statements, access, gen);
          return Array.isArray(raw) ? raw : await decodeRpcStream<Contracts.SqlValue[][][]>(raw);
        } catch (error) {
          const msg = error instanceof Error ? error.message : String(error ?? "unknown");
          lastSqlError = `sql ${operation}: ${msg}`;
          throw error;
        }
      },
    };
    const host = this.env.ENVIRONMENT.getByName("default");
    const auth = inference(this.env)[job.selection.instanceId];
    if (!auth) return { ok: false, text: "Missing inference credentials." };
    const needTargets =
      !job.fromAgent &&
      Boolean(
        this.env.T3_PEER ||
        this.env.T3_OPUS ||
        this.env.T3_NEON ||
        this.env.T3_CLAUDE_PLAN === "1" ||
        this.env.T3_ANTIGRAVITY_PLAN === "1",
      );
    const needConnectors = Boolean(this.env.T3_CONNECTORS);
    let baseRevision: string | null = null;
    let getBranchUpdates: (() => Promise<Pick<Update, "path" | "after" | "mode">[]>) | undefined;
    const cloudHandPromise = this.env.CLOUD_TEST
      ? (() => {
          const box = this.env.CLOUD_TEST.getByName("box-" + job.threadId);
          let synced: Promise<void> | undefined;
          const ensureSynced = () =>
            (synced ??= (async () => {
              const updates = getBranchUpdates ? await getBranchUpdates() : [];
              await withOverlay(this.env.REVISIONS, updates, async (overlay) => {
                const stream = await checkoutStream(this.env.REVISIONS, {
                  projectId,
                  revision: baseRevision,
                  command: "sync",
                  timeoutSeconds: 60,
                  target: "cloudflare",
                  ...(overlay ? { overlay } : {}),
                });
                const res = await box.syncWorkspace(stream);
                if (!res.ok) throw new Error(res.error ?? "Cloud container sync failed.");
              });
            })().catch((error) => {
              synced = undefined;
              throw error;
            }));
          const cloudWorkspace: Contracts.WorkspaceHost = {
            async read(path) {
              await ensureSynced();
              const res = await box.fs({ op: "read", path });
              if (res.error) throw new Error(res.error);
              return res.text ?? null;
            },
            async readBytes(path) {
              await ensureSynced();
              const res = await box.fs({ op: "readBytes", path });
              if (res.error) throw new Error(res.error);
              return res.bytesBase64 != null
                ? new Uint8Array(NodeBuffer.Buffer.from(res.bytesBase64, "base64"))
                : (null as unknown as Uint8Array);
            },
            async write(path, contents) {
              await ensureSynced();
              const res = await box.fs({ op: "write", path, contents });
              if (res.error) throw new Error(res.error);
            },
            async writeBytes(path, data, append) {
              await ensureSynced();
              const res = await box.fs({
                op: "writeBytes",
                path,
                bytesBase64: NodeBuffer.Buffer.from(data).toString("base64"),
                append,
              });
              if (res.error) throw new Error(res.error);
            },
            async remove(path) {
              await ensureSynced();
              const res = await box.fs({ op: "remove", path });
              if (res.error) throw new Error(res.error);
            },
            async run(request) {
              await ensureSynced();
              return box.exec({
                command: request.command,
                cwd: request.cwd,
                timeout_ms: request.timeout_ms,
              });
            },
          };
          return createLocalHand(nanocode, "cloudflare", cloudWorkspace);
        })()
      : Promise.resolve(undefined);

    // Stage 1: fetch base revision, home, targets, connectors, and online Hands in 2 parallel RPCs.
    const [base, bootJson, cloudHand] = await Promise.all([
      project.begin(job.requestId, job.threadId, gen),
      host.turnBootstrap(projectId, needTargets, needConnectors),
      cloudHandPromise,
    ]);
    const { home, targets, remote, onlineHands } = JSON.parse(bootJson) as {
      onlineHands: string[];
      home: HomeBundle;
      targets: Target[];
      remote: Contracts.HostTool[];
    };
    const extraHands: Record<string, HandExecutor> = cloudHand ? { cloudflare: cloudHand } : {};
    const handsPromise =
      onlineHands.length || Object.keys(extraHands).length
        ? connectHands(this.env.HANDS, onlineHands, extraHands)
        : Promise.resolve(undefined);
    baseRevision = base.revision;

    // Stage 2: open snapshot and git revisions in parallel.
    const [snapshot, git] = await Promise.all([
      openRevision(revisionStore(this.env, projectId), base.revision, []),
      openRevision(
        {
          get: async (key) => readRpcBytes(await project.gitObject(key)),
          async put() {
            throw new Error("Read only");
          },
        },
        base.git,
        [],
      ),
    ]);

    const branch = await fork(sql, job.requestId, [...snapshot.files, ...git.files], (path) =>
      path.startsWith(".git/") ? git.read(path) : snapshot.read(path),
    );
    getBranchUpdates = () => branch.updates();
    const [shell, resolvedDoc, hands] = await Promise.all([
      createShell(branch.fs, { python: this.env.PYTHON, home }),
      resolveInstructions(branch.fs, home),
      handsPromise,
    ]);
    const computeHint = [
      hands && hands.attached.length > 1
        ? "Compute routing: local WASM has no network or native binaries (use it for reading, editing, git, and quick scripts); prefer personal Hands (lab-1 first, then mbp-m4) for native tools (forge, cast, cargo, uv, ~/.local/bin/agent-browser on lab-1) and network/RPC work; use hand 'cloudflare' as fallback when personal Hands are offline or for isolated container runs. Use copy_from_hand to copy screenshots, videos, or binary files from a Hand into /workspace in one call."
        : "",
      "Use publish_artifact (with libraries: ['plot'] for Observable Plot charts and optional queries) to render interactive visuals inline. In Code Mode cells, pass a base64 data URI (not a file path) to image(), or call Read on a /workspace image after copy_from_hand.",
      "For /climb or iterative numeric optimization tasks, use climb_start (clean-reset relay/swarm with host-isolated eval, Two-Gate plateau referee, live Plot chart, and final diff proposal), climb_status, and climb_stop.",
    ]
      .filter(Boolean)
      .join(" ");
    const projectInstructions =
      [resolvedDoc, computeHint].filter(Boolean).join("\n\n") || undefined;
    const progress = async (update: Progress) => {
      await host.progress(job.threadId, job.requestId, update);
    };
    const native =
      this.env.T3_ADMIN || this.env.CLOUD_TEST ? execution(this.env, projectId) : undefined;
    const workspace = shell.workspace();
    const delegate = makeDelegation(targets, async (call, input) => {
      try {
        const changes =
          (input as { workspace?: string })?.workspace === "project" ? await branch.changes() : [];
        return await project.delegate(job.requestId, call, input, changes, gen);
      } catch {
        return {
          error: "Cannot delegate this snapshot. Check parent edits and the project limits.",
        };
      }
    });
    const conversations = threadTools(targets);
    const tools = [
      ...conversations,
      ...(native?.tools ?? []),
      ...(delegate ? [delegate.tool] : []),
      feedbackTool,
      fleetBoardTool,
      watchSetTool,
      climbStartTool,
      climbStatusTool,
      climbStopTool,
      publishArtifactTool,
      ...(hands ? [copyFromHandTool] : []),
      ...projectTools,
      ...remote,
    ];
    const subagentReadOnly = new Set([
      "t3_thread_search",
      "t3_thread_list",
      "t3_thread_read",
      "project_history",
    ]);
    const thisEnv = this.env;
    const revisionsBucket = thisEnv.REVISIONS;
    const actions: NonNullable<Contracts.RuntimeOptions["tools"]> = {
      async call(name, input, signal, context) {
        signal.throwIfAborted();
        if (gen !== undefined && (await thread.poll(job.requestId, gen)).cancelled) {
          throw new Error("Superseded turn");
        }
        if (name === feedbackTool.name) {
          const parsed = parseFeedbackInput(input);
          const report = await host.submitFeedback({
            ...parsed,
            host: "t3-nanocode",
            provider: job.selection.instanceId,
            model: job.selection.model,
            project: projectId,
            thread_id: job.threadId,
          });
          return { ok: true, id: report.id, kind: report.kind };
        }
        if (name === fleetBoardTool.name) {
          return host.fleetBoard(input, job.threadId);
        }
        const subagentAllowed =
          subagentReadOnly.has(name) ||
          (name === "project_memory" &&
            ["list", "read"].includes(String((input as { action?: unknown } | null)?.action)));
        if (context.subagent && !subagentAllowed) return { error: "Root tools only." };
        if (name === watchSetTool.name) {
          return host.watch(job.threadId, job.requestId, input);
        }
        if (name === climbStartTool.name) {
          const available = Object.keys(inference(thisEnv));
          const parsed = parseClimbStartInput(input, available, job.selection);
          if ("error" in parsed) return parsed;
          const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
          const baseFiles: Record<string, string> = {};
          for (const p of parsed.keep) {
            const stat = await branch.fs.stat("/workspace/" + p);
            if (stat?.kind === "file")
              baseFiles[p] = decoder.decode(await branch.fs.read("/workspace/" + p));
          }
          const baseEdits = await branch.changes().catch((): Edit[] => []);
          const climbId = newClimbId();
          const spec: ClimbSpec = {
            climbId,
            projectId,
            threadId: job.threadId,
            runId: job.requestId,
            ...parsed,
            baseRevision: baseRevision!,
            ...(baseEdits.length ? { baseEdits } : {}),
          };
          const baseline = await evaluateCandidate(
            thisEnv,
            revisionStore(thisEnv, projectId),
            createShell,
            spec,
            baseFiles,
            baseFiles,
            0,
          );
          if (!baseline.ok || baseline.score === null) {
            return {
              error: `Baseline eval failed (exit ${baseline.exitCode}): ${(baseline.stderr || baseline.stdout).slice(0, 600)}`,
            };
          }
          const art = await publishArtifact(
            revisionsBucket,
            projectId,
            {
              title: `Climb · ${parsed.goal.slice(0, 60)}`,
              html: buildClimbArtifactHtml(spec),
              height: 340,
              libraries: ["plot"],
              queries: { state: { climb: climbId } },
            },
            job.threadId,
          );
          if ("htmlRender" in art && art.htmlRender?.artifact?.artifactId) {
            spec.artifactId = art.htmlRender.artifact.artifactId;
          }
          await thisEnv.PROJECT.getByName(climbDoName(climbId)).climbStart(
            spec,
            baseFiles,
            baseline.score,
          );
          return {
            ...art,
            ok: true,
            climbId,
            baselineScore: baseline.score,
            unit: parsed.unit || undefined,
            target: parsed.target,
            workers: parsed.workers,
            maxLegs: parsed.maxLegs,
            models: parsed.models.map((m) => m.model),
          };
        }
        if (name === climbStatusTool.name) {
          const rawId =
            typeof (input as { climbId?: unknown } | null)?.climbId === "string"
              ? (input as { climbId: string }).climbId.trim()
              : "";
          const climbId = rawId || (await latestClimbId(revisionsBucket, projectId));
          if (!climbId || !isClimbId(climbId)) return { error: "No climb found for this project." };
          const state =
            (await thisEnv.PROJECT.getByName(climbDoName(climbId)).climbRead()) ??
            (await loadClimbState(revisionsBucket, projectId, climbId));
          if (!state) return { error: `Climb "${climbId}" not found.` };
          return {
            ok: true,
            climbId,
            status: state.status,
            baselineScore: state.baselineScore,
            bestScore: state.bestScore,
            unit: state.spec.unit || undefined,
            legsLaunched: state.legsLaunched,
            legsCompleted: state.legsCompleted,
            maxLegs: state.spec.maxLegs,
            activeSlots: state.activeSlots,
            proposalEmitted: Boolean(state.proposalEmitted),
            recentEvents: state.events.slice(-10),
          };
        }
        if (name === climbStopTool.name) {
          const rawId =
            typeof (input as { climbId?: unknown } | null)?.climbId === "string"
              ? (input as { climbId: string }).climbId.trim()
              : "";
          if (!isClimbId(rawId)) return { error: "Valid climbId is required." };
          return thisEnv.PROJECT.getByName(climbDoName(rawId)).climbStop();
        }
        if (native?.tools.some((t) => t.name === name)) return native.call(name);
        if (name === delegate?.tool.name) return delegate.host.call(name, input, signal, context);
        if (conversations.some((t) => t.name === name))
          return host.conversation(job.threadId, job.requestId, name, input);
        if (name === "project_history") return project.listHistory(job.requestId, gen);
        if (name === "project_memory") return project.memory(job.requestId, input, gen);
        if (name === PUBLISH_ARTIFACT_TOOL_NAME) {
          return publishArtifact(revisionsBucket, projectId, input, job.threadId);
        }
        if (name === copyFromHandTool.name) {
          const handsEnv = thisEnv.HANDS;
          const cloudTestEnv = thisEnv.CLOUD_TEST;
          return copyFromHand(input, {
            projectId,
            readHandBytes: async (handName, source) => {
              if (handName === "cloudflare") {
                if (!cloudTestEnv) return { error: "Cloudflare container is unavailable." };
                const res = await cloudTestEnv
                  .getByName("project-" + projectId)
                  .fs({ op: "readBytes", path: source });
                if (res.error || res.bytesBase64 == null)
                  return { error: res.error ?? "File not found." };
                return { bytes: new Uint8Array(NodeBuffer.Buffer.from(res.bytesBase64, "base64")) };
              }
              const res = await handsEnv.getByName(handName).readBytes(source);
              if (res.error || !res.base64) return { error: res.error ?? "File not found." };
              return { bytes: new Uint8Array(NodeBuffer.Buffer.from(res.base64, "base64")) };
            },
            writeWorkspaceBytes: async (fullPath, bytes) => {
              await makeParents(branch.fs, fullPath);
              await branch.fs.write(fullPath, bytes);
            },
          });
        }
        if (remote.some((t) => t.name === name)) return host.callConnector(projectId, name, input);
        return { error: "Unknown tool." };
      },
    };
    const images: string[] = [];
    const attachmentNotes: string[] = [];
    if (job.attachments?.length) {
      const attDir = "/workspace/.t3-attachments";
      await sql.transaction(
        "store",
        "stage.schema",
        [
          [
            "CREATE TABLE IF NOT EXISTS t3_staged (scope TEXT, id TEXT, path TEXT, size INTEGER, done INTEGER DEFAULT 1, PRIMARY KEY (scope, id))",
          ],
        ],
        "schema",
      );
      const [stagedRows] = await sql.transaction(
        "store",
        "stage.read",
        [["SELECT id,path,size,done FROM t3_staged WHERE scope=?", job.requestId]],
        "read",
      );
      const staged = new Map<string, { path: string; size: number; done: number }>(
        (stagedRows ?? []).map(([id, path, size, done]) => [
          String(id),
          { path: String(path), size: Number(size), done: Number(done ?? 1) },
        ]),
      );
      const usedPaths = new Set([...staged.values()].map((s) => s.path));
      const seenIds = new Set<string>();
      for (const att of job.attachments) {
        if (!isChatAttachmentId(att.id) || seenIds.has(att.id)) continue;
        seenIds.add(att.id);
        const already = staged.get(att.id);
        if (already?.done === 1) {
          attachmentNotes.push(
            `[Attached file: ${att.name} (${att.mimeType}, ${already.size} bytes) saved at ${already.path}]`,
          );
          continue;
        }
        const obj = await this.env.REVISIONS.get(chatAttachmentKey(att.id));
        if (!obj) continue;
        const bytes = new Uint8Array(await obj.arrayBuffer());
        if (att.type === "image" && bytes.byteLength <= PROVIDER_SEND_TURN_MAX_IMAGE_BYTES) {
          images.push(
            `data:${att.mimeType};base64,${NodeBuffer.Buffer.from(bytes).toString("base64")}`,
          );
          continue;
        }
        if (!(await branch.fs.stat(attDir))) await branch.fs.mkdir(attDir);
        let dest = already?.path;
        if (!dest) {
          const safe =
            att.name
              .replace(/[^A-Za-z0-9._-]+/g, "-")
              .replace(/^\.+/, "")
              .slice(0, 100) || att.id;
          dest = `${attDir}/${safe}`;
          if (usedPaths.has(dest) || (await branch.fs.stat(dest)))
            dest = `${attDir}/${att.id.slice(-8)}-${safe}`;
          usedPaths.add(dest);
          await sql.transaction(
            "store",
            "stage.reserve",
            [
              [
                "INSERT OR REPLACE INTO t3_staged(scope,id,path,size,done) VALUES(?,?,?,?,0)",
                job.requestId,
                att.id,
                dest,
                bytes.byteLength,
              ],
            ],
            "write",
          );
        }
        await branch.fs.write(dest, bytes);
        await sql.transaction(
          "store",
          "stage.done",
          [["UPDATE t3_staged SET done=1 WHERE scope=? AND id=?", job.requestId, att.id]],
          "write",
        );
        staged.set(att.id, { path: dest, size: bytes.byteLength, done: 1 });
        attachmentNotes.push(
          `[Attached file: ${att.name} (${att.mimeType}, ${bytes.byteLength} bytes) saved at ${dest}]`,
        );
      }
    }
    const prompt =
      [job.prompt.trim(), attachmentNotes.join("\n")].filter(Boolean).join("\n\n") ||
      (images.length ? "See attached image." : "See attached.");
    const commitUpdates = async (updates: Update[]) => {
      if (estimateBytes(updates) > RPC_DIRECT_LIMIT)
        await project.commitStream(job.requestId, encodeRpcStream(updates), gen);
      else await project.commit(job.requestId, updates, gen);
    };
    let yielded = false;
    let progressChain: Promise<void> = Promise.resolve();
    try {
      // Resume directly into commit if a prior runner finished inference before losing commit/delivery.
      let text: string | null = await thread.completedReply(job.requestId, gen);
      if (text === null) {
        text = await runAgent({
          ...job,
          prompt,
          ...(images.length ? { images } : {}),
          sql,
          workspace,
          inference: auth,
          progress,
          delegation: { tools, host: actions },
          projectInstructions,
          hands,
          pollControl: () => thread.poll(job.requestId, gen),
          ackSteer: (steerId) => thread.ackSteer(job.requestId, gen, steerId),
          maxSliceMs: COOP_SLICE_MS,
          onYield: () => {
            yielded = true;
          },
          onProgress: (marks) => {
            if (gen !== undefined) {
              progressChain = progressChain
                .then(() => thread.noteProgress(job.requestId, gen, marks))
                .catch(() => {});
            }
          },
          onRetry: (reason) => {
            const detail = reason === "runtime retry" && lastSqlError ? lastSqlError : reason;
            lastSqlError = "";
            if (gen !== undefined)
              void thread.noteFailure(job.requestId, gen, detail).catch(() => {});
          },
        });
        await progressChain;
        if (yielded) return { continue: true };
        if (text === null) return null;
        await thread.saveCompletedReply(job.requestId, gen, text);
      }
      try {
        const updates = await branch.updates();
        try {
          await commitUpdates(updates);
        } catch (firstError) {
          if (isMergeRejection(firstError)) throw firstError;
          if (firstError instanceof Error && firstError.message === "Superseded turn")
            throw firstError;
          // Retry once on transient RPC loss; Project.commit is idempotent via merged:<run>.
          await commitUpdates(updates);
        }
      } catch (error) {
        if (error instanceof Error && error.message === "Superseded turn") return null;
        if (!isMergeRejection(error)) {
          const msg =
            error instanceof Error ? `${error.name}: ${error.message}` : String(error ?? "unknown");
          if (gen !== undefined)
            await thread.noteFailure(job.requestId, gen, `commit: ${msg}`).catch(() => {});
          return null;
        }
        const conflict = await branch
          .changes()
          .then((edits) => project.conflict(job.requestId, edits, gen))
          .catch(() => []);
        return {
          ok: false,
          conflict,
          text:
            "No files were merged. " +
            (error instanceof Error ? error.message : "Could not merge into the project.") +
            (conflict.length
              ? " Review the proposed text replacements against the latest files. Git metadata is excluded."
              : ""),
        };
      }
      return { ok: true, text };
    } catch (error) {
      if (isTerminalTurnError(error)) {
        return { ok: false, text: error.message };
      }
      if (error instanceof Error && error.message === "Superseded turn") {
        return null;
      }
      const msg =
        error instanceof Error ? `${error.name}: ${error.message}` : String(error ?? "unknown");
      if (gen !== undefined)
        await thread.noteFailure(job.requestId, gen, `turn: ${msg}`).catch(() => {});
      return null;
    } finally {
      await hands?.remote.dispose().catch(() => {});
    }
  }
}
