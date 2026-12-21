import * as NodeBuffer from "node:buffer";
import type { DurableObjectStorage, R2Bucket } from "@cloudflare/workers-types";
import { ProviderInstanceId, type ModelSelection } from "@t3tools/contracts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { Contracts } from "nanocode-ts";
import { MemoryFileSystem, type SqlFileSystem } from "nanocode-ts/bash";
import { validCommand } from "../cloud-test/commands.ts";
import type { runAgent as RunAgentFn } from "./agent.ts";
import { checkoutStream, withOverlay } from "./checkout.ts";
import { fork } from "./fork.ts";
import { reasoning } from "./models.ts";
import { openRevision } from "./revisions.ts";
import type { createShell as CreateShellFn } from "./shell.ts";
import { validate, type Edit } from "./proposal.ts";
import type { Env } from "./worker.ts";

const enc = new TextEncoder();
const dec = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const CLIMB_ID_RE = /^[a-zA-Z0-9_-]{8,64}$/;
const HAND_NAME_RE = /^[\w.-]{1,64}$/;
const NUM_RE = /(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/;
const TIERS = [0.08, 0.16, 0.28, 0.42, 0.55, 0.65];

export type ClimbDirection = "minimize" | "maximize";
export type ClimbSpec = {
  climbId: string;
  projectId: string;
  threadId: string;
  runId: string;
  goal: string;
  keep: string[];
  evalCmd: string;
  direction: ClimbDirection;
  unit: string;
  target: string;
  handCwd?: string;
  workers: number;
  maxLegs: number;
  models: ModelSelection[];
  legTimeoutSec: number;
  refereeEvery: number;
  baseRevision: string;
  baseEdits?: Edit[];
  artifactId?: string;
};
export type ClimbEvent = {
  ts: number;
  kind: "baseline" | "eval" | "promote" | "reset" | "leg_start" | "leg_end" | "stop" | "complete";
  slot?: number;
  leg?: number;
  model?: string;
  score?: number;
  best?: number;
  note?: string;
};
export type ClimbSlot = { leg: number; legId: string; model: string; startedAt: number };
export type ClimbState = {
  spec: ClimbSpec;
  status: "running" | "completed" | "stopped" | "failed";
  startedAt: number;
  updatedAt: number;
  baselineScore: number | null;
  bestScore: number | null;
  baseFiles: Record<string, string>;
  bestFiles: Record<string, string>;
  legsLaunched: number;
  legsCompleted: number;
  activeSlots: Record<string, ClimbSlot>;
  events: ClimbEvent[];
  proposalEmitted?: boolean;
  error?: string;
};

export const climbPrefix = (projectId: string) => `v1/${encodeURIComponent(projectId)}/climbs/`;
export const climbKey = (projectId: string, climbId: string) =>
  `${climbPrefix(projectId)}${climbId}.json`;
export const isClimbId = (id: string) => CLIMB_ID_RE.test(id);
export const climbDoName = (climbId: string) => `climb:${climbId}`;
export const climbLegDoName = (climbId: string, slot: number, leg: number) =>
  `climb-leg:${climbId}:${slot}:${leg}`;
export const newClimbId = () => SecureRandom.uuidV4Unsafe().replaceAll("-", "").slice(0, 16);

export const climbStartTool: Contracts.HostTool = {
  name: "climb_start",
  effect: "external",
  description:
    "Start a durable clean-reset optimization relay (/climb) with host-isolated eval, plateau referee, live Plot chart, and final diff proposal.",
  parameters: {
    type: "object",
    required: ["goal", "keep", "eval", "direction"],
    additionalProperties: false,
    properties: {
      goal: { type: "string" },
      keep: { type: "array", minItems: 1, maxItems: 16, items: { type: "string" } },
      eval: { type: "string" },
      direction: { type: "string", enum: ["minimize", "maximize"] },
      unit: { type: "string" },
      target: { type: "string", description: "'wasm' (default), 'cloudflare', or a Hand name." },
      handCwd: { type: "string" },
      workers: { type: "integer" },
      maxLegs: { type: "integer" },
      models: { type: "array", items: { type: "string" } },
      legTimeoutSec: { type: "integer" },
      refereeEvery: { type: "integer" },
    },
  },
};

export const climbStatusTool: Contracts.HostTool = {
  name: "climb_status",
  effect: "idempotent",
  description: "Read live status of a /climb run (omit climbId for newest).",
  parameters: {
    type: "object",
    additionalProperties: false,
    properties: { climbId: { type: "string" } },
  },
};

export const climbStopTool: Contracts.HostTool = {
  name: "climb_stop",
  effect: "external",
  description: "Stop a running /climb and emit the winning diff proposal if improved.",
  parameters: {
    type: "object",
    required: ["climbId"],
    additionalProperties: false,
    properties: { climbId: { type: "string" } },
  },
};

export const climbEvalTool: Contracts.HostTool = {
  name: "climb_eval",
  effect: "external",
  description: "Evaluate your current keep file(s) against the host-isolated ground-truth judge.",
  parameters: { type: "object", additionalProperties: false, properties: {} },
};

export const isBetter = (candidate: number, incumbent: number | null, direction: ClimbDirection) =>
  Number.isFinite(candidate) &&
  (incumbent === null ||
    (direction === "minimize" ? candidate < incumbent : candidate > incumbent));

export function parseScore(stdout: string): number | null {
  for (const re of [
    new RegExp(`NANOCLIMB_SCORE\\s*=\\s*${NUM_RE.source}`),
    new RegExp(`SCORE\\s*:\\s*${NUM_RE.source}`, "i"),
  ]) {
    const m = re.exec(stdout);
    if (m && Number.isFinite(Number(m[1]))) return Number(m[1]);
  }
  const lines = stdout
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean)
    .reverse();
  for (const line of lines) {
    if (line.startsWith("{") && line.endsWith("}")) {
      try {
        const s = (JSON.parse(line) as { score?: unknown }).score;
        if (typeof s === "number" && Number.isFinite(s)) return s;
      } catch {}
    }
  }
  for (const line of lines) {
    const m = new RegExp(`${NUM_RE.source}\\s*$`).exec(line);
    if (m && Number.isFinite(Number(m[1]))) return Number(m[1]);
  }
  return null;
}

export function stretchTarget(
  best: number | null,
  direction: ClimbDirection,
  slot: number,
  leg: number,
): number | null {
  if (best === null || !Number.isFinite(best)) return null;
  const frac = TIERS[(slot + Math.max(0, leg - 1)) % TIERS.length]!;
  const step = (Math.abs(best) || 1) * frac;
  const raw =
    direction === "minimize"
      ? best > 0
        ? best * (1 - frac)
        : best - step
      : best >= 0
        ? best * (1 + frac)
        : best + step;
  return Number.isInteger(best) ? Math.round(raw) : Number(raw.toPrecision(5));
}

export function parseRefereeVerdict(
  text: string,
): { verdict: "CONTINUE" | "RESET"; confidence: number; reason: string } | null {
  const m = /\{[\s\S]*?"verdict"[\s\S]*?\}/.exec(text);
  if (!m) return null;
  try {
    const p = JSON.parse(m[0]) as { verdict?: unknown; confidence?: unknown; reason?: unknown };
    if (p.verdict !== "RESET" && p.verdict !== "CONTINUE") return null;
    const confidence =
      typeof p.confidence === "number" && Number.isFinite(p.confidence)
        ? Math.max(0, Math.min(100, Math.round(p.confidence)))
        : 0;
    return {
      verdict: p.verdict,
      confidence,
      reason: typeof p.reason === "string" ? p.reason.trim().slice(0, 240) : "",
    };
  } catch {
    return null;
  }
}

export function resolveModelSelection(
  slug: string,
  availableInstances: readonly string[],
  fallback: ModelSelection,
): ModelSelection | null {
  const model = slug.trim();
  if (!model) return null;
  for (const id of availableInstances) {
    const candidate: ModelSelection = { instanceId: ProviderInstanceId.make(id), model };
    if (reasoning(candidate)) return candidate;
  }
  return model === fallback.model ? fallback : null;
}

export function parseClimbStartInput(
  raw: unknown,
  availableInstances: readonly string[],
  defaultSelection: ModelSelection,
) {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw))
    return { error: "Expected an object." };
  const r = raw as Record<string, unknown>;
  const goal = typeof r.goal === "string" ? r.goal.trim().slice(0, 1000) : "";
  if (!goal) return { error: "goal is required." };
  const keep = [
    ...new Set(
      (Array.isArray(r.keep) ? r.keep : [])
        .filter((p): p is string => typeof p === "string")
        .map((p) =>
          p
            .trim()
            .replace(/^\/workspace\//, "")
            .replace(/^\.\//, ""),
        )
        .filter(Boolean),
    ),
  ];
  if (!keep.length || keep.length > 16) return { error: "keep must list 1 to 16 relative paths." };
  try {
    validate(keep.map((path) => ({ path, text: "" })));
  } catch (error) {
    return { error: error instanceof Error ? error.message : "Invalid keep path." };
  }
  const evalCmd = typeof r.eval === "string" ? r.eval.trim() : "";
  if (!evalCmd || evalCmd.length > 4096 || !validCommand(evalCmd))
    return { error: "Invalid eval command." };
  const direction: ClimbDirection | null =
    r.direction === "minimize" || r.direction === "maximize" ? r.direction : null;
  if (!direction) return { error: "direction must be 'minimize' or 'maximize'." };
  const unit = typeof r.unit === "string" ? r.unit.trim().slice(0, 40) : "";
  const target = typeof r.target === "string" && r.target.trim() ? r.target.trim() : "wasm";
  if (target !== "wasm" && target !== "cloudflare" && !HAND_NAME_RE.test(target))
    return { error: "Invalid target." };
  const handCwd =
    typeof r.handCwd === "string" && r.handCwd.trim() ? r.handCwd.trim().slice(0, 512) : undefined;
  const clamp = (v: unknown, def: number, min: number, max: number) =>
    typeof v === "number" && Number.isFinite(v) ? Math.max(min, Math.min(max, Math.round(v))) : def;
  const workers = clamp(r.workers, 2, 1, 6);
  const maxLegs = clamp(r.maxLegs, Math.max(workers * 3, 6), 1, 40);
  const legTimeoutSec = clamp(r.legTimeoutSec, 240, 30, 900);
  const refereeEvery = clamp(r.refereeEvery, 6, 0, 30);
  const models: ModelSelection[] = [];
  for (const slug of Array.isArray(r.models)
    ? r.models.filter((m): m is string => typeof m === "string")
    : []) {
    const resolved = resolveModelSelection(slug, availableInstances, defaultSelection);
    if (!resolved) return { error: `Model "${slug}" is unavailable on this Worker.` };
    models.push(resolved);
  }
  if (!models.length) models.push(defaultSelection);
  return {
    goal,
    keep,
    evalCmd,
    direction,
    unit,
    target,
    ...(handCwd ? { handCwd } : {}),
    workers,
    maxLegs,
    models,
    legTimeoutSec,
    refereeEvery,
  };
}

export const keepEdits = (
  base: Record<string, string>,
  candidate: Record<string, string>,
): Edit[] =>
  Object.entries(candidate).flatMap(([path, after]) => {
    const before = path in base ? base[path]! : null;
    return before !== after ? [{ path, before, after }] : [];
  });

export function appendEvent(state: ClimbState, event: ClimbEvent) {
  state.events.push(event);
  if (state.events.length > 400) state.events.splice(0, state.events.length - 400);
  state.updatedAt = event.ts;
}

export async function saveClimbState(bucket: R2Bucket, state: ClimbState) {
  await bucket.put(climbKey(state.spec.projectId, state.spec.climbId), JSON.stringify(state), {
    httpMetadata: { contentType: "application/json" },
    customMetadata: { status: state.status, updatedAt: String(state.updatedAt) },
  });
}

export async function loadClimbState(
  bucket: R2Bucket,
  projectId: string,
  climbId: string,
): Promise<ClimbState | null> {
  if (!isClimbId(climbId)) return null;
  const obj = await bucket.get(climbKey(projectId, climbId));
  return obj ? ((await obj.json().catch(() => null)) as ClimbState | null) : null;
}

export async function latestClimbId(bucket: R2Bucket, projectId: string): Promise<string | null> {
  const prefix = climbPrefix(projectId);
  const listed = await bucket.list({ prefix, include: ["customMetadata"] });
  const latest = listed.objects
    .filter((o) => o.key.endsWith(".json"))
    .toSorted(
      (a, b) =>
        (Number(b.customMetadata?.updatedAt) || b.uploaded.getTime()) -
        (Number(a.customMetadata?.updatedAt) || a.uploaded.getTime()),
    )[0];
  return latest ? latest.key.slice(prefix.length, -5) : null;
}

const shellQuote = (s: string) => "'" + s.replace(/'/g, "'\\''") + "'";
const evalResult = (exitCode: number, stdout: string, stderr = "") => {
  const score = exitCode === 0 ? parseScore(stdout) : null;
  return {
    ok: exitCode === 0 && score !== null,
    score,
    stdout: stdout.slice(0, 4000),
    stderr: stderr.slice(0, 2000),
    exitCode,
  };
};

export async function evaluateCandidate(
  env: Env,
  store: SqlFileSystem.BlobStore,
  createShell: typeof CreateShellFn,
  spec: ClimbSpec,
  baseFiles: Record<string, string>,
  candidateFiles: Record<string, string>,
  slot = 0,
) {
  const edits = keepEdits(baseFiles, candidateFiles);
  const layers = [
    ...(spec.baseEdits?.length ? [spec.baseEdits] : []),
    ...(edits.length ? [edits] : []),
  ];
  if (spec.target === "wasm") {
    const snap = await openRevision(store, spec.baseRevision, layers);
    const mem = MemoryFileSystem.create();
    await mem.mkdir("/workspace").catch(() => {});
    for (const file of snap.files) {
      let dir = "/workspace";
      for (const seg of file.path.split("/").slice(0, -1)) {
        dir += "/" + seg;
        if (!(await mem.stat(dir))) await mem.mkdir(dir);
      }
      await mem.write(
        "/workspace/" + file.path,
        file.text !== undefined ? enc.encode(file.text) : await snap.read(file.path),
      );
    }
    const shell = await createShell(mem, { python: env.PYTHON });
    const controller = new AbortController();
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound WASM evaluator execution.
    const timer = setTimeout(() => controller.abort(), 60_000);
    try {
      const res = await shell
        .workspace()
        .run({ command: spec.evalCmd, cwd: "/workspace", timeout_ms: 60_000 }, controller.signal);
      return evalResult(res.exit_code, res.stdout, res.stderr);
    } catch (error) {
      return evalResult(1, "", error instanceof Error ? error.message : "WASM eval failed.");
    } finally {
      clearTimeout(timer);
    }
  }
  if (spec.target === "cloudflare") {
    if (!env.CLOUD_TEST) return evalResult(1, "", "Cloudflare container is unavailable.");
    const box = env.CLOUD_TEST.getByName(`climb-${spec.climbId}-${slot}`);
    const merged = new Map<string, Edit>();
    for (const e of [...(spec.baseEdits ?? []), ...edits]) merged.set(e.path, e);
    const updates = Array.from(merged.values(), (e) => ({
      path: e.path,
      after: e.after === null ? null : enc.encode(e.after),
      mode: 0o644,
    }));
    const out = await withOverlay(env.REVISIONS, updates, async (overlay) => {
      const stream = await checkoutStream(env.REVISIONS, {
        projectId: spec.projectId,
        revision: spec.baseRevision,
        command: "sync",
        timeoutSeconds: 60,
        target: "cloudflare",
        ...(overlay ? { overlay } : {}),
      });
      const sync = await box.syncWorkspace(stream);
      return sync.ok
        ? box.exec({ command: spec.evalCmd, cwd: ".", timeout_ms: 120_000 })
        : { stdout: "", stderr: sync.error ?? "Cloud container sync failed.", exit_code: 1 };
    });
    return evalResult(out.exit_code, out.stdout, out.stderr);
  }
  const writeB64 = (path: string, bytes: Uint8Array) =>
    `mkdir -p "$tmp/$(dirname ${shellQuote(path)})" && printf '%s' ${shellQuote(NodeBuffer.Buffer.from(bytes).toString("base64"))} | base64 -d > "$tmp/${path}"`;
  const lines = [
    "set -euo pipefail",
    'tmp=$(mktemp -d "${TMPDIR:-/tmp}/nanoclimb-eval.XXXXXX")',
    "trap 'rm -rf \"$tmp\"' EXIT",
  ];
  if (spec.handCwd) {
    lines.push(
      `tar -C ${shellQuote(spec.handCwd)} --exclude=.git --exclude=node_modules -cf - . | tar -C "$tmp" -xf -`,
    );
  } else {
    const snap = await openRevision(store, spec.baseRevision, layers);
    for (const f of snap.files) {
      if (f.path in candidateFiles) continue;
      lines.push(
        writeB64(f.path, f.text !== undefined ? enc.encode(f.text) : await snap.read(f.path)),
      );
    }
  }
  for (const [path, text] of Object.entries(candidateFiles))
    lines.push(writeB64(path, enc.encode(text)));
  lines.push(`cd "$tmp" && ${spec.evalCmd}`);
  const gate = await env.HANDS.getByName(spec.target).runGate(lines.join("\n"), 120_000);
  return evalResult(gate.exitCode, gate.output, gate.exitCode === 0 ? "" : gate.output);
}

export async function runClimbLeg(
  env: Env,
  storage: DurableObjectStorage,
  sql: Contracts.SqlHost,
  runAgent: typeof RunAgentFn,
  createShell: typeof CreateShellFn,
  store: SqlFileSystem.BlobStore,
  input: {
    spec: ClimbSpec;
    slot: number;
    leg: number;
    legId: string;
    selection: ModelSelection;
    baseFiles: Record<string, string>;
    seedFiles: Record<string, string>;
    seedScore: number | null;
    inference: Parameters<typeof RunAgentFn>[0]["inference"];
    refereeInference: Parameters<typeof RunAgentFn>[0]["inference"];
    refereeSelection: ModelSelection;
    onEval: (
      candidateFiles: Record<string, string>,
      score: number | null,
      ok: boolean,
    ) => Promise<{ bestScore: number | null; promoted: boolean }>;
    isStopped: () => Promise<boolean>;
    signal?: AbortSignal;
  },
) {
  const { spec, slot, leg, legId, selection, baseFiles, seedFiles } = input;
  const seedEdits = keepEdits(baseFiles, seedFiles);
  const snap = await openRevision(store, spec.baseRevision, [
    ...(spec.baseEdits?.length ? [spec.baseEdits] : []),
    ...(seedEdits.length ? [seedEdits] : []),
  ]);
  const branch = await fork(sql, legId, snap.files, snap.read);
  const shell = await createShell(branch.fs, { python: env.PYTHON });
  const target = stretchTarget(input.seedScore, spec.direction, slot, leg);
  const unit = spec.unit ? ` ${spec.unit}` : "";
  const prompt = [
    `Goal: ${spec.goal}`,
    `${spec.direction === "minimize" ? "Minimize" : "Maximize"} score (${spec.direction}${unit ? `, unit:${unit}` : ""}).`,
    `Keep file(s): ${spec.keep.join(", ")}. Only edits to these files are evaluated.`,
    input.seedScore !== null ? `Current best: ${input.seedScore}${unit}.` : "No baseline yet.",
    target !== null
      ? `Target: ${spec.direction === "minimize" ? "<=" : ">="} ${target}${unit}. Pursue structural improvements.`
      : "",
    "Edit keep file(s) in /workspace and call climb_eval({}) to test each candidate.",
  ]
    .filter(Boolean)
    .join("\n");

  const controller = new AbortController();
  let resetReason = "";
  let timedOut = false;
  let stopped = false;
  let evals = 0;
  let staleEvals = 0;
  let legBest = input.seedScore;
  const trajectory: string[] = [];
  const onStop = () => {
    stopped = true;
    controller.abort();
  };
  if (input.signal?.aborted) onStop();
  else input.signal?.addEventListener("abort", onStop, { once: true });
  // oxlint-disable-next-line effecttsgo/global-timers -- Enforce per-leg wall-clock ceiling.
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, spec.legTimeoutSec * 1000);

  const legHost: NonNullable<Contracts.RuntimeOptions["tools"]> = {
    async call(name, _toolInput, signal) {
      signal.throwIfAborted();
      if (name !== climbEvalTool.name) return { error: "Unknown tool." };
      if (await input.isStopped()) {
        onStop();
        return { error: "Climb stopped." };
      }
      const candidateFiles: Record<string, string> = {};
      for (const p of spec.keep) {
        const stat = await branch.fs.stat("/workspace/" + p);
        if (stat?.kind === "file")
          candidateFiles[p] = dec.decode(await branch.fs.read("/workspace/" + p));
      }
      const missing = spec.keep.filter((p) => !(p in candidateFiles));
      if (missing.length) return { error: `Missing keep file(s): ${missing.join(", ")}` };
      const res = await evaluateCandidate(
        env,
        store,
        createShell,
        spec,
        baseFiles,
        candidateFiles,
        slot,
      );
      evals++;
      let outcome = "error";
      let globalBest = legBest;
      let promoted = false;
      if (res.ok && res.score !== null) {
        if (isBetter(res.score, legBest, spec.direction)) {
          legBest = res.score;
          staleEvals = 0;
          outcome = "improved";
        } else {
          staleEvals++;
          outcome = res.score === legBest ? "flat" : "worse";
        }
        ({ bestScore: globalBest, promoted } = await input.onEval(candidateFiles, res.score, true));
      } else {
        staleEvals++;
        await input.onEval(candidateFiles, null, false);
      }
      trajectory.push(`eval #${evals}: ${outcome}`);
      if (
        spec.refereeEvery > 0 &&
        staleEvals >= spec.refereeEvery &&
        staleEvals % spec.refereeEvery === 0 &&
        !controller.signal.aborted
      ) {
        const reply = await runAgent({
          sql,
          workspace: shell.workspace(),
          session: Contracts.sessionUuid(),
          requestId: `ref:${legId}:${evals}`,
          prompt: `Review this number-free eval trajectory:\n${trajectory.slice(-12).join("\n")}\nReply ONLY JSON: {"verdict":"CONTINUE"|"RESET","confidence":0-100,"reason":"short reason"}.`,
          inference: input.refereeInference,
          selection: input.refereeSelection,
          workspaceTools: "none",
          subagents: false,
          signal: controller.signal,
          progress: async () => {},
        }).catch(() => null);
        const verdict = reply ? parseRefereeVerdict(reply) : null;
        if (verdict?.verdict === "RESET" && verdict.confidence >= 80) {
          resetReason = verdict.reason || `Referee reset (${verdict.confidence}%)`;
          controller.abort();
        }
      }
      return {
        ok: res.ok,
        score: res.score,
        unit: spec.unit || undefined,
        promoted,
        globalBest,
        exitCode: res.exitCode,
        ...(res.stderr ? { stderr: res.stderr.slice(0, 1000) } : {}),
        ...(res.ok ? {} : { stdout: res.stdout.slice(0, 1000) }),
      };
    },
  };

  const end = (fallbackStatus: "completed" | "failed", fallbackNote: string) =>
    stopped
      ? { status: "stopped" as const, evals, bestScore: legBest, note: "Stopped." }
      : resetReason
        ? { status: "reset" as const, evals, bestScore: legBest, note: resetReason }
        : timedOut
          ? {
              status: "timeout" as const,
              evals,
              bestScore: legBest,
              note: `Reached ${spec.legTimeoutSec}s ceiling.`,
            }
          : { status: fallbackStatus, evals, bestScore: legBest, note: fallbackNote };

  try {
    const reply = await runAgent({
      sql,
      workspace: shell.workspace(),
      session: Contracts.sessionUuid(),
      requestId: legId,
      prompt,
      inference: input.inference,
      selection,
      delegation: { tools: [climbEvalTool], host: legHost },
      subagents: false,
      signal: controller.signal,
      progress: async () => {},
    });
    return end("completed", (reply ?? "").trim().slice(0, 200) || "Leg finished.");
  } catch (error) {
    return end("failed", error instanceof Error ? error.message.slice(0, 200) : "Leg failed.");
  } finally {
    clearTimeout(timer);
    input.signal?.removeEventListener("abort", onStop);
    if (storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name='t3_overlay'").toArray().length)
      storage.sql.exec("DELETE FROM t3_overlay WHERE scope=?", legId);
  }
}

export function buildClimbArtifactHtml(spec: ClimbSpec): string {
  const esc = (s: string) =>
    s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
  return `<!doctype html><html><head><meta charset="utf-8"><style>
body{margin:0;padding:12px 14px;font:12px/1.45 var(--font-sans,system-ui,sans-serif);color:var(--foreground);background:var(--background)}
.top,.meta{display:flex;align-items:baseline;justify-content:space-between;gap:10px}.top{margin-bottom:10px}
.goal{font-weight:600;font-size:13px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.meta,.log{color:var(--muted-foreground);font-size:11px}
button{font:inherit;padding:2px 8px;border-radius:5px;border:1px solid color-mix(in srgb,var(--foreground) 16%,transparent);background:transparent;color:var(--foreground);cursor:pointer}
.kpis{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:8px;margin-bottom:10px}
.kpi{padding:6px 8px;border-radius:6px;border:1px solid color-mix(in srgb,var(--foreground) 10%,transparent)}
.kpi .l{font-size:10px;text-transform:uppercase;color:var(--muted-foreground)}.kpi .v{font-size:14px;font-weight:600;font-variant-numeric:tabular-nums}
#chart{min-height:190px}.log{margin-top:8px;max-height:56px;overflow:auto}
</style></head><body>
<div class="top"><div class="goal">${esc(spec.goal)}</div><div class="meta"><span id="st">loading…</span><button id="rf">Refresh</button></div></div>
<div class="kpis"><div class="kpi"><div class="l">Baseline</div><div class="v" id="k-base">—</div></div><div class="kpi"><div class="l">Best</div><div class="v" id="k-best">—</div></div><div class="kpi"><div class="l">Delta</div><div class="v" id="k-delta">—</div></div><div class="kpi"><div class="l">Legs</div><div class="v" id="k-legs">0/${spec.maxLegs}</div></div><div class="kpi"><div class="l">Workers</div><div class="v" id="k-workers">0/${spec.workers}</div></div></div>
<div id="chart"></div><div class="log" id="log"></div>
<script>
const unit=${JSON.stringify(spec.unit ? " " + spec.unit : "")};
const fmt=(v)=>v==null?"—":(Number.isInteger(v)?String(v):v.toPrecision(5))+unit;
let timer;
async function render(){
  try{
    const s=await window.t3.query("state");
    document.getElementById("st").textContent=s.status+" · "+s.spec.target;
    document.getElementById("k-base").textContent=fmt(s.baselineScore);
    document.getElementById("k-best").textContent=fmt(s.bestScore);
    document.getElementById("k-delta").textContent=s.baselineScore&&s.bestScore!=null?(((s.bestScore-s.baselineScore)/Math.abs(s.baselineScore))*100).toFixed(1)+"%":"—";
    document.getElementById("k-legs").textContent=s.legsCompleted+"/"+s.spec.maxLegs;
    document.getElementById("k-workers").textContent=Object.keys(s.activeSlots||{}).length+"/"+s.spec.workers;
    const evals=[],resets=[];let best=s.baselineScore,idx=0;
    if(s.baselineScore!=null) evals.push({i:0,score:s.baselineScore,best:s.baselineScore,model:"baseline",slot:0,leg:0});
    for(const e of s.events||[]){
      if((e.kind==="eval"||e.kind==="promote")&&typeof e.score==="number"){idx++;if(typeof e.best==="number")best=e.best;evals.push({i:idx,score:e.score,best,model:e.model||"worker",slot:e.slot??0,leg:e.leg??0});}
      else if(e.kind==="reset") resets.push({i:idx+0.5});
    }
    const el=document.getElementById("chart");el.innerHTML="";
    if(evals.length){
      const marks=[Plot.lineY(evals,{x:"i",y:"best",curve:"step-after",stroke:"currentColor",strokeWidth:2}),Plot.dot(evals,{x:"i",y:"score",fill:"model",r:3.5,tip:true,title:(d)=>\`#\${d.i} \${d.model} (L\${d.leg}): \${fmt(d.score)}\`})];
      if(resets.length) marks.push(Plot.ruleX(resets,{x:"i",stroke:"var(--muted-foreground)",strokeDasharray:"3,3",strokeOpacity:0.5}));
      el.appendChild(Plot.plot({width:Math.max(360,el.clientWidth||520),height:190,marginLeft:52,marginRight:14,marginBottom:28,x:{label:"Eval #"},y:{grid:true,label:s.spec.unit||"Score"},color:{legend:true},marks}));
    }else el.textContent="Waiting for first evaluation…";
    document.getElementById("log").textContent=(s.events||[]).slice(-4).reverse().map((e)=>\`[\${e.kind}\${e.leg!=null?" L"+e.leg:""}] \${e.score!=null?fmt(e.score)+" ":""}\${e.note||""}\`).join(" · ");
    clearTimeout(timer);if(s.status==="running") timer=setTimeout(render,4000);
  }catch(err){document.getElementById("st").textContent=String(err&&err.message||err);}
}
document.getElementById("rf").onclick=render;render();
</script></body></html>`;
}
