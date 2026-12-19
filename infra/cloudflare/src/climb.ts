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
const isObj = (v: unknown): v is Record<string, unknown> =>
  typeof v === "object" && v !== null && !Array.isArray(v);
const CLIMB_ID_RE = /^[a-zA-Z0-9_-]{8,64}$/;
const HAND_NAME_RE = /^[\w.-]{1,64}$/;
const MAX_EVENTS = 400;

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
  target: string; // "wasm" | "cloudflare" | <handName>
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

export type ClimbSlot = {
  leg: number;
  legId: string;
  model: string;
  startedAt: number;
};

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

export const climbStartTool: Contracts.HostTool = {
  name: "climb_start",
  effect: "external",
  description:
    "Start a durable clean-reset optimization relay or parallel swarm (/climb) for a task with a fast numeric evaluator. Each worker leg starts from an immutable base snapshot + ONLY the winning keep file(s) (zero leftover scripts/memory), evaluates candidates through a host-isolated read-only judge, runs a stateless Two-Gate plateau referee to trigger clean resets, rotates across configured models, publishes a live Observable Plot score chart inline, and emits a native T3 diff proposal when done.",
  parameters: {
    type: "object",
    required: ["goal", "keep", "eval", "direction"],
    additionalProperties: false,
    properties: {
      goal: { type: "string", description: "Optimization goal (max 1000 chars)." },
      keep: {
        type: "array",
        minItems: 1,
        maxItems: 16,
        items: { type: "string" },
        description: "Relative workspace file paths preserved across clean resets.",
      },
      eval: {
        type: "string",
        description:
          "Read-only shell command exiting 0 and printing NANOCLIMB_SCORE=<num>, SCORE: <num>, JSON {score}, or a trailing number.",
      },
      direction: { type: "string", enum: ["minimize", "maximize"] },
      unit: { type: "string", description: "Metric unit label (e.g. cycles, gas, ms)." },
      target: {
        type: "string",
        description:
          "Evaluator backend: 'wasm' (default, fast virtual shell/Python), 'cloudflare' (isolated Linux container), or an attached Hand name (e.g. 'lab-1', 'com-0101').",
      },
      handCwd: {
        type: "string",
        description:
          "Optional existing repo path on the target Hand to copy into each clean temp eval dir.",
      },
      workers: {
        type: "integer",
        description: "Parallel worker slots (1-6, default 2).",
      },
      maxLegs: {
        type: "integer",
        description: "Total clean-reset legs across all slots (1-40, default 6).",
      },
      models: {
        type: "array",
        items: { type: "string" },
        description:
          "Optional model slugs to round-robin across legs (e.g. ['claude-opus-5-5','gpt-6.3-astra','gemini-4-neon']). Defaults to current model.",
      },
      legTimeoutSec: {
        type: "integer",
        description: "Outer per-leg timeout in seconds (30-900, default 240).",
      },
      refereeEvery: {
        type: "integer",
        description:
          "Run stateless plateau referee after N non-improving evals (0 disables, default 6).",
      },
    },
  },
};

export const climbStatusTool: Contracts.HostTool = {
  name: "climb_status",
  effect: "idempotent",
  description:
    "Read live status of a /climb run in this project (incumbent best score, active slots, completed legs, recent events). Omit climbId for the newest climb.",
  parameters: {
    type: "object",
    additionalProperties: false,
    properties: {
      climbId: { type: "string" },
    },
  },
};

export const climbStopTool: Contracts.HostTool = {
  name: "climb_stop",
  effect: "external",
  description:
    "Stop a running /climb cleanly, abort active legs, and emit the winning keep-file diff proposal if best improved on baseline.",
  parameters: {
    type: "object",
    required: ["climbId"],
    additionalProperties: false,
    properties: {
      climbId: { type: "string" },
    },
  },
};

export const climbEvalTool: Contracts.HostTool = {
  name: "climb_eval",
  effect: "external",
  description:
    "Run the host-isolated ground-truth evaluator on your current keep file(s). Takes no arguments; only keep files are evaluated on a clean snapshot.",
  parameters: {
    type: "object",
    additionalProperties: false,
    properties: {},
  },
};

export function isBetter(
  candidate: number,
  incumbent: number | null,
  direction: ClimbDirection,
): boolean {
  if (!Number.isFinite(candidate)) return false;
  if (incumbent === null) return true;
  return direction === "minimize" ? candidate < incumbent : candidate > incumbent;
}

export function parseScore(stdout: string): number | null {
  const nan = /NANOCLIMB_SCORE\s*=\s*(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/.exec(stdout);
  if (nan) {
    const n = Number(nan[1]);
    if (Number.isFinite(n)) return n;
  }
  const labelled = /SCORE\s*:\s*(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/i.exec(stdout);
  if (labelled) {
    const n = Number(labelled[1]);
    if (Number.isFinite(n)) return n;
  }
  const lines = stdout
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean);
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i]!;
    if (line.startsWith("{") && line.endsWith("}")) {
      try {
        const parsed = JSON.parse(line) as { score?: unknown };
        if (typeof parsed.score === "number" && Number.isFinite(parsed.score)) return parsed.score;
      } catch {}
    }
  }
  for (let i = lines.length - 1; i >= 0; i--) {
    const m = /(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)\s*$/.exec(lines[i]!);
    if (m) {
      const n = Number(m[1]);
      if (Number.isFinite(n)) return n;
    }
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
  const tiers = [0.08, 0.16, 0.28, 0.42, 0.55, 0.65];
  const frac = tiers[(slot + Math.max(0, leg - 1)) % tiers.length]!;
  const mag = Math.abs(best) || 1;
  const raw =
    direction === "minimize"
      ? best > 0
        ? best * (1 - frac)
        : best - mag * frac
      : best >= 0
        ? best * (1 + frac)
        : best + mag * frac;
  return Number.isInteger(best) ? Math.round(raw) : Number(raw.toPrecision(5));
}

export function parseRefereeVerdict(
  text: string,
): { verdict: "CONTINUE" | "RESET"; confidence: number; reason: string } | null {
  const m = /\{[\s\S]*?"verdict"[\s\S]*?\}/.exec(text);
  if (!m) return null;
  try {
    const parsed = JSON.parse(m[0]) as {
      verdict?: unknown;
      confidence?: unknown;
      reason?: unknown;
    };
    const verdict =
      parsed.verdict === "RESET" || parsed.verdict === "CONTINUE" ? parsed.verdict : null;
    const confidence =
      typeof parsed.confidence === "number" && Number.isFinite(parsed.confidence)
        ? Math.max(0, Math.min(100, Math.round(parsed.confidence)))
        : 0;
    const reason = typeof parsed.reason === "string" ? parsed.reason.trim().slice(0, 240) : "";
    return verdict ? { verdict, confidence, reason } : null;
  } catch {
    return null;
  }
}

export function resolveModelSelection(
  slug: string,
  availableInstances: readonly string[],
  fallback: ModelSelection,
): ModelSelection | null {
  const trimmed = slug.trim();
  if (!trimmed) return null;
  for (const instanceId of availableInstances) {
    const candidate: ModelSelection = {
      instanceId: ProviderInstanceId.make(instanceId),
      model: trimmed,
    };
    if (reasoning(candidate)) return candidate;
  }
  return trimmed === fallback.model ? fallback : null;
}

export function parseClimbStartInput(
  raw: unknown,
  availableInstances: readonly string[],
  defaultSelection: ModelSelection,
):
  | {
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
    }
  | { error: string } {
  if (!isObj(raw)) return { error: "Expected an object." };
  const goal = typeof raw.goal === "string" ? raw.goal.trim().slice(0, 1000) : "";
  if (!goal) return { error: "goal is required." };
  const keepRaw = Array.isArray(raw.keep) ? raw.keep : [];
  const keep = [
    ...new Set(
      keepRaw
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
  const evalCmd = typeof raw.eval === "string" ? raw.eval.trim() : "";
  if (!evalCmd || evalCmd.length > 4096 || !validCommand(evalCmd))
    return { error: "Invalid eval command." };
  const direction =
    raw.direction === "minimize" || raw.direction === "maximize" ? raw.direction : null;
  if (!direction) return { error: "direction must be 'minimize' or 'maximize'." };
  const unit = typeof raw.unit === "string" ? raw.unit.trim().slice(0, 40) : "";
  const target = typeof raw.target === "string" && raw.target.trim() ? raw.target.trim() : "wasm";
  if (target !== "wasm" && target !== "cloudflare" && !HAND_NAME_RE.test(target))
    return { error: "Invalid target." };
  const handCwd =
    typeof raw.handCwd === "string" && raw.handCwd.trim()
      ? raw.handCwd.trim().slice(0, 512)
      : undefined;
  const clampInt = (v: unknown, def: number, min: number, max: number) =>
    typeof v === "number" && Number.isFinite(v) ? Math.max(min, Math.min(max, Math.round(v))) : def;
  const workers = clampInt(raw.workers, 2, 1, 6);
  const maxLegs = clampInt(raw.maxLegs, Math.max(workers * 3, 6), 1, 40);
  const legTimeoutSec = clampInt(raw.legTimeoutSec, 240, 30, 900);
  const refereeEvery = clampInt(raw.refereeEvery, 6, 0, 30);
  const requestedModels = Array.isArray(raw.models)
    ? raw.models.filter((m): m is string => typeof m === "string")
    : [];
  const models: ModelSelection[] = [];
  for (const slug of requestedModels) {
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

export function keepEdits(
  baseFiles: Record<string, string>,
  candidateFiles: Record<string, string>,
): Edit[] {
  const edits: Edit[] = [];
  for (const [path, after] of Object.entries(candidateFiles)) {
    const before = path in baseFiles ? baseFiles[path]! : null;
    if (before !== after) edits.push({ path, before, after });
  }
  return edits;
}

export function appendEvent(state: ClimbState, event: ClimbEvent) {
  state.events.push(event);
  if (state.events.length > MAX_EVENTS) state.events.splice(0, state.events.length - MAX_EVENTS);
  state.updatedAt = event.ts;
}

export async function saveClimbState(bucket: R2Bucket, state: ClimbState) {
  await bucket.put(climbKey(state.spec.projectId, state.spec.climbId), JSON.stringify(state), {
    httpMetadata: { contentType: "application/json" },
    customMetadata: {
      status: state.status,
      updatedAt: String(state.updatedAt),
    },
  });
}

export async function loadClimbState(
  bucket: R2Bucket,
  projectId: string,
  climbId: string,
): Promise<ClimbState | null> {
  if (!isClimbId(climbId)) return null;
  const obj = await bucket.get(climbKey(projectId, climbId));
  if (!obj) return null;
  return (await obj.json().catch(() => null)) as ClimbState | null;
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

function shellQuote(s: string) {
  return "'" + s.replace(/'/g, "'\\''") + "'";
}

export async function evaluateCandidate(
  env: Env,
  store: SqlFileSystem.BlobStore,
  createShell: typeof CreateShellFn,
  spec: ClimbSpec,
  baseFiles: Record<string, string>,
  candidateFiles: Record<string, string>,
  slot = 0,
): Promise<{
  ok: boolean;
  score: number | null;
  stdout: string;
  stderr: string;
  exitCode: number;
}> {
  const edits = keepEdits(baseFiles, candidateFiles);
  const allLayers = [
    ...(spec.baseEdits?.length ? [spec.baseEdits] : []),
    ...(edits.length ? [edits] : []),
  ];
  if (spec.target === "wasm") {
    const snap = await openRevision(store, spec.baseRevision, allLayers);
    const mem = MemoryFileSystem.create();
    await mem.mkdir("/workspace").catch(() => {});
    for (const file of snap.files) {
      const full = "/workspace/" + file.path;
      const parts = file.path.split("/");
      let dir = "/workspace";
      for (let i = 0; i < parts.length - 1; i++) {
        dir += "/" + parts[i];
        if (!(await mem.stat(dir))) await mem.mkdir(dir);
      }
      const bytes = file.text !== undefined ? enc.encode(file.text) : await snap.read(file.path);
      await mem.write(full, bytes);
    }
    const shell = await createShell(mem, { python: env.PYTHON });
    const controller = new AbortController();
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound WASM evaluator execution.
    const timer = setTimeout(() => controller.abort(), 60_000);
    try {
      const res = await shell
        .workspace()
        .run({ command: spec.evalCmd, cwd: "/workspace", timeout_ms: 60_000 }, controller.signal);
      const score = res.exit_code === 0 ? parseScore(res.stdout) : null;
      return {
        ok: res.exit_code === 0 && score !== null,
        score,
        stdout: res.stdout.slice(0, 4000),
        stderr: res.stderr.slice(0, 2000),
        exitCode: res.exit_code,
      };
    } catch (error) {
      return {
        ok: false,
        score: null,
        stdout: "",
        stderr: error instanceof Error ? error.message : "WASM eval failed.",
        exitCode: 1,
      };
    } finally {
      clearTimeout(timer);
    }
  }

  if (spec.target === "cloudflare") {
    if (!env.CLOUD_TEST)
      return {
        ok: false,
        score: null,
        stdout: "",
        stderr: "Cloudflare container is unavailable.",
        exitCode: 1,
      };
    const box = env.CLOUD_TEST.getByName(`climb-${spec.climbId}-${slot}`);
    const merged = new Map<string, Edit>();
    for (const e of spec.baseEdits ?? []) merged.set(e.path, e);
    for (const e of edits) merged.set(e.path, e);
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
      if (!sync.ok)
        return {
          stdout: "",
          stderr: sync.error ?? "Cloud container sync failed.",
          exit_code: 1,
          truncated: false,
        };
      return box.exec({ command: spec.evalCmd, cwd: ".", timeout_ms: 120_000 });
    });
    const score = out.exit_code === 0 ? parseScore(out.stdout) : null;
    return {
      ok: out.exit_code === 0 && score !== null,
      score,
      stdout: out.stdout.slice(0, 4000),
      stderr: out.stderr.slice(0, 2000),
      exitCode: out.exit_code,
    };
  }

  // Attached Hand backend: evaluate candidate keep files inside an isolated mktemp directory.
  const lines: string[] = [
    "set -euo pipefail",
    'tmp=$(mktemp -d "${TMPDIR:-/tmp}/nanoclimb-eval.XXXXXX")',
    "trap 'rm -rf \"$tmp\"' EXIT",
  ];
  if (spec.handCwd) {
    lines.push(
      `tar -C ${shellQuote(spec.handCwd)} --exclude=.git --exclude=node_modules -cf - . | tar -C "$tmp" -xf -`,
    );
  } else {
    const snap = await openRevision(store, spec.baseRevision, allLayers);
    for (const file of snap.files) {
      if (file.path in candidateFiles) continue;
      const bytes = file.text !== undefined ? enc.encode(file.text) : await snap.read(file.path);
      const b64 = NodeBuffer.Buffer.from(bytes).toString("base64");
      lines.push(
        `mkdir -p "$tmp/$(dirname ${shellQuote(file.path)})" && printf '%s' ${shellQuote(b64)} | base64 -d > "$tmp/${file.path}"`,
      );
    }
  }
  for (const [path, text] of Object.entries(candidateFiles)) {
    const b64 = NodeBuffer.Buffer.from(enc.encode(text)).toString("base64");
    lines.push(
      `mkdir -p "$tmp/$(dirname ${shellQuote(path)})" && printf '%s' ${shellQuote(b64)} | base64 -d > "$tmp/${path}"`,
    );
  }
  lines.push(`cd "$tmp" && ${spec.evalCmd}`);
  const gate = await env.HANDS.getByName(spec.target).runGate(lines.join("\n"), 120_000);
  const score = gate.exitCode === 0 ? parseScore(gate.output) : null;
  return {
    ok: gate.exitCode === 0 && score !== null,
    score,
    stdout: gate.output.slice(0, 4000),
    stderr: gate.exitCode === 0 ? "" : gate.output.slice(0, 2000),
    exitCode: gate.exitCode,
  };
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
): Promise<{
  status: "completed" | "reset" | "timeout" | "stopped" | "failed";
  evals: number;
  bestScore: number | null;
  note: string;
}> {
  const { spec, slot, leg, legId, selection, baseFiles, seedFiles } = input;
  const seedEdits = keepEdits(baseFiles, seedFiles);
  const seedLayers = [
    ...(spec.baseEdits?.length ? [spec.baseEdits] : []),
    ...(seedEdits.length ? [seedEdits] : []),
  ];
  const snap = await openRevision(store, spec.baseRevision, seedLayers);
  const branch = await fork(sql, legId, snap.files, snap.read);
  const shell = await createShell(branch.fs, { python: env.PYTHON });
  const target = stretchTarget(input.seedScore, spec.direction, slot, leg);
  const unitLabel = spec.unit ? ` ${spec.unit}` : "";
  const verb = spec.direction === "minimize" ? "Minimize" : "Maximize";
  const promptLines = [
    `Goal: ${spec.goal}`,
    `${verb} the score (${spec.direction}${unitLabel ? `, unit: ${spec.unit}` : ""}).`,
    `Keep file(s): ${spec.keep.join(", ")}. Only edits to these files are preserved and evaluated.`,
    input.seedScore !== null
      ? `Current best score: ${input.seedScore}${unitLabel}.`
      : "No baseline score yet.",
    target !== null
      ? `Target for this leg: ${spec.direction === "minimize" ? "<=" : ">="} ${target}${unitLabel}. Pursue structural improvements rather than tiny parameter tweaks.`
      : "",
    "Edit the keep file(s) in /workspace and call climb_eval({}) to verify each candidate against the host-isolated ground-truth evaluator. Stop when you have no stronger structural ideas.",
  ].filter(Boolean);

  const controller = new AbortController();
  const onStopSignal = () => {
    stopped = true;
    controller.abort();
  };
  if (input.signal) {
    if (input.signal.aborted) onStopSignal();
    else input.signal.addEventListener("abort", onStopSignal, { once: true });
  }
  let resetReason = "";
  let timedOut = false;
  let stopped = false;
  let evals = 0;
  let staleEvals = 0;
  let legBest = input.seedScore;
  const trajectory: string[] = [];

  // oxlint-disable-next-line effecttsgo/global-timers -- Enforce per-leg wall-clock ceiling.
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, spec.legTimeoutSec * 1000);

  const readKeep = async () => {
    const out: Record<string, string> = {};
    for (const p of spec.keep) {
      const full = "/workspace/" + p;
      const stat = await branch.fs.stat(full);
      if (stat?.kind === "file") out[p] = dec.decode(await branch.fs.read(full));
    }
    return out;
  };

  const checkReferee = async () => {
    const refPrompt = [
      "You are a stateless qualitative plateau referee for an optimization agent.",
      "Review ONLY this number-free trajectory of recent evaluation outcomes (improved/flat/worse/error):",
      trajectory.slice(-12).join("\n"),
      'Decide whether the agent is stuck locally polishing and should be RESET to a fresh session from the global best, or should CONTINUE. Reply ONLY with JSON: {"verdict":"CONTINUE"|"RESET","confidence":0-100,"reason":"short reason"}.',
    ].join("\n\n");
    const reply = await runAgent({
      sql,
      workspace: shell.workspace(),
      session: Contracts.sessionUuid(),
      requestId: `ref:${legId}:${evals}`,
      prompt: refPrompt,
      inference: input.refereeInference,
      selection: input.refereeSelection,
      workspaceTools: "none",
      subagents: false,
      signal: controller.signal,
      progress: async () => {},
    }).catch(() => null);
    if (!reply) return;
    const verdict = parseRefereeVerdict(reply);
    if (verdict && verdict.verdict === "RESET" && verdict.confidence >= 80) {
      resetReason = verdict.reason || `Referee reset (${verdict.confidence}% confidence)`;
      controller.abort();
    }
  };

  const legHost: NonNullable<Contracts.RuntimeOptions["tools"]> = {
    async call(name, _toolInput, signal) {
      signal.throwIfAborted();
      if (name !== climbEvalTool.name) return { error: "Unknown tool." };
      if (await input.isStopped()) {
        stopped = true;
        controller.abort();
        return { error: "Climb stopped." };
      }
      const candidateFiles = await readKeep();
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
        const reported = await input.onEval(candidateFiles, res.score, true);
        globalBest = reported.bestScore;
        promoted = reported.promoted;
      } else {
        staleEvals++;
        await input.onEval(candidateFiles, null, false);
      }
      trajectory.push(
        `eval #${evals}: ${outcome} (files: ${Object.keys(candidateFiles).join(",")})`,
      );
      if (
        spec.refereeEvery > 0 &&
        staleEvals >= spec.refereeEvery &&
        staleEvals % spec.refereeEvery === 0 &&
        !controller.signal.aborted
      ) {
        await checkReferee();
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

  try {
    const reply = await runAgent({
      sql,
      workspace: shell.workspace(),
      session: Contracts.sessionUuid(),
      requestId: legId,
      prompt: promptLines.join("\n"),
      inference: input.inference,
      selection,
      delegation: { tools: [climbEvalTool], host: legHost },
      subagents: false,
      signal: controller.signal,
      progress: async () => {},
    });
    if (stopped) return { status: "stopped", evals, bestScore: legBest, note: "Stopped." };
    if (resetReason) return { status: "reset", evals, bestScore: legBest, note: resetReason };
    if (timedOut)
      return {
        status: "timeout",
        evals,
        bestScore: legBest,
        note: `Reached ${spec.legTimeoutSec}s leg ceiling.`,
      };
    return {
      status: "completed",
      evals,
      bestScore: legBest,
      note: (reply ?? "").trim().slice(0, 200) || "Leg finished.",
    };
  } catch (error) {
    if (stopped) return { status: "stopped", evals, bestScore: legBest, note: "Stopped." };
    if (resetReason) return { status: "reset", evals, bestScore: legBest, note: resetReason };
    if (timedOut)
      return {
        status: "timeout",
        evals,
        bestScore: legBest,
        note: `Reached ${spec.legTimeoutSec}s leg ceiling.`,
      };
    return {
      status: "failed",
      evals,
      bestScore: legBest,
      note: error instanceof Error ? error.message.slice(0, 200) : "Leg failed.",
    };
  } finally {
    clearTimeout(timer);
    input.signal?.removeEventListener("abort", onStopSignal);
    if (storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name='t3_overlay'").toArray().length)
      storage.sql.exec("DELETE FROM t3_overlay WHERE scope=?", legId);
  }
}

export function newClimbId() {
  return SecureRandom.uuidV4Unsafe().replaceAll("-", "").slice(0, 16);
}

export function buildClimbArtifactHtml(spec: ClimbSpec): string {
  const esc = (s: string) =>
    s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
  return `<!doctype html><html><head><meta charset="utf-8"><style>
body{margin:0;padding:12px 14px;font:12px/1.45 var(--font-sans,system-ui,sans-serif);color:var(--foreground);background:var(--background)}
.top{display:flex;align-items:baseline;justify-content:space-between;gap:12px;margin-bottom:10px}
.goal{font-weight:600;font-size:13px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.meta{color:var(--muted-foreground);font-size:11px;display:flex;gap:8px;align-items:center}
button{font:inherit;font-size:11px;padding:2px 8px;border-radius:5px;border:1px solid color-mix(in srgb,var(--foreground) 16%,transparent);background:transparent;color:var(--foreground);cursor:pointer}
.kpis{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:8px;margin-bottom:10px}
.kpi{padding:6px 8px;border-radius:6px;border:1px solid color-mix(in srgb,var(--foreground) 10%,transparent)}
.kpi .l{font-size:10px;text-transform:uppercase;letter-spacing:.04em;color:var(--muted-foreground)}
.kpi .v{font-size:14px;font-weight:600;font-variant-numeric:tabular-nums}
#chart{min-height:190px}
.log{margin-top:8px;font-size:11px;color:var(--muted-foreground);max-height:56px;overflow:auto}
</style></head><body>
<div class="top"><div class="goal">${esc(spec.goal)}</div><div class="meta"><span id="st">loading…</span><button id="rf">Refresh</button></div></div>
<div class="kpis">
  <div class="kpi"><div class="l">Baseline</div><div class="v" id="k-base">—</div></div>
  <div class="kpi"><div class="l">Best</div><div class="v" id="k-best">—</div></div>
  <div class="kpi"><div class="l">Delta</div><div class="v" id="k-delta">—</div></div>
  <div class="kpi"><div class="l">Legs</div><div class="v" id="k-legs">0/${spec.maxLegs}</div></div>
  <div class="kpi"><div class="l">Workers</div><div class="v" id="k-workers">0/${spec.workers}</div></div>
</div>
<div id="chart"></div>
<div class="log" id="log"></div>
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
    const d=(s.baselineScore!=null&&s.bestScore!=null&&s.baselineScore!==0)?(((s.bestScore-s.baselineScore)/Math.abs(s.baselineScore))*100).toFixed(1)+"%":"—";
    document.getElementById("k-delta").textContent=d;
    document.getElementById("k-legs").textContent=s.legsCompleted+"/"+s.spec.maxLegs;
    document.getElementById("k-workers").textContent=Object.keys(s.activeSlots||{}).length+"/"+s.spec.workers;
    const evals=[];
    const resets=[];
    let best=s.baselineScore;
    let idx=0;
    if(s.baselineScore!=null) evals.push({i:0,score:s.baselineScore,best:s.baselineScore,model:"baseline",slot:0,leg:0});
    for(const e of s.events||[]){
      if((e.kind==="eval"||e.kind==="promote")&&typeof e.score==="number"){
        idx++;
        if(typeof e.best==="number") best=e.best;
        evals.push({i:idx,score:e.score,best,model:e.model||"worker",slot:e.slot??0,leg:e.leg??0});
      }else if(e.kind==="reset"){
        resets.push({i:idx+0.5,note:e.note||"reset"});
      }
    }
    const el=document.getElementById("chart");
    el.innerHTML="";
    if(evals.length){
      const w=Math.max(360,el.clientWidth||520);
      const marks=[
        Plot.lineY(evals,{x:"i",y:"best",curve:"step-after",stroke:"currentColor",strokeWidth:2}),
        Plot.dot(evals,{x:"i",y:"score",fill:"model",r:3.5,tip:true,title:(d)=>\`#\${d.i} \${d.model} (slot \${d.slot} leg \${d.leg}): \${fmt(d.score)}\`}),
      ];
      if(resets.length) marks.push(Plot.ruleX(resets,{x:"i",stroke:"var(--muted-foreground)",strokeDasharray:"3,3",strokeOpacity:0.5}));
      el.appendChild(Plot.plot({width:w,height:190,marginLeft:52,marginRight:14,marginBottom:28,x:{label:"Eval #"},y:{grid:true,label:s.spec.unit||"Score"},color:{legend:true},marks}));
    }else{
      el.textContent="Waiting for first evaluation…";
    }
    const tail=(s.events||[]).slice(-4).reverse().map((e)=>\`[\${e.kind}\${e.leg!=null?" L"+e.leg:""}] \${e.score!=null?fmt(e.score)+" ":""}\${e.note||""}\`).join(" · ");
    document.getElementById("log").textContent=tail;
    clearTimeout(timer);
    if(s.status==="running") timer=setTimeout(render,4000);
  }catch(err){
    document.getElementById("st").textContent=String(err&&err.message||err);
  }
}
document.getElementById("rf").onclick=render;
render();
</script></body></html>`;
}
