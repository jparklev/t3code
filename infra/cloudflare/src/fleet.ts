import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type { Contracts } from "nanocode-ts";
import type { Machines } from "./machine.ts";
import { inventory } from "./resources.ts";
import { cloud } from "./targets.ts";
import { linked, listSql, readSql, searchSql, threadInput } from "./threads.ts";
import type { Env } from "./worker.ts";

const text = Schema.Trimmed.check(Schema.isMinLength(1), Schema.isMaxLength(400));
const amount = Schema.Number.check(Schema.isBetween({ minimum: 0, maximum: 1024 }));
const ClaimInput = Schema.Union([
  Schema.Struct({ action: Schema.Literal("release"), machine: text }),
  Schema.Struct({
    action: Schema.Literal("claim"),
    machine: text,
    work: text,
    cores: amount,
    memoryGiB: amount,
    paths: Schema.Array(text.check(Schema.isPattern(/^\/[^/]/))).check(Schema.isMaxLength(20)),
    hours: Schema.Number.check(Schema.isBetween({ minimum: 0.1, maximum: 24 })),
  }),
]);
const decodeClaim = Schema.decodeUnknownOption(ClaimInput);
export type Holder = { host: string; threadId: string };
export type Claim = Holder & {
  machine: string;
  work: string;
  cores: number;
  memoryGiB: number;
  paths: readonly string[];
  until: string;
};

export const machineClaimTool: Contracts.HostTool = {
  name: "machine_claim",
  effect: "idempotent",
  description:
    "Claim part of a machine before heavy work there: over 8 cores, 8 GiB or 10 minutes, or anything whose files another thread must not delete. " +
    "Refuses a claim the machine has no room for, or a path another thread holds. Each thread has one claim per machine; claiming again replaces it. " +
    "Release it when done; it also expires after `hours`. execution_targets lists every machine's load and claims. " +
    "A claim is a notice to other agents, not a limit the machine enforces.",
  parameters: {
    type: "object",
    additionalProperties: false,
    required: ["action", "machine"],
    properties: {
      action: { type: "string", enum: ["claim", "release"] },
      machine: { type: "string", description: "Machine name from execution_targets." },
      work: { type: "string", description: "What will run, in one line (required to claim)." },
      cores: { type: "number", description: "Cores the work will use (required to claim)." },
      memoryGiB: { type: "number", description: "Peak memory in GiB (required to claim)." },
      paths: {
        type: "array",
        items: { type: "string" },
        description: "Absolute paths nobody else may delete or rebuild, such as build caches.",
      },
      hours: { type: "number", description: "0.1 to 24 (default 2)." },
    },
  },
};

const now = () => DateTime.toEpochMillis(DateTime.nowUnsafe());
const overlaps = (a: string, b: string) =>
  (a + "/").startsWith(b + "/") || (b + "/").startsWith(a + "/");
const shellQuote = (value: string) => "'" + value.replaceAll("'", "'\\''") + "'";

// What agents can see and reserve across the owner's machines, and the threads on each of them.
export class Fleet {
  private readonly storage: DurableObjectStorage;
  private readonly env: Env;
  readonly machines: Machines;

  constructor(storage: DurableObjectStorage, env: Env, machines: Machines) {
    this.storage = storage;
    this.env = env;
    this.machines = machines;
  }

  private claims(machine: string) {
    const at = DateTime.formatIso(DateTime.nowUnsafe());
    const prefix = `claim:${machine}:`;
    const active: Claim[] = [];
    for (const [key, claim] of Array.from(this.storage.kv.list<Claim>({ prefix }))) {
      if (claim.until > at) active.push(claim);
      else this.storage.kv.delete(key);
    }
    return active;
  }

  // Machines with their load and claims, plus the project's other targets if one is given.
  async targets(projectId?: string) {
    const hands = await this.machines.hands();
    const listed = projectId
      ? await Effect.runPromise(inventory(projectId, this.env, async () => hands))
      : hands.map(({ name, status }) => ({ kind: "machine", id: name, status }));
    return Promise.all(
      listed.map(async (target) =>
        target.kind === "machine"
          ? {
              ...target,
              load: target.status === "offline" ? null : await this.machines.load(target.id),
              claims: this.claims(target.id),
            }
          : target,
      ),
    );
  }

  async claim(raw: unknown, holder: Holder) {
    const input = Option.getOrUndefined(decodeClaim({ paths: [], hours: 2, ...(raw as object) }));
    if (!input)
      return { error: "Expected action, machine, and to claim: work, cores and memoryGiB." };
    const { machine } = input;
    const key = `claim:${machine}:${holder.threadId}`;
    if (input.action === "release") return { ok: true, released: this.storage.kv.delete(key) };
    if (!this.machines.has(machine)) return { error: `Unknown machine ${machine}.` };
    const load = await this.machines.load(machine);
    // Nothing waits between this check and the write, so two claims can't both take the last room.
    const others = this.claims(machine).filter((c) => c.threadId !== holder.threadId);
    const paths = input.paths.map((path) => path.replace(/\/+$/, ""));
    const held = others.find((c) => c.paths.some((a) => paths.some((b) => overlaps(a, b))));
    if (held) return { error: "Another thread holds one of these paths.", heldBy: held };
    if (load) {
      const sum = (field: "cores" | "memoryGiB") => others.reduce((n, c) => n + c[field], 0);
      const cores = load.cores - sum("cores");
      // Claimed memory may not be in use yet. Leave a sixth for everything that never claims.
      const memoryGiB =
        Math.min(load.freeGiB, load.memoryGiB - sum("memoryGiB")) - load.memoryGiB / 6;
      if (input.cores > cores || input.memoryGiB > memoryGiB)
        return {
          error: `${machine} has room for ${cores} cores and ${Math.max(0, Math.floor(memoryGiB))} GiB.`,
          load,
          claims: others,
        };
    }
    const claim: Claim = {
      ...holder,
      machine,
      work: input.work,
      cores: input.cores,
      memoryGiB: input.memoryGiB,
      paths,
      until: DateTime.formatIso(DateTime.makeUnsafe(now() + input.hours * 3_600_000)),
    };
    this.storage.kv.put(key, claim);
    return { ok: true, claim, load };
  }

  // Runs one query on a machine's T3 database, or on this environment's own.
  private async query(machine: string | null, sql: string) {
    if (machine === null)
      return {
        environmentId: cloud.environmentId,
        rows: this.storage.sql.exec(sql).toArray() as Record<string, unknown>[],
      };
    const { ok, output } = await this.machines.run(
      machine,
      `cd "\${T3CODE_HOME:-$HOME/.t3}/userdata" && cat environment-id && echo && sqlite3 -readonly -json statev2.sqlite ${shellQuote(sql)}`,
    );
    const [id = "", ...json] = output.trim().split("\n");
    if (!ok) throw new Error(output.slice(0, 300) || "The query failed.");
    const environmentId = EnvironmentId.make(id.trim());
    this.storage.kv.put("machine-environment:" + environmentId, machine);
    let rows: Record<string, unknown>[];
    try {
      rows = JSON.parse(json.join("\n").trim() || "[]");
    } catch {
      throw new Error("Incomplete reply. Update hand.mjs on this machine.");
    }
    return { environmentId, rows };
  }

  async threads(name: string, raw: unknown, source?: string): Promise<unknown> {
    const input = threadInput(name, raw);
    if (!input) return { error: "Invalid thread arguments." };
    if ("threadId" in input) {
      const { environmentId, threadId } = input;
      const machine =
        environmentId === cloud.environmentId
          ? null
          : this.machines.has(environmentId)
            ? environmentId
            : this.storage.kv.get<string>("machine-environment:" + environmentId);
      if (machine === undefined)
        return { error: 'Unknown environment. Find the thread with where: "all" first.' };
      const before = "before" in input ? String(input.before) : undefined;
      const { rows } = await this.query(machine, readSql(threadId, before));
      const messages = rows.toReversed();
      return messages.length ? { messages } : { error: "No such thread, or no earlier messages." };
    }
    if (!("query" in input)) return { error: "Unknown thread tool." };
    const where = input.where ?? "all";
    if (where !== "all" && !this.machines.has(where)) return { error: `Unknown machine ${where}.` };
    const sql =
      name === "t3_thread_search"
        ? searchSql(input.query)
        : listSql(input.query, {
            ...(source ? { except: source } : {}),
            needsUser: "needsUser" in input && input.needsUser === true,
          });
    const hands = (await this.machines.hands()).filter((h) => where === "all" || h.name === where);
    const unreachable: { machine: string; error: string }[] = [];
    const found = await Promise.all(
      [...(where === "all" ? [null] : []), ...hands.map((h) => h.name)].map(async (machine) => {
        try {
          if (hands.some((h) => h.name === machine && h.status === "offline"))
            throw new Error("Offline.");
          const { environmentId, rows } = await this.query(machine, sql);
          return rows.map(({ id, title, at, ...rest }) => ({
            ...linked({ environmentId, threadId: ThreadId.make(String(id)), title: String(title) }),
            machine: machine ?? "cloudflare",
            at: String(at),
            ...rest,
          }));
        } catch (error) {
          unreachable.push({
            machine: machine ?? "cloudflare",
            error: error instanceof Error ? error.message : String(error),
          });
          return [];
        }
      }),
    );
    const threads = found.flat().toSorted((a, b) => b.at.localeCompare(a.at));
    return { threads: threads.slice(0, 60), ...(unreachable.length ? { unreachable } : {}) };
  }

  // The tools shared with agents on the owner's machines, and with artifact queries.
  async call(tool: string, input: unknown, holder?: Holder): Promise<unknown> {
    if (tool === "execution_targets") return { targets: await this.targets() };
    if (tool === "machine_claim" && holder) return this.claim(input, holder);
    if (["t3_thread_list", "t3_thread_search", "t3_thread_read"].includes(tool))
      return this.threads(tool, input, holder?.threadId);
    return { error: "Unknown fleet tool." };
  }

  // True once per outage, when a machine has been silent for ten minutes.
  async wentSilent(machine: string) {
    const since = await this.machines.silentSince(machine);
    const key = "silence-told:" + machine;
    if (since === null || now() - since < 600_000 || this.storage.kv.get(key) === since)
      return null;
    this.storage.kv.put(key, since);
    return `${machine} last answered at ${DateTime.formatIso(DateTime.makeUnsafe(since))}.`;
  }
}
