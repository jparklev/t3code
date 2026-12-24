import * as NodeAssert from "node:assert/strict";
import { it as effectIt } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { AgentRuntime, Contracts } from "nanocode-ts";
import { SqlFileSystem } from "nanocode-ts/bash";
import { Sql } from "nanocode-ts/node";
import { describe, expect, it } from "vite-plus/test";
import { unstable_dev } from "wrangler";
import { fork, merge } from "./fork.ts";
import {
  RPC_DIRECT_LIMIT,
  bytesToStream,
  decodeRpcStream,
  encodeRpcStream,
  estimateBytes,
  readRpcBytes,
} from "./rpcStream.ts";
import { timeline, type Row } from "./timeline.ts";

const RPC_LIMIT_BYTES = 32 * 1024 * 1024;

function filled(size: number, seed: number) {
  const buf = new Uint8Array(size);
  for (let i = 0; i < size; i += 4096) {
    buf[i] = (seed + (i >>> 12)) & 0xff;
    if (i + 1 < size) buf[i + 1] = seed & 0xff;
  }
  if (size > 0) buf[size - 1] = (seed ^ 0x5a) & 0xff;
  return buf;
}

function withRpcLimit(inner: Contracts.SqlHost, stats: { reads: number; maxResultBytes: number }) {
  return {
    ...inner,
    async transaction(
      kind: Contracts.SqlKind,
      operation: string,
      statements: Contracts.Statement[],
      access?: Contracts.SqlAccess,
    ) {
      const reqBytes = estimateBytes(statements);
      if (reqBytes > RPC_LIMIT_BYTES) {
        throw new Error(
          `Serialized RPC arguments or return values are limited to 32MiB, but the size of this value was: ${reqBytes} bytes.`,
        );
      }
      const res = await inner.transaction(kind, operation, statements, access);
      const resBytes = estimateBytes(res);
      if (operation === "fork.read") {
        stats.reads++;
        stats.maxResultBytes = Math.max(stats.maxResultBytes, resBytes);
      }
      if (resBytes > RPC_LIMIT_BYTES) {
        throw new Error(
          `Serialized RPC arguments or return values are limited to 32MiB, but the size of this value was: ${resBytes} bytes.`,
        );
      }
      return res;
    },
  } satisfies Contracts.SqlHost;
}

describe("fork overlay pagination and Run 21 replay", () => {
  it("replays Run 21 (>33.6 MiB overlay with overwrite + deleted 7.26 MiB temp) under 32 MiB RPC limit", async () => {
    const db = Sql.open(":memory:");
    const stats = { reads: 0, maxResultBytes: 0 };
    const sql = withRpcLimit(db, stats);
    try {
      const parentFs = SqlFileSystem.create(db, { scope: "parent" });
      await parentFs.mkdir("/workspace");

      const branch = await fork(sql, "run-21", [], async () => {
        throw new Error("unexpected lower read");
      });

      const copySizes = [
        1_927_456, 1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000,
        1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000, 1_250_000,
        1_250_000, 1_250_000, 1_250_000, 1_250_000, 721_937,
      ];
      NodeAssert.equal(
        copySizes.reduce((a, b) => a + b, 0),
        26_399_393,
      );

      const expected = new Map<string, Uint8Array>();
      for (let i = 0; i < copySizes.length; i++) {
        const size = copySizes[i]!;
        const data = filled(size, i + 1);
        const path =
          i === copySizes.length - 1 ? "/workspace/archive-0.bin" : `/workspace/archive-${i}.bin`;
        await branch.fs.write(path, data);
        expected.set(path, data);
      }
      const liveTotal = [...expected.values()].reduce((a, b) => a + b.byteLength, 0);
      NodeAssert.equal(liveTotal, 24_471_937);

      const tempBytes = filled(7_264_283, 99);
      await branch.fs.write("/workspace/join-check", tempBytes);
      await branch.fs.remove("/workspace/join-check");

      stats.reads = 0;
      stats.maxResultBytes = 0;
      const resumed = await fork(sql, "run-21", [], async () => {
        throw new Error("unexpected lower read");
      });
      expect(stats.reads).toBeGreaterThan(8);
      expect(stats.maxResultBytes).toBeLessThan(6 * 1024 * 1024);

      expect(await resumed.fs.stat("/workspace/join-check")).toBeNull();
      for (const [path, bytes] of expected) {
        const actual = await resumed.fs.read(path);
        NodeAssert.equal(Buffer.compare(actual, bytes), 0, `mismatch at ${path}`);
      }

      const updates = await resumed.updates();
      expect(updates).toHaveLength(expected.size);
      await merge(parentFs, updates);
      for (const [path, bytes] of expected) {
        NodeAssert.equal(Buffer.compare(await parentFs.read(path), bytes), 0);
      }
    } finally {
      db.close();
    }
  });

  it("handles multi-page chunked writes, empty files, append, rename, delete, chmod, links, and sibling scopes", async () => {
    const db = Sql.open(":memory:");
    const sql = withRpcLimit(db, { reads: 0, maxResultBytes: 0 });
    try {
      const enc = (s: string) => new TextEncoder().encode(s);
      const lowerFiles = new Map<string, Uint8Array>([
        ["keep.txt", enc("seed")],
        ["drop.txt", enc("remove-me")],
        ["orig.txt", enc("before-rename")],
      ]);
      const manifest = [...lowerFiles.entries()].map(([path, data]) => ({
        path,
        size: data.byteLength,
        mode: 0o644,
      }));
      const readLower = async (path: string) => lowerFiles.get(path)!;

      const branchA = await fork(sql, "scope-a", manifest, readLower);
      const branchB = await fork(sql, "scope-b", manifest, readLower);

      const big = filled(6 * 1024 * 1024 + 200_000, 42);
      await branchA.fs.write("/workspace/big.bin", big);
      await branchB.fs.write("/workspace/other.txt", enc("scope-b-only"));
      await branchA.fs.write("/workspace/empty.txt", new Uint8Array(0));
      await branchA.fs.write("/workspace/keep.txt", enc("+appended"), true);
      await branchA.fs.rename("/workspace/orig.txt", "/workspace/moved.txt");
      await branchA.fs.remove("/workspace/drop.txt");
      await branchA.fs.chmod!("/workspace/moved.txt", 0o755);
      await branchA.fs.symlink!("/workspace/moved.txt", "/workspace/sym.txt");
      await branchA.fs.link!("/workspace/moved.txt", "/workspace/hard.txt");

      const reopenedA = await fork(sql, "scope-a", manifest, readLower);
      const reopenedB = await fork(sql, "scope-b", manifest, readLower);

      NodeAssert.equal(Buffer.compare(await reopenedA.fs.read("/workspace/big.bin"), big), 0);
      expect((await reopenedA.fs.read("/workspace/empty.txt")).byteLength).toBe(0);
      expect(new TextDecoder().decode(await reopenedA.fs.read("/workspace/keep.txt"))).toBe(
        "seed+appended",
      );
      expect(await reopenedA.fs.stat("/workspace/orig.txt")).toBeNull();
      expect(await reopenedA.fs.stat("/workspace/drop.txt")).toBeNull();
      expect(new TextDecoder().decode(await reopenedA.fs.read("/workspace/moved.txt"))).toBe(
        "before-rename",
      );
      expect((await reopenedA.fs.lstat!("/workspace/moved.txt"))?.mode).toBe(0o755);
      expect(await reopenedA.fs.readlink!("/workspace/sym.txt")).toBe("/workspace/moved.txt");
      expect(new TextDecoder().decode(await reopenedA.fs.read("/workspace/hard.txt"))).toBe(
        "before-rename",
      );
      expect(await reopenedA.fs.stat("/workspace/other.txt")).toBeNull();

      expect(new TextDecoder().decode(await reopenedB.fs.read("/workspace/other.txt"))).toBe(
        "scope-b-only",
      );
      expect(await reopenedB.fs.stat("/workspace/big.bin")).toBeNull();
      expect(new TextDecoder().decode(await reopenedB.fs.read("/workspace/drop.txt"))).toBe(
        "remove-me",
      );
    } finally {
      db.close();
    }
  });
});

describe("rpcStream codec and atomic 32 MiB merge", () => {
  it("preserves BOM strings, ArrayBuffer vs Uint8Array, backing-buffer estimates, and rejects truncated streams", async () => {
    const ab = filled(128 * 1024, 7).buffer;
    const u8 = filled(96 * 1024, 9);
    const payload: [
      Contracts.Statement,
      {
        path: string;
        before: null;
        after: Uint8Array;
        mode: number;
        oldMode: null;
        flag: boolean;
        bom: string;
      },
    ] = [
      ["INSERT INTO t VALUES(?,?,?,?,?)", null, 42.5, "\uFEFFhello-λ", ab, new ArrayBuffer(0)],
      {
        path: "/workspace/x",
        before: null,
        after: u8,
        mode: 0o644,
        oldMode: null,
        flag: true,
        bom: "\uFEFFhi",
      },
    ];
    const decoded = await decodeRpcStream<typeof payload>(encodeRpcStream(payload));
    expect(decoded[0][0]).toBe("INSERT INTO t VALUES(?,?,?,?,?)");
    expect(decoded[0][1]).toBeNull();
    expect(decoded[0][2]).toBe(42.5);
    expect(decoded[0][3]).toBe("\uFEFFhello-λ");
    expect(decoded[0][4]).toBeInstanceOf(ArrayBuffer);
    expect(Buffer.compare(new Uint8Array(decoded[0][4] as ArrayBuffer), new Uint8Array(ab))).toBe(
      0,
    );
    expect(decoded[0][5]).toBeInstanceOf(ArrayBuffer);
    expect((decoded[0][5] as ArrayBuffer).byteLength).toBe(0);
    const obj = decoded[1];
    expect(obj.after).toBeInstanceOf(Uint8Array);
    expect(Buffer.compare(obj.after, u8)).toBe(0);
    expect(obj.flag).toBe(true);
    expect(obj.bom).toBe("\uFEFFhi");

    // A 10-byte view over a 34 MiB backing buffer must be estimated by its backing buffer size.
    const hugeView = new Uint8Array(new ArrayBuffer(34 * 1024 * 1024), 0, 10);
    expect(estimateBytes(hugeView)).toBeGreaterThan(RPC_DIRECT_LIMIT);

    // Truncated stream must throw and cancel the underlying reader cleanly.
    const raw = await readRpcBytes(encodeRpcStream(payload));
    const truncated = bytesToStream(raw!.subarray(0, raw!.byteLength - 5));
    await expect(decodeRpcStream(truncated)).rejects.toThrow(/Unexpected end/);
  });

  it("refuses a write past 32 MiB so the turn stays mergeable and files can still be deleted", async () => {
    const db = Sql.open(":memory:");
    try {
      const MiB = 1024 * 1024;
      const seed = filled(10 * MiB, 7);
      const open = () =>
        fork(
          db,
          "budget",
          [{ path: "seed.bin", size: seed.length, mode: 0o644 }],
          async () => seed,
        );
      const branch = await open();
      // An identical rewrite changes nothing, so it must not use up the budget.
      await branch.fs.write("/workspace/seed.bin", seed);
      for (let i = 0; i < 8; i++)
        await branch.fs.write(`/workspace/copy-${i}.bin`, filled(4 * MiB, i));
      await expect(branch.fs.write("/workspace/one-more", filled(1, 1))).rejects.toThrow(
        /32 MiB.*Delete files/,
      );
      await expect(branch.fs.write("/workspace/copy-0.bin", filled(1, 1), true)).rejects.toThrow(
        /32 MiB/,
      );
      await branch.fs.mkdir("/tmp");
      await branch.fs.write("/tmp/outside.bin", filled(MiB, 1));
      expect(await branch.updates()).toHaveLength(8);

      // Moving a project file counts its old and new bytes: 20 MiB here, so 12 MiB is left.
      const moved = await fork(
        db,
        "budget-move",
        [{ path: "seed.bin", size: seed.length, mode: 0o644 }],
        async () => seed,
      );
      await moved.fs.write("/workspace/small", filled(1, 1));
      await moved.fs.rename("/workspace/seed.bin", "/workspace/moved.bin");
      await expect(moved.fs.write("/workspace/big", filled(12 * MiB, 1))).rejects.toThrow(/32 MiB/);
      await moved.fs.write("/workspace/big", filled(12 * MiB - 1, 1));
      expect(await moved.updates()).toHaveLength(4);

      // A file moved in from outside counts too.
      const incoming = await fork(db, "budget-incoming", [], async () => seed);
      await incoming.fs.mkdir("/tmp");
      await incoming.fs.write("/workspace/small", filled(1, 1));
      await incoming.fs.write("/tmp/large", filled(20 * MiB, 1));
      await incoming.fs.rename("/tmp/large", "/workspace/large");
      await expect(incoming.fs.write("/workspace/big", filled(12 * MiB, 1))).rejects.toThrow(
        /32 MiB/,
      );

      // A resumed turn sees the same budget, and deleting makes room.
      const resumed = await open();
      expect(await resumed.fs.stat("/workspace/one-more")).toBeNull();
      await expect(resumed.fs.write("/workspace/one-more", filled(1, 1))).rejects.toThrow(/32 MiB/);
      await resumed.fs.remove("/workspace/copy-0.bin");
      await resumed.fs.write("/workspace/one-more", filled(1, 1));
      expect(await resumed.updates()).toHaveLength(8);

      // Appending to a changed file costs only the added bytes: 28 MiB + 1 is used, so 4 MiB - 1 fits.
      await resumed.fs.write("/workspace/copy-1.bin", filled(4 * MiB - 1, 1), true);
      await expect(resumed.fs.write("/workspace/copy-1.bin", filled(1, 1), true)).rejects.toThrow(
        /32 MiB/,
      );
      expect(await resumed.updates()).toHaveLength(8);
    } finally {
      db.close();
    }
  });

  it("merges exactly 32 MiB of old+new bytes atomically and rejects stale preimages all-or-nothing", async () => {
    const db = Sql.open(":memory:");
    try {
      const parentFs = SqlFileSystem.create(db, { scope: "atomic" });
      await parentFs.mkdir("/workspace");
      const oldA = filled(16 * 1024 * 1024, 1);
      await parentFs.write("/workspace/a.bin", oldA);
      await parentFs.write("/workspace/b.txt", new TextEncoder().encode("v1"));

      const manifest = [
        { path: "a.bin", size: oldA.byteLength, mode: 0o644 },
        { path: "b.txt", size: 2, mode: 0o644 },
      ];
      const branch = await fork(db, "atomic-run", manifest, (p) =>
        parentFs.read("/workspace/" + p),
      );
      const newA = filled(16 * 1024 * 1024 - 4, 2);
      await branch.fs.write("/workspace/a.bin", newA);
      await branch.fs.write("/workspace/b.txt", new TextEncoder().encode("v2"));

      const updates = await branch.updates();
      const total = updates.reduce(
        (sum, u) => sum + (u.before?.byteLength ?? 0) + (u.after?.byteLength ?? 0),
        0,
      );
      expect(total).toBe(32 * 1024 * 1024);

      const roundTripped = await decodeRpcStream<typeof updates>(encodeRpcStream(updates));

      await parentFs.write("/workspace/b.txt", new TextEncoder().encode("concurrent"));
      await expect(merge(parentFs, roundTripped)).rejects.toThrow(/Another turn changed/);
      NodeAssert.equal(Buffer.compare(await parentFs.read("/workspace/a.bin"), oldA), 0);

      await parentFs.write("/workspace/b.txt", new TextEncoder().encode("v1"));
      await merge(parentFs, roundTripped);
      NodeAssert.equal(Buffer.compare(await parentFs.read("/workspace/a.bin"), newA), 0);
      expect(new TextDecoder().decode(await parentFs.read("/workspace/b.txt"))).toBe("v2");
    } finally {
      db.close();
    }
  });
});

describe("timeline bounded batching and failure recovery", () => {
  it("bounds progress batches by byte budget and delivers all rows after repeated failures", async () => {
    const delivered: Row[] = [];
    const batchSizes: number[] = [];
    const maxBatchBytes = 2500;
    let callNum = 0;
    const tl = timeline(
      "req-1",
      async (rows) => {
        callNum++;
        const bytes = new TextEncoder().encode(JSON.stringify(rows)).length;
        batchSizes.push(bytes);
        if (callNum === 2 || callNum === 3) throw new Error("transient progress failure");
        delivered.push(...rows);
      },
      maxBatchBytes,
    );

    const events: Contracts.LoggedEvent[] = [];
    for (let i = 0; i < 8; i++) {
      events.push({
        seq: i + 1,
        request_id: "req-1",
        created_at: 1000 + i,
        event: {
          source: "agent",
          event: {
            type: "tool.call",
            payload: {
              call_id: `call-${i}`,
              tool: "exec_command",
              arguments: { cmd: `echo ${"x".repeat(600)}-${i}` },
            },
          },
        },
      });
    }
    tl.publish(events);
    await tl.flush();
    await tl.flush();
    await tl.flush();

    expect(Math.max(...batchSizes)).toBeLessThanOrEqual(maxBatchBytes);
    const byId = new Map(delivered.map((r) => [r.id, r]));
    expect(byId.size).toBe(8);
    expect(delivered.length).toBe(8);
  });
});

describe("workerd production Project DO RPC, Nanocode WASM recovery, and fencing", () => {
  effectIt.live(
    "verifies production >32 MiB RPCs, real WASM multi-recovery/yield/401, generation fencing, and durable finalization",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const srcDir = import.meta.dirname;
        const cfDir = path.dirname(srcDir);
        const wranglerTmp = path.join(cfDir, ".wrangler");
        yield* fs.makeDirectory(wranglerTmp, { recursive: true });
        const tmpDir = yield* fs.makeTempDirectoryScoped({
          directory: wranglerTmp,
          prefix: "test-rpc-",
        });
        const workerPath = path.join(tmpDir, "harness.ts");
        const configPath = path.join(tmpDir, "wrangler.jsonc");
        const persistTo = path.join(tmpDir, "state");

        // Keep ProviderInstanceId referenced so imports stay clean in TypeScript.
        void ProviderInstanceId;
        void AgentRuntime;
        void Contracts;

        const workerCode = `
import { Contracts, HostCells } from "nanocode-ts";
import { Sql } from "nanocode-ts/cloudflare";
import { SqlFileSystem } from "nanocode-ts/bash";
import * as Sqlite from "@effect/sql-sqlite-do/SqliteClient";
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as EventSink from ${JSON.stringify(path.resolve(cfDir, "../../apps/server/src/orchestration-v2/EventSink.ts"))};
import * as EventStore from ${JSON.stringify(path.resolve(cfDir, "../../apps/server/src/orchestration-v2/EventStore.ts"))};
import * as ProjectStore from ${JSON.stringify(path.resolve(cfDir, "../../apps/server/src/orchestration-v2/ProjectStore.ts"))};
import * as ProjectionStore from ${JSON.stringify(path.resolve(cfDir, "../../apps/server/src/orchestration-v2/ProjectionStore.ts"))};
import * as Receipts from ${JSON.stringify(path.resolve(cfDir, "../../apps/server/src/orchestration-v2/CommandReceiptStore.ts"))};
import ddl from ${JSON.stringify(path.join(cfDir, "schema.json"))} with { type: "json" };
import { decodeThreadHistoryCursor } from ${JSON.stringify(path.resolve(cfDir, "../../apps/server/src/orchestration-v2/threadHistoryPaging.ts"))};
import * as AgentMod from ${JSON.stringify(path.join(srcDir, "agent.ts"))};
const { runAgent } = AgentMod;
import {
  readWindowedHistorySlice,
  readWindowedSnapshot,
} from ${JSON.stringify(path.join(srcDir, "handlers.ts"))};
import { cloud } from ${JSON.stringify(path.join(srcDir, "targets.ts"))};
import { Project } from ${JSON.stringify(path.join(srcDir, "project.ts"))};
import {
  decodeRpcStream,
  encodeRpcStream,
  readRpcBytes,
} from ${JSON.stringify(path.join(srcDir, "rpcStream.ts"))};
import { Turns, threadCreated, turnsLayer } from ${JSON.stringify(path.join(srcDir, "turns.ts"))};

function pattern(size, seed) {
  const b = new Uint8Array(size);
  for (let i = 0; i < size; i += 4096) b[i] = (seed + (i >>> 12)) & 0xff;
  if (size) b[size - 1] = seed & 0xff;
  return b;
}

const hooks = new Map();
const r2Store = new Map();

export class ProdProjectDO extends Project {
  constructor(ctx, env) {
    const mockEnv = {
      ...env,
      T3_ADMIN: "1",
      REVISIONS: {
        get: async (key) => {
          const data = r2Store.get(key);
          return data ? { arrayBuffer: async () => data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength), size: data.byteLength } : null;
        },
        put: async (key, data) => {
          r2Store.set(key, data instanceof Uint8Array ? new Uint8Array(data) : new Uint8Array(await new Response(data).arrayBuffer()));
        },
      },
      PROJECT: {
        getByName: () => ({
          recover: async (id) => {
            const h = hooks.get(id);
            if (h?.onRecover) return h.onRecover(id);
          },
          release: async (id) => {
            const h = hooks.get(id);
            if (h?.onRelease) return h.onRelease(id);
          },
        }),
      },
      ENVIRONMENT: {
        getByName: () => ({
          finish: async (tid, rid, ans) => {
            const h = hooks.get(rid);
            if (h?.onFinish) return h.onFinish(tid, rid, ans, env);
            h?.finishes.push({ tid, rid, ans });
          },
        }),
      },
      RUNNER: {
        run: (job, gen) => hooks.get(job.requestId).runner(job, gen),
      },
    };
    super(ctx, mockEnv);
  }

  // Test helpers exposing production Project DO storage/setup cleanly without reimplementing RPCs.
  async setupThreadJob(job, gen = 1) {
    this.ctx.storage.kv.put("job", job);
    this.ctx.storage.kv.put("gen", gen);
  }
  async seedGitBlob(key, size, seed) {
    const sql = Sql.create(this.ctx.storage);
    const fs = SqlFileSystem.create(sql, { scope: "git-packs" });
    await fs.write("/" + key.replace("/", "-"), pattern(size, seed));
  }
  async seedProjectWorkspace(projectId) {
    await this.initialize(projectId, []);
    const sql = Sql.create(this.ctx.storage);
    const fs = SqlFileSystem.create(sql, { scope: projectId });
    if (!(await fs.stat("/workspace"))) await fs.mkdir("/workspace");
    if (!(await fs.stat("/workspace/.git"))) await fs.mkdir("/workspace/.git");
  }
  async countTable(table) {
    if (!this.ctx.storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name=?", table).toArray().length)
      return 0;
    return Number(this.ctx.storage.sql.exec("SELECT count(*) FROM " + table).raw().next().value[0]);
  }
  async countScoped(table, scope) {
    if (!this.ctx.storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name=?", table).toArray().length)
      return 0;
    return Number(
      this.ctx.storage.sql.exec("SELECT count(*) FROM " + table + " WHERE scope=?", scope).raw().next().value[0],
    );
  }
  async seedTurnTables(scope) {
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t3_overlay (scope TEXT, seq INTEGER PRIMARY KEY, op TEXT, data BLOB)");
    this.ctx.storage.sql.exec("INSERT INTO t3_overlay(scope, op, data) VALUES(?, '[]', NULL)", scope);
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t3_staged (scope TEXT, id TEXT, path TEXT, size INTEGER, done INTEGER DEFAULT 1, PRIMARY KEY (scope, id))");
    this.ctx.storage.sql.exec("INSERT INTO t3_staged(scope, id, path, size, done) VALUES(?, 'a1', '/workspace/.t3-attachments/f', 1, 1)", scope);
  }
  async kvState(keys) {
    const out = {};
    for (const k of keys) out[k] = this.ctx.storage.kv.get(k) ?? null;
    return out;
  }

  async testHungFencingWhileActive(job, projectStub) {
    const realNow = Date.now;
    let offsetMs = 0;
    Date.now = () => realNow() + offsetMs;
    let resolveGen1;
    let resolveGen2;
    const gens = [];
    const h = {
      finishes: [],
      runner: async (j, gen) => {
        gens.push(gen);
        await projectStub.begin(j.requestId, j.threadId, gen);
        if (gen === 1) return await new Promise((r) => { resolveGen1 = r; });
        return await new Promise((r) => { resolveGen2 = r; });
      },
    };
    hooks.set(job.requestId, h);
    try {
      await this.start(job);
      await new Promise((r) => setTimeout(r, 20));
      offsetMs += 30_000;
      await this.alarm();
      await new Promise((r) => setTimeout(r, 20));
      const gensAt30s = [...gens];

      // Advance past 90s stall timeout -> alarm starts gen 2 WHILE gen 2 stays active!
      offsetMs += 70_000;
      await this.alarm();
      await new Promise((r) => setTimeout(r, 30));

      // Verify gen 1 is fenced across Thread AND Project DO WHILE gen 2 is still running!
      const stalePoll = await this.poll(job.requestId, 1);
      let staleSqlRejected = false;
      try {
        await this.transaction(job.requestId, "store", "test", [["SELECT 1"]], "read", 1);
      } catch {
        staleSqlRejected = true;
      }
      let staleCommitRejected = false;
      try {
        await projectStub.commit(
          job.requestId,
          [{ path: "/workspace/stale.txt", before: null, after: new Uint8Array([1]), mode: 0o644, oldMode: null }],
          1,
        );
      } catch {
        staleCommitRejected = true;
      }
      let staleReplyRejected = false;
      try {
        this.saveCompletedReply(job.requestId, 1, "stale-reply");
      } catch {
        staleReplyRejected = true;
      }

      // Resolve stale gen 1 while gen 2 is still running -> ignored, must not finish or clear gen 2!
      resolveGen1({ ok: true, text: "stale-gen-1" });
      await new Promise((r) => setTimeout(r, 20));
      const finishesWhileGen2Running = h.finishes.length;

      // Now gen 2 saves completed reply, commits cleanly, and finishes!
      this.saveCompletedReply(job.requestId, 2, "fresh-gen-2");
      const savedReply = this.completedReply(job.requestId, 2);
      await projectStub.commit(
        job.requestId,
        [{ path: "/workspace/fresh.txt", before: null, after: new Uint8Array([2]), mode: 0o644, oldMode: null }],
        2,
      );
      resolveGen2({ ok: true, text: savedReply });
      await new Promise((r) => setTimeout(r, 30));

      return {
        gensAt30s,
        gens,
        stalePoll,
        staleSqlRejected,
        staleCommitRejected,
        staleReplyRejected,
        finishesWhileGen2Running,
        finishes: h.finishes,
      };
    } finally {
      Date.now = realNow;
    }
  }

  async testFinalizationDurability(job) {
    let finishCalls = 0;
    let releaseCalls = 0;
    const h = {
      finishes: [],
      runner: async () => ({ ok: true, text: "precious-answer" }),
      onFinish: async (tid, rid, ans) => {
        finishCalls++;
        if (finishCalls <= 8) throw new Error("env down #" + finishCalls);
        h.finishes.push({ tid, rid, ans });
      },
      onRelease: async () => {
        releaseCalls++;
        if (releaseCalls <= 2) throw new Error("release hiccup #" + releaseCalls);
      },
    };
    hooks.set(job.requestId, h);
    await this.start(job);
    await new Promise((r) => setTimeout(r, 10));
    // Run 8 failing finish attempts (> 6!) -> answer + job + alarm MUST remain intact!
    for (let i = 0; i < 7; i++) {
      await this.alarm();
      await new Promise((r) => setTimeout(r, 10));
    }
    const after8FinishFails = {
      finishCalls,
      hasPending: Boolean(this.ctx.storage.kv.get("pendingFinishes")?.length),
      hasJob: Boolean(this.ctx.storage.kv.get("job")),
      hasAlarm: (await this.ctx.storage.getAlarm()) !== null,
      delivered: Boolean(this.ctx.storage.kv.get("pendingFinishes")?.[0]?.delivered),
    };
    // Next alarm succeeds finish (9th call), fails release (#1), then #2, then succeeds release (#3)!
    for (let i = 0; i < 4 && (await this.ctx.storage.getAlarm()) !== null; i++) {
      await this.alarm();
      await new Promise((r) => setTimeout(r, 10));
    }
    return {
      after8FinishFails,
      finishCalls,
      releaseCalls,
      finishes: h.finishes,
      jobCleared: !this.ctx.storage.kv.get("job"),
      alarmCleared: (await this.ctx.storage.getAlarm()) === null,
    };
  }

  async testSteerDurability(job) {
    await this.setupThreadJob(job, 1);
    await this.steer(job.requestId, "s1", "pivot now");
    await this.steer(job.requestId, "s2", "also check tests");
    // Runner 1 polls but dies before acking!
    const p1 = await this.poll(job.requestId, 1);
    // Replacement runner 2 takes over (gen = 2) -> steers MUST still be queued!
    this.ctx.storage.kv.put("gen", 2);
    const p2 = await this.poll(job.requestId, 2);
    // Runner 2 acks s1 only; s2 stays until acked.
    this.ackSteer(job.requestId, 2, "s1");
    const p3 = await this.poll(job.requestId, 2);
    this.ackSteer(job.requestId, 2, "s2");
    const p4 = await this.poll(job.requestId, 2);
    return { p1, p2, p3, p4 };
  }

  async testRealWasmRecoveryAndYield() {
    // 1. Reproduce Astra's 7-slice seq-reuse probe with real Nanocode WASM + real Project.noteProgress!
    const req1 = "wasm-7-tools";
    const sid1 = Contracts.sessionUuid();
    await this.setupThreadJob(makeJob(req1), 1);
    this.ctx.storage.kv.put("failures", 0);
    const realSql = Sql.create(this.ctx.storage);
    let completedTools = 0;
    let failOnNextSql = false;
    const progressMarksLog = [];
    const maxFailuresSeen = [];

    const runSlice = async (gen, opts) => {
      this.ctx.storage.kv.put("gen", gen);
      const curFailures = this.ctx.storage.kv.get("failures") ?? 0;
      this.ctx.storage.kv.put("failures", curFailures + 1);
      failOnNextSql = false;
      let sawYield = false;
      let sliceFetchCalls = 0;
      const wrappedSql = {
        sole_writer: true,
        value_limit: Sql.valueLimitBytes,
        transaction: async (kind, op, stmts, access) => {
          if (failOnNextSql && access === "write") {
            failOnNextSql = false;
            throw new Error("injected post-tool sql drop");
          }
          return realSql.transaction(kind, op, stmts, access);
        },
      };
      const origFetch = globalThis.fetch;
      globalThis.fetch = async (url, init) => {
        if (init?.signal?.aborted) throw init.signal.reason ?? new Error("aborted");
        if (opts.http401) {
          return new Response(JSON.stringify({ error: { message: "unauthorized" } }), {
            status: 401,
            headers: { "content-type": "application/json" },
          });
        }
        const sse = (events) =>
          new Response(events.map((e) => "data: " + JSON.stringify(e) + "\\n\\n").join(""), {
            status: 200,
            headers: { "content-type": "text/event-stream" },
          });
        sliceFetchCalls++;
        const nextTool = completedTools + 1;
        if (completedTools < opts.totalTools) {
          const id = opts.requestId + "_" + nextTool + "_" + sliceFetchCalls;
          const fc = {
            type: "function_call",
            id: "fc_" + id,
            call_id: "call_" + id,
            name: "ping",
            arguments: "{}",
            status: "completed",
          };
          return sse([
            { type: "response.created", response: { id: "resp_" + id } },
            { type: "response.output_item.done", output_index: 0, item: fc },
            {
              type: "response.completed",
              response: {
                id: "resp_" + id,
                status: "completed",
                output: [fc],
                usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
              },
            },
          ]);
        }
        const msg = {
          type: "message",
          id: "msg_final_" + gen,
          role: "assistant",
          status: "completed",
          content: [{ type: "output_text", text: "WASM_DONE", annotations: [] }],
        };
        return sse([
          { type: "response.created", response: { id: "resp_final_" + gen } },
          { type: "response.output_item.done", output_index: 0, item: msg },
          {
            type: "response.completed",
            response: {
              id: "resp_final_" + gen,
              status: "completed",
              output: [msg],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          },
        ]);
      };
      try {
        const text = await runAgent({
          sql: wrappedSql,
          workspace: {
            read: async () => null,
            readBytes: async () => null,
            write: async () => {},
            writeBytes: async () => {},
            remove: async () => {},
            run: async () => ({ exit_code: 0, stdout: "", stderr: "" }),
          },
          session: opts.session,
          requestId: opts.requestId,
          prompt: "go",
          inference: { key: "test-key" },
          selection: { instanceId: "codex", model: "gpt-5.4" },
          progress: async () => {},
          workspaceTools: "none",
          subagents: false,
          delegation: {
            tools: [{ name: "ping", description: "ping", parameters: { type: "object", properties: {} } }],
            host: {
              call: async () => {
                if (opts.toolDelayMs) await new Promise((r) => setTimeout(r, opts.toolDelayMs));
                return { ok: true, step: completedTools + 1 };
              },
            },
          },
          ...(opts.maxSliceMs ? { maxSliceMs: opts.maxSliceMs } : {}),
          onYield: () => {
            sawYield = true;
          },
          onProgress: (marks) => {
            progressMarksLog.push(marks);
            this.noteProgress(opts.requestId, gen, marks);
            if (marks.some((m) => m.startsWith("tool:"))) {
              completedTools++;
              if (opts.failAfterTool) failOnNextSql = true;
            }
          },
          onRetry: (reason) => {
            this.noteFailure(opts.requestId, gen, reason);
          },
        });
        maxFailuresSeen.push(this.ctx.storage.kv.get("failures") ?? 0);
        return { text, sawYield, failuresAfter: this.ctx.storage.kv.get("failures") ?? 0 };
      } finally {
        globalThis.fetch = origFetch;
      }
    };

    // Part A: 7 consecutive tool calls with injected SQL crash after each + 8th finishes!
    let finalReply = null;
    let slicesRun = 0;
    for (let g = 1; g <= 10; g++) {
      slicesRun++;
      const res = await runSlice(g, {
        session: sid1,
        requestId: req1,
        totalTools: 7,
        failAfterTool: true,
      });
      if (res.text !== null) {
        finalReply = res.text;
        break;
      }
    }
    const partAMaxFailure = Math.max(...maxFailuresSeen);

    // Part B: Mocked HTTP 401 -> zero progress marks (none of input.accepted / run.started /
    // model.attempt.* / model.call.failed / run.failed count!), failure counter increments!
    const req401 = "wasm-401";
    const sid401 = Contracts.sessionUuid();
    await this.setupThreadJob(makeJob(req401), 1);
    this.ctx.storage.kv.put("failures", 0);
    const before401Marks = progressMarksLog.length;
    let error401 = "";
    try {
      await runSlice(1, { session: sid401, requestId: req401, totalTools: 0, http401: true });
    } catch (err) {
      error401 = err instanceof Error ? err.message : String(err ?? "");
    }
    const marksDuring401 = progressMarksLog.length - before401Marks;
    const failuresAfter401 = this.ctx.storage.kv.get("failures") ?? 0;

    // Part C: Cooperative yield inside ONE runtime.drive() with maxSliceMs=1 and 3 tools taking 30ms each!
    const reqYield = "wasm-yield";
    const sidYield = Contracts.sessionUuid();
    await this.setupThreadJob(makeJob(reqYield), 1);
    this.ctx.storage.kv.put("failures", 0);
    completedTools = 0;
    const y1 = await runSlice(1, {
      session: sidYield,
      requestId: reqYield,
      totalTools: 3,
      toolDelayMs: 30,
      maxSliceMs: 1,
    });
    const y2 = await runSlice(2, {
      session: sidYield,
      requestId: reqYield,
      totalTools: 3,
      toolDelayMs: 5,
      maxSliceMs: 60_000,
    });

    // Part D: Completed turn before saveCompletedReply -> fresh runAgent recovers reply via runtime.page() without calling fetch!
    const reqDone = "wasm-done-page";
    const sidDone = Contracts.sessionUuid();
    await this.setupThreadJob(makeJob(reqDone), 1);
    completedTools = 0;
    const d1 = await runSlice(1, {
      session: sidDone,
      requestId: reqDone,
      totalTools: 0,
      maxSliceMs: 60_000,
    });
    // Now run a fresh runAgent on the same journal (NO saveCompletedReply!) with fetch throwing if invoked!
    let fetchCalledOnReopen = false;
    const origFetch2 = globalThis.fetch;
    globalThis.fetch = async () => {
      fetchCalledOnReopen = true;
      throw new Error("should not call inference on already-completed turn");
    };
    let d2Text = null;
    try {
      d2Text = await runAgent({
        sql: realSql,
        workspace: {
          read: async () => null,
          readBytes: async () => null,
          write: async () => {},
          writeBytes: async () => {},
          remove: async () => {},
          run: async () => ({ exit_code: 0, stdout: "", stderr: "" }),
        },
        session: sidDone,
        requestId: reqDone,
        prompt: "go",
        inference: { key: "test-key" },
        selection: { instanceId: "codex", model: "gpt-5.4" },
        progress: async () => {},
        workspaceTools: "none",
        subagents: false,
      });
    } finally {
      globalThis.fetch = origFetch2;
    }

    // Part E: Steer interrupted immediately after runtime.steer() before durable input.accepted ->
    // steer stays unacked in KV and is delivered to the replacement runner's model request, then acked!
    const reqSteer = "wasm-steer-durable";
    const sidSteer = Contracts.sessionUuid();
    await this.setupThreadJob(makeJob(reqSteer), 1);
    const runSteerSlice = async (gen, crashInTool) => {
      this.ctx.storage.kv.put("gen", gen);
      const seenBodies = [];
      let sliceCalls = 0;
      let toolCalls = 0;
      const acked = [];
      const retries = [];
      let crashNextSql = false;
      const steerSql = {
        sole_writer: true,
        value_limit: Sql.valueLimitBytes,
        transaction: async (kind, op, stmts, access) => {
          if (crashNextSql && access !== "read") throw new Error("runner died after runtime.steer");
          return realSql.transaction(kind, op, stmts, access);
        },
      };
      const origF = globalThis.fetch;
      globalThis.fetch = async (_u, init) => {
        if (init?.signal?.aborted) throw init.signal.reason ?? new Error("aborted");
        const bodyText =
          typeof init?.body === "string" ? init.body : new TextDecoder().decode(init?.body);
        seenBodies.push(bodyText);
        sliceCalls++;
        const sse = (events) =>
          new Response(events.map((e) => "data: " + JSON.stringify(e) + "\\n\\n").join(""), {
            status: 200,
            headers: { "content-type": "text/event-stream" },
          });
        if (sliceCalls === 1 && (crashInTool || !bodyText.includes("PIVOT_DURABLE_TOKEN"))) {
          const fc = {
            type: "function_call",
            id: "fc_st_" + gen,
            call_id: "call_st_" + gen,
            name: "slow_tool",
            arguments: "{}",
            status: "completed",
          };
          return sse([
            { type: "response.created", response: { id: "resp_st_" + gen } },
            { type: "response.output_item.done", output_index: 0, item: fc },
            {
              type: "response.completed",
              response: {
                id: "resp_st_" + gen,
                status: "completed",
                output: [fc],
                usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
              },
            },
          ]);
        }
        const msg = {
          type: "message",
          id: "msg_st_" + gen,
          role: "assistant",
          status: "completed",
          content: [{ type: "output_text", text: "STEER_DONE", annotations: [] }],
        };
        return sse([
          { type: "response.created", response: { id: "resp_st_done_" + gen } },
          { type: "response.output_item.done", output_index: 0, item: msg },
          {
            type: "response.completed",
            response: {
              id: "resp_st_done_" + gen,
              status: "completed",
              output: [msg],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          },
        ]);
      };
      try {
        const text = await runAgent({
          sql: steerSql,
          workspace: {
            read: async () => null,
            readBytes: async () => null,
            write: async () => {},
            writeBytes: async () => {},
            remove: async () => {},
            run: async () => ({ exit_code: 0, stdout: "", stderr: "" }),
          },
          session: sidSteer,
          requestId: reqSteer,
          prompt: "original prompt",
          inference: { key: "test-key" },
          selection: { instanceId: "codex", model: "gpt-5.4" },
          progress: async () => {},
          workspaceTools: "none",
          subagents: false,
          pollControl: () => this.poll(reqSteer, gen),
          ackSteer: async (id) => {
            acked.push(id);
            this.ackSteer(reqSteer, gen, id);
          },
          onRetry: (r) => retries.push(r),
          delegation: {
            tools: [{ name: "slow_tool", description: "s", parameters: { type: "object", properties: {} } }],
            host: {
              call: async () => {
                toolCalls++;
                if (crashInTool) {
                  // Enqueue steer mid-tool, wait for 750ms pollControl to call runtime.steer(),
                  // then kill SQL writes before input.accepted(kind="steer") can commit!
                  await this.steer(reqSteer, "st-durable-1", "PIVOT_DURABLE_TOKEN");
                  await new Promise((r) => setTimeout(r, 900));
                  crashNextSql = true;
                } else {
                  // Give pollControl time to deliver the recovered steer before tool finishes.
                  await new Promise((r) => setTimeout(r, 850));
                }
                return { ok: true };
              },
            },
          },
        });
        return { text, seenBodies, sliceCalls, toolCalls, acked, retries };
      } finally {
        globalThis.fetch = origF;
      }
    };
    const s1 = await runSteerSlice(1, true);
    const poll1 = await this.poll(reqSteer, 1);
    const kvSteers1 = this.ctx.storage.kv.get("steers:" + reqSteer) ?? [];
    const s2 = await runSteerSlice(2, false);
    const steersAfterComplete = (await this.poll(reqSteer, 2)).steers;

    // Part F: Steer checkpointed durably, but ackSteer is lost -> replacement runner calls
    // runtime.steered(next.id, next.text), sees true, acks without re-injecting -> steer appears ONCE!
    const reqDedupe = "wasm-steer-dedupe";
    const sidDedupe = Contracts.sessionUuid();
    await this.setupThreadJob(makeJob(reqDedupe), 1);
    await this.steer(reqDedupe, "st-once-1", "ONCE_ONLY_TOKEN");
    const runDedupeSlice = async (gen, dropAckAndAbortAfterCall2) => {
      this.ctx.storage.kv.put("gen", gen);
      const bodies = [];
      let calls = 0;
      const ac = new AbortController();
      const origF = globalThis.fetch;
      globalThis.fetch = async (_u, init) => {
        if (init?.signal?.aborted) throw init.signal.reason ?? new Error("aborted");
        const bodyText =
          typeof init?.body === "string" ? init.body : new TextDecoder().decode(init?.body);
        bodies.push(bodyText);
        calls++;
        const sse = (events) =>
          new Response(events.map((e) => "data: " + JSON.stringify(e) + "\\n\\n").join(""), {
            status: 200,
            headers: { "content-type": "text/event-stream" },
          });
        if (dropAckAndAbortAfterCall2 && calls <= 2) {
          const fc = {
            type: "function_call",
            id: "fc_dd_" + gen + "_" + calls,
            call_id: "call_dd_" + gen + "_" + calls,
            name: "step_tool",
            arguments: "{}",
            status: "completed",
          };
          return sse([
            { type: "response.created", response: { id: "resp_dd_" + gen + "_" + calls } },
            { type: "response.output_item.done", output_index: 0, item: fc },
            {
              type: "response.completed",
              response: {
                id: "resp_dd_" + gen + "_" + calls,
                status: "completed",
                output: [fc],
                usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
              },
            },
          ]);
        }
        const msg = {
          type: "message",
          id: "msg_dd_" + gen,
          role: "assistant",
          status: "completed",
          content: [{ type: "output_text", text: "DEDUPE_DONE", annotations: [] }],
        };
        return sse([
          { type: "response.created", response: { id: "resp_dd_done_" + gen } },
          { type: "response.output_item.done", output_index: 0, item: msg },
          {
            type: "response.completed",
            response: {
              id: "resp_dd_done_" + gen,
              status: "completed",
              output: [msg],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          },
        ]);
      };
      try {
        const text = await runAgent({
          sql: realSql,
          workspace: {
            read: async () => null,
            readBytes: async () => null,
            write: async () => {},
            writeBytes: async () => {},
            remove: async () => {},
            run: async () => ({ exit_code: 0, stdout: "", stderr: "" }),
          },
          session: sidDedupe,
          requestId: reqDedupe,
          prompt: "base prompt",
          inference: { key: "test-key" },
          selection: { instanceId: "codex", model: "gpt-5.4" },
          progress: async () => {},
          workspaceTools: "none",
          subagents: false,
          signal: dropAckAndAbortAfterCall2 ? ac.signal : undefined,
          pollControl: () => this.poll(reqDedupe, gen),
          ackSteer: async (id) => {
            // Slice 1 simulates lost ackSteer RPC; Slice 2 lets ackSteer succeed.
            if (dropAckAndAbortAfterCall2) throw new Error("lost ackSteer rpc");
            this.ackSteer(reqDedupe, gen, id);
          },
          delegation: {
            tools: [{ name: "step_tool", description: "s", parameters: { type: "object", properties: {} } }],
            host: {
              call: async () => {
                if (dropAckAndAbortAfterCall2 && calls === 2) {
                  // By call 2's tool execution, call 2 (with ONCE_ONLY_TOKEN) has already checkpointed via mws_claim_gate!
                  ac.abort();
                } else if (dropAckAndAbortAfterCall2) {
                  await new Promise((r) => setTimeout(r, 850));
                }
                return { ok: true };
              },
            },
          },
        });
        return { text, bodies };
      } finally {
        globalThis.fetch = origF;
      }
    };
    await runDedupeSlice(1, true);
    const dedupeSteersBefore2 = (await this.poll(reqDedupe, 1)).steers.map((s) => s.id);
    const dd2 = await runDedupeSlice(2, false);
    const dedupeSteersAfter2 = (await this.poll(reqDedupe, 2)).steers.map((s) => s.id);
    const maxOccurrencesInS2 = dd2.bodies.reduce(
      (max, b) => Math.max(max, b.split("ONCE_ONLY_TOKEN").length - 1),
      0,
    );

    // Part G: Hand runtime replacement mid-turn triggers a clean cooperative yield after the
    // committed tool boundary so the next slice opens a fresh AgentRuntime bound to the new Hand.
    let sidHand = Contracts.sessionUuid();
    const reqHand = "req-hand-replaced";
    let handModelCalls = 0;
    const runHandSlice = async (replaceOnFirstTool, waiting) => {
      let sawYield = false;
      const marks = [];
      let replaced = false;
      const listeners = new Set();
      let sliceCalls = 0;
      const sse = (events) =>
        new Response(events.map((e) => "data: " + JSON.stringify(e) + "\\n\\n").join(""), {
          status: 200,
          headers: { "content-type": "text/event-stream" },
        });
      const origF = globalThis.fetch;
      globalThis.fetch = async (_u, init) => {
        handModelCalls++;
        sliceCalls++;
        if (waiting) {
          // The Hand restarts while the root is waiting, so no root tool result follows.
          for (const fn of listeners) fn("lab-1");
          return new Promise((_, reject) => {
            const abort = () => reject(new DOMException("The operation was aborted", "AbortError"));
            if (init?.signal?.aborted) abort();
            else init?.signal?.addEventListener("abort", abort, { once: true });
          });
        }
        if (handModelCalls === 1) {
          const fc = {
            type: "function_call",
            id: "fc_hr_1",
            call_id: "call_hr_1",
            name: "step_tool",
            arguments: "{}",
            status: "completed",
          };
          return sse([
            { type: "response.created", response: { id: "resp_hr_1" } },
            { type: "response.output_item.done", output_index: 0, item: fc },
            {
              type: "response.completed",
              response: {
                id: "resp_hr_1",
                status: "completed",
                output: [fc],
                usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
              },
            },
          ]);
        }
        const msg = {
          type: "message",
          id: "msg_hr_done",
          role: "assistant",
          status: "completed",
          content: [{ type: "output_text", text: "HAND_RECOVERED", annotations: [] }],
        };
        return sse([
          { type: "response.created", response: { id: "resp_hr_done" } },
          { type: "response.output_item.done", output_index: 0, item: msg },
          {
            type: "response.completed",
            response: {
              id: "resp_hr_done",
              status: "completed",
              output: [msg],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          },
        ]);
      };
      try {
        const text = await runAgent({
          sql: realSql,
          workspace: {
            read: async () => null,
            readBytes: async () => null,
            write: async () => {},
            writeBytes: async () => {},
            remove: async () => {},
            run: async () => ({ exit_code: 0, stdout: "", stderr: "" }),
          },
          session: sidHand,
          requestId: reqHand,
          prompt: "run on hand",
          inference: { key: "test-key" },
          selection: { instanceId: "codex", model: "gpt-5.4" },
          progress: async () => {},
          workspaceTools: "none",
          subagents: false,
          maxSliceMs: waiting ? 40_000 : undefined, // Its own ceiling, 80 s, would time the test out.
          hands: {
            attached: [],
            runtimeReplaced: () => replaced,
            onRuntimeReplaced(listener) {
              listeners.add(listener);
              return () => listeners.delete(listener);
            },
            remote: {
              failed: () => false,
              execute: async () => null,
              cancel: () => {},
              dispose: async () => {},
            },
          },
          onYield: () => {
            sawYield = true;
          },
          onProgress: (m) => marks.push(...m),
          delegation: {
            tools: [{ name: "step_tool", description: "s", parameters: { type: "object", properties: {} } }],
            host: {
              call: async () => {
                if (replaceOnFirstTool) {
                  replaced = true;
                  for (const fn of listeners) fn("lab-1");
                  return { error: "the hand reconnected as a new runtime" };
                }
                return { ok: true };
              },
            },
          },
        });
        return { text, sawYield, marks, sliceCalls };
      } finally {
        globalThis.fetch = origF;
      }
    };
    const hr1 = await runHandSlice(true);
    const hr2 = await runHandSlice(false);
    sidHand = Contracts.sessionUuid();
    const hr3 = await runHandSlice(false, true);
    const hr4 = await runHandSlice(false);

    // Part H: Hard yieldTimer firing mid-model-fetch with an active subagent must NOT persist
    // "The operation was aborted" failure events into SQLite or emit failed rows to the UI timeline;
    // Slice 2 must resume both the subagent and parent cleanly.
    const sidHard = Contracts.sessionUuid();
    const reqHard = "req-hard-yield-clean";
    const hardSqlAborts = [];
    const hardUiAborts = [];
    const watchingSql = {
      sole_writer: true,
      value_limit: Sql.valueLimitBytes,
      transaction: async (kind, op, stmts, access) => {
        if (access !== "read") {
          const dec = new TextDecoder();
          const dumped = stmts
            .map((s) =>
              s
                .map((v) =>
                  v instanceof ArrayBuffer
                    ? dec.decode(new Uint8Array(v))
                    : ArrayBuffer.isView(v)
                      ? dec.decode(new Uint8Array(v.buffer, v.byteOffset, v.byteLength))
                      : typeof v === "string"
                        ? v
                        : String(v),
                )
                .join(" "),
            )
            .join(" | ");
          if (/operation was aborted|model\\.call\\.failed|subagent\\.failed|run\\.failed|"failed"/i.test(dumped)) {
            hardSqlAborts.push(kind + ":" + op + ":" + dumped.slice(0, 300));
          }
        }
        return realSql.transaction(kind, op, stmts, access);
      },
    };
    const sse = (events) =>
      new Response(events.map((e) => "data: " + JSON.stringify(e) + "\\n\\n").join(""), {
        status: 200,
        headers: { "content-type": "text/event-stream" },
      });
    let hardCalls = 0;
    let parentSlice1Calls = 0;
    let childStartedInSlice1 = false;
    let childCompletedInSlice2 = false;
    const runHardSlice = async (hangSubagent) => {
      let sawYield = false;
      const origF = globalThis.fetch;
      globalThis.fetch = async (_u, init) => {
        hardCalls++;
        const body = JSON.parse(
          typeof init?.body === "string" ? init.body : new TextDecoder().decode(init?.body),
        );
        const inputText = JSON.stringify(body.input ?? []);
        const isChild = inputText.includes("SETTLEMENT_CHILD_TASK") && !inputText.includes('"work"');
        if (hangSubagent && isChild) childStartedInSlice1 = true;
        if (!hangSubagent && isChild) childCompletedInSlice2 = true;
        if (hangSubagent && !isChild) {
          parentSlice1Calls++;
          if (parentSlice1Calls === 1) {
            const fc = {
              type: "function_call",
              id: "fc_hy_spawn",
              call_id: "call_hy_spawn",
              name: "spawn_agent",
              arguments: JSON.stringify({
                role: "settlement contract researcher",
                task: "SETTLEMENT_CHILD_TASK",
                harness: null,
                model: null,
                thinking: null,
                reasoning_mode: null,
                output_contract: null,
              }),
              status: "completed",
            };
            return sse([
              { type: "response.created", response: { id: "resp_hy_spawn" } },
              { type: "response.output_item.done", output_index: 0, item: fc },
              {
                type: "response.completed",
                response: {
                  id: "resp_hy_spawn",
                  status: "completed",
                  output: [fc],
                  usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
                },
              },
            ]);
          }
          if (parentSlice1Calls === 2) {
            // Execute one external tool so Nanocode flushes the spawn fact durably to SQLite before both hang.
            const fc = {
              type: "function_call",
              id: "fc_hy_ping",
              call_id: "call_hy_ping",
              name: "ping",
              arguments: "{}",
              status: "completed",
            };
            return sse([
              { type: "response.created", response: { id: "resp_hy_ping" } },
              { type: "response.output_item.done", output_index: 0, item: fc },
              {
                type: "response.completed",
                response: {
                  id: "resp_hy_ping",
                  status: "completed",
                  output: [fc],
                  usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
                },
              },
            ]);
          }
        }
        if (hangSubagent) {
          // Both the subagent's model call AND the parent's follow-up hang until yieldTimer aborts!
          return new Promise((_, reject) => {
            const abort = () =>
              reject(new DOMException("The operation was aborted", "AbortError"));
            if (init?.signal?.aborted) abort();
            else init?.signal?.addEventListener("abort", abort, { once: true });
          });
        }
        if (!isChild && !childCompletedInSlice2) {
          await new Promise((r) => setTimeout(r, 250));
        }
        const msg = {
          type: "message",
          id: "msg_hy_" + hardCalls,
          role: "assistant",
          status: "completed",
          content: [
            {
              type: "output_text",
              text: isChild ? "CHILD_OK" : "SURVIVED_HARD_YIELD",
              annotations: [],
            },
          ],
        };
        return sse([
          { type: "response.created", response: { id: "resp_hy_" + hardCalls } },
          { type: "response.output_item.done", output_index: 0, item: msg },
          {
            type: "response.completed",
            response: {
              id: "resp_hy_" + hardCalls,
              status: "completed",
              output: [msg],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          },
        ]);
      };
      try {
        const text = await runAgent({
          sql: watchingSql,
          workspace: {
            read: async () => null,
            readBytes: async () => null,
            write: async () => {},
            writeBytes: async () => {},
            remove: async () => {},
            run: async () => ({ exit_code: 0, stdout: "", stderr: "" }),
          },
          session: sidHard,
          requestId: reqHard,
          prompt: "work",
          inference: { key: "test-key" },
          selection: { instanceId: "codex", model: "gpt-5.4" },
          delegation: {
            tools: [
              {
                name: "ping",
                description: "ping",
                parameters: { type: "object", properties: {} },
              },
            ],
            host: {
              async call() {
                return { output: "pong" };
              },
            },
          },
          progress: async (p) => {
            if (p.type === "rows") {
              const s = JSON.stringify(p.rows);
              if (/operation was aborted|failed/i.test(s)) hardUiAborts.push(s.slice(0, 300));
            }
          },
          workspaceTools: "none",
          subagents: true,
          maxSliceMs: hangSubagent ? 250 : 60_000,
          onYield: () => {
            sawYield = true;
          },
        });
        return { text, sawYield };
      } finally {
        globalThis.fetch = origF;
      }
    };
    const hy1 = await runHardSlice(true);
    const hy2 = await runHardSlice(false);

    // Part I: Long sleep cell with 600s yield_time_ms pragma and host_cell_wait must be capped
    // so a JS cell cannot sleep across the entire runner slice and starve durable progress.
    const rawCells = HostCells.create({
      evaluate: async (_source, globals) =>
        new Promise((resolve) => globals.setTimeout(resolve, 600_000)),
    });
    const cappedCells = AgentMod.boundCellYield
      ? AgentMod.boundCellYield(rawCells, () => 120)
      : rawCells;
    const execStart = Date.now();
    const execResult = await Promise.race([
      cappedCells.execute(
        {
          op: "host_cell_exec",
          cell: 1,
          session_id: "s-cap",
          source: '// @exec: {"yield_time_ms": 600000}\\nawait new Promise(resolve=>setTimeout(resolve,600000))\\n',
          yield_ms: 600_000,
        },
        1,
      ),
      new Promise((resolve) => setTimeout(() => resolve({ status: "timed_out" }), 400)),
    ]);
    const execElapsed = Date.now() - execStart;
    const waitStart = Date.now();
    const waitResult =
      execResult?.status === "running"
        ? await Promise.race([
            cappedCells.execute(
              {
                op: "host_cell_wait",
                cell: 1,
                session_id: "s-cap",
                yield_ms: 600_000,
              },
              2,
            ),
            new Promise((resolve) => setTimeout(() => resolve({ status: "timed_out" }), 400)),
          ])
        : { status: "skipped" };
    const waitElapsed = Date.now() - waitStart;
    await cappedCells.execute({ op: "host_cell_cancel", session_id: "s-cap" }, 3);
    const budgetFn = AgentMod.sliceCellYieldBudget;
    const budgets = budgetFn
      ? {
          at0: budgetFn(8 * 60_000, 0),
          at6m: budgetFn(8 * 60_000, 6 * 60_000),
          at7m45: budgetFn(8 * 60_000, 7 * 60_000 + 45_000),
          pastSlice: budgetFn(8 * 60_000, 9 * 60_000),
          noSlice: budgetFn(undefined, 0),
        }
      : null;

    return {
      partA: { slicesRun, finalReply, maxFailure: partAMaxFailure },
      partB: { marksDuring401, failuresAfter401, error401 },
      partC: { y1Yielded: y1.sawYield, y1Text: y1.text, y2Text: y2.text },
      partD: { d1Text: d1.text, d2Text, fetchCalledOnReopen },
      partE: {
        s1Meta: { text: s1.text, sliceCalls: s1.sliceCalls, toolCalls: s1.toolCalls, acked: s1.acked, retries: s1.retries },
        poll1Cancelled: poll1.cancelled,
        kvSteers1,
        steersAfterInterrupt: poll1.steers.map((s) => s.id),
        s2Text: s2.text,
        s2SawSteerInPrompt: s2.seenBodies.some((b) => b.includes("PIVOT_DURABLE_TOKEN")),
        steersAfterComplete: steersAfterComplete.map((s) => s.id),
      },
      partF: {
        dedupeSteersBefore2,
        dedupeText: dd2.text,
        maxOccurrencesInS2,
        dedupeSteersAfter2,
      },
      partG: {
        hr1Yielded: hr1.sawYield,
        hr1Text: hr1.text,
        hr1Marks: hr1.marks.length,
        hr1SliceCalls: hr1.sliceCalls,
        hr2Text: hr2.text,
        hr3Yielded: hr3.sawYield,
        hr4Text: hr4.text,
      },
      partH: {
        hy1Yielded: hy1.sawYield,
        hy1Text: hy1.text,
        childStartedInSlice1,
        childCompletedInSlice2,
        hardSqlAborts,
        hardUiAborts,
        hy2Text: hy2.text,
      },
      partI: {
        execStatus: execResult?.status ?? null,
        execElapsed,
        waitStatus: waitResult?.status ?? null,
        waitElapsed,
        budgets,
      },
    };
  }

  async testStalledYieldStopsAt6(job) {
    let attempts = 0;
    const h = {
      finishes: [],
      runner: async () => {
        attempts++;
        // Yield WITHOUT any noteProgress -> must preserve failure charge and stop at 6!
        return { continue: true };
      },
    };
    hooks.set(job.requestId, h);
    await this.start(job);
    await new Promise((r) => setTimeout(r, 10));
    for (let i = 0; i < 12 && (await this.ctx.storage.getAlarm()) !== null; i++) {
      await this.alarm();
      await new Promise((r) => setTimeout(r, 10));
    }
    return {
      attempts,
      finishes: h.finishes,
      alarmCleared: (await this.ctx.storage.getAlarm()) === null,
    };
  }

  async testPromotedQueuedTurnReleasesOld(job1, job2) {
    const released = [];
    let failFirstFinish1 = true;
    let allowRelease1 = false;
    const h1 = {
      finishes: [],
      runner: async () => ({ ok: true, text: "ans-1" }),
      onFinish: async (tid, rid, ans) => {
        h1.finishes.push({ tid, rid, ans });
        if (failFirstFinish1) {
          failFirstFinish1 = false;
          // Promote job2 synchronously AND lose the finish(job1) RPC response!
          await this.start(job2);
          throw new Error("lost finish response after promoting job2");
        }
      },
      onRelease: async (id) => {
        if (id === job1.requestId && !allowRelease1) {
          throw new Error("transient release fail for job1");
        }
        released.push(id);
      },
    };
    const h2 = {
      finishes: [],
      runner: async () => ({ ok: true, text: "ans-2" }),
      onRelease: async (id) => {
        released.push(id);
      },
    };
    hooks.set(job1.requestId, h1);
    hooks.set(job2.requestId, h2);
    await this.start(job1);
    await new Promise((r) => setTimeout(r, 40));
    const alarmWhileJob1Pending = (await this.ctx.storage.getAlarm()) !== null;
    allowRelease1 = true;
    for (let i = 0; i < 6 && (await this.ctx.storage.getAlarm()) !== null; i++) {
      await this.alarm();
      await new Promise((r) => setTimeout(r, 20));
    }
    return {
      alarmWhileJob1Pending,
      finishes1: h1.finishes.length,
      finishes2: h2.finishes.length,
      released,
      pendingLeft: this.ctx.storage.kv.get("pendingFinishes") ?? [],
      alarmCleared: (await this.ctx.storage.getAlarm()) === null,
    };
  }

  async testOverlappingReleaseDrains(jobA, jobB) {
    const released = [];
    let releaseA;
    let allowReleaseB = false;
    hooks.set(jobA.requestId, {
      finishes: [],
      runner: async () => ({ ok: true, text: "a" }),
      onRelease: async (id) => {
        await new Promise((r) => { releaseA = r; });
        released.push(id);
      },
    });
    hooks.set(jobB.requestId, {
      finishes: [],
      runner: async () => ({ ok: true, text: "b" }),
      onRelease: async (id) => {
        if (!allowReleaseB) throw new Error("b release transient fail");
        released.push(id);
      },
    });
    // Start job A -> pauses inside release(A).
    await this.start(jobA);
    await new Promise((r) => setTimeout(r, 20));
    // While release(A) is in flight, start job B -> finishes and queues release(B), which fails until allowed!
    await this.start(jobB);
    await new Promise((r) => setTimeout(r, 20));
    // Now let older release(A) succeed -> must NOT drop B or clear B's retry alarm!
    releaseA();
    await new Promise((r) => setTimeout(r, 30));
    const afterADone = {
      releasedSoFar: [...released],
      pendingIds: (this.ctx.storage.kv.get("pendingFinishes") ?? []).map((e) => e.requestId),
      hasAlarm: (await this.ctx.storage.getAlarm()) !== null,
    };
    // Next alarm drains B cleanly!
    allowReleaseB = true;
    await this.alarm();
    await new Promise((r) => setTimeout(r, 20));
    return {
      afterADone,
      released,
      pendingLeft: this.ctx.storage.kv.get("pendingFinishes") ?? [],
      alarmCleared: (await this.ctx.storage.getAlarm()) === null,
    };
  }

  async testDelayedStartAfterPromotion(jobA, jobB, jobStale) {
    let runsA = 0;
    let runsB = 0;
    let runsStale = 0;
    let releaseB;
    let genB = 0;
    let allowReleaseA = false;
    const finishesA = [];
    const finishesB = [];
    const released = [];
    hooks.set(jobA.requestId, {
      finishes: finishesA,
      runner: async () => {
        runsA++;
        return { ok: true, text: "ans-a" };
      },
      onFinish: async (tid, rid, ans) => {
        finishesA.push({ tid, rid, ans });
        // Promote job B while job A still awaits release.
        await this.start(jobB);
      },
      onRelease: async (id) => {
        if (!allowReleaseA) throw new Error("release A pending");
        released.push(id);
      },
    });
    hooks.set(jobB.requestId, {
      finishes: finishesB,
      runner: async (_job, gen) => {
        runsB++;
        genB = gen;
        await new Promise((r) => { releaseB = r; });
        return { ok: true, text: "ans-b" };
      },
      onRelease: async (id) => {
        released.push(id);
      },
    });
    hooks.set(jobStale.requestId, {
      finishes: [],
      runner: async () => {
        runsStale++;
        return { ok: true, text: "ans-stale" };
      },
    });
    await this.start(jobA);
    await new Promise((r) => setTimeout(r, 30));
    // Delayed retry of start(A) while A awaits release AND B is active, plus a stale start!
    await this.start(jobA);
    await this.start(jobStale);
    const pollBWhilePending = await this.poll(jobB.requestId, genB);
    // Let A finish releasing, then send ANOTHER delayed start(A) after pendingFinishes drops A!
    allowReleaseA = true;
    await this.alarm();
    await new Promise((r) => setTimeout(r, 20));
    await this.start(jobA);
    const pollBAfterAReleased = await this.poll(jobB.requestId, genB);
    releaseB();
    await new Promise((r) => setTimeout(r, 30));
    // Even after B finishes and job slot is empty, delayed start(A) must still be rejected!
    await this.start(jobA);
    await new Promise((r) => setTimeout(r, 20));
    return {
      runsA,
      runsB,
      runsStale,
      pollBWhilePending,
      pollBAfterAReleased,
      finishesA: finishesA.length,
      finishesB: finishesB.length,
      released,
      pendingLeft: this.ctx.storage.kv.get("pendingFinishes") ?? [],
      alarmCleared: (await this.ctx.storage.getAlarm()) === null,
    };
  }

  async testLegacySavedAnswerMigration(job) {
    let runnerCalls = 0;
    let recoverCalls = 0;
    const finishes = [];
    const released = [];
    hooks.set(job.requestId, {
      finishes,
      runner: async () => {
        runnerCalls++;
        return { ok: true, text: "should-not-run" };
      },
      onFinish: async (tid, rid, ans) => {
        finishes.push({ tid, rid, ans });
      },
      onRelease: async (id) => {
        released.push(id);
      },
    });
    const origGet = this.env.PROJECT.getByName.bind(this.env.PROJECT);
    this.env.PROJECT.getByName = (name) => {
      const p = origGet(name);
      return {
        ...p,
        recover: async (id) => {
          recoverCalls++;
          return p.recover(id);
        },
        release: (id) => p.release(id),
      };
    };
    try {
      const legacyAnswer = {
        ok: false,
        text: "Nanocode could not recover this turn after 6 consecutive failures (legacy).",
      };
      this.ctx.storage.kv.put("job", job);
      this.ctx.storage.kv.put("attempts", 6);
      this.ctx.storage.kv.put("answer:" + job.requestId, legacyAnswer);
      await this.ctx.storage.setAlarm(Date.now() + 10_000);
      await this.alarm();
      await new Promise((r) => setTimeout(r, 20));
      return {
        runnerCalls,
        recoverCalls,
        finishes,
        released,
        answerKeyLeft: this.ctx.storage.kv.get("answer:" + job.requestId) ?? null,
        jobLeft: this.ctx.storage.kv.get("job") ?? null,
        attemptsLeft: this.ctx.storage.kv.get("attempts") ?? null,
        alarmCleared: (await this.ctx.storage.getAlarm()) === null,
      };
    } finally {
      this.env.PROJECT.getByName = origGet;
    }
  }

  async finishOrderTurn(tid, rid, ans) {
    if (this._orderRuntime) {
      await this._orderRuntime.runPromise(
        Effect.flatMap(Turns, (t) => t.finish(tid, rid, ans)),
      );
    }
  }

  // Real turns.ts + Thread DO end-to-end regression for promotion order 1 -> 3 -> 2.
  async testOutOfOrderPromotion(threadStub) {
    for (const stmt of ddl) this.ctx.storage.sql.exec(stmt);
    const projectId = "proj-order";
    const threadId = "thread-order";
    const launched = [];
    const fakeEnv = {
      ...this.env,
      PROJECT: {
        getByName: (name) => {
          if (name === "thread:" + threadId) {
            return {
              start: async (job) => {
                launched.push({
                  requestId: job.requestId,
                  prompt: job.prompt,
                  launchSeq: job.launchSeq,
                });
                hooks.set(job.requestId, {
                  finishes: [],
                  runner: async () =>
                    job.prompt === "run-1"
                      ? { ok: false, text: "fail-1" }
                      : { ok: true, text: "done-" + job.prompt },
                  onFinish: async (tid, rid, ans, callerEnv) => {
                    await callerEnv.PROJ.getByName("env:order").finishOrderTurn(tid, rid, ans);
                  },
                  onRelease: async () => {},
                });
                return threadStub.start(job);
              },
              cancel: (id) => threadStub.cancel(id),
              steer: (id, sid, txt) => threadStub.steer(id, sid, txt),
            };
          }
          return {
            create: async () => {},
            initialize: async () => {},
            open: async () => {},
            recover: async () => {},
            release: async () => {},
          };
        },
      },
    };
    const stores = Layer.mergeAll(
      EventStore.layer,
      ProjectionStore.layer,
      ProjectStore.layer,
      Receipts.layer,
    );
    const rt = ManagedRuntime.make(
      turnsLayer(
        this.ctx.storage,
        fakeEnv,
        [cloud.modelSelection.instanceId],
        () => {},
        () => {},
        null,
      ).pipe(
        Layer.provideMerge(Layer.mergeAll(stores, EventSink.layer.pipe(Layer.provide(stores)))),
        Layer.provide(
          Layer.mergeAll(
            Sqlite.layer({ storage: this.ctx.storage }),
            Digest.layerWebCrypto,
            Mac.layerWebCrypto.pipe(Layer.provide(SecureRandom.layerWebCrypto)),
          ),
        ),
      ),
    );
    this._orderRuntime = rt;
    const waitStatus = async (ordinal, expected) => {
      for (let i = 0; i < 40; i++) {
        const { runs } = await rt.runPromise(
          Effect.flatMap(ProjectionStore.ProjectionStoreV2, (p) =>
            p.getThreadRecords(threadId, ["runs"]),
          ),
        );
        if (runs.find((r) => r.ordinal === ordinal)?.status === expected) return;
        await new Promise((r) => setTimeout(r, 15));
      }
      throw new Error("Timed out waiting for run " + ordinal + " -> " + expected);
    };
    try {
      const selection = cloud.modelSelection;
      const nowDt = DateTime.nowUnsafe();
      const nowIso = DateTime.formatIso(nowDt);
      await rt.runPromise(
        Effect.gen(function* () {
          const projects = yield* ProjectStore.ProjectStoreV2;
          yield* projects.apply({
            type: "project.created",
            payload: {
              projectId,
              title: "Order",
              workspaceRoot: "/workspace",
              defaultModelSelection: selection,
              scripts: [],
              createdAt: nowIso,
              updatedAt: nowIso,
            },
          });
          const turns = yield* Turns;
          const created = threadCreated(
            {
              threadId,
              projectId,
              title: "Order",
              modelSelection: selection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              createdBy: "user",
              creationSource: "web",
            },
            nowDt,
          );
          yield* turns.dispatch(
            {
              type: "message.dispatch",
              commandId: "cmd-1",
              threadId,
              messageId: "msg-1",
              text: "run-1",
              attachments: [],
              createdBy: "user",
              creationSource: "web",
              dispatchMode: { type: "start_immediately" },
            },
            created,
          );
          yield* turns.dispatch({
            type: "message.dispatch",
            commandId: "cmd-2",
            threadId,
            messageId: "msg-2",
            text: "run-2",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "queue_after_active" },
          });
          yield* turns.dispatch({
            type: "message.dispatch",
            commandId: "cmd-3",
            threadId,
            messageId: "msg-3",
            text: "run-3",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "queue_after_active" },
          });
          // Launch run 1 (fails -> holds queued runs 2 and 3).
          yield* turns.alarm;
        }),
      );
      await waitStatus(1, "failed");
      // Promote queued run 3 BEFORE queued run 2.
      await rt.runPromise(
        Effect.gen(function* () {
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
          const run3 = runs.find((r) => r.ordinal === 3);
          const turns = yield* Turns;
          yield* turns.queueControl({
            type: "queued-run.start",
            commandId: "cmd-promote-3",
            threadId,
            runId: run3.id,
          });
          // Launch run 3 (succeeds -> automatically promotes run 2).
          yield* turns.alarm;
        }),
      );
      await waitStatus(3, "completed");
      // Launch promoted run 2!
      await rt.runPromise(Effect.flatMap(Turns, (t) => t.alarm));
      await waitStatus(2, "completed");
      // Also verify a delayed retry of run 1 is ignored after 1 -> 3 -> 2 completed.
      await threadStub.start({
        projectId,
        threadId,
        requestId: launched[0].requestId,
        launchSeq: launched[0].launchSeq,
        session: "s",
        prompt: "run-1",
        selection,
      });
      await new Promise((r) => setTimeout(r, 20));
      const finalRuns = await rt.runPromise(
        Effect.flatMap(ProjectionStore.ProjectionStoreV2, (p) =>
          p.getThreadRecords(threadId, ["runs"]),
        ),
      );
      return {
        launchedPrompts: launched.map((l) => l.prompt),
        launchedSeqs: launched.map((l) => l.launchSeq),
        runStatuses: finalRuns.runs
          .toSorted((a, b) => a.ordinal - b.ordinal)
          .map((r) => ({ ordinal: r.ordinal, status: r.status })),
        threadAlarmCleared: (await threadStub.kvState(["job"])).job === null,
      };
    } finally {
      this._orderRuntime = undefined;
      await rt.dispose();
    }
  }

  // Regression: concurrent release() during slow snapshot() in begin() and late begin() after release()
  // must never leave a stale active:<run> entry blocking project restore/cleanup.
  async testBeginReleaseRace() {
    await this.seedProjectWorkspace("proj-begin-race");
    let unblockSnapshot;
    const origPut = this.env.REVISIONS.put;
    let firstPut = true;
    this.env.REVISIONS.put = async (key, data) => {
      if (firstPut) {
        firstPut = false;
        await new Promise((r) => {
          unblockSnapshot = r;
        });
      }
      return origPut(key, data);
    };
    try {
      // 1. Start begin("run-a") which pauses inside snapshot().
      const beginA = this.begin("run-a", "t-race", 1);
      for (let i = 0; i < 40 && !unblockSnapshot; i++) {
        await new Promise((r) => setTimeout(r, 5));
      }
      // 2. Cancel/release("run-a") while begin("run-a") is mid-snapshot.
      const releaseA = this.release("run-a");
      unblockSnapshot();
      await Promise.all([beginA, releaseA]);
      const activeAfterRace = [...this.ctx.storage.kv.list({ prefix: "active:" })].map(([k]) => k);

      // 3. A delayed begin("run-a") arriving after release("run-a") must be rejected.
      let lateBeginRejected = false;
      try {
        await this.begin("run-a", "t-race", 2);
      } catch (e) {
        lateBeginRejected = /Superseded turn/.test(String(e));
      }

      // 4. Replacement run "run-b" still begins and releases cleanly, leaving project idle.
      const baseB = await this.begin("run-b", "t-race", 1);
      await this.release("run-b");
      const activeAtEnd = [...this.ctx.storage.kv.list({ prefix: "active:" })].map(([k]) => k);
      return {
        activeAfterRace,
        lateBeginRejected,
        replacementOk: Boolean(baseB?.revision),
        activeAtEnd,
      };
    } finally {
      this.env.REVISIONS.put = origPut;
    }
  }

  // Regression: large threads (>400 turn_items) use SQLite windowing without compound UNIONs,
  // avoiding both 128 MB DO OOM and Cloudflare DO SQLite's compound SELECT limit.
  async testWindowedSnapshotAndHistory() {
    for (const stmt of ddl) this.ctx.storage.sql.exec(stmt);
    const projectId = "proj-win";
    const threadId = "thread-win";
    const selection = cloud.modelSelection;
    const nowDt = DateTime.nowUnsafe();
    const nowIso = DateTime.formatIso(nowDt);
    const stores = Layer.mergeAll(
      EventStore.layer,
      ProjectionStore.layer,
      ProjectStore.layer,
      Receipts.layer,
    );
    const rt = ManagedRuntime.make(
      Layer.mergeAll(stores, EventSink.layer.pipe(Layer.provide(stores))).pipe(
        Layer.provide(
          Layer.mergeAll(
            Sqlite.layer({ storage: this.ctx.storage }),
            Digest.layerWebCrypto,
            Mac.layerWebCrypto.pipe(Layer.provide(SecureRandom.layerWebCrypto)),
          ),
        ),
      ),
    );
    try {
      await rt.runPromise(
        Effect.gen(function* () {
          const projects = yield* ProjectStore.ProjectStoreV2;
          yield* projects.apply({
            type: "project.created",
            payload: {
              projectId,
              title: "Window Test",
              workspaceRoot: "/workspace",
              defaultModelSelection: selection,
              scripts: [],
              createdAt: nowIso,
              updatedAt: nowIso,
            },
          });
          const sink = yield* EventSink.EventSinkV2;
          yield* sink.write({
            events: [
              threadCreated(
                {
                  threadId,
                  projectId,
                  title: "Huge Thread",
                  modelSelection: selection,
                  runtimeMode: "full-access",
                  interactionMode: "default",
                  branch: null,
                  createdBy: "user",
                  creationSource: "web",
                },
                nowDt,
              ),
            ],
          });
        }),
      );
      // Seed 700 turn_items directly in SQLite (simulating a huge multi-hour thread).
      for (let i = 1; i <= 700; i++) {
        const id = "item-" + String(i).padStart(4, "0");
        const payload = JSON.stringify({
          id,
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: i,
          type: "reasoning",
          status: "completed",
          title: null,
          text: "step-" + i,
          streaming: false,
          startedAt: nowIso,
          completedAt: nowIso,
          updatedAt: nowIso,
        });
        this.ctx.storage.sql.exec(
          "INSERT INTO orchestration_v2_projection_turn_items(turn_item_id, thread_id, run_id, node_id, provider_thread_id, provider_turn_id, parent_item_id, ordinal, type, status, updated_at, payload_json) VALUES(?, ?, NULL, NULL, NULL, NULL, NULL, ?, 'reasoning', 'completed', ?, ?)",
          id,
          threadId,
          i,
          nowIso,
          payload,
        );
      }
      const storage = this.ctx.storage;
      const snap = await rt.runPromise(
        Effect.flatMap(ProjectionStore.ProjectionStoreV2, (p) =>
          readWindowedSnapshot(storage, p, threadId),
        ),
      );
      const historySlice = await rt.runPromise(
        Effect.flatMap(ProjectionStore.ProjectionStoreV2, (p) =>
          readWindowedHistorySlice(storage, p, threadId, 450),
        ),
      );
      return {
        snapHasMore: snap.hasMoreHistory,
        snapCursorItem: decodeThreadHistoryCursor(snap.historyCursor).si,
        snapItemCount: snap.projection.turnItems.length,
        snapFirstOrdinal: snap.projection.turnItems[0]?.ordinal ?? null,
        snapLastOrdinal: snap.projection.turnItems.at(-1)?.ordinal ?? null,
        historyItemCount: historySlice.visibleTurnItems.length,
        historyFirstOrdinal: historySlice.visibleTurnItems[0]?.item.ordinal ?? null,
        historyLastOrdinal: historySlice.visibleTurnItems.at(-1)?.item.ordinal ?? null,
        historyHasOlder: historySlice.hasOlder,
      };
    } finally {
      await rt.dispose();
    }
  }
}

function makeJob(requestId, threadId = "t-1", projectId = "p-1", launchSeq = undefined) {
  return {
    projectId,
    threadId,
    requestId,
    ...(launchSeq !== undefined ? { launchSeq } : {}),
    session: "s-1",
    prompt: "go",
    selection: { instanceId: "codex", model: "gpt-6.3-astra" },
  };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/prod-rpc-34m") {
      // Exercise PRODUCTION Project.transactionStream, Project.transaction, Project.gitObject, Project.read, Project.commitStream!
      const threadStub = env.PROJ.getByName("thread:rpc-1");
      await threadStub.setupThreadJob(makeJob("run-big"), 1);

      const stmts = [["CREATE TABLE IF NOT EXISTS big_tbl (id INTEGER PRIMARY KEY, data BLOB)"]];
      for (let i = 0; i < 34; i++) {
        stmts.push(["INSERT INTO big_tbl(id, data) VALUES(?, ?)", i + 1, pattern(1024 * 1024, i + 1).buffer]);
      }
      await threadStub.transactionStream("run-big", "store", "test.write", encodeRpcStream(stmts), "write", 1);
      const countAfterWrite = await threadStub.countTable("big_tbl");

      const rawRead = await threadStub.transaction(
        "run-big",
        "store",
        "test.read",
        [["SELECT id, data FROM big_tbl ORDER BY id"]],
        "read",
        1,
      );
      const rows = Array.isArray(rawRead) ? rawRead : await decodeRpcStream(rawRead);
      let readBytes = 0;
      let allArrayBuffers = true;
      for (const [id, data] of rows[0]) {
        if (!(data instanceof ArrayBuffer)) allArrayBuffers = false;
        const u8 = new Uint8Array(data);
        if (u8[0] !== (Number(id) & 0xff) || u8[u8.length - 1] !== (Number(id) & 0xff)) {
          throw new Error("corrupt row " + id);
        }
        readBytes += u8.byteLength;
      }

      // Interrupted production Project.transactionStream -> zero partial mutation
      const abortThread = env.PROJ.getByName("thread:rpc-abort");
      await abortThread.setupThreadJob(makeJob("run-abort"), 1);
      const broken = new ReadableStream({
        start(c) {
          c.enqueue(new Uint8Array([8, 0, 0, 0, 2]));
          c.error(new Error("dropped mid-stream"));
        },
      });
      let abortThrew = false;
      try {
        await abortThread.transactionStream("run-abort", "store", "test.write", broken, "write", 1);
      } catch {
        abortThrew = true;
      }
      const abortRows = await abortThread.countTable("big_tbl");

      // Production Project.gitObject (32 MiB — max SqlFileSystem file, streamed across RPC)
      const projStub = env.PROJ.getByName("proj-big");
      await projStub.seedProjectWorkspace("proj-big");
      await projStub.seedGitBlob("pack/huge", 32 * 1024 * 1024, 77);
      const gitBytes = await readRpcBytes(await projStub.gitObject("pack/huge"));
      const gitOk =
        gitBytes !== null &&
        gitBytes.byteLength === 32 * 1024 * 1024 &&
        gitBytes[0] === 77 &&
        gitBytes[gitBytes.length - 1] === 77;

      // Production Project.commitStream (32 MiB raw + metadata) + idempotent repeat + Project.read (>32 MiB via streaming)
      await projStub.begin("run-c1", "t-1", 1);
      const fileData = pattern(32 * 1024 * 1024, 55);
      const updates = [
        { path: "/workspace/deliverable.bin", before: null, after: fileData, mode: 0o644, oldMode: null },
      ];
      await projStub.commitStream("run-c1", encodeRpcStream(updates), 1);
      // Idempotent repeat after simulated lost response (even though file now exists!).
      await projStub.commitStream("run-c1", encodeRpcStream(updates), 1);
      const readBack = await readRpcBytes(await projStub.read("/workspace/deliverable.bin", false));
      const commitAndReadOk =
        readBack !== null &&
        readBack.byteLength === fileData.byteLength &&
        readBack[0] === 55 &&
        readBack[readBack.length - 1] === 55;

      return Response.json({
        countAfterWrite,
        readBytes,
        allArrayBuffers,
        abortThrew,
        abortRows,
        gitOk,
        commitAndReadOk,
      });
    }

    if (url.pathname === "/prod-recovery") {
      const projFence = env.PROJ.getByName("proj-fence");
      await projFence.seedProjectWorkspace("proj-fence");
      const [hung, fin, steers, wasm, stalled6, promoted, overlap, delayedStart, legacyAnswer, outOfOrder, beginRace, windowed] = await Promise.all([
        env.PROJ.getByName("thread:fence").testHungFencingWhileActive(makeJob("r-fence", "t-fence", "proj-fence"), projFence),
        env.PROJ.getByName("thread:fin").testFinalizationDurability(makeJob("r-fin")),
        env.PROJ.getByName("thread:steer").testSteerDurability(makeJob("r-steer")),
        env.PROJ.getByName("thread:wasm").testRealWasmRecoveryAndYield(),
        env.PROJ.getByName("thread:stall6").testStalledYieldStopsAt6(makeJob("r-stall6")),
        env.PROJ.getByName("thread:promo").testPromotedQueuedTurnReleasesOld(
          makeJob("r-promo-1", "t-promo", "p-promo", 1),
          makeJob("r-promo-2", "t-promo", "p-promo", 2),
        ),
        env.PROJ.getByName("thread:overlap").testOverlappingReleaseDrains(
          makeJob("r-ov-a", "t-ov", "p-ov", 1),
          makeJob("r-ov-b", "t-ov", "p-ov", 2),
        ),
        env.PROJ.getByName("thread:delayed").testDelayedStartAfterPromotion(
          makeJob("r-del-a", "t-del", "p-del", 1),
          makeJob("r-del-b", "t-del", "p-del", 2),
          makeJob("r-del-stale", "t-del", "p-del"),
        ),
        env.PROJ.getByName("thread:legacy").testLegacySavedAnswerMigration(
          makeJob("r-leg-1", "t-leg", "p-leg"),
        ),
        env.PROJ.getByName("env:order").testOutOfOrderPromotion(
          env.PROJ.getByName("thread:order"),
        ),
        env.PROJ.getByName("proj:begin-race").testBeginReleaseRace(),
        env.PROJ.getByName("env:windowed").testWindowedSnapshotAndHistory(),
      ]);
      const freshFile = await readRpcBytes(await projFence.read("/workspace/fresh.txt", true));
      const staleFile = await readRpcBytes(await projFence.read("/workspace/stale.txt", true));
      return Response.json({
        hung,
        fin,
        steers,
        wasm,
        stalled6,
        promoted,
        overlap,
        delayedStart,
        legacyAnswer,
        outOfOrder,
        beginRace,
        windowed,
        freshFileOk: freshFile !== null && freshFile[0] === 2,
        staleFileAbsent: staleFile === null,
      });
    }

    return new Response("not found", { status: 404 });
  },
};
`;

        const wranglerConfig = JSON.stringify({
          name: "t3-rpc-harness",
          main: workerPath,
          compatibility_date: "2026-10-01",
          compatibility_flags: ["nodejs_compat"],
          alias: {
            "node:sea": path.join(srcDir, "sea.ts"),
            "@t3tools/shared/nodeSqliteClient": path.join(srcDir, "sqlite.ts"),
            "./plotBundle.ts": path.join(srcDir, "plotBundle.worker.ts"),
            "nanocode-ts/nanocode_wasm_front.wasm": path.join(srcDir, "sea.ts"),
            "nanocode-ts/nanocode_resume.wasm": path.join(srcDir, "sea.ts"),
          },
          durable_objects: {
            bindings: [{ name: "PROJ", class_name: "ProdProjectDO" }],
          },
          migrations: [{ tag: "v1", new_sqlite_classes: ["ProdProjectDO"] }],
        });

        yield* fs.writeFileString(workerPath, workerCode);
        yield* fs.writeFileString(configPath, wranglerConfig);

        yield* Effect.promise(async () => {
          const prevCwd = process.cwd();
          process.chdir(tmpDir);
          let worker: Awaited<ReturnType<typeof unstable_dev>> | undefined;
          try {
            worker = await unstable_dev(workerPath, {
              config: configPath,
              ip: "127.0.0.1",
              port: 0,
              inspectorPort: 0,
              local: true,
              logLevel: "error",
              persist: true,
              persistTo,
              envFiles: [],
              experimental: {
                disableDevRegistry: true,
                disableExperimentalWarning: true,
                watch: false,
                showInteractiveDevSession: false,
              },
            });

            const response = await worker.fetch("/prod-rpc-34m");
            const body = await response.text();
            expect(response.status, body.slice(0, 2000)).toBe(200);
            const rpcRes = JSON.parse(body) as {
              countAfterWrite: number;
              readBytes: number;
              allArrayBuffers: boolean;
              abortThrew: boolean;
              abortRows: number;
              gitOk: boolean;
              commitAndReadOk: boolean;
            };
            expect(rpcRes.countAfterWrite).toBe(34);
            expect(rpcRes.readBytes).toBe(34 * 1024 * 1024);
            expect(rpcRes.allArrayBuffers).toBe(true);
            expect(rpcRes.abortThrew).toBe(true);
            expect(rpcRes.abortRows).toBe(0);
            expect(rpcRes.gitOk).toBe(true);
            expect(rpcRes.commitAndReadOk).toBe(true);

            const recRes = (await (await worker.fetch("/prod-recovery")).json()) as {
              hung: {
                gensAt30s: number[];
                gens: number[];
                stalePoll: { cancelled: boolean };
                staleSqlRejected: boolean;
                staleCommitRejected: boolean;
                staleReplyRejected: boolean;
                finishesWhileGen2Running: number;
                finishes: { ans: { ok: boolean; text: string } }[];
              };
              fin: {
                after8FinishFails: {
                  finishCalls: number;
                  hasPending: boolean;
                  hasJob: boolean;
                  hasAlarm: boolean;
                  delivered: boolean;
                };
                finishCalls: number;
                releaseCalls: number;
                finishes: { ans: { ok: boolean; text: string } }[];
                jobCleared: boolean;
                alarmCleared: boolean;
              };
              steers: {
                p1: { steers: { id: string }[] };
                p2: { steers: { id: string }[] };
                p3: { steers: { id: string }[] };
                p4: { steers: { id: string }[] };
              };
              wasm: {
                partA: { slicesRun: number; finalReply: string | null; maxFailure: number };
                partB: { marksDuring401: number; failuresAfter401: number; error401: string };
                partC: { y1Yielded: boolean; y1Text: string | null; y2Text: string | null };
                partD: {
                  d1Text: string | null;
                  d2Text: string | null;
                  fetchCalledOnReopen: boolean;
                };
                partE: {
                  steersAfterInterrupt: string[];
                  s2Text: string | null;
                  s2SawSteerInPrompt: boolean;
                  steersAfterComplete: string[];
                };
                partF: {
                  dedupeSteersBefore2: string[];
                  dedupeText: string | null;
                  maxOccurrencesInS2: number;
                  dedupeSteersAfter2: string[];
                };
                partG: {
                  hr1Yielded: boolean;
                  hr1Text: string | null;
                  hr1Marks: number;
                  hr1SliceCalls: number;
                  hr2Text: string | null;
                  hr3Yielded: boolean;
                  hr4Text: string | null;
                };
                partH: {
                  hy1Yielded: boolean;
                  hy1Text: string | null;
                  childStartedInSlice1: boolean;
                  childCompletedInSlice2: boolean;
                  hardSqlAborts: string[];
                  hardUiAborts: string[];
                  hy2Text: string | null;
                };
                partI: {
                  execStatus: string | null;
                  execElapsed: number;
                  waitStatus: string | null;
                  waitElapsed: number;
                  budgets: {
                    at0: number;
                    at6m: number;
                    at7m45: number;
                    pastSlice: number;
                    noSlice: number;
                  } | null;
                };
              };
              stalled6: {
                attempts: number;
                finishes: { ans: { ok: boolean; text: string } }[];
                alarmCleared: boolean;
              };
              promoted: {
                alarmWhileJob1Pending: boolean;
                finishes1: number;
                finishes2: number;
                released: string[];
                pendingLeft: unknown[];
                alarmCleared: boolean;
              };
              overlap: {
                afterADone: {
                  releasedSoFar: string[];
                  pendingIds: string[];
                  hasAlarm: boolean;
                };
                released: string[];
                pendingLeft: unknown[];
                alarmCleared: boolean;
              };
              delayedStart: {
                runsA: number;
                runsB: number;
                runsStale: number;
                pollBWhilePending: { cancelled: boolean };
                pollBAfterAReleased: { cancelled: boolean };
                finishesA: number;
                finishesB: number;
                released: string[];
                pendingLeft: unknown[];
                alarmCleared: boolean;
              };
              legacyAnswer: {
                runnerCalls: number;
                recoverCalls: number;
                finishes: { ans: { ok: boolean; text: string } }[];
                released: string[];
                answerKeyLeft: unknown;
                jobLeft: unknown;
                attemptsLeft: unknown;
                alarmCleared: boolean;
              };
              outOfOrder: {
                launchedPrompts: string[];
                launchedSeqs: number[];
                runStatuses: { ordinal: number; status: string }[];
                threadAlarmCleared: boolean;
              };
              beginRace: {
                activeAfterRace: string[];
                lateBeginRejected: boolean;
                replacementOk: boolean;
                activeAtEnd: string[];
              };
              windowed: {
                snapHasMore: boolean;
                snapCursorItem: string;
                snapItemCount: number;
                snapFirstOrdinal: number | null;
                snapLastOrdinal: number | null;
                historyItemCount: number;
                historyFirstOrdinal: number | null;
                historyLastOrdinal: number | null;
                historyHasOlder: boolean;
              };
              freshFileOk: boolean;
              staleFileAbsent: boolean;
            };

            // Generation fencing while gen 2 is active (before gen 2 finishes!)
            expect(recRes.hung.gensAt30s).toEqual([1]);
            expect(recRes.hung.gens).toEqual([1, 2]);
            expect(recRes.hung.stalePoll.cancelled).toBe(true);
            expect(recRes.hung.staleSqlRejected).toBe(true);
            expect(recRes.hung.staleCommitRejected).toBe(true);
            expect(recRes.hung.staleReplyRejected).toBe(true);
            expect(recRes.hung.finishesWhileGen2Running).toBe(0);
            expect(recRes.hung.finishes).toHaveLength(1);
            expect(recRes.hung.finishes[0]?.ans).toEqual({ ok: true, text: "fresh-gen-2" });
            expect(recRes.freshFileOk).toBe(true);
            expect(recRes.staleFileAbsent).toBe(true);

            // Finalization delivery durability (>6 finish failures never strand, release retries never redeliver)
            expect(recRes.fin.after8FinishFails).toEqual({
              finishCalls: 8,
              hasPending: true,
              hasJob: false,
              hasAlarm: true,
              delivered: false,
            });
            expect(recRes.fin.finishCalls).toBe(9);
            expect(recRes.fin.releaseCalls).toBe(3);
            expect(recRes.fin.finishes).toHaveLength(1);
            expect(recRes.fin.jobCleared).toBe(true);
            expect(recRes.fin.alarmCleared).toBe(true);

            // Steer durability across runner replacement
            expect(recRes.steers.p1.steers.map((s) => s.id)).toEqual(["s1", "s2"]);
            expect(recRes.steers.p2.steers.map((s) => s.id)).toEqual(["s1", "s2"]);
            expect(recRes.steers.p3.steers.map((s) => s.id)).toEqual(["s2"]);
            expect(recRes.steers.p4.steers).toEqual([]);

            // Real Nanocode WASM multi-recovery (7 tools + seq reuse), HTTP 401 non-progress, cooperative yield
            expect(recRes.wasm.partA.finalReply).toBe("WASM_DONE");
            expect(recRes.wasm.partA.slicesRun).toBeGreaterThanOrEqual(7);
            expect(recRes.wasm.partA.maxFailure).toBe(0);
            expect(recRes.wasm.partB.marksDuring401).toBe(0);
            expect(recRes.wasm.partB.failuresAfter401).toBe(1);
            expect(recRes.wasm.partB.error401).toContain("HTTP 401");
            expect(recRes.wasm.partC.y1Yielded).toBe(true);
            expect(recRes.wasm.partC.y1Text).toBeNull();
            expect(recRes.wasm.partC.y2Text).toBe("WASM_DONE");

            // Regression 1: Completed turn before saveCompletedReply recovers reply via runtime.page()
            expect(recRes.wasm.partD.d1Text).toBe("WASM_DONE");
            expect(recRes.wasm.partD.d2Text).toBe("WASM_DONE");
            expect(recRes.wasm.partD.fetchCalledOnReopen).toBe(false);

            // Regression: Hand runtime replacement triggers clean yield after tool boundary so next slice binds new Hand
            expect(recRes.wasm.partG.hr1Yielded).toBe(true);
            expect(recRes.wasm.partG.hr1Text).toBeNull();
            expect(recRes.wasm.partG.hr1Marks).toBeGreaterThan(0);
            expect(recRes.wasm.partG.hr1SliceCalls).toBe(1);
            expect(recRes.wasm.partG.hr2Text).toBe("HAND_RECOVERED");
            expect(recRes.wasm.partG.hr3Yielded).toBe(true);
            expect(recRes.wasm.partG.hr4Text).toBe("HAND_RECOVERED");

            // Regression: Hard yieldTimer mid-fetch never writes abort failures to SQLite or UI timeline
            expect(recRes.wasm.partH.childStartedInSlice1).toBe(true);
            expect(recRes.wasm.partH.hy1Yielded).toBe(true);
            expect(recRes.wasm.partH.hy1Text).toBeNull();
            expect(recRes.wasm.partH.hardSqlAborts).toEqual([]);
            expect(recRes.wasm.partH.hardUiAborts).toEqual([]);
            expect(recRes.wasm.partH.childCompletedInSlice2).toBe(true);
            expect(recRes.wasm.partH.hy2Text).toBe("SURVIVED_HARD_YIELD");

            // Regression: Long-sleep JS cell (600s pragma & wait) is bounded well within slice budget
            expect(recRes.wasm.partI.execStatus).toBe("running");
            expect(recRes.wasm.partI.execElapsed).toBeLessThan(350);
            expect(recRes.wasm.partI.waitStatus).toBe("running");
            expect(recRes.wasm.partI.waitElapsed).toBeLessThan(350);
            expect(recRes.wasm.partI.budgets).toEqual({
              at0: 180_000,
              at6m: 90_000,
              at7m45: 15_000,
              pastSlice: 15_000,
              noSlice: 180_000,
            });

            // Regression 2: Stalled yield with zero progress stops at 6 failures (never retries forever)
            expect(recRes.stalled6.attempts).toBe(6);
            expect(recRes.stalled6.finishes).toHaveLength(1);
            expect(recRes.stalled6.finishes[0]?.ans.ok).toBe(false);
            expect(recRes.stalled6.finishes[0]?.ans.text).toMatch(/after 6 consecutive failures/);
            expect(recRes.stalled6.alarmCleared).toBe(true);

            // Regression 3: Steer interrupted after runtime.steer() before durable commit survives to replacement
            expect(recRes.wasm.partE.steersAfterInterrupt).toEqual(["st-durable-1"]);
            expect(recRes.wasm.partE.s2Text).toBe("STEER_DONE");
            expect(recRes.wasm.partE.s2SawSteerInPrompt).toBe(true);
            expect(recRes.wasm.partE.steersAfterComplete).toEqual([]);

            // Regression 3b: Lost ackSteer after durable checkpoint -> runtime.steered(next.id, next.text) prevents duplicate steer
            expect(recRes.wasm.partF.dedupeSteersBefore2).toEqual(["st-once-1"]);
            expect(recRes.wasm.partF.dedupeText).toBe("DEDUPE_DONE");
            expect(recRes.wasm.partF.maxOccurrencesInS2).toBe(1);
            expect(recRes.wasm.partF.dedupeSteersAfter2).toEqual([]);

            // Regression 4a: Lost finish(job1) response after promoting job2 + transient release fail never abandons release
            expect(recRes.promoted.alarmWhileJob1Pending).toBe(true);
            expect(recRes.promoted.finishes1).toBe(2);
            expect(recRes.promoted.finishes2).toBe(1);
            expect(recRes.promoted.released).toContain("r-promo-1");
            expect(recRes.promoted.released).toContain("r-promo-2");
            expect(recRes.promoted.pendingLeft).toEqual([]);
            expect(recRes.promoted.alarmCleared).toBe(true);

            // Regression 4b: Overlapping release drains remove only succeeded entries and keep retry alarm for failed ones
            expect(recRes.overlap.afterADone).toEqual({
              releasedSoFar: ["r-ov-a"],
              pendingIds: ["r-ov-b"],
              hasAlarm: true,
            });
            expect(recRes.overlap.released).toEqual(["r-ov-a", "r-ov-b"]);
            expect(recRes.overlap.pendingLeft).toEqual([]);
            expect(recRes.overlap.alarmCleared).toBe(true);

            // Regression 5: Delayed retry of start(A) and stale start never re-run A or strand promoted B
            expect(recRes.delayedStart.runsA).toBe(1);
            expect(recRes.delayedStart.runsB).toBe(1);
            expect(recRes.delayedStart.runsStale).toBe(0);
            expect(recRes.delayedStart.pollBWhilePending.cancelled).toBe(false);
            expect(recRes.delayedStart.pollBAfterAReleased.cancelled).toBe(false);
            expect(recRes.delayedStart.finishesA).toBe(1);
            expect(recRes.delayedStart.finishesB).toBe(1);
            expect(recRes.delayedStart.released).toEqual(["r-del-a", "r-del-b"]);
            expect(recRes.delayedStart.pendingLeft).toEqual([]);
            expect(recRes.delayedStart.alarmCleared).toBe(true);

            // Regression 6: Legacy pre-deploy answer:<id> migrates into pendingFinishes without re-running runner
            expect(recRes.legacyAnswer.runnerCalls).toBe(0);
            expect(recRes.legacyAnswer.recoverCalls).toBe(0);
            expect(recRes.legacyAnswer.finishes).toHaveLength(1);
            expect(recRes.legacyAnswer.finishes[0]?.ans).toEqual({
              ok: false,
              text: "Nanocode could not recover this turn after 6 consecutive failures (legacy).",
            });
            expect(recRes.legacyAnswer.released).toEqual(["r-leg-1"]);
            expect(recRes.legacyAnswer.answerKeyLeft).toBeNull();
            expect(recRes.legacyAnswer.jobLeft).toBeNull();
            expect(recRes.legacyAnswer.attemptsLeft).toBeNull();
            expect(recRes.legacyAnswer.alarmCleared).toBe(true);

            // Regression 7: Real turns.ts + Thread DO out-of-order promotion 1 -> 3 -> 2 uses monotonic launchSeq
            expect(recRes.outOfOrder.launchedPrompts).toEqual(["run-1", "run-3", "run-2"]);
            expect(recRes.outOfOrder.launchedSeqs).toEqual([1, 2, 3]);
            expect(recRes.outOfOrder.runStatuses).toEqual([
              { ordinal: 1, status: "failed" },
              { ordinal: 2, status: "completed" },
              { ordinal: 3, status: "completed" },
            ]);
            expect(recRes.outOfOrder.threadAlarmCleared).toBe(true);

            // Regression 8: release() serialized with begin() + released:<run> guard never strands active:<run>
            expect(recRes.beginRace.activeAfterRace).toEqual([]);
            expect(recRes.beginRace.lateBeginRejected).toBe(true);
            expect(recRes.beginRace.replacementOk).toBe(true);
            expect(recRes.beginRace.activeAtEnd).toEqual([]);

            // Regression 9: Large-thread SQLite windowing bounds snapshot & history to <=400 items without compound UNIONs
            expect(recRes.windowed).toEqual({
              snapHasMore: true,
              snapCursorItem: "item-0601",
              snapItemCount: 100,
              snapFirstOrdinal: 601,
              snapLastOrdinal: 700,
              historyItemCount: 400,
              historyFirstOrdinal: 51,
              historyLastOrdinal: 450,
              historyHasOlder: true,
            });
          } finally {
            await worker?.stop();
            process.chdir(prevCwd);
          }
        });
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
