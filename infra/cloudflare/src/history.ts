import * as NodeBuffer from "node:buffer";
import type { DurableObjectStorage, R2Bucket, R2Object } from "@cloudflare/workers-types";
import * as DateTime from "effect/DateTime";
import type { SqlFileSystem } from "nanocode-ts/bash";
import { listing, type Manifest } from "./fork.ts";
import { openRevision } from "./revisions.ts";

const root = "/workspace/";
const keepNewest = 20;
const keepMillis = 30 * 24 * 60 * 60 * 1000;
// Changed contents stay in memory so the transaction never waits for R2.
const maxRestoreBytes = 32 * 1024 * 1024;
const hash = /^[0-9a-f]{64}$/;
const ineligible = /^(\.{0,2}|\.git|node_modules|target|\.env.*)$/is;
const now = () => DateTime.toEpochMillis(DateTime.nowUnsafe());

function ancestors(path: string) {
  const parts = path.split("/").slice(0, -1);
  return parts.map((_, i) => parts.slice(0, i + 1).join("/"));
}

export class History {
  private readonly storage: DurableObjectStorage;
  private readonly bucket: R2Bucket;
  private readonly prefix: string;
  private readonly store: SqlFileSystem.BlobStore;
  constructor(
    storage: DurableObjectStorage,
    bucket: R2Bucket,
    projectId: string,
    store: SqlFileSystem.BlobStore,
  ) {
    if (!projectId) throw new Error("Missing project.");
    this.storage = storage;
    this.bucket = bucket;
    this.prefix = "v1/" + encodeURIComponent(projectId) + "/";
    this.store = store;
    storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS t3_history (seq INTEGER PRIMARY KEY AUTOINCREMENT, revision TEXT NOT NULL UNIQUE, recorded INTEGER NOT NULL, deleting INTEGER NOT NULL DEFAULT 0)",
    );
  }

  // Recording a revision again makes it the newest.
  record(revision: string) {
    if (!hash.test(revision)) throw new Error("Invalid project revision.");
    this.storage.sql.exec(
      "INSERT OR REPLACE INTO t3_history (revision, recorded) VALUES (?, ?)",
      revision,
      now(),
    );
  }

  list() {
    return this.storage.sql
      .exec<{ revision: string; recordedAt: number }>(
        "SELECT revision, recorded AS recordedAt FROM t3_history WHERE deleting = 0 ORDER BY seq DESC",
      )
      .toArray();
  }

  // The caller must first publish and record the current tree, and block other writers.
  async restore(fs: SqlFileSystem.SqlFileSystem, revision: string) {
    if (!this.list().some((entry) => entry.revision === revision))
      throw new Error("Unknown project revision.");
    const { files, read } = await openRevision(this.store, revision, []);
    const wanted = new Set(files.map((file) => file.path));
    if (
      wanted.size !== files.length ||
      files.some(({ path }) => path.split("/").some((part) => ineligible.test(part)))
    )
      throw new Error("Unsafe path in project revision.");
    const current = new Map((await listing(fs, () => {})).map((file) => [file.path, file]));
    const writes: { path: string; data: Uint8Array; mode: number; mtime: number }[] = [];
    let bytes = 0;
    // Read every pack, even for unchanged files, so a damaged revision fails before any write.
    for (const { path, size, mode } of files) {
      const data = await read(path);
      if (data.length !== size) throw new Error("Damaged project revision.");
      const old = current.get(path);
      if (
        old?.size === size &&
        old.mode === mode &&
        NodeBuffer.Buffer.compare(await fs.read(root + path), data) === 0
      )
        continue;
      bytes += size;
      if (bytes > maxRestoreBytes) throw new Error("Restore changes more than 32 MiB.");
      writes.push({ path, data, mode, mtime: now() });
    }
    const removes = [...current.keys()].filter((path) => !wanted.has(path));
    const directories = new Set(files.flatMap(({ path }) => ancestors(path)));

    await this.storage.transaction(async () => {
      const emptied = new Set<string>();
      for (const path of removes) {
        await fs.remove(root + path);
        for (const dir of ancestors(path)) if (!directories.has(dir)) emptied.add(dir);
      }
      for (const dir of [...emptied].sort((a, b) => b.length - a.length))
        if (!(await fs.list(root + dir)).length) await fs.remove(root + dir);

      const missing: string[] = [];
      for (const dir of directories) {
        const stat = await fs.lstat(root + dir);
        if (!stat) missing.push(root + dir);
        else if (stat.kind !== "directory") throw new Error("Restore is blocked by " + dir);
      }
      for (const { path } of writes) {
        const stat = await fs.lstat(root + path);
        if (stat && stat.kind !== "file") throw new Error("Restore is blocked by " + path);
      }
      const refused = await fs.writeMany(
        missing.sort((a, b) => a.length - b.length),
        writes.map((file) => ({ ...file, path: root + file.path })),
      );
      const result = new Map((await listing(fs, () => {})).map((file) => [file.path, file]));
      const matches = ({ path, size, mode }: Manifest[number]) =>
        result.get(path)?.size === size && result.get(path)?.mode === mode;
      if (refused.length || result.size !== files.length || !files.every(matches))
        throw new Error("Project changed during restore.");
      this.record(revision);
    });
  }

  private async objects(kind: "pack" | "revision") {
    const found = new Map<string, R2Object>();
    const prefix = this.prefix + kind + "/";
    let cursor: string | undefined;
    do {
      const page = await this.bucket.list({ prefix, ...(cursor ? { cursor } : {}) });
      for (const object of page.objects) {
        const name = object.key.slice(prefix.length);
        if (!object.key.startsWith(prefix) || !hash.test(name))
          throw new Error("Unexpected object in project revisions.");
        found.set(name, object);
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
    return found;
  }

  private async packs(revision: string) {
    const data = await this.store.get("revision/" + revision);
    const digest = data && (await crypto.subtle.digest("SHA-256", new Uint8Array(data)));
    if (!digest || NodeBuffer.Buffer.from(digest).toString("hex") !== revision)
      throw new Error("Missing or damaged project revision.");
    const index: { packs: { hash: string }[] } = JSON.parse(new TextDecoder().decode(data));
    return index.packs.map((pack) => {
      if (!hash.test(pack.hash)) throw new Error("Invalid project revision.");
      return pack.hash;
    });
  }

  // The caller must prevent publication and child reads until this settles.
  // Objects that no recorded revision accounts for are never deleted.
  async collect({ dryRun = false } = {}) {
    const { sql } = this.storage;
    const cutoff = now() - keepMillis;
    const expired = new Set(
      sql
        .exec<{ revision: string }>(
          "SELECT revision FROM t3_history WHERE deleting = 1 OR (recorded < ? AND seq NOT IN (SELECT seq FROM t3_history ORDER BY seq DESC LIMIT ?))",
          cutoff,
          keepNewest,
        )
        .toArray()
        .map((row) => row.revision),
    );
    const report = { dryRun, revisions: [...expired], packs: 0, bytes: 0 };
    if (!expired.size) return report;

    const revisions = await this.objects("revision");
    for (const { revision } of this.list())
      if (!expired.has(revision) && !revisions.has(revision))
        throw new Error("Missing or damaged project revision.");
    const kept = new Set<string>();
    const candidates = new Set<string>();
    for (const revision of revisions.keys())
      for (const pack of await this.packs(revision))
        (expired.has(revision) ? candidates : kept).add(pack);

    const packs = [...(await this.objects("pack"))].flatMap(([name, object]) =>
      candidates.has(name) && !kept.has(name) && object.uploaded.getTime() < cutoff ? [object] : [],
    );
    const indexes = [...expired].flatMap((revision) => revisions.get(revision) ?? []);
    report.packs = packs.length;
    report.bytes = [...packs, ...indexes].reduce((total, object) => total + object.size, 0);
    if (dryRun) return report;

    // Hide the revisions before deleting. Their indexes go last, so a retry can still find the packs.
    for (const revision of expired)
      sql.exec("UPDATE t3_history SET deleting = 1 WHERE revision = ?", revision);
    await this.storage.sync();
    for (const group of [packs, indexes])
      for (let i = 0; i < group.length; i += 1000)
        await this.bucket.delete(group.slice(i, i + 1000).map((object) => object.key));
    for (const revision of expired)
      sql.exec("DELETE FROM t3_history WHERE revision = ? AND deleting = 1", revision);
    return report;
  }
}
