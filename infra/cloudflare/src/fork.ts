import * as NodeBuffer from "node:buffer";

import type { Contracts } from "nanocode-ts";
import { MemoryFileSystem, FileSystem } from "nanocode-ts/bash";
import { validate, type Edit } from "./proposal.ts";

// Metadata only. `text` holds a prerequisite's result, which the parent has not applied.
export type Manifest = { path: string; size: number; mode: number; text?: string }[];

const root = "/workspace";
const maxFiles = 50_000;
const maxManifestBytes = 6 * 1024 * 1024;
const maxTurnBytes = 32 * 1024 * 1024;
const maxEdits = 32;
const maxEditBytes = 128 * 1024;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const jsonBytes = (value: unknown) => encoder.encode(JSON.stringify(value)).length;
const excluded = (name: string) =>
  /^(\.git|node_modules|target)$/i.test(name) || /^\.env/i.test(name);

function concatBytes(chunks: Uint8Array[]): Uint8Array {
  let total = 0;
  for (const c of chunks) total += c.byteLength;
  const out = new Uint8Array(total);
  let pos = 0;
  for (const c of chunks) {
    out.set(c, pos);
    pos += c.byteLength;
  }
  return out;
}

function toTightBytes(data: Uint8Array): Uint8Array {
  return data.byteOffset === 0 && data.byteLength === data.buffer.byteLength
    ? data
    : new Uint8Array(data);
}

function text(path: string, data: Uint8Array) {
  try {
    return decoder.decode(data);
  } catch {
    throw new Error("Proposals cannot change a non-text file: " + path);
  }
}
function tooLarge(): never {
  throw new Error("Proposal exceeds 32 files or 128 KiB. Split the change.");
}
function checkEdits(edits: Edit[]) {
  if (edits.length > maxEdits || jsonBytes(edits) > maxEditBytes) tooLarge();
  validate(edits.map(({ path, after }) => ({ path, text: after ?? "" })));
}

// One listing per level. SqlFileSystem answers the lstat calls from that listing.
export async function listing(
  fs: FileSystem.FileSystem,
  onLink: (path: string) => void,
  gitOnly = false,
) {
  const files: Manifest = [];
  let dirs = [gitOnly ? ".git/" : ""];
  while (dirs.length) {
    const paths = dirs.map((dir) => (root + "/" + dir).slice(0, -1));
    const lists = fs.listMany
      ? await fs.listMany(paths)
      : await Promise.all(paths.map((path) => fs.list(path)));
    const next: string[] = [];
    for (const [i, names] of lists.entries()) {
      if (!names) throw new Error("Could not list " + paths[i]);
      for (const name of names) {
        if (excluded(name)) continue;
        const path = dirs[i] + name;
        const stat = await fs.lstat!(root + "/" + path);
        if (!stat) throw new Error("Project changed while listing " + path);
        if (stat.kind === "directory") next.push(path + "/");
        else if (stat.kind === "symlink") onLink(path);
        else files.push({ path, size: stat.size, mode: stat.mode });
        if (files.length > maxFiles) throw new Error("Project exceeds 50,000 files.");
      }
    }
    dirs = next;
  }
  if (jsonBytes(files) > maxManifestBytes) throw new Error("Project listing exceeds 6 MiB.");
  return files;
}

function directories(files: Manifest) {
  const dirs = new Set([root]);
  for (const { path } of files)
    for (let end = path.indexOf("/"); end >= 0; end = path.indexOf("/", end + 1))
      dirs.add(root + "/" + path.slice(0, end));
  return dirs;
}

// Skips links. A child that adds a file at a link's path gets a conflict when the parent applies it.
export async function withEdits(
  base: Manifest,
  prerequisiteEdits: Edit[][],
  read: (path: string) => Promise<Uint8Array>,
): Promise<Manifest> {
  if (!prerequisiteEdits.length) return base;
  const files = new Map(base.map((file) => [file.path, file]));
  for (const edits of prerequisiteEdits) {
    checkEdits(edits);
    for (const { path, before, after } of edits) {
      const file = files.get(path);
      const actual = file ? (file.text ?? text(path, await read(path))) : null;
      if (actual !== before && actual !== after)
        throw new Error("Conflicting prerequisite edits to " + path);
      if (after === null) files.delete(path);
      else
        files.set(path, {
          path,
          size: encoder.encode(after).length,
          mode: file?.mode ?? 0o644,
          text: after,
        });
    }
  }
  const result = [...files.values()];
  for (const dir of directories(result))
    if (files.has(dir.slice(root.length + 1))) throw new Error("Conflicting paths: " + dir);
  if (result.length > maxFiles || jsonBytes(result) > maxManifestBytes)
    throw new Error("Project listing exceeds 50,000 files or 6 MiB.");
  return result;
}

// R2 holds the immutable tree. Nanocode faults directories and bytes into memory on
// demand. Persist only successful mutations so a new isolate can reconstruct the overlay.
export async function fork(
  sql: Contracts.SqlHost,
  scope: string,
  manifest: Manifest,
  read: (path: string) => Promise<Uint8Array>,
) {
  const entries = new Map(manifest.map((file) => [root + "/" + file.path, file]));
  const children = new Map<string, Set<string>>([
    ["/", new Set(["workspace"])],
    [root, new Set()],
  ]);
  for (let path of entries.keys()) {
    while (path !== root) {
      const i = path.lastIndexOf("/");
      const parent = path.slice(0, i);
      const names = children.get(parent);
      if (names) {
        names.add(path.slice(i + 1));
        break;
      }
      children.set(parent, new Set([path.slice(i + 1)]));
      path = parent;
    }
  }
  const refuse = async (path: string): Promise<never> => {
    throw new FileSystem.FsError("EROFS", path);
  };
  const lower: FileSystem.FileSystem = {
    async stat(path) {
      const file = entries.get(path);
      if (file) return { kind: "file", mode: file.mode, size: file.size, mtime: 0 };
      return children.has(path) ? { kind: "directory", mode: 0o755, size: 4096, mtime: 0 } : null;
    },
    async list(path) {
      const names = children.get(path);
      if (!names) throw new FileSystem.FsError("ENOENT", path);
      return [...names];
    },
    async read(path) {
      const file = entries.get(path);
      if (!file) throw new FileSystem.FsError("ENOENT", path);
      const data = file.text === undefined ? await read(file.path) : encoder.encode(file.text);
      if (data.length !== file.size) throw new Error("Unexpected snapshot size at " + path);
      return data;
    },
    write: refuse,
    mkdir: refuse,
    remove: refuse,
    rename: refuse,
  };
  const tree = MemoryFileSystem.create({ lower });
  type Op =
    | ["write", string, boolean]
    | ["rename" | "symlink" | "link", string, string]
    | ["chmod" | "utimes", string, number]
    | ["mkdir" | "remove", string];
  async function apply(op: Op, data?: Uint8Array) {
    switch (op[0]) {
      case "write":
        return tree.write(op[1], data ?? new Uint8Array(0), op[2]);
      case "mkdir":
      case "remove":
        return tree[op[0]](op[1]);
      case "chmod":
      case "utimes":
        return tree[op[0]](op[1], op[2]);
      default:
        return tree[op[0]](op[1], op[2]);
    }
  }
  await sql.transaction(
    "store",
    "fork.schema",
    [
      [
        "CREATE TABLE IF NOT EXISTS t3_overlay (scope TEXT, seq INTEGER PRIMARY KEY, op TEXT, data BLOB)",
      ],
      ["CREATE INDEX IF NOT EXISTS t3_overlay_scope_seq ON t3_overlay(scope, seq)"],
    ],
    "schema",
  );
  const chunks: Uint8Array[] = [];
  const pageSize = 4;
  let after = 0;
  for (;;) {
    const [rows] = await sql.transaction(
      "store",
      "fork.read",
      [
        [
          "SELECT seq,op,data FROM t3_overlay WHERE scope=? AND seq>? ORDER BY seq LIMIT ?",
          scope,
          after,
          pageSize,
        ],
      ],
      "read",
    );
    if (!rows?.length) break;
    for (const [seq, op, data] of rows) {
      after = Number(seq);
      if (data !== null) chunks.push(new Uint8Array(data as ArrayBuffer));
      if (op !== null) {
        await apply(JSON.parse(String(op)), chunks.length ? concatBytes(chunks) : undefined);
        chunks.length = 0;
      }
    }
    if (rows.length < pageSize) break;
  }
  // Bytes that can still be written before the changes need measuring again.
  let room = 0;
  // Refuse a write that would leave the turn too large to merge, while files can still be deleted.
  async function reserve(target: string, length: number, append: boolean) {
    if (!target.startsWith(root + "/")) return;
    const original = entries.get(target)?.size ?? 0;
    let need = original * (append ? 2 : 1) + length;
    if (need > room) {
      const delta = await tree.changes();
      room = maxTurnBytes;
      for (const path of new Set([
        ...delta.removed,
        ...delta.written.map(([path]) => path),
        ...delta.modes.map(([path]) => path),
      ])) {
        if (!path.startsWith(root + "/") || (path === target && !append)) continue;
        if (path === target) need = length;
        const before = entries.get(path)?.size ?? 0;
        const stat = await tree.lstat!(path);
        const after = stat?.kind === "file" ? stat.size : 0;
        const unchanged =
          path !== target &&
          before === after &&
          stat?.mode === entries.get(path)?.mode &&
          NodeBuffer.Buffer.compare(await lower.read(path), await tree.read(path)) === 0;
        if (!unchanged) room -= before + after;
      }
      if (need > room) {
        room = 0;
        throw new Error(
          "Turn changes would exceed 32 MiB with " + target + ". Delete files you no longer need.",
        );
      }
    }
    room -= need;
  }
  let failed = false;
  let writing: Promise<void> = Promise.resolve();
  function mutate(op: Op, data?: Uint8Array) {
    const pending = writing.then(() => record(op, data));
    writing = pending.catch(() => {});
    return pending;
  }
  async function record(op: Op, data?: Uint8Array) {
    if (failed) throw new Error("Workspace recovery required.");
    if (op[0] === "write") await reserve(op[1], data?.length ?? 0, op[2]);
    // Links, moves into the project, and any other change to its files can also grow the merge.
    else if (
      op[0] === "link" ||
      (op[0] === "rename" && !op[1].startsWith(root + "/")) ||
      op.slice(1).some((p) => entries.has(String(p)) || children.has(String(p)))
    )
      room = 0;
    await apply(op, data);
    const statements: Contracts.Statement[] = [];
    const chunk = 1024 * 1024;
    for (let i = 0; ; i += chunk) {
      const last = !data || i + chunk >= data.length;
      statements.push([
        "INSERT INTO t3_overlay(scope,op,data) VALUES(?,?,?)",
        scope,
        last ? JSON.stringify(op) : null,
        data ? new Uint8Array(data.subarray(i, i + chunk)).buffer : null,
      ]);
      if (last) break;
    }
    try {
      await sql.transaction("store", "fork.write", statements, "write");
    } catch (error) {
      failed = true;
      throw error;
    }
  }
  const fs: FileSystem.FileSystem = {
    stat: tree.stat,
    lstat: tree.lstat,
    read: tree.read,
    readlink: tree.readlink,
    links: tree.links,
    list: tree.list,
    write: (path, data, append = false) => mutate(["write", path, append], data),
    mkdir: (path) => mutate(["mkdir", path]),
    remove: (path) => mutate(["remove", path]),
    rename: (a, b) => mutate(["rename", a, b]),
    symlink: (a, b) => mutate(["symlink", a, b]),
    link: (a, b) => mutate(["link", a, b]),
    chmod: (a, b) => mutate(["chmod", a, b]),
    utimes: (a, b) => mutate(["utimes", a, b]),
  };
  const included = (path: string) =>
    path.startsWith(root + "/") &&
    !path
      .slice(root.length + 1)
      .split("/")
      .some(excluded);
  async function updates(proposal = false) {
    await writing;
    if (failed) throw new Error("Workspace recovery required.");
    const delta = await tree.changes();
    if (delta.links.some(([path]) => (proposal ? included(path) : path.startsWith(root + "/"))))
      throw new Error("Cannot merge symbolic links.");
    const paths = new Set([
      ...delta.removed,
      ...delta.written.map(([path]) => path),
      ...delta.modes.map(([path]) => path),
    ]);
    const updates: Update[] = [];
    let total = 0;
    for (const path of paths) {
      if (!path.startsWith(root + "/")) continue;
      if (!included(path)) {
        if (proposal) continue;
        if (!path.startsWith(root + "/.git/")) throw new Error("Cannot merge excluded paths.");
      }
      const original = entries.get(path);
      const current = await fs.lstat!(path);
      if (current && current.kind !== "file")
        throw new Error("Cannot merge a directory replacement.");
      if (proposal && current && current.mode !== (original?.mode ?? 0o644))
        throw new Error("Cannot propose a file mode change.");
      const before = original ? await lower.read(path) : null;
      const after = current ? await fs.read(path) : null;
      if (
        before &&
        after &&
        current?.mode === original?.mode &&
        NodeBuffer.Buffer.compare(before, after) === 0
      )
        continue;
      total += (before?.length ?? 0) + (after?.length ?? 0);
      if (proposal && (total > maxEditBytes || updates.length >= maxEdits)) tooLarge();
      if (total > maxTurnBytes) throw new Error("Turn changes exceed 32 MiB.");
      updates.push({
        path,
        before,
        after,
        mode: current?.mode ?? null,
        oldMode: original?.mode ?? null,
      });
    }
    return updates;
  }
  return {
    fs,
    updates,
    async changes() {
      const edits = (await updates(true)).map(({ path: full, before, after }) => {
        const path = full.slice(root.length + 1);
        return { path, before: before && text(path, before), after: after && text(path, after) };
      });
      checkEdits(edits);
      return edits;
    },
  };
}

export type Update = {
  path: string;
  before: Uint8Array | null;
  after: Uint8Array | null;
  mode: number | null;
  oldMode: number | null;
};

// Root turns commit as one unit. Reject stale bytes, mode changes and symlink ancestors.
export async function merge(fs: FileSystem.FileSystem, updates: Update[]) {
  for (const { path, before, oldMode } of updates) {
    let parent = path;
    while ((parent = parent.slice(0, parent.lastIndexOf("/"))) !== root) {
      if (!parent.startsWith(root + "/")) throw new Error("Invalid checkout path.");
      const st = await fs.lstat!(parent);
      if (st && st.kind !== "directory") throw new Error("Unsafe parent " + parent);
    }
    const stat = await fs.lstat!(path);
    if (
      stat
        ? stat.kind !== "file" ||
          !before ||
          stat.mode !== oldMode ||
          NodeBuffer.Buffer.compare(before, await fs.read(path)) !== 0
        : before !== null
    )
      throw new Error("Another turn changed " + path + ". No files were merged.");
  }
  for (const { path, after, mode } of updates) {
    if (!after) {
      await fs.remove(path);
      continue;
    }
    const parts = path.split("/");
    let parent = root;
    for (const name of parts.slice(2, -1)) {
      parent += "/" + name;
      if (!(await fs.stat(parent))) await fs.mkdir(parent);
    }
    await fs.write(path, toTightBytes(after));
    if ((await fs.stat(path))?.mode !== mode) await fs.chmod!(path, mode!);
  }
}
