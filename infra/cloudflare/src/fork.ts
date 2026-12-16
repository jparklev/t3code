import * as NodeBuffer from "node:buffer";
import * as DateTime from "effect/DateTime";
import type { Contracts } from "nanocode-ts";
import { SqlFileSystem, type FileSystem } from "nanocode-ts/bash";
import { validate, type Edit } from "./proposal.ts";

// Metadata only. `text` holds a prerequisite's result, which the parent has not applied.
export type Manifest = { path: string; size: number; mode: number; text?: string }[];

const root = "/workspace";
const maxFiles = 50_000;
const maxManifestBytes = 6 * 1024 * 1024;
const maxEdits = 32;
const maxEditBytes = 128 * 1024;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const jsonBytes = (value: unknown) => encoder.encode(JSON.stringify(value)).length;
const excluded = (name: string) =>
  /^(\.git|node_modules|target)$/i.test(name) || /^\.env/i.test(name);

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
export async function listing(fs: FileSystem.FileSystem, onLink: (path: string) => void) {
  const files: Manifest = [];
  let dirs = [""];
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

// Nanocode stores a file as a source reference until its first write. `scope` is the child's
// checkout, and `scope:base` stays as seeded, so a retry ignores the manifest it passes.
export async function fork(
  sql: Contracts.SqlHost,
  scope: string,
  manifest: Manifest,
  read: (path: string) => Promise<Uint8Array>,
): Promise<{ fs: FileSystem.FileSystem; changes: () => Promise<Edit[]> }> {
  const sources = {
    prime() {},
    async read(path: string, size: number) {
      const data = await read(path);
      if (data.length !== size) throw new Error("Unexpected snapshot size at " + path);
      return data;
    },
  };
  const baseScope = scope + ":base";
  const fs = SqlFileSystem.create(sql, {
    scope,
    sources,
    cache: true,
    cacheMaxBytes: 4 * 1024 * 1024,
  });
  const base = SqlFileSystem.create(sql, { scope: baseScope, sources });

  if (!(await base.stat(root))) {
    const mtime = DateTime.toEpochMillis(DateTime.nowUnsafe());
    // This plain INSERT fails if another attempt seeded first, which rolls back the whole seed.
    const seed: Contracts.Statement[] = [
      [
        "INSERT INTO nanocode_files (scope, path, parent, kind, data, mtime, mode) VALUES (?, ?, '/', 'directory', NULL, ?, ?)",
        baseScope,
        root,
        mtime,
        0o755,
      ],
    ];
    const recorder: Contracts.SqlHost = {
      ...(sql.value_limit === undefined ? {} : { value_limit: sql.value_limit }),
      transaction(_kind, _operation, statements, access) {
        if (access !== "schema") seed.push(...statements);
        return statements.map(() => []);
      },
    };
    // Nanocode takes a sourced file's size from its data, so lend every file a view of one buffer.
    const blank = new Uint8Array(manifest.reduce((max, { size }) => Math.max(max, size), 0));
    const files = manifest.map(({ path, size, mode, text }) => ({
      path: root + "/" + path,
      mtime,
      mode,
      ...(text === undefined
        ? { data: blank.subarray(0, size), source: path }
        : { data: encoder.encode(text) }),
    }));
    await SqlFileSystem.create(recorder, { scope: baseScope, sources, empty: true }).writeMany(
      [...directories(manifest)],
      files,
    );
    // Copy the reference rows inside SQLite rather than encoding two trees in JS.
    seed.push(
      [
        "INSERT INTO nanocode_files SELECT ?,path,parent,kind,data,mtime,mode FROM nanocode_files WHERE scope=?",
        scope,
        baseScope,
      ],
      [
        "INSERT INTO nanocode_file_sources SELECT ?,path,source,size FROM nanocode_file_sources WHERE scope=?",
        scope,
        baseScope,
      ],
    );
    try {
      await sql.transaction("store", "fork.seed", seed, "write");
    } catch (error) {
      if (!(await base.stat(root))) throw error;
    }
  }

  const sourcesOf = async (scope: string) => {
    const [rows] = await sql.transaction(
      "store",
      "fork.sources",
      [["SELECT path, source FROM nanocode_file_sources WHERE scope = ?", scope]],
      "read",
    );
    return new Map(rows!.map(([path, source]) => [String(path), source]));
  };

  return {
    fs,
    async changes() {
      const refuse = (path: string) => {
        throw new Error("Proposals cannot contain links: " + path);
      };
      const sizes = async (tree: FileSystem.FileSystem) =>
        new Map((await listing(tree, refuse)).map((file) => [file.path, file]));
      const [before, after] = [await sizes(base), await sizes(fs)];
      const [baseSources, ownSources] = [await sourcesOf(baseScope), await sourcesOf(scope)];
      const edits: Edit[] = [];
      for (const path of new Set([...before.keys(), ...after.keys()])) {
        const full = root + "/" + path;
        const original = before.get(path),
          current = after.get(path);
        if (original && current && original.mode !== current.mode)
          throw new Error("Cannot propose a file mode change.");
        const oldSize = original?.size,
          newSize = current?.size;
        const source = ownSources.get(full);
        if (source !== undefined && source === baseSources.get(full)) continue;
        if (Math.max(oldSize ?? 0, newSize ?? 0) > maxEditBytes && oldSize !== newSize) tooLarge();
        const old = oldSize === undefined ? null : await base.read(full);
        const own = newSize === undefined ? null : await fs.read(full);
        if (old && own && NodeBuffer.Buffer.compare(old, own) === 0) continue;
        edits.push({ path, before: old && text(path, old), after: own && text(path, own) });
        if (edits.length > maxEdits) tooLarge();
      }
      checkEdits(edits);
      return edits;
    },
  };
}
