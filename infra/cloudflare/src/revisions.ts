import type { SqlFileSystem } from "nanocode-ts/bash";
import { listing, withEdits, type Manifest } from "./fork.ts";
import type { Edit } from "./proposal.ts";

type Store = SqlFileSystem.BlobStore;
type Index = { links: boolean; packs: { hash: string; files: Manifest }[] };
const maxPack = 1024 * 1024;
export const digest = async (data: Uint8Array) =>
  Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", data)), (n) =>
    n.toString(16).padStart(2, "0"),
  ).join("");

async function get(store: Store, kind: "pack" | "revision", hash: string) {
  const data = await store.get(kind + "/" + hash);
  if (!data || (await digest(data)) !== hash)
    throw new Error("Missing or damaged project revision.");
  return data;
}

// Group adjacent files so a checkout of many tiny files doesn't require one R2 request per file.
// The index is the commit point. An interrupted upload can leave only unreferenced packs.
export async function publish(store: Store, fs: SqlFileSystem.SqlFileSystem, gitOnly = false) {
  const index: Index = { links: false, packs: [] };
  const files = await listing(
    fs,
    () => {
      index.links = true;
    },
    gitOnly,
  );
  files.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  const stored = new Set<string>();
  for (let i = 0; i < files.length;) {
    const start = i;
    let size = 0;
    do {
      size += files[i++]!.size;
    } while (i < files.length && i - start < 1024 && size + files[i]!.size <= maxPack);
    const group = files.slice(start, i);
    const bytes = new Uint8Array(size);
    let offset = 0;
    const data = await fs.readMany(group.map((file) => "/workspace/" + file.path));
    for (const [n, file] of group.entries()) {
      const content = data[n];
      if (content?.length !== file.size) throw new Error("Project changed during snapshot.");
      bytes.set(content, offset);
      offset += content.length;
    }
    const hash = await digest(bytes);
    if (!stored.has(hash)) await store.put("pack/" + hash, bytes);
    stored.add(hash);
    index.packs.push({ hash, files: group });
  }
  const bytes = new TextEncoder().encode(JSON.stringify(index));
  const revision = await digest(bytes);
  await store.put("revision/" + revision, bytes);
  return revision;
}

export async function openRevision(store: Store, revision: string, edits: Edit[][]) {
  const index: Index = JSON.parse(new TextDecoder().decode(await get(store, "revision", revision)));
  const locations = new Map<string, { hash: string; start: number; end: number }>();
  for (const { hash, files } of index.packs) {
    let start = 0;
    for (const file of files) {
      locations.set(file.path, { hash, start, end: start + file.size });
      start += file.size;
    }
  }
  // Nanocode can request a whole directory concurrently. Share the in-flight read.
  const cache = new Map<string, Promise<Uint8Array>>();
  const read = async (path: string) => {
    const loc = locations.get(path);
    if (!loc) throw new Error("File outside the project revision.");
    let pack = cache.get(loc.hash);
    if (!pack) {
      pack = get(store, "pack", loc.hash);
      if (cache.size >= 4) cache.delete(cache.keys().next().value!);
      cache.set(loc.hash, pack);
    }
    return (await pack).slice(loc.start, loc.end);
  };
  const files = await withEdits(
    index.packs.flatMap((p) => p.files),
    edits,
    read,
  );
  return { files, read, links: index.links };
}
