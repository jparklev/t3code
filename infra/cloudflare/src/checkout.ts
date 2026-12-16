import * as SecureRandom from "effect/crypto/SecureRandom";
import type { R2Bucket } from "@cloudflare/workers-types";
import {
  checkoutBytes,
  checkoutFiles,
  headerBytes,
  type Header,
  type Pack,
} from "../cloud-test/commands.ts";
import type { Update } from "./fork.ts";
import type { Edit } from "./proposal.ts";
import { digest } from "./revisions.ts";

export type NativeJob = {
  projectId: string;
  revision: string | null;
  command: string;
  timeoutSeconds: number;
  target: string;
  overlay?: { key: string; pack: Pack; removed: string[] };
};
const encoder = new TextEncoder();

// Stage only uncommitted files. A child inherits the parent's prerequisites before
// applying its own writes. The private overlay never enters published history.
export async function withOverlay<T>(
  bucket: R2Bucket,
  updates: Update[],
  prerequisites: Edit[][],
  run: (overlay: NativeJob["overlay"]) => Promise<T>,
) {
  const changes = new Map<string, { data: Uint8Array | null; mode: number }>();
  for (const edits of prerequisites)
    for (const { path, after } of edits)
      changes.set(path, { data: after === null ? null : encoder.encode(after), mode: 0o644 });
  for (const { path, after, mode } of updates) {
    if (!path.startsWith("/workspace/") || path.startsWith("/workspace/.git/")) continue;
    changes.set(path.slice(11), { data: after, mode: mode ?? 0o644 });
  }
  if (!changes.size) return run(undefined);
  const files: Pack["files"] = [],
    removed: string[] = [];
  let size = 0;
  for (const [path, { data, mode }] of changes) {
    if (!data) {
      removed.push(path);
      continue;
    }
    files.push({ path, mode, size: data.length });
    size += data.length;
  }
  if (size > 32 * 1024 * 1024) throw new Error("Private checkout changes exceed 32 MiB.");
  const bytes = new Uint8Array(size);
  let pos = 0;
  for (const { data } of changes.values())
    if (data) {
      bytes.set(data, pos);
      pos += data.length;
    }
  const key = "native/" + SecureRandom.uuidV4Unsafe();
  const hash = await digest(bytes);
  await bucket.put(key, bytes);
  try {
    return await run({ key, pack: { hash, files }, removed });
  } finally {
    await bucket.delete(key);
  }
}

type Source = {
  get(key: string): Promise<{ size: number; arrayBuffer(): Promise<ArrayBuffer> } | null>;
};
export async function checkoutStream(bucket: Source, job: NativeJob, cached = new Set<string>()) {
  const prefix = "v1/" + encodeURIComponent(job.projectId) + "/";
  const { revision, overlay } = job;
  let packs: Pack[] = [];
  if (revision) {
    const object = await bucket.get(prefix + "revision/" + revision);
    if (!object || object.size > 6 * 1024 * 1024) throw new Error("Missing revision index.");
    const bytes = new Uint8Array(await object.arrayBuffer());
    if ((await digest(bytes)) !== revision) throw new Error("Invalid revision index.");
    const index = JSON.parse(new TextDecoder().decode(bytes));
    if (index.links) throw new Error("Native checkouts cannot include symbolic links.");
    packs = index.packs;
  }
  if (overlay) packs.push(overlay.pack);
  let total = 0,
    count = 0;
  for (const pack of packs) {
    if (!/^[a-f0-9]{64}$/.test(pack.hash)) throw new Error("Invalid pack reference.");
    if (cached.has(pack.hash)) pack.cached = true;
    for (const file of pack.files) {
      total += file.size;
      count++;
    }
  }
  const header: Header = { packs, removed: overlay?.removed ?? [] };
  const manifest = encoder.encode(JSON.stringify(header) + "\n");
  if (
    total > checkoutBytes ||
    count > checkoutFiles + (overlay?.pack.files.length ?? 0) ||
    manifest.length > headerBytes
  )
    throw new Error("Native checkout exceeds the 128 MiB or 50,000 file budget.");
  let index = 0;
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(manifest);
    },
    async pull(controller) {
      while (index < packs.length) {
        const pack = packs[index++]!;
        if (pack.cached) continue;
        const key = pack === overlay?.pack ? overlay.key : prefix + "pack/" + pack.hash;
        const data = await bucket.get(key);
        if (!data) throw new Error("Missing checkout pack.");
        controller.enqueue(new Uint8Array(await data.arrayBuffer()));
        return;
      }
      controller.close();
    },
  });
}
