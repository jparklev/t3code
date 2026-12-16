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

// Stage only uncommitted files. The private overlay never enters published history.
export async function withOverlay<T>(
  bucket: R2Bucket,
  updates: Pick<Update, "path" | "after" | "mode">[],
  run: (overlay: NativeJob["overlay"]) => Promise<T>,
) {
  const changes = new Map<string, { data: Uint8Array | null; mode: number }>();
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
  get(key: string): Promise<{
    size: number;
    body: unknown;
    arrayBuffer(): Promise<ArrayBuffer>;
  } | null>;
};
type Stored = { key: string; pack: Pack }[];

async function storedPacks(bucket: Source, { projectId, revision, overlay }: NativeJob) {
  const prefix = "v1/" + encodeURIComponent(projectId) + "/";
  const stored: Stored = [];
  if (revision) {
    const object = await bucket.get(prefix + "revision/" + revision);
    if (!object || object.size > 6 * 1024 * 1024) throw new Error("Missing revision index.");
    const bytes = new Uint8Array(await object.arrayBuffer());
    if ((await digest(bytes)) !== revision) throw new Error("Invalid revision index.");
    const index = JSON.parse(new TextDecoder().decode(bytes));
    if (index.links) throw new Error("Checkouts cannot include symbolic links.");
    for (const pack of index.packs) stored.push({ key: prefix + "pack/" + pack.hash, pack });
  }
  if (overlay) stored.push({ key: overlay.key, pack: overlay.pack });
  return stored;
}

export async function checkoutStream(bucket: Source, job: NativeJob, cached = new Set<string>()) {
  const { overlay } = job;
  const stored = await storedPacks(bucket, job);
  let total = 0,
    count = 0;
  for (const { pack } of stored)
    for (const file of pack.files) {
      total += file.size;
      count++;
    }
  if (total > checkoutBytes || count > checkoutFiles + (overlay?.pack.files.length ?? 0))
    throw new Error("Checkout exceeds the 128 MiB or 50,000 file budget.");
  const packs = stored.map(({ pack }) =>
    cached.has(pack.hash) ? { ...pack, cached: true } : pack,
  );
  if (packs.some(({ hash }) => !/^[a-f0-9]{64}$/.test(hash)))
    throw new Error("Invalid pack reference.");
  const header: Header = { packs, removed: overlay?.removed ?? [] };
  const manifest = encoder.encode(JSON.stringify(header) + "\n");
  if (manifest.length > headerBytes) throw new Error("Checkout has too many long paths.");
  const keys = stored.filter(({ pack }) => !cached.has(pack.hash)).map(({ key }) => key);
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(manifest);
    },
    async pull(controller) {
      while (true) {
        const part = await reader?.read();
        if (part?.value) return controller.enqueue(part.value);
        reader = undefined;
        const key = keys.shift();
        if (!key) return controller.close();
        const object = await bucket.get(key);
        if (!object?.body) throw new Error("Missing checkout pack.");
        reader = (object.body as ReadableStream<Uint8Array>).getReader();
      }
    },
    cancel() {
      return reader?.cancel();
    },
  });
}
