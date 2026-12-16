import * as SecureRandom from "effect/crypto/SecureRandom";
import type { R2Bucket } from "@cloudflare/workers-types";
import {
  checkoutBytes,
  checkoutFiles,
  headerBytes,
  nativeCommand,
  wheelBytes,
  type Header,
  type Pack,
} from "../cloud-test/commands.ts";
import type { Update } from "./fork.ts";
import type { NativeResult } from "./machine.ts";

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
    if (index.links) throw new Error("Native checkouts cannot include symbolic links.");
    for (const pack of index.packs) stored.push({ key: prefix + "pack/" + pack.hash, pack });
  }
  if (overlay) stored.push({ key: overlay.key, pack: overlay.pack });
  return stored;
}

async function readLock(bucket: Source, stored: Stored, overlay: NativeJob["overlay"]) {
  if (overlay?.removed.includes("uv.lock")) return;
  for (const { key, pack } of stored.toReversed()) {
    let start = 0;
    for (const { path, size } of pack.files) {
      if (path === "uv.lock") {
        const object = await bucket.get(key);
        if (!object) throw new Error("Missing checkout pack.");
        return new Uint8Array(await object.arrayBuffer()).slice(start, start + size);
      }
      start += size;
    }
  }
}

export async function checkoutStream(
  bucket: Source,
  job: NativeJob,
  cached = new Set<string>(),
  arch = "amd64", // Cloudflare containers. A machine names its own.
) {
  const { overlay } = job;
  if (overlay?.removed.some((path) => path.startsWith(".t3-wheels/")))
    throw new Error("Cannot remove prepared Python packages from a checkout.");
  const stored = await storedPacks(bucket, job);
  let total = 0,
    count = 0;
  for (const { pack } of stored)
    for (const file of pack.files) {
      if (file.path === ".t3-wheels" || file.path.startsWith(".t3-wheels/"))
        throw new Error("The runner reserves .t3-wheels for verified Python packages.");
      total += file.size;
      count++;
    }
  if (total > checkoutBytes || count > checkoutFiles + (overlay?.pack.files.length ?? 0))
    throw new Error("Native checkout exceeds the 128 MiB or 50,000 file budget.");
  if (nativeCommand(job.command)?.wheels) {
    const lock = await readLock(bucket, stored, overlay);
    const index = lock && (await bucket.get(indexKey(await digest(lock))));
    const ready: Prepared = index
      ? JSON.parse(new TextDecoder().decode(await index.arrayBuffer()))
      : {};
    for (const { hash, name, size } of ready[arch] ?? [])
      stored.push({
        key: "wheel/" + hash,
        pack: { hash, files: [{ path: ".t3-wheels/" + name, mode: 0o644, size }] },
      });
  }
  const packs = stored.map(({ pack }) =>
    cached.has(pack.hash) ? { ...pack, cached: true } : pack,
  );
  if (packs.some(({ hash }) => !/^[a-f0-9]{64}$/.test(hash)))
    throw new Error("Invalid pack reference.");
  const header: Header = { packs, removed: overlay?.removed ?? [] };
  const manifest = encoder.encode(JSON.stringify(header) + "\n");
  if (manifest.length > headerBytes) throw new Error("Native checkout has too many long paths.");
  const keys = stored.filter(({ pack }) => !cached.has(pack.hash)).map(({ key }) => key);
  // Wheels can approach the Worker's memory limit, so never hold a whole object.
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(manifest);
    },
    async pull(controller) {
      while (true) {
        const part = await reader?.read();
        if (part?.value) return controller.enqueue(part.value);
        const key = keys.shift();
        if (!key) return controller.close();
        const object = await bucket.get(key);
        if (!object) throw new Error("Missing checkout pack.");
        reader = (object.body as ReadableStream<Uint8Array>).getReader();
      }
    },
    cancel: (reason) => reader?.cancel(reason),
  });
}

type Wheel = { hash: string; name: string; size: number };
type Prepared = Record<string, Wheel[]>;
const maxWheels = 400;
const indexKey = (lock: string) => "python/v1/" + lock;
const pypi =
  /^https:\/\/files\.pythonhosted\.org\/packages\/[a-f0-9]{2}\/[a-f0-9]{2}\/[a-f0-9]{60}\/([\w.+!-]+\.whl)$/;

async function storeWheel(bucket: R2Bucket, url: string, { hash, name, size }: Wheel) {
  const key = "wheel/" + hash;
  if ((await bucket.head(key))?.size === size) return;
  // oxlint-disable-next-line effecttsgo/global-fetch -- Stream PyPI's body straight into R2.
  const response = await fetch(url, { redirect: "manual", signal: AbortSignal.timeout(120_000) });
  if (response.status !== 200 || Number(response.headers.get("content-length")) !== size)
    throw new Error(`PyPI did not return ${name} as uv.lock describes it.`);
  // R2 rejects the write unless the content matches.
  await bucket.put(key, response.body as unknown as Parameters<R2Bucket["put"]>[1], {
    sha256: hash,
  });
}

// Finishes `t3 prepare`. The offline runner only names hashes. This checkout's uv.lock must
// supply the URL, size and hash of each. Call it while the job's overlay still exists.
export async function prepare(
  bucket: R2Bucket,
  job: NativeJob,
  result: NativeResult,
): Promise<NativeResult> {
  if (!("output" in result) || result.output.exit_code !== 0) return result;
  const plan = JSON.parse(result.output.stdout);
  const finish = (stdout: string, stderr = "") => ({
    ...result,
    output: { stdout, stderr, exit_code: stdout ? 0 : 1, truncated: false },
  });
  if (plan.baked) return finish("This target's image already has the environment for uv.lock.");
  const lock = await readLock(bucket, await storedPacks(bucket, job), job.overlay);
  if (!lock) throw new Error("t3 prepare needs uv.lock at /workspace.");
  const urls = new Map<string, { url: string; size: number }>();
  for (const [, url, hash, size] of new TextDecoder()
    .decode(lock)
    .matchAll(/\{ url = "([^"]+)", hash = "sha256:([a-f0-9]{64})", size = (\d+)/g))
    urls.set(hash!, { url: url!, size: Number(size) });
  const prepared: Prepared = {},
    ready: string[] = [],
    failed: string[] = [];
  const downloads = new Map<string, () => Promise<void>>();
  for (const arch of ["arm64", "amd64"]) {
    const problems: string[] = [...plan[arch].missing];
    const wheels: Wheel[] = [];
    for (const hash of plan[arch].wheels) {
      const { url = "", size = 0 } = urls.get(hash) ?? {};
      const name = pypi.exec(url)?.[1];
      if (name) wheels.push({ hash, name, size });
      else problems.push((url.split(/[?#]/)[0]!.split("/").pop() || hash) + ": not on public PyPI");
    }
    const mib = Math.ceil(wheels.reduce((n, { size }) => n + size, 0) / 1024 / 1024);
    if (mib > wheelBytes / 1024 / 1024 || wheels.length > maxWheels)
      problems.push(
        `${wheels.length} wheels, ${mib} MiB: the limit is ${maxWheels} wheels and 256 MiB`,
      );
    if (problems.length) {
      failed.push(
        `linux ${arch} unsupported (only public PyPI wheels work, never source builds):\n  ${problems.join("\n  ")}`,
      );
      continue;
    }
    prepared[arch] = wheels;
    ready.push(`linux ${arch}: ${wheels.length} wheels, ${mib} MiB`);
    for (const wheel of wheels)
      downloads.set(wheel.hash, () => storeWheel(bucket, urls.get(wheel.hash)!.url, wheel));
  }
  const queue = downloads.values();
  await Promise.all(
    Array.from({ length: 6 }, async () => {
      for (const download of queue) await download();
    }),
  );
  if (ready.length) {
    await bucket.put(indexKey(await digest(lock)), JSON.stringify(prepared));
    ready.push("Later Python jobs with this uv.lock use these wheels on any target listed.");
  }
  return finish(ready.join("\n"), failed.join("\n"));
}
