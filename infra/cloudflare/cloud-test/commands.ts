// Shared by the virtual shell, Hand and Container. Only the isolated runner interprets
// project configuration. No project string is interpolated into a shell command.
type NativeCommand = { image: string; argv: string[]; wheels?: boolean };
export function nativeCommand(command: string): NativeCommand | undefined {
  if (command === "cargo test")
    return { image: "rust:1-slim", argv: ["cargo", "test", "--offline"] };
  if (command === "node --test") return { image: "node:24-slim", argv: ["node", "--test"] };
  const python = { image: "t3-python:3.13-v4", argv: ["/opt/python/t3-python"] };
  if (command === "t3 prepare") return { ...python, argv: [...python.argv, "--prepare"] };
  const task = /^t3 run ([A-Za-z][\w-]{0,63})$/.exec(command)?.[1];
  if (task || command === "python -m pytest")
    return { ...python, argv: [...python.argv, ...(task ? [task] : [])], wheels: true };
}

export const checkoutBytes = 128 * 1024 * 1024;
export const wheelBytes = 256 * 1024 * 1024;
export const headerBytes = 12 * 1024 * 1024;
export const downloadBytes = headerBytes + 1 + checkoutBytes + wheelBytes;
export const checkoutFiles = 50_000;
export function validTimeout(value: number) {
  return Number.isInteger(value) && value >= 30 && value <= 900;
}
export type Pack = {
  hash: string;
  files: { path: string; size: number; mode: number }[];
  cached?: boolean;
};
export type Header = { packs: Pack[]; removed: string[] };

// The manifest precedes raw concatenated packs on both transports. Verify the entire
// checkout before materializing it. Only the trusted host ever handles the download.
export async function unpack(bytes: Uint8Array, cache?: Map<string, Uint8Array>) {
  const end = bytes.indexOf(10);
  if (end < 1 || end > headerBytes || bytes.length > downloadBytes)
    throw new Error("Invalid checkout size.");
  const { packs, removed }: Header = JSON.parse(new TextDecoder().decode(bytes.subarray(0, end)));
  const hidden = new Set(removed);
  const files = new Map<string, { path: string; mode: number; bytes: Uint8Array }>();
  const next = new Map<string, Uint8Array>();
  let offset = end + 1,
    total = 0;
  for (const { files: entries, hash, cached } of packs) {
    const size = entries.reduce((n, e) => n + e.size, 0);
    total += size;
    if (!Number.isSafeInteger(size) || size < 0 || total > checkoutBytes + wheelBytes)
      throw new Error("Checkout exceeds its size limit.");
    const data = cached ? cache?.get(hash) : bytes.subarray(offset, offset + size);
    if (!cached) offset += size;
    if (!data || data.length !== size) throw new Error("Missing checkout pack.");
    if (!cached) {
      const digest = new Uint8Array(
        await crypto.subtle.digest("SHA-256", data as Uint8Array<ArrayBuffer>),
      );
      if (Array.from(digest, (n) => n.toString(16).padStart(2, "0")).join("") !== hash)
        throw new Error("Checkout pack hash mismatch.");
    }
    if (cache) next.set(hash, cached ? data : new Uint8Array(data));
    let start = 0;
    for (const { path, size, mode } of entries) {
      if (
        !Number.isSafeInteger(size) ||
        size < 0 ||
        path.length > 4096 ||
        /[\\\0]/.test(path) ||
        path
          .split("/")
          .some(
            (p) => !p || p === "." || p === ".." || /^\.env|^(\.git|node_modules|target)$/i.test(p),
          )
      )
        throw new Error("Invalid checkout entry.");
      const content = data.subarray(start, start + size);
      start += size;
      if (!hidden.has(path)) files.set(path, { path, mode, bytes: content });
      if (files.size > checkoutFiles) throw new Error("Too many files.");
    }
  }
  if (offset !== bytes.length) throw new Error("Trailing checkout data.");
  return { files: files.values(), cache: next };
}
