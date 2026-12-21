// Minimal streaming binary codec for Workers RPC payloads that may exceed 32 MiB.
// Preserves ArrayBuffer vs Uint8Array distinctly for Nanocode's SQLite host contract.

export const RPC_DIRECT_LIMIT = 4 * 1024 * 1024;

const CHUNK_BYTES = 1024 * 1024;
const SCRATCH_BYTES = 256 * 1024;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

const TAG_NULL = 0;
const TAG_UNDEFINED = 1;
const TAG_FALSE = 2;
const TAG_TRUE = 3;
const TAG_NUMBER = 4;
const TAG_STRING = 5;
const TAG_ARRAY_BUFFER = 6;
const TAG_UINT8_ARRAY = 7;
const TAG_ARRAY = 8;
const TAG_OBJECT = 9;
const TAG_EOF = 0xff;

export function estimateBytes(value: unknown): number {
  if (value === null || value === undefined || typeof value === "boolean") return 8;
  if (typeof value === "number") return 16;
  if (typeof value === "string") return value.length * 3 + 16;
  if (value instanceof ArrayBuffer) return value.byteLength + 16;
  if (ArrayBuffer.isView(value)) return value.buffer.byteLength + 16;
  if (Array.isArray(value)) {
    let total = 16;
    for (let i = 0; i < value.length; i++) total += estimateBytes(value[i]);
    return total;
  }
  if (typeof value === "object") {
    let total = 16;
    for (const [k, v] of Object.entries(value as Record<string, unknown>))
      total += k.length * 3 + estimateBytes(v) + 16;
    return total;
  }
  return 16;
}

export function bytesToStream(bytes: Uint8Array): ReadableStream<Uint8Array> {
  let offset = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (offset >= bytes.byteLength) {
        controller.close();
        return;
      }
      const end = Math.min(offset + CHUNK_BYTES, bytes.byteLength);
      controller.enqueue(bytes.subarray(offset, end));
      offset = end;
    },
  });
}

export async function hasRpcBytes(
  value: Uint8Array | ReadableStream<Uint8Array> | null,
): Promise<boolean> {
  if (value === null) return false;
  if (!(value instanceof Uint8Array)) await value.cancel().catch(() => {});
  return true;
}

export async function readRpcBytes(
  value: Uint8Array | ReadableStream<Uint8Array> | null,
): Promise<Uint8Array | null> {
  if (value === null || value instanceof Uint8Array) return value;
  const reader = value.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value: chunk } = await reader.read();
      if (done) break;
      if (chunk?.byteLength) {
        chunks.push(chunk);
        total += chunk.byteLength;
      }
    }
  } finally {
    reader.releaseLock();
  }
  if (chunks.length === 1) return chunks[0]!;
  const out = new Uint8Array(total);
  let pos = 0;
  for (const chunk of chunks) {
    out.set(chunk, pos);
    pos += chunk.byteLength;
  }
  return out;
}

function* encodeChunks(root: unknown): Generator<Uint8Array> {
  let buf = new Uint8Array(SCRATCH_BYTES);
  let view = new DataView(buf.buffer);
  let pos = 0;

  function* flush(): Generator<Uint8Array> {
    if (!pos) return;
    yield buf.subarray(0, pos);
    buf = new Uint8Array(SCRATCH_BYTES);
    view = new DataView(buf.buffer);
    pos = 0;
  }

  function* ensure(n: number): Generator<Uint8Array> {
    if (pos + n > buf.byteLength) yield* flush();
  }

  function* writeU8(v: number): Generator<Uint8Array> {
    yield* ensure(1);
    buf[pos++] = v;
  }

  function* writeU32(v: number): Generator<Uint8Array> {
    yield* ensure(4);
    view.setUint32(pos, v, false);
    pos += 4;
  }

  function* writeF64(v: number): Generator<Uint8Array> {
    yield* ensure(8);
    view.setFloat64(pos, v, false);
    pos += 8;
  }

  function* writeBytes(bytes: Uint8Array): Generator<Uint8Array> {
    yield* writeU32(bytes.byteLength);
    if (!bytes.byteLength) return;
    if (bytes.byteLength <= 64 * 1024) {
      yield* ensure(bytes.byteLength);
      buf.set(bytes, pos);
      pos += bytes.byteLength;
      return;
    }
    yield* flush();
    for (let off = 0; off < bytes.byteLength; off += CHUNK_BYTES) {
      yield bytes.subarray(off, Math.min(off + CHUNK_BYTES, bytes.byteLength));
    }
  }

  function* writeValue(value: unknown): Generator<Uint8Array> {
    if (value === null) {
      yield* writeU8(TAG_NULL);
    } else if (value === undefined) {
      yield* writeU8(TAG_UNDEFINED);
    } else if (value === false) {
      yield* writeU8(TAG_FALSE);
    } else if (value === true) {
      yield* writeU8(TAG_TRUE);
    } else if (typeof value === "number") {
      yield* writeU8(TAG_NUMBER);
      yield* writeF64(value);
    } else if (typeof value === "string") {
      yield* writeU8(TAG_STRING);
      yield* writeBytes(encoder.encode(value));
    } else if (value instanceof ArrayBuffer) {
      yield* writeU8(TAG_ARRAY_BUFFER);
      yield* writeBytes(new Uint8Array(value));
    } else if (value instanceof Uint8Array) {
      yield* writeU8(TAG_UINT8_ARRAY);
      yield* writeBytes(value);
    } else if (Array.isArray(value)) {
      yield* writeU8(TAG_ARRAY);
      yield* writeU32(value.length);
      for (let i = 0; i < value.length; i++) yield* writeValue(value[i]);
    } else if (typeof value === "object") {
      const entries = Object.entries(value as Record<string, unknown>);
      yield* writeU8(TAG_OBJECT);
      yield* writeU32(entries.length);
      for (const [k, v] of entries) {
        yield* writeBytes(encoder.encode(k));
        yield* writeValue(v);
      }
    } else {
      throw new Error(`Unsupported RPC stream value type: ${typeof value}`);
    }
  }

  yield* writeValue(root);
  yield* writeU8(TAG_EOF);
  yield* flush();
}

export function encodeRpcStream(value: unknown): ReadableStream<Uint8Array> {
  const gen = encodeChunks(value);
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      const next = gen.next();
      if (next.done) controller.close();
      else controller.enqueue(next.value);
    },
  });
}

export async function decodeRpcStream<T>(stream: ReadableStream<Uint8Array>): Promise<T> {
  const reader = stream.getReader();
  const queue: Uint8Array[] = [];
  let head = 0;
  let avail = 0;
  const scratch = new Uint8Array(8);
  const scratchView = new DataView(scratch.buffer);

  async function pull() {
    const { done, value } = await reader.read();
    if (done) throw new Error("Unexpected end of RPC stream");
    if (value?.byteLength) {
      queue.push(value);
      avail += value.byteLength;
    }
  }

  async function readInto(out: Uint8Array, len: number) {
    let written = 0;
    while (written < len) {
      while (!avail) await pull();
      const chunk = queue[0]!;
      const take = Math.min(len - written, chunk.byteLength - head);
      out.set(chunk.subarray(head, head + take), written);
      written += take;
      head += take;
      avail -= take;
      if (head === chunk.byteLength) {
        queue.shift();
        head = 0;
      }
    }
  }

  async function readU8() {
    while (!avail) await pull();
    const chunk = queue[0]!;
    const byte = chunk[head++]!;
    avail--;
    if (head === chunk.byteLength) {
      queue.shift();
      head = 0;
    }
    return byte;
  }

  async function readU32() {
    await readInto(scratch, 4);
    return scratchView.getUint32(0, false);
  }

  async function readF64() {
    await readInto(scratch, 8);
    return scratchView.getFloat64(0, false);
  }

  async function readBytes(len: number): Promise<Uint8Array> {
    if (!len) return new Uint8Array(0);
    const out = new Uint8Array(len);
    await readInto(out, len);
    return out;
  }

  async function readValue(): Promise<unknown> {
    const tag = await readU8();
    switch (tag) {
      case TAG_NULL:
        return null;
      case TAG_UNDEFINED:
        return undefined;
      case TAG_FALSE:
        return false;
      case TAG_TRUE:
        return true;
      case TAG_NUMBER:
        return readF64();
      case TAG_STRING:
        return decoder.decode(await readBytes(await readU32()));
      case TAG_ARRAY_BUFFER:
        return (await readBytes(await readU32())).buffer;
      case TAG_UINT8_ARRAY:
        return readBytes(await readU32());
      case TAG_ARRAY: {
        const len = await readU32();
        const out = new Array(len);
        for (let i = 0; i < len; i++) out[i] = await readValue();
        return out;
      }
      case TAG_OBJECT: {
        const len = await readU32();
        const out: Record<string, unknown> = {};
        for (let i = 0; i < len; i++) {
          const key = decoder.decode(await readBytes(await readU32()));
          out[key] = await readValue();
        }
        return out;
      }
      default:
        throw new Error(`Invalid RPC stream tag: ${tag}`);
    }
  }

  let finished = false;
  try {
    const value = (await readValue()) as T;
    if ((await readU8()) !== TAG_EOF) throw new Error("Corrupt RPC stream");
    finished = true;
    return value;
  } finally {
    if (!finished) await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
