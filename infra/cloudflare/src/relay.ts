import type {
  DurableObjectState,
  Request as CfRequest,
  Response as CfResponse,
  WebSocket as PeerSocket,
} from "@cloudflare/workers-types";
import { DurableObject } from "cloudflare:workers";
import * as DateTime from "effect/DateTime";
import { Remote } from "nanocode-ts";
import { FrameMux } from "./frameMux.ts";

declare const WebSocketPair: typeof import("@cloudflare/workers-types").WebSocketPair;

// How long a thread that went quiet stays with the Hand it used.
const boundMs = 600_000;
const handReplaced = "another hand attached under this name";
const maxRelayFrameBytes = 4 * 1024 * 1024;
const maxZstdBlockBytes = 128 * 1024;
const zstdMagic = 0xfd2fb528;
const zstdSkippableMin = 0x184d2a50;
const zstdSkippableMax = 0x184d2a5f;
const defaultStreamHeader = new Uint8Array([0x28, 0xb5, 0x2f, 0xfd, 0x00, (17 - 10) << 3]);
const textEncoder = new TextEncoder();

// What a Hand measures about its machine and sends with each liveness reply.
export type Load = {
  cpu?: string;
  tools?: string[];
  notes?: string;
  cores: number;
  load1m: number;
  memoryGiB: number;
  freeGiB: number;
  diskFreeGiB: number;
};

type SocketMeta = {
  cataloged?: boolean;
  runtime?: string | null | undefined;
  started?: number; // Hands only.
  session?: string | undefined; // Brains only.
  windowDescriptor?: number;
  routes?: [number, number][];
};

function catalogField(catalog: string | undefined, field: string) {
  if (catalog === undefined) return null;
  try {
    const value = (JSON.parse(catalog) as Record<string, unknown>)[field];
    return typeof value === "string" ? value : null;
  } catch {
    return null;
  }
}

function parseFrame(frame: string) {
  try {
    return JSON.parse(frame) as {
      type?: string;
      id?: number;
      pending?: number[];
      operation?: Record<string, { context?: { session_id: string; call_id: string } }>;
    };
  } catch {
    return {};
  }
}

// A cell's reply names the nested results its updates already delivered; put them back.
export function completeReply(reply: string, ...updates: string[]) {
  const parsed = JSON.parse(reply);
  const calls = parsed.result?.Ok?.nested_calls;
  if (!Array.isArray(calls)) return reply;
  const known = new Map<string, object>();
  for (const { update } of updates.map((frame) => JSON.parse(frame))) {
    const { completed, call_id = completed?.call_id, input } = update;
    known.set(call_id, { ...known.get(call_id), ...(completed ?? { input }) });
  }
  parsed.result.Ok.nested_calls = calls.map((nested: { call_id: string; delivered?: boolean }) =>
    nested.delivered ? (known.get(nested.call_id) ?? nested) : nested,
  );
  return JSON.stringify(parsed);
}

function isToolsOnly(catalog: string | undefined) {
  if (catalog === undefined) return false;
  try {
    return Remote.toolsOnly(catalog);
  } catch {
    return false;
  }
}

function hasZstdFramePrefix(bytes: Uint8Array) {
  if (bytes.length < 4) return false;
  const magic = (bytes[0]! | (bytes[1]! << 8) | (bytes[2]! << 16) | (bytes[3]! << 24)) >>> 0;
  return magic === zstdMagic || (magic >= zstdSkippableMin && magic <= zstdSkippableMax);
}

function streamWindowDescriptor(bytes: Uint8Array) {
  if (bytes.length < 6) return undefined;
  const magic = (bytes[0]! | (bytes[1]! << 8) | (bytes[2]! << 16) | (bytes[3]! << 24)) >>> 0;
  if (magic !== zstdMagic || (bytes[4]! & 0x20) !== 0) return undefined;
  return bytes[5];
}

function primeHeaderFor(windowDescriptor: number | undefined) {
  return windowDescriptor === undefined
    ? defaultStreamHeader
    : new Uint8Array([0x28, 0xb5, 0x2f, 0xfd, 0x00, windowDescriptor & 0xff]);
}

function encodeWireFrame(frames: readonly string[]) {
  let payloadLen = 0;
  const encoded: Uint8Array[] = [];
  for (const frame of frames) {
    const bytes = textEncoder.encode(frame);
    encoded.push(bytes);
    payloadLen += 4 + bytes.length;
  }
  const payload = new Uint8Array(payloadLen);
  let pos = 0;
  for (const bytes of encoded) {
    const len = bytes.length >>> 0;
    payload[pos] = len & 0xff;
    payload[pos + 1] = (len >>> 8) & 0xff;
    payload[pos + 2] = (len >>> 16) & 0xff;
    payload[pos + 3] = (len >>> 24) & 0xff;
    pos += 4;
    payload.set(bytes, pos);
    pos += bytes.length;
  }
  const blocks = payloadLen === 0 ? 1 : Math.ceil(payloadLen / maxZstdBlockBytes);
  const out = new Uint8Array(defaultStreamHeader.length + blocks * 3 + payloadLen);
  out.set(defaultStreamHeader, 0);
  let outPos = defaultStreamHeader.length;
  if (payloadLen === 0) {
    out[outPos] = 1;
    out[outPos + 1] = 0;
    out[outPos + 2] = 0;
    return out;
  }
  let inPos = 0;
  while (inPos < payloadLen) {
    const chunkLen = Math.min(maxZstdBlockBytes, payloadLen - inPos);
    const last = inPos + chunkLen >= payloadLen ? 1 : 0;
    const blockHeader = ((chunkLen << 3) | last) >>> 0;
    out[outPos] = blockHeader & 0xff;
    out[outPos + 1] = (blockHeader >>> 8) & 0xff;
    out[outPos + 2] = (blockHeader >>> 16) & 0xff;
    outPos += 3;
    out.set(payload.subarray(inPos, inPos + chunkLen), outPos);
    outPos += chunkLen;
    inPos += chunkLen;
  }
  return out;
}

export class HandRelay extends DurableObject<unknown> {
  private readonly decoders = new WeakMap<PeerSocket, Remote.WireDecoder>();
  private readonly probes = new Map<PeerSocket, Set<() => void>>();
  private readonly missedProbes = new WeakMap<PeerSocket, number>();
  private readonly fileReads = new Map<
    string,
    (res: { readonly base64?: string; readonly error?: string }) => void
  >();
  private readonly gateRuns = new Map<
    string,
    (res: { readonly ok: boolean; readonly exitCode: number; readonly output: string }) => void
  >();
  private readonly mux: FrameMux<PeerSocket>;
  private lastAliveAt = 0;
  private lastLoad: Load | null = null;
  private nextFileReadId = 0;

  constructor(ctx: DurableObjectState, env: unknown) {
    super(ctx, env);
    ctx.storage.sql.exec(
      `CREATE TABLE IF NOT EXISTS frames (seq INTEGER PRIMARY KEY, at INTEGER, runtime TEXT, id INTEGER, type TEXT, session TEXT, call TEXT, frame TEXT);
       CREATE TABLE IF NOT EXISTS bound (session TEXT PRIMARY KEY, runtime TEXT, at INTEGER);
       CREATE INDEX IF NOT EXISTS frames_id ON frames (runtime, id);
       CREATE INDEX IF NOT EXISTS frames_call ON frames (session, call) WHERE call IS NOT NULL`,
    );
    this.mux = new FrameMux<PeerSocket>(ctx.storage.kv.get<number>("nextWireId") ?? 0);
    for (const brain of ctx.getWebSockets("brain")) {
      const meta = this.attachment(brain);
      if (meta?.routes?.length) this.mux.restore(brain, meta.routes);
    }
  }

  private nowMs() {
    return DateTime.toEpochMillis(DateTime.nowUnsafe());
  }

  private attachment(socket: PeerSocket): SocketMeta | null {
    try {
      return (socket.deserializeAttachment() as SocketMeta | null) ?? null;
    } catch {
      return null;
    }
  }

  private saveAttachment(socket: PeerSocket, next: SocketMeta) {
    try {
      socket.serializeAttachment(next);
    } catch {}
  }

  private isCataloged(socket: PeerSocket) {
    return this.attachment(socket)?.cataloged === true;
  }

  private sendEncoded(socket: PeerSocket, frames: readonly string[]) {
    try {
      socket.send(encodeWireFrame(frames));
      return true;
    } catch {
      return false;
    }
  }

  private catalogOf(hand: PeerSocket | undefined) {
    return hand && this.ctx.storage.kv.get<string>(this.catalogKey(this.attachment(hand)?.runtime));
  }

  private catalogKey(runtime: string | null | undefined) {
    return runtime ? "catalog:" + runtime : "catalog";
  }

  private offer(brain: PeerSocket, hand: PeerSocket | undefined) {
    const catalog = this.catalogOf(hand);
    if (!hand || !catalog || !this.sendEncoded(brain, [catalog])) return;
    const meta = { ...this.attachment(brain), runtime: this.attachment(hand)?.runtime };
    this.saveAttachment(brain, { ...meta, cataloged: true });
    this.bind(meta);
  }

  // Newest first. An older one is only finishing what its threads started.
  private hands() {
    const started = (socket: PeerSocket) => this.attachment(socket)?.started ?? 0;
    return this.ctx
      .getWebSockets("hand")
      .filter((socket) => socket.readyState === 1)
      .toSorted((a, b) => started(b) - started(a));
  }

  private hand(runtime?: string | null) {
    return this.hands().find(
      (socket) =>
        this.isCataloged(socket) && (!runtime || this.attachment(socket)?.runtime === runtime),
    );
  }

  // A thread's commands and background cells live in one Hand, so its next slice returns there.
  private handFor(session: string | null | undefined) {
    const [bound] = this.ctx.storage.sql
      .exec<{ runtime: string }>(
        "SELECT runtime FROM bound WHERE session = ? AND at > ?",
        session ?? "",
        this.nowMs() - boundMs,
      )
      .toArray();
    return (bound && this.hand(bound.runtime)) ?? this.hand();
  }

  private bind({ session, runtime }: SocketMeta) {
    if (!session || !runtime) return;
    const now = this.nowMs();
    const { sql } = this.ctx.storage;
    sql.exec("DELETE FROM bound WHERE at < ?", now - boundMs);
    sql.exec("INSERT OR REPLACE INTO bound VALUES (?, ?, ?)", session, runtime, now);
  }

  private bound(runtime: string | null | undefined) {
    return this.openBrains().filter(
      (brain) => this.isCataloged(brain) && this.attachment(brain)?.runtime === runtime,
    );
  }

  // Close every older Hand no thread has used for a while. Returns how many it closed.
  async retire(idleMs = boundMs) {
    const old = this.hands().slice(1);
    const idle = old.filter((hand) => {
      const runtime = this.attachment(hand)?.runtime;
      const [used] = this.ctx.storage.sql
        .exec(
          "SELECT 1 FROM bound WHERE runtime = ? AND at > ?",
          runtime ?? "",
          this.nowMs() - idleMs,
        )
        .toArray();
      return !used && !this.bound(runtime).length;
    });
    for (const hand of idle) this.closeHand(hand, handReplaced);
    if (idle.length < old.length) await this.ctx.storage.setAlarm(this.nowMs() + 60_000);
    return idle.length;
  }

  override async alarm() {
    await this.retire();
  }

  // Keep calls, updates and replies for an hour, so the next runner can collect their results.
  private record(runtime: string, frame: string): number | undefined {
    const { sql } = this.ctx.storage;
    const { type, id, operation } = parseFrame(frame);
    const context = Object.values(operation ?? {})[0]?.context;
    if (!context && type !== "update" && type !== "reply") return undefined;
    const now = this.nowMs();
    const insert = (kept: string | null) =>
      sql.exec(
        "INSERT INTO frames (at, runtime, id, type, session, call, frame) VALUES (?, ?, ?, ?, ?, ?, ?)",
        now,
        runtime,
        id,
        type,
        context?.session_id ?? null,
        context?.call_id ?? null,
        kept,
      );
    try {
      insert(context ? null : frame);
      if (type === "reply") return id;
    } catch {
      insert(null); // Too large to store: its outcome will be unknown.
    }
    if (context)
      sql.exec(
        "DELETE FROM frames WHERE at < ? AND seq IN (SELECT seq FROM frames ORDER BY seq LIMIT 200)",
        now - 3_600_000,
      );
    return undefined;
  }

  // Undefined while the call runs. Null when its result was too large to keep.
  private reply(runtime: string, id: number) {
    const frames = this.ctx.storage.sql
      .exec<{ type: string; frame: string | null }>(
        "SELECT type, frame FROM frames WHERE runtime = ? AND id = ? AND type != 'request' ORDER BY type, seq",
        runtime,
        id,
      )
      .toArray();
    if (frames[0]?.type !== "reply") return undefined;
    const kept = frames.flatMap(({ frame }) => frame ?? []);
    return kept.length < frames.length ? null : completeReply(kept[0]!, ...kept.slice(1));
  }

  // Ask a reconnected Hand for every reply it still owes. It forgets calls left off this list.
  private resume(hand: PeerSocket, runtime: string, waiting: readonly number[] = []) {
    const running = this.ctx.storage.sql
      .exec<{ id: number }>(
        "SELECT id FROM frames WHERE runtime = ? GROUP BY id HAVING max(type = 'request') AND NOT max(type = 'reply')",
        runtime,
      )
      .toArray()
      .map(({ id }) => id);
    const pending = [...new Set([...running, ...waiting])];
    if (pending.length) this.sendEncoded(hand, [JSON.stringify({ type: "resume", pending })]);
  }

  // The reply to a call an earlier runner sent, waiting while it still runs. Null: outcome unknown.
  async recover(session: string, call: string, waitMs = 300_000, graceMs = 30_000) {
    const [sent] = this.ctx.storage.sql
      .exec<{ runtime: string; id: number }>(
        "SELECT runtime, id FROM frames WHERE session = ? AND call = ? ORDER BY seq DESC LIMIT 1",
        session,
        call,
      )
      .toArray();
    if (!sent) return null;
    let seen = this.nowMs();
    for (const end = seen + waitMs; ;) {
      const reply = this.reply(sent.runtime, sent.id);
      if (reply !== undefined) return reply;
      const now = this.nowMs();
      if (this.hand(sent.runtime)) seen = now;
      else if (this.hand()) return null;
      if (now > end || now - seen > graceMs) return null;
      // oxlint-disable-next-line effecttsgo/global-timers -- Wait for the Hand's reply.
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
  }

  private openBrains() {
    return this.ctx.getWebSockets("brain").filter((socket) => socket.readyState === 1);
  }

  // A Hand that has just dropped, as on every deploy, is usually back within seconds.
  private async returning() {
    while (!this.hand() && this.nowMs() - this.markSilent() < 5000)
      // oxlint-disable-next-line effecttsgo/global-timers -- Wait for the Hand to reconnect.
      await new Promise((resolve) => setTimeout(resolve, 100));
  }

  async status() {
    await this.returning();
    const hand = this.hand();
    const catalog = this.catalogOf(hand);
    const name = catalogField(catalog, "name");
    const runtimeId = catalogField(catalog, "runtime_id");
    const brains = this.openBrains().length;
    return {
      brains,
      connected: hand !== undefined,
      hands: hand ? [name] : [],
      name,
      runtime_id: runtimeId,
      tools_only: isToolsOnly(catalog) ? [name] : [],
    };
  }

  async catalog(session?: string) {
    await this.returning();
    const hand = this.handFor(session);
    if (hand) this.bind({ session, runtime: this.attachment(hand)?.runtime });
    return this.catalogOf(hand) ?? null;
  }

  // Non-blocking liveness + busy check after initial verification; stale hands refresh in the background.
  async peek(maxAgeMs = 30_000, timeoutMs = 4000): Promise<{ alive: boolean; busy: boolean }> {
    const [hand] = this.hands();
    if (!hand) return { alive: false, busy: false };
    const busy = this.openBrains().length > 0;
    const probeable = await this.ctx.storage.get<boolean>("probeable");
    if (!probeable) return { alive: true, busy };
    if (this.lastAliveAt === 0) {
      const alive = await this.probe(timeoutMs, 0);
      return { alive, busy: alive && this.openBrains().length > 0 };
    }
    if (maxAgeMs <= 0 || this.nowMs() - this.lastAliveAt >= maxAgeMs) {
      this.ctx.waitUntil(this.probe(timeoutMs, 0).catch(() => false));
    }
    return { alive: true, busy };
  }

  async probe(timeoutMs = 4000, maxAgeMs = 30_000): Promise<boolean> {
    const [hand] = this.hands();
    if (!hand) return false;
    if (maxAgeMs > 0 && this.nowMs() - this.lastAliveAt < maxAgeMs) return true;
    if (!(await this.ctx.storage.get<boolean>("probeable"))) return true;
    const alive = await new Promise<boolean>((resolve) => {
      let settled = false;
      const finish = (ok: boolean) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        const set = this.probes.get(hand);
        set?.delete(onPong);
        if (set?.size === 0) this.probes.delete(hand);
        resolve(ok);
      };
      const onPong = () => finish(true);
      // oxlint-disable-next-line effecttsgo/global-timers -- Bound dead-hand WebSocket liveness probe.
      const timer = setTimeout(() => finish(false), timeoutMs);
      let set = this.probes.get(hand);
      if (!set) {
        set = new Set();
        this.probes.set(hand, set);
      }
      set.add(onPong);
      try {
        hand.send("ping");
      } catch {
        finish(false);
      }
    });
    if (alive) {
      this.lastAliveAt = this.nowMs();
      this.missedProbes.delete(hand);
      return true;
    }
    // A replacement may have attached while this probe waited. Close only the old socket.
    if (this.hands().some((other) => other !== hand)) {
      this.closeHand(hand, "replaced by a newer connection");
      return this.probe(timeoutMs, 0);
    }
    // Evict immediately if the hand has never proven alive; once active, require 2 consecutive misses
    // so a transient CPU spike on a build host does not tear down running brains.
    const misses = (this.missedProbes.get(hand) ?? 0) + 1;
    this.missedProbes.set(hand, misses);
    if (this.lastAliveAt === 0 || misses >= 2) {
      await this.disconnectHand("hand did not answer liveness probe");
      return false;
    }
    return true;
  }

  // Null when the Hand is offline or too old to measure its load.
  async load(): Promise<Load | null> {
    return (await this.probe(4000, 5000)) ? this.lastLoad : null;
  }

  // When the Hand last left, or null while it's attached.
  async silentSince(): Promise<number | null> {
    return (await this.probe(4000, 60_000)) ? null : this.markSilent();
  }

  private markSilent() {
    const { kv } = this.ctx.storage;
    const since = kv.get<number>("silentSince") ?? this.nowMs();
    kv.put("silentSince", since);
    return since;
  }

  async runGate(
    command: string,
    timeoutMs = 15_000,
    maxChars = 4000,
  ): Promise<{ readonly ok: boolean; readonly exitCode: number; readonly output: string }> {
    const hand = this.hand();
    if (!hand) return { ok: false, exitCode: 1, output: "Hand is offline." };
    const id = String(++this.nextFileReadId);
    return new Promise((resolve) => {
      let settled = false;
      const finish = (res: {
        readonly ok: boolean;
        readonly exitCode: number;
        readonly output: string;
      }) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.gateRuns.delete(id);
        resolve(res);
      };
      // oxlint-disable-next-line effecttsgo/global-timers -- Bound hand gate execution RPC.
      const timer = setTimeout(
        () => finish({ ok: false, exitCode: 124, output: "Hand gate timed out." }),
        timeoutMs + 2000,
      );
      this.gateRuns.set(id, finish);
      try {
        hand.send(
          `gate_run:${JSON.stringify({ id, command, timeout_ms: timeoutMs, max_chars: maxChars })}`,
        );
      } catch {
        finish({ ok: false, exitCode: 1, output: "Failed to send gate command to hand." });
      }
    });
  }

  async readBytes(
    path: string,
    timeoutMs = 15_000,
  ): Promise<{ readonly base64?: string; readonly error?: string }> {
    const hand = this.hand();
    if (!hand) return { error: "Hand is offline." };
    const id = String(++this.nextFileReadId);
    return new Promise((resolve) => {
      let settled = false;
      const finish = (res: { readonly base64?: string; readonly error?: string }) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.fileReads.delete(id);
        resolve(res);
      };
      // oxlint-disable-next-line effecttsgo/global-timers -- Bound hand binary file read RPC.
      const timer = setTimeout(
        () => finish({ error: "Timed out reading file from hand." }),
        timeoutMs,
      );
      this.fileReads.set(id, finish);
      try {
        hand.send(`read_bytes:${JSON.stringify({ id, path })}`);
      } catch {
        finish({ error: "Failed to send read request to hand." });
      }
    });
  }

  async disconnectHand(reason?: string) {
    const text = (reason ?? "the hand was disconnected").slice(0, 120);
    let closed = false;
    for (const socket of this.ctx.getWebSockets("hand")) {
      if (socket.readyState === 1) closed = true;
      this.closeHand(socket, text);
      this.forgetHand(socket, text);
    }
    return closed;
  }

  private closeHand(socket: PeerSocket, reason: string) {
    this.decoders.delete(socket);
    try {
      socket.close(1000, reason);
    } catch {}
  }

  // Its threads dial again, and learn whether their Hand is back or was replaced.
  private release(runtime: string | null | undefined, reason: string) {
    for (const brain of this.bound(runtime)) {
      this.decoders.delete(brain);
      this.mux.removeBrain(brain);
      try {
        brain.close(Remote.handLeft, reason);
      } catch {}
    }
  }

  private forgetHand(hand: PeerSocket, reason: string) {
    const runtime = this.attachment(hand)?.runtime;
    this.ctx.storage.kv.delete(this.catalogKey(runtime));
    this.release(runtime, reason);
    if (this.hand()) return;
    this.markSilent();
    this.lastAliveAt = 0;
    this.lastLoad = null;
    for (const finish of Array.from(this.fileReads.values()))
      finish({ error: "Hand disconnected." });
    for (const finish of Array.from(this.gateRuns.values()))
      finish({ ok: false, exitCode: 1, output: "Hand disconnected." });
  }

  override fetch(request: CfRequest): Promise<CfResponse> {
    return this.handleFetch(request) as unknown as Promise<CfResponse>;
  }

  private async handleFetch(request: CfRequest) {
    const query = new URL(request.url).searchParams;
    const side = query.get("role") === "brain" ? "brain" : "hand";
    if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") {
      const { hands, tools_only } = await this.status();
      return Response.json({ hands, tools_only }, { headers: { "cache-control": "no-store" } });
    }
    if (
      Remote.negotiateWireRequest(request as unknown as globalThis.Request) !== Remote.wireProtocol
    ) {
      return Response.json({ error: "hand requires nanocode-wire: zstd-stream" }, { status: 426 });
    }
    if (side === "hand") {
      await this.ctx.storage.put("probeable", query.get("probe") === "1");
      this.lastAliveAt = 0;
    }
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.acceptWebSocket(server, [side]);
    this.decoders.set(server, new Remote.WireDecoder(maxRelayFrameBytes));
    if (side === "hand") {
      this.saveAttachment(server, { started: Number(query.get("started")) || this.nowMs() });
      this.sendEncoded(server, [Remote.handAccepted]);
    } else if (!query.has("wait") && !this.hand()) {
      server.close(Remote.handLeft, "no hand is attached");
    } else {
      const session = query.get("session") ?? "";
      this.saveAttachment(server, { session });
      this.offer(server, this.handFor(session));
    }
    const upgrade = {
      status: 101,
      webSocket: client,
      headers: Remote.wireAccepted(request as unknown as globalThis.Request),
    };
    return new Response(null, upgrade as ResponseInit);
  }

  override async webSocketMessage(ws: PeerSocket, message: string | ArrayBuffer): Promise<void> {
    const side = this.ctx.getTags(ws)[0];
    if (side === "hand" && typeof message === "string" && message.startsWith("pong")) {
      this.lastAliveAt = this.nowMs();
      try {
        this.lastLoad = JSON.parse(message.slice("pong".length)) as Load;
      } catch {
        // An older Hand, or one too slow to measure in time.
      }
      this.missedProbes.delete(ws);
      const waiters = this.probes.get(ws);
      if (waiters) {
        this.probes.delete(ws);
        for (const done of waiters) done();
      }
      return;
    }
    if (side === "hand" && typeof message === "string" && message.startsWith("gate_res:")) {
      this.lastAliveAt = this.nowMs();
      this.missedProbes.delete(ws);
      try {
        const res = JSON.parse(message.slice("gate_res:".length)) as {
          id?: unknown;
          exitCode?: unknown;
          output?: unknown;
        };
        if (typeof res.id === "string") {
          const finish = this.gateRuns.get(res.id);
          if (finish) {
            const exitCode = typeof res.exitCode === "number" ? res.exitCode : 1;
            const output = typeof res.output === "string" ? res.output : "";
            finish({ ok: exitCode === 0, exitCode, output });
          }
        }
      } catch {}
      return;
    }
    if (side === "hand" && typeof message === "string" && message.startsWith("read_bytes_res:")) {
      this.lastAliveAt = this.nowMs();
      this.missedProbes.delete(ws);
      try {
        const res = JSON.parse(message.slice("read_bytes_res:".length)) as {
          id?: unknown;
          base64?: unknown;
          error?: unknown;
        };
        if (typeof res.id === "string") {
          const finish = this.fileReads.get(res.id);
          if (finish) {
            finish(
              typeof res.base64 === "string"
                ? { base64: res.base64 }
                : { error: typeof res.error === "string" ? res.error : "Read failed." },
            );
          }
        }
      } catch {}
      return;
    }
    if (typeof message === "string") {
      try {
        ws.close(1003, "hand wire requires zstd-stream binary frames");
      } catch {}
      return;
    }
    const bytes = Remote.toBytes(message);
    const meta = this.attachment(ws);
    const wd = streamWindowDescriptor(bytes);
    let decoder = this.decoders.get(ws);
    let woke = false;
    if (!decoder) {
      decoder = new Remote.WireDecoder(maxRelayFrameBytes);
      woke =
        (meta?.windowDescriptor !== undefined || meta?.cataloged === true) &&
        !hasZstdFramePrefix(bytes);
    }
    let decoded: string[];
    try {
      if (woke) {
        const header = primeHeaderFor(meta?.windowDescriptor);
        const primed = new Uint8Array(header.length + bytes.length);
        primed.set(header, 0);
        primed.set(bytes, header.length);
        decoded = decoder.decode(primed);
      } else {
        decoded = decoder.decode(bytes);
      }
    } catch (error) {
      this.decoders.delete(ws);
      try {
        ws.close(
          woke ? 1012 : 1003,
          woke
            ? "hand wire stream reset after hibernation"
            : (error instanceof Error ? error.message : String(error)).slice(0, 120),
        );
      } catch {}
      return;
    }
    this.decoders.set(ws, decoder);
    if (wd !== undefined && meta?.windowDescriptor !== wd) {
      this.saveAttachment(ws, { ...meta, windowDescriptor: wd });
    }
    if (!decoded.length) return;

    if (side === "hand") {
      let start = 0;
      if (!this.isCataloged(ws)) {
        const catalog = decoded[0]!;
        const runtime = catalogField(catalog, "runtime_id");
        for (const other of this.hands())
          if (other !== ws && this.attachment(other)?.runtime === runtime)
            this.closeHand(other, "the hand reconnected");
        this.saveAttachment(ws, { ...this.attachment(ws), cataloged: true, runtime });
        this.ctx.storage.kv.put(this.catalogKey(runtime), catalog);
        this.ctx.storage.kv.delete("silentSince");
        this.release(runtime, "the hand reconnected");
        if (runtime) this.resume(ws, runtime);
        for (const brain of this.openBrains())
          if (!this.isCataloged(brain)) this.offer(brain, this.hand());
        await this.retire();
        start = 1;
      }
      if (start < decoded.length) {
        this.lastAliveAt = this.nowMs();
        this.missedProbes.delete(ws);
        const perBrain = new Map<PeerSocket, string[]>();
        const broadcast: string[] = [];
        for (let i = start; i < decoded.length; i++) {
          const routed = this.mux.fromHand(decoded[i]!);
          if (!routed) continue;
          if (routed.target === "broadcast") {
            broadcast.push(routed.frame);
          } else {
            let list = perBrain.get(routed.target);
            if (!list) {
              list = [];
              perBrain.set(routed.target, list);
            }
            list.push(routed.frame);
          }
        }
        for (const [brain, frames] of perBrain) {
          if (brain.readyState === 1 && this.isCataloged(brain)) {
            this.sendEncoded(brain, frames);
          }
        }
        if (broadcast.length) {
          for (const brain of this.openBrains()) {
            if (this.isCataloged(brain)) this.sendEncoded(brain, broadcast);
          }
        }
        // After sending: storage writes hold back later messages.
        const runtime = this.attachment(ws)?.runtime;
        const ids = decoded
          .slice(start)
          .flatMap((frame) => (runtime && this.record(runtime, frame)) || []);
        if (ids.length) this.sendEncoded(ws, [JSON.stringify({ type: "ack", ids })]);
      }
      return;
    }

    if (!this.isCataloged(ws)) return;
    const hand = this.hand(meta?.runtime);
    if (!hand) return;
    const before = this.mux.currentNextId;
    const runtime = this.attachment(hand)?.runtime;
    const outbound: string[] = [];
    for (const frame of decoded) {
      const mapped = this.mux.fromBrain(ws, frame);
      const { type, pending } = parseFrame(frame);
      if (type === "resume" && pending && runtime) {
        const replies = pending.map((id) => this.reply(runtime, id));
        this.sendEncoded(
          ws,
          replies.filter((reply) => typeof reply === "string"),
        );
        this.resume(
          hand,
          runtime,
          pending.filter((_, i) => typeof replies[i] !== "string"),
        );
      } else if (mapped !== null) outbound.push(mapped);
    }
    if (this.mux.currentNextId !== before) {
      this.ctx.storage.kv.put("nextWireId", this.mux.currentNextId);
    }
    this.saveAttachment(ws, { ...this.attachment(ws), routes: this.mux.snapshot(ws) });
    if (outbound.length) this.sendEncoded(hand, outbound);
    if (runtime) for (const frame of outbound) this.record(runtime, frame);
  }

  override async webSocketClose(socket: PeerSocket, code: number, reason: string) {
    await this.gone(socket);
    try {
      socket.close(code, reason);
    } catch {}
  }

  override async webSocketError(socket: PeerSocket) {
    await this.gone(socket);
  }

  private async gone(socket: PeerSocket) {
    this.decoders.delete(socket);
    const side = this.ctx.getTags(socket)[0];
    if (side === "brain") {
      this.mux.removeBrain(socket);
      this.bind(this.attachment(socket) ?? {});
      return;
    }
    if (side !== "hand" || !this.isCataloged(socket)) return;
    if (
      this.hands().some(
        (other) => this.attachment(other)?.runtime === this.attachment(socket)?.runtime,
      )
    )
      return;
    this.forgetHand(socket, "the hand disconnected");
  }
}
