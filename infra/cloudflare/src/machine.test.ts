import type { DurableObjectNamespace } from "@cloudflare/workers-types";
import { Remote } from "nanocode-ts";
import { describe, expect, it } from "vite-plus/test";
import { connectHands } from "./machine.ts";
import type { HandRelay } from "./relay.ts";

class MockWebSocket extends EventTarget {
  readyState = 1;
  readonly sent: Uint8Array[] = [];
  private onReady: (() => void) | undefined;
  private fired = false;
  constructor(onReady?: () => void) {
    super();
    this.onReady = onReady;
  }
  accept() {}
  override addEventListener(...args: Parameters<EventTarget["addEventListener"]>) {
    super.addEventListener(...args);
    if (args[0] === "message" && !this.fired && this.onReady) {
      this.fired = true;
      queueMicrotask(this.onReady);
    }
  }
  send(data: Uint8Array | ArrayBuffer | string) {
    if (this.readyState !== 1) throw new Error("socket closed");
    this.sent.push(
      typeof data === "string"
        ? new TextEncoder().encode(data)
        : data instanceof Uint8Array
          ? data
          : new Uint8Array(data),
    );
  }
  close() {
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.dispatchEvent(new Event("close"));
  }
  emitBinary(bytes: Uint8Array) {
    this.dispatchEvent(Object.assign(new Event("message"), { data: bytes }));
  }
}

describe("connectHands mid-turn reconnect", () => {
  it("parks on mid-turn socket drop, rebinds when relay returns, and flushes queued sends", async () => {
    const catalog = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-1",
      definitions: [],
    });
    const encoder1 = new Remote.WireEncoder();
    const encoder2 = new Remote.WireEncoder();
    let sock1!: MockWebSocket;
    let sock2!: MockWebSocket;
    let dialCount = 0;

    const relays = {
      getByName: () => ({
        async fetch() {
          dialCount++;
          if (dialCount === 1) {
            sock1 = new MockWebSocket(() => sock1.emitBinary(encoder1.encodeOne(catalog)));
            return { webSocket: sock1 };
          }
          if (dialCount === 2) {
            // Simulate Hand not yet reattached on first retry.
            const rejected = new MockWebSocket(() => rejected.close());
            return { webSocket: rejected };
          }
          sock2 = new MockWebSocket(() => sock2.emitBinary(encoder2.encodeOne(catalog)));
          return { webSocket: sock2 };
        },
        async probe() {
          return true;
        },
      }),
    } as unknown as DurableObjectNamespace<HandRelay>;

    const attached = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1, 1, 1] });
    expect(attached.attached).toEqual([{ connection: "lab-1", hand: "lab-1" }]);

    // Drop initial Brain WebSocket mid-turn (like a HandRelay DO restart on deploy).
    sock1.close();

    // A new outbound send while parked must queue instead of failing.
    const sendFrame = JSON.stringify({ type: "call", id: "c1" });
    await expect(
      attached.remote.execute(
        { op: "remote_send", connection: "lab-1", frames: [sendFrame], refused: [] } as never,
        1,
      ),
    ).resolves.toBeNull();

    // Waiting on remote_poll receives the rebound catalog frame and subsequent replies.
    const polled = (await attached.remote.execute(
      { op: "remote_poll", connection: "lab-1" } as never,
      2,
    )) as { frames?: string[] };
    expect(polled.frames).toEqual([catalog]);
    expect(dialCount).toBe(3);

    // Verify the queued frame was flushed onto sock2 after rebind.
    const decoder = new Remote.WireDecoder(4 * 1024 * 1024);
    const decoded = sock2.sent.flatMap((bytes) => decoder.decode(bytes));
    expect(decoded).toEqual([sendFrame]);

    // Verify replies over sock2 flow to remote_poll.
    const replyFrame = JSON.stringify({ type: "result", id: "c1", ok: true });
    sock2.emitBinary(encoder2.encodeOne(replyFrame));
    const reply = (await attached.remote.execute(
      { op: "remote_poll", connection: "lab-1" } as never,
      3,
    )) as { frames?: string[] };
    expect(reply.frames).toEqual([replyFrame]);

    await attached.remote.dispose();
  });

  it("fails cleanly if the hand never returns after retries expire", async () => {
    const catalog = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-1",
      definitions: [],
    });
    const encoder = new Remote.WireEncoder();
    let sock!: MockWebSocket;
    let dialCount = 0;

    const relays = {
      getByName: () => ({
        async fetch() {
          dialCount++;
          if (dialCount === 1) {
            sock = new MockWebSocket(() => sock.emitBinary(encoder.encodeOne(catalog)));
            return { webSocket: sock };
          }
          const rejected = new MockWebSocket(() => rejected.close());
          return { webSocket: rejected };
        },
        async probe() {
          return false;
        },
      }),
    } as unknown as DurableObjectNamespace<HandRelay>;

    const attached = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [0, 0] });
    sock.close();

    const polled = (await attached.remote.execute(
      { op: "remote_poll", connection: "lab-1" } as never,
      1,
    )) as { closed?: string };
    expect(polled.closed).toBe("runner disconnected");
    expect(dialCount).toBe(3);
    await attached.remote.dispose();
  });

  it("does not evict an active brain when a parallel turn attaches without calling that hand", async () => {
    const catalog = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-1",
      definitions: [],
    });
    let activeBrain: MockWebSocket | undefined;
    let activeEncoder!: Remote.WireEncoder;
    let evicted = 0;
    let dialCount = 0;

    const relays = {
      getByName: () => ({
        async catalog() {
          return catalog;
        },
        async fetch() {
          dialCount++;
          if (activeBrain && activeBrain.readyState === 1) {
            evicted++;
            activeBrain.close();
          }
          const enc = new Remote.WireEncoder();
          const sock = new MockWebSocket(() => sock.emitBinary(enc.encodeOne(catalog)));
          activeBrain = sock;
          activeEncoder = enc;
          return { webSocket: sock };
        },
        async status() {
          return { brains: activeBrain && activeBrain.readyState === 1 ? 1 : 0, hands: ["lab-1"] };
        },
        async probe() {
          return true;
        },
      }),
    } as unknown as DurableObjectNamespace<HandRelay>;

    // Worker A attaches and runs a command on lab-1.
    const workerA = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1] });
    expect(workerA.attached).toEqual([{ connection: "lab-1", hand: "lab-1" }]);
    const catA = (await workerA.remote.execute(
      { op: "remote_catalog", connection: "lab-1" } as never,
      1,
    )) as { frame?: string };
    expect(catA.frame).toBe(catalog);

    const sendFrame = JSON.stringify({ type: "call", id: "c-a1" });
    await workerA.remote.execute(
      { op: "remote_send", connection: "lab-1", frames: [sendFrame], refused: [] } as never,
      2,
    );
    expect(dialCount).toBe(1);

    // Worker B starts concurrently (reads catalog & polls, never sends to lab-1).
    const workerB = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1] });
    const catB = (await workerB.remote.execute(
      { op: "remote_catalog", connection: "lab-1" } as never,
      1,
    )) as { frame?: string };
    expect(catB.frame).toBe(catalog);
    const pollB = workerB.remote.execute({ op: "remote_poll", connection: "lab-1" } as never, 2);

    // Worker B must NOT have dialed lab-1 or evicted Worker A's active brain socket.
    expect(dialCount).toBe(1);
    expect(evicted).toBe(0);

    // Worker A receives its reply cleanly without reconnect.
    const replyFrame = JSON.stringify({ type: "result", id: "c-a1", ok: true });
    activeBrain!.emitBinary(activeEncoder.encodeOne(replyFrame));
    const replyA = (await workerA.remote.execute(
      { op: "remote_poll", connection: "lab-1" } as never,
      3,
    )) as { frames?: string[] };
    expect(replyA.frames).toEqual([replyFrame]);

    await workerB.remote.dispose();
    await expect(pollB).resolves.toEqual({ closed: "hand disposed" });
    await workerA.remote.dispose();
  });

  it("dials lazily on first remote_send so concurrent brains share the multiplexed relay", async () => {
    const catalog = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-1",
      definitions: [],
    });
    const sockets: MockWebSocket[] = [];

    const relays = {
      getByName: () => ({
        async catalog() {
          return catalog;
        },
        async fetch() {
          const enc = new Remote.WireEncoder();
          const sock = new MockWebSocket(() => sock.emitBinary(enc.encodeOne(catalog)));
          sockets.push(sock);
          return { webSocket: sock };
        },
        async probe() {
          return true;
        },
      }),
    } as unknown as DurableObjectNamespace<HandRelay>;

    const workerA = await connectHands(relays, ["lab-1"]);
    const workerC = await connectHands(relays, ["lab-1"]);
    expect(sockets).toHaveLength(0);

    // Empty handshake acks alone must not dial the Hand (keeps unused Hands idle, not busy).
    await workerA.remote.execute(
      {
        op: "remote_send",
        connection: "lab-1",
        frames: [Remote.handAccepted],
        refused: [],
      } as never,
      1,
    );
    expect(sockets).toHaveLength(0);

    await Promise.all([
      workerA.remote.execute(
        {
          op: "remote_send",
          connection: "lab-1",
          frames: ['{"type":"request","id":1,"cmd":"a"}'],
          refused: [],
        } as never,
        2,
      ),
      workerC.remote.execute(
        {
          op: "remote_send",
          connection: "lab-1",
          frames: ['{"type":"request","id":1,"cmd":"c"}'],
          refused: [],
        } as never,
        1,
      ),
    ]);

    expect(sockets).toHaveLength(2);
    expect(sockets[0]!.readyState).toBe(1);
    expect(sockets[1]!.readyState).toBe(1);
    await workerA.remote.dispose();
    await workerC.remote.dispose();
  });

  it("collects an external command's reply across runner replacement and executes subsequent calls", async () => {
    const catalog = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-1",
      definitions: [],
    });
    const sockets: { sock: MockWebSocket; enc: Remote.WireEncoder }[] = [];

    const relays = {
      getByName: () => ({
        async catalog() {
          return catalog;
        },
        recover: async (session: string, call: string) => `${session}/${call}`,
        async fetch() {
          const enc = new Remote.WireEncoder();
          const sock = new MockWebSocket(() => sock.emitBinary(enc.encodeOne(catalog)));
          sockets.push({ sock, enc });
          return { webSocket: sock };
        },
        async probe() {
          return true;
        },
      }),
    } as unknown as DurableObjectNamespace<HandRelay>;

    // Runner 1 starts an external command and disappears before receiving any reply.
    const runner1 = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1] });
    await runner1.remote.execute(
      {
        op: "remote_send",
        connection: "lab-1",
        frames: [JSON.stringify({ type: "call", id: "in-flight-1" })],
        refused: [],
      } as never,
      1,
    );
    await runner1.remote.dispose();

    // Replacement Runner 2 collects the reply from the relay, then runs a new command cleanly.
    const runner2 = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1] });
    const recovered = await runner2.remote.execute(
      {
        op: "remote_recover",
        connection: "lab-1",
        session_id: "s",
        call_id: "in-flight-1",
      } as never,
      1,
    );
    expect(recovered).toEqual({ frame: "s/in-flight-1" });

    const nextCall = JSON.stringify({ type: "call", id: "after-replace-2" });
    await runner2.remote.execute(
      { op: "remote_send", connection: "lab-1", frames: [nextCall], refused: [] } as never,
      2,
    );
    const active = sockets.at(-1)!;
    const replyFrame = JSON.stringify({ type: "result", id: "after-replace-2", ok: true });
    active.sock.emitBinary(active.enc.encodeOne(replyFrame));
    const polled = (await runner2.remote.execute(
      { op: "remote_poll", connection: "lab-1" } as never,
      3,
    )) as { frames?: string[] };
    expect(polled.frames).toEqual([replyFrame]);
    await runner2.remote.dispose();
  });

  it("flags runtimeReplaced when a Hand reconnects with a new runtime_id on active or lazy paths", async () => {
    const cat1 = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-1",
      definitions: [],
    });
    const cat2 = JSON.stringify({
      type: "catalog",
      name: "lab-1",
      runtime_id: "rt-2",
      definitions: [],
    });
    let currentCatalog = cat1;
    const sockets: MockWebSocket[] = [];
    const relays = {
      getByName: () => ({
        async catalog() {
          return currentCatalog;
        },
        async fetch() {
          const enc = new Remote.WireEncoder();
          const frame = currentCatalog;
          const sock = new MockWebSocket(() => sock.emitBinary(enc.encodeOne(frame)));
          sockets.push(sock);
          return { webSocket: sock };
        },
        async probe() {
          return true;
        },
      }),
    } as unknown as DurableObjectNamespace<HandRelay>;

    // Active path: same runtime_id reconnect does NOT flag replacement; new runtime_id DOES.
    const replacedActive: string[] = [];
    const active = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1] });
    active.onRuntimeReplaced?.((name) => replacedActive.push(name));
    await active.remote.execute(
      {
        op: "remote_send",
        connection: "lab-1",
        frames: ['{"type":"request","id":1}'],
        refused: [],
      } as never,
      1,
    );
    expect(active.runtimeReplaced?.()).toBe(false);

    // Drop and reconnect with the SAME runtime_id -> delivers cat1, NOT replaced.
    const samePoll = active.remote.execute({ op: "remote_poll", connection: "lab-1" } as never, 2);
    sockets[0]!.close();
    expect(await samePoll).toEqual({ frames: [cat1] });
    expect(sockets.length).toBeGreaterThanOrEqual(2);
    expect(active.runtimeReplaced?.()).toBe(false);
    expect(replacedActive).toEqual([]);

    // Drop and reconnect with a NEW runtime_id -> flagged replaced, and delivers new catalog frame.
    const poll = active.remote.execute({ op: "remote_poll", connection: "lab-1" } as never, 3);
    currentCatalog = cat2;
    sockets.at(-1)!.close();
    const polled = (await poll) as { frames?: string[] };
    expect(polled.frames).toEqual([cat2]);
    expect(active.runtimeReplaced?.()).toBe(true);
    expect(replacedActive).toEqual(["lab-1"]);
    await active.remote.dispose();

    // Lazy path: Hand restarts between initial catalog read and first remote_send.
    currentCatalog = cat1;
    const replacedLazy: string[] = [];
    const lazy = await connectHands(relays, ["lab-1"], {}, { retryDelaysMs: [1] });
    lazy.onRuntimeReplaced?.((name) => replacedLazy.push(name));
    expect(lazy.runtimeReplaced?.()).toBe(false);
    currentCatalog = cat2;
    await lazy.remote.execute(
      {
        op: "remote_send",
        connection: "lab-1",
        frames: ['{"type":"request","id":1}'],
        refused: [],
      } as never,
      1,
    );
    expect(lazy.runtimeReplaced?.()).toBe(true);
    expect(replacedLazy).toEqual(["lab-1"]);
    await lazy.remote.dispose();
  });
});
