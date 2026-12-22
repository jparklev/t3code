import type { DurableObjectNamespace, DurableObjectStorage } from "@cloudflare/workers-types";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { AgentRuntime, Contracts, Remote } from "nanocode-ts";
import type { HandRelay } from "./relay.ts";

export type Hand = { name: string; status: "online" | "busy" | "offline" };

export type HandExecutor = {
  readonly failure: string | undefined;
  execute(request: Contracts.RemoteRequest, id: number): Promise<unknown>;
  cancel(id: number): void;
  dispose(): Promise<void>;
};

export type AttachedHands = {
  readonly attached: readonly { connection: string; hand: string }[];
  readonly remote: NonNullable<Contracts.RuntimeOptions["remote"]>;
  readonly runtimeReplaced?: () => boolean;
  readonly onRuntimeReplaced?: (listener: (name: string) => void) => () => void;
};

function catalogRuntimeId(frame: string): string | null {
  try {
    const parsed = JSON.parse(frame) as { runtime_id?: unknown };
    return typeof parsed.runtime_id === "string" && parsed.runtime_id ? parsed.runtime_id : null;
  } catch {
    return null;
  }
}

const maxFrameBytes = 4 * 1024 * 1024;
const wire = { upgrade: "websocket", [Remote.wireHeader]: Remote.wireProtocol };
const relayUrl = (role: "hand" | "brain", query: Record<string, string>) =>
  `https://relay.internal/?${new URLSearchParams({ ...query, role })}`;
const NO_SQL: Contracts.SqlHost = {
  transaction() {
    throw new Error("a hand runs no SQL");
  },
};

export const attachHand = (
  relays: DurableObjectNamespace<HandRelay>,
  name: string,
  query: URLSearchParams,
) => relays.getByName(name).fetch(relayUrl("hand", Object.fromEntries(query)), { headers: wire });

// Registry of named Nanocode Hands backed by per-machine HandRelay Durable Objects.
export class Machines {
  private readonly storage: DurableObjectStorage;
  private readonly relays: DurableObjectNamespace<HandRelay>;

  constructor(storage: DurableObjectStorage, relays: DurableObjectNamespace<HandRelay>) {
    this.storage = storage;
    this.relays = relays;
  }

  private names() {
    return Array.from(this.storage.kv.list({ prefix: "machine:" }), ([key]) => key.slice(8));
  }

  add(name: string) {
    if (["auto", "cloudflare"].includes(name) || !/^[\w.-]{1,64}$/.test(name)) return false;
    this.storage.kv.put("machine:" + name, true);
    return true;
  }

  async forget(name: string) {
    if (!/^[\w.-]{1,64}$/.test(name)) return false;
    await this.relays
      .getByName(name)
      .disconnectHand("machine removed")
      .catch(() => {});
    return this.storage.kv.delete("machine:" + name);
  }

  async hands(): Promise<Hand[]> {
    return Promise.all(
      this.names().map(async (name) => {
        const relay = this.relays.getByName(name);
        if (typeof relay.peek === "function") {
          const { alive, busy } = await relay.peek(30_000, 4000).catch(() => ({
            alive: false,
            busy: false,
          }));
          return { name, status: !alive ? "offline" : busy ? "busy" : "online" } as const;
        }
        const alive =
          typeof relay.probe === "function"
            ? await relay.probe(4000).catch(() => false)
            : (await relay.status()).hands.length > 0;
        return { name, status: alive ? ("online" as const) : ("offline" as const) };
      }),
    );
  }

  has(name: string) {
    return this.storage.kv.get("machine:" + name) === true;
  }

  load(name: string) {
    return this.relays
      .getByName(name)
      .load()
      .catch(() => null);
  }

  silentSince(name: string) {
    return this.relays.getByName(name).silentSince();
  }

  run(name: string, command: string, timeoutMs = 20_000) {
    return this.relays.getByName(name).runGate(command, timeoutMs, 256 * 1024);
  }

  async onlineNames(): Promise<string[]> {
    const checks = await Promise.all(
      this.names().map(async (name) => {
        const { hands } = await this.relays.getByName(name).status();
        return hands.length ? name : null;
      }),
    );
    return checks.filter((name): name is string => name !== null);
  }

  async connected() {
    return (await this.onlineNames()).length;
  }
}

const localCatalogCache = new Map<string, Promise<{ catalog: string; runtimeId: string }>>();

function cachedLocalCatalog(module: WebAssembly.Module, name: string, cwd: string) {
  const key = `${name}\0${cwd}`;
  let pending = localCatalogCache.get(key);
  if (!pending) {
    pending = (async () => {
      const runtimeId = SecureRandom.uuidV4Unsafe();
      const runtime = await AgentRuntime.instantiate(module, NO_SQL, { published() {} });
      try {
        const hand = await runtime.serveHand({
          workspace: {
            read: async () => null,
            readBytes: async () => null as unknown as Uint8Array,
            write: async () => {},
            writeBytes: async () => {},
            remove: async () => {},
            run: async () => ({
              exit_code: 1,
              stdout: "",
              stderr: "uninitialized",
              truncated: false,
            }),
          },
          cwd,
          name,
          environment: { shell: "bash" },
          max_frame_bytes: maxFrameBytes,
          runtime_id: runtimeId,
          send() {},
        });
        const { catalog } = await hand.connect();
        await hand.closed().catch(() => {});
        return { catalog, runtimeId };
      } finally {
        await runtime.dispose().catch(() => {});
      }
    })().catch((error) => {
      localCatalogCache.delete(key);
      throw error;
    });
    localCatalogCache.set(key, pending);
  }
  return pending;
}

// In-process Nanocode Hand adapter: advertises a cached catalog with zero WASM/container boot until called.
export async function createLocalHand(
  module: WebAssembly.Module,
  name: string,
  workspace: Contracts.WorkspaceHost,
  cwd = "/workspace",
): Promise<HandExecutor> {
  const { catalog, runtimeId } = await cachedLocalCatalog(module, name, cwd);
  const frames: string[] = [];
  let failure: string | undefined;
  let waiter: { id: number; resolve: (value: unknown) => void } | undefined;
  let live:
    | Promise<{
        runtime: Awaited<ReturnType<typeof AgentRuntime.instantiate>>;
        hand: Awaited<
          ReturnType<Awaited<ReturnType<typeof AgentRuntime.instantiate>>["serveHand"]>
        >;
      }>
    | undefined;
  const push = (frame: string) => {
    if (waiter) {
      const pending = waiter;
      waiter = undefined;
      pending.resolve({ frames: [frame] });
    } else {
      frames.push(frame);
    }
  };
  const fail = (reason: string) => {
    if (failure !== undefined) return;
    failure = reason;
    if (waiter) {
      const pending = waiter;
      waiter = undefined;
      pending.resolve({ closed: reason });
    }
  };
  const ensureLive = () =>
    (live ??= (async () => {
      const runtime = await AgentRuntime.instantiate(module, NO_SQL, { published() {} });
      const hand = await runtime.serveHand({
        workspace,
        cwd,
        name,
        environment: { shell: "bash" },
        max_frame_bytes: maxFrameBytes,
        runtime_id: runtimeId,
        send: (text) => push(text),
        failed: (reason) => fail(reason),
      });
      await hand.connect();
      return { runtime, hand };
    })().catch((error) => {
      live = undefined;
      throw error;
    }));
  const shutdown = async (reason: string) => {
    fail(reason);
    const active = live;
    live = undefined;
    if (!active) return;
    const { runtime, hand } = await active.catch(() => ({ runtime: undefined, hand: undefined }));
    await hand?.closed().catch(() => {});
    await runtime?.dispose().catch(() => {});
  };
  return {
    get failure() {
      return failure;
    },
    async execute(request, id) {
      switch (request.op) {
        case "remote_catalog":
          return { frame: catalog, max_frame_bytes: maxFrameBytes, timeout_ms: 300_000 };
        case "remote_send": {
          if (failure !== undefined) throw new Contracts.RemoteRefusalError(failure);
          const { hand } = await ensureLive();
          const refused = new Set(request.refused);
          for (const [index, frame] of (request.frames ?? []).entries()) {
            if (!refused.has(index)) await hand.receive(frame);
          }
          return refused.size ? { refused: [...refused], reason: request.reason } : null;
        }
        case "remote_poll":
          if (frames.length) return { frames: frames.splice(0) };
          if (failure !== undefined) return { closed: failure };
          if (waiter) {
            const stale = waiter;
            waiter = undefined;
            stale.resolve({ closed: "superseded by newer remote_poll" });
          }
          return new Promise((resolve) => {
            waiter = { id, resolve };
          });
        case "remote_close":
          await shutdown(String(request.reason ?? "hand closed"));
          return null;
        case "remote_record":
          return null;
        default:
          throw new Error(`unsupported remote operation ${request.op}`);
      }
    },
    cancel(id) {
      if (waiter?.id === id) {
        const pending = waiter;
        waiter = undefined;
        pending.resolve({ closed: "cancelled" });
      }
    },
    async dispose() {
      await shutdown("hand disposed");
    },
  };
}

const DEFAULT_RECONNECT_DELAYS_MS = [300, 600, 1000, 1500, 2000, 2000, 2000, 2000] as const;

async function dialBrain(
  relay: ReturnType<DurableObjectNamespace<HandRelay>["getByName"]>,
  session: string,
  timeoutMs: number,
): Promise<{
  socket: Contracts.MessageSocket;
  catalog: string;
  extra: string[];
  decoder: Remote.WireDecoder;
}> {
  let socket: Contracts.MessageSocket | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let done = false;
  try {
    return await new Promise((resolve, reject) => {
      const fail = (reason: string) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        try {
          socket?.close(1000, reason);
        } catch {}
        reject(new Error(reason));
      };
      // oxlint-disable-next-line effecttsgo/global-timers -- Bound startup/reconnect Hand handshake; keep 300s per-command execution deadline.
      timer = setTimeout(() => fail("hand handshake timed out"), timeoutMs);
      void relay
        .fetch(relayUrl("brain", { session }), { headers: wire })
        .then(({ webSocket }) => {
          if (done) {
            try {
              webSocket?.close(1000, "hand handshake timed out");
            } catch {}
            return;
          }
          if (!webSocket) return fail("Hand relay refused brain connection");
          const accepted = webSocket as unknown as Contracts.MessageSocket & {
            binaryType?: string;
          };
          socket = accepted;
          try {
            accepted.binaryType = "arraybuffer";
          } catch {}
          const decoder = new Remote.WireDecoder(maxFrameBytes);
          const onMessage = (event: { data: unknown }) => {
            if (done) return;
            try {
              const data = event.data;
              if (!(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data))
                return fail("hand wire requires binary frames");
              const frames = decoder.decode(Remote.toBytes(data));
              if (!frames.length) return;
              done = true;
              clearTimeout(timer);
              resolve({
                socket: accepted,
                catalog: frames[0]!,
                extra: frames.slice(1),
                decoder,
              });
            } catch (error) {
              fail(error instanceof Error ? error.message : String(error));
            }
          };
          const onClose = () => fail("hand closed before catalog");
          // Attach listeners before accept() so buffered HandRelay catalog frames cannot be missed.
          accepted.addEventListener("message", onMessage);
          accepted.addEventListener("close", onClose);
          accepted.addEventListener("error", onClose);
          webSocket.accept();
        })
        .catch((error) => fail(error instanceof Error ? error.message : String(error)));
    });
  } finally {
    clearTimeout(timer);
  }
}

export async function connectHands(
  relays: DurableObjectNamespace<HandRelay>,
  names: readonly string[],
  extras: Readonly<Record<string, HandExecutor>> = {},
  options?: { retryDelaysMs?: readonly number[]; session?: string },
): Promise<AttachedHands> {
  const executors = new Map<string, HandExecutor>(Object.entries(extras));
  const session = options?.session ?? "";
  const retryDelays = options?.retryDelaysMs ?? DEFAULT_RECONNECT_DELAYS_MS;
  let replaced = false;
  const left = Promise.withResolvers<null>();
  const replacedListeners = new Set<(name: string) => void>();
  const markReplaced = (handName: string) => {
    replaced = true;
    for (const listener of replacedListeners) listener(handName);
  };
  await Promise.all(
    names.map(async (name) => {
      const relay = relays.getByName(name);
      const makeManaged = (
        first: Awaited<ReturnType<typeof dialBrain>>,
        expectedRuntimeId?: string | null,
      ): HandExecutor => {
        const baseRuntimeId = expectedRuntimeId ?? catalogRuntimeId(first.catalog);
        const base = Remote.restore(first.socket, {
          catalog: first.catalog,
          frames: first.extra,
          policy: { max_frame_bytes: maxFrameBytes, timeout_ms: 300_000, resumes: true },
          wire: { decoder: first.decoder, encoder: new Remote.WireEncoder() },
        });
        let activeSocket = first.socket;
        let disposed = false;
        let reconnecting = false;
        const attach = (socket: Contracts.MessageSocket) => {
          activeSocket = socket;
          socket.addEventListener("message", (event) => {
            if (socket === activeSocket && !disposed) base.receive(event.data);
          });
          const onDrop = () => {
            if (socket !== activeSocket || disposed || base.failure !== undefined) return;
            base.park("runner disconnected");
            if (reconnecting) return;
            reconnecting = true;
            void (async () => {
              try {
                for (const delayMs of retryDelays) {
                  if (disposed || base.failure !== undefined) return;
                  if (delayMs > 0) await Effect.runPromise(Effect.sleep(`${delayMs} millis`));
                  if (disposed || base.failure !== undefined) return;
                  try {
                    const next = await dialBrain(relay, session, 1500);
                    if (disposed || base.failure !== undefined) {
                      try {
                        next.socket.close(1000, "disposed");
                      } catch {}
                      return;
                    }
                    const nextRuntimeId = catalogRuntimeId(next.catalog);
                    if (
                      baseRuntimeId !== null &&
                      nextRuntimeId !== null &&
                      nextRuntimeId !== baseRuntimeId
                    ) {
                      markReplaced(name);
                    }
                    if (
                      base.rebind(
                        next.socket,
                        next.catalog,
                        { decoder: next.decoder, encoder: new Remote.WireEncoder() },
                        next.extra,
                      )
                    ) {
                      attach(next.socket);
                      return;
                    }
                    try {
                      next.socket.close(1000, "rebind refused");
                    } catch {}
                    return;
                  } catch {}
                }
                if (!disposed && base.failure === undefined)
                  base.disconnected("runner disconnected");
              } finally {
                reconnecting = false;
              }
            })();
          };
          socket.addEventListener("close", onDrop);
          socket.addEventListener("error", onDrop);
        };
        attach(first.socket);
        return {
          get failure() {
            return base.failure;
          },
          execute: (request, id) => base.execute(request, id),
          cancel: (id) => base.cancel(id),
          async dispose() {
            disposed = true;
            await base.dispose();
          },
        };
      };

      // Lazy path: read cached catalog over RPC without opening a brain WebSocket until first send,
      // so parallel threads that never touch this Hand cannot evict an active brain on HandRelay.
      if (typeof relay.catalog === "function") {
        const catalog = await relay.catalog(session).catch(() => null);
        if (!catalog || Remote.toolsOnly(catalog)) return;
        const cachedRuntimeId = catalogRuntimeId(catalog);
        let disposed = false;
        let failure: string | undefined;
        let liveExecutor: HandExecutor | undefined;
        let live: Promise<HandExecutor> | undefined;
        const deferredAcks: { id: number; request: Contracts.RemoteRequest }[] = [];
        let parkedPoll:
          | {
              id: number;
              request: Contracts.RemoteRequest;
              resolve: (value: unknown) => void;
              reject: (error: unknown) => void;
            }
          | undefined;
        const closeParked = (reason: string) => {
          if (!parkedPoll) return;
          const pending = parkedPoll;
          parkedPoll = undefined;
          pending.resolve({ closed: reason });
        };
        const ensureLive = () =>
          (live ??= (async () => {
            if (disposed) throw new Contracts.RemoteRefusalError("hand disposed");
            const first = await dialBrain(relay, session, 2500);
            if (disposed) {
              try {
                first.socket.close(1000, "hand disposed");
              } catch {}
              throw new Contracts.RemoteRefusalError("hand disposed");
            }
            const dialedRuntimeId = catalogRuntimeId(first.catalog);
            if (
              cachedRuntimeId !== null &&
              dialedRuntimeId !== null &&
              dialedRuntimeId !== cachedRuntimeId
            ) {
              markReplaced(name);
            }
            const executor = makeManaged(first, cachedRuntimeId);
            liveExecutor = executor;
            if (parkedPoll) {
              const pending = parkedPoll;
              parkedPoll = undefined;
              void executor
                .execute(pending.request, pending.id)
                .then(pending.resolve, pending.reject);
            }
            for (const ack of deferredAcks.splice(0)) {
              await executor.execute(ack.request, ack.id);
            }
            return executor;
          })().catch((error) => {
            live = undefined;
            const reason = error instanceof Error ? error.message : String(error);
            failure = reason;
            closeParked(reason);
            throw error instanceof Contracts.RemoteRefusalError
              ? error
              : new Contracts.RemoteRefusalError(reason);
          }));
        executors.set(name, {
          get failure() {
            return failure ?? liveExecutor?.failure;
          },
          async execute(request, id) {
            if (live) {
              const executor = await live;
              return executor.execute(request, id);
            }
            switch (request.op) {
              case "remote_catalog":
                return {
                  frame: catalog,
                  max_frame_bytes: maxFrameBytes,
                  timeout_ms: 300_000,
                  resumes: true, // Without this the Hand stops its commands on every reconnect.
                };
              case "remote_send": {
                if (failure !== undefined) throw new Contracts.RemoteRefusalError(failure);
                const frames = (request as { frames?: readonly string[] }).frames ?? [];
                if (frames.length > 0 && frames.every((f) => f === Remote.handAccepted)) {
                  deferredAcks.push({ id, request });
                  return null;
                }
                const executor = await ensureLive();
                return executor.execute(request, id);
              }
              case "remote_poll":
                if (failure !== undefined) return { closed: failure };
                if (disposed) return { closed: "hand disposed" };
                closeParked("superseded by newer remote_poll");
                return new Promise((resolve, reject) => {
                  parkedPoll = { id, request, resolve, reject };
                });
              case "remote_close":
                disposed = true;
                closeParked(String(request.reason ?? "hand closed"));
                return null;
              case "remote_record":
                return null;
              default:
                throw new Error(`unsupported remote operation ${request.op}`);
            }
          },
          cancel(id) {
            if (parkedPoll?.id === id) {
              closeParked("cancelled");
              return;
            }
            void live?.then((executor) => executor.cancel(id)).catch(() => {});
          },
          async dispose() {
            disposed = true;
            closeParked("hand disposed");
            const active = live;
            live = undefined;
            if (!active) return;
            const executor = await active.catch(() => undefined);
            await executor?.dispose().catch(() => {});
          },
        });
        return;
      }

      let first: Awaited<ReturnType<typeof dialBrain>>;
      try {
        first = await dialBrain(relay, session, 2500);
      } catch (error) {
        if (error instanceof Error && error.message === "hand handshake timed out") {
          void relay.probe(4000, 0).catch(() => {});
        }
        return;
      }
      if (Remote.toolsOnly(first.catalog)) {
        try {
          first.socket.close(1000, "tools-only hand");
        } catch {}
        return;
      }
      executors.set(name, makeManaged(first));
    }),
  );
  const attached = Array.from(executors.keys())
    .toSorted()
    .map((name) => ({ connection: name, hand: name }));
  return {
    attached,
    runtimeReplaced: () => replaced,
    onRuntimeReplaced(listener) {
      replacedListeners.add(listener);
      return () => {
        replacedListeners.delete(listener);
      };
    },
    remote: {
      failed: () => Array.from(executors.values()).every((e) => Boolean(e.failure)),
      async execute(request, id) {
        const { op, connection, session_id, call_id } = request as { [key: string]: unknown } as {
          [key: string]: string;
        };
        if (op === "remote_recover") {
          const recover = () => relays.getByName(connection!).recover(session_id!, call_id!);
          // Asks again once, since a deploy restarts the relay. An old relay cannot answer.
          const reply = recover()
            .catch(recover)
            .catch(() => null);
          return { frame: await Promise.race([reply, left.promise]) };
        }
        if (op === "remote_record") return null;
        const executor = connection ? executors.get(connection) : undefined;
        if (!executor) throw new Contracts.RemoteRefusalError("hand is not connected");
        return executor.execute(request, id);
      },
      cancel(id) {
        for (const executor of executors.values()) executor.cancel(id);
      },
      async dispose() {
        left.resolve(null);
        await Promise.all(Array.from(executors.values(), (e) => e.dispose().catch(() => {})));
        executors.clear();
      },
    },
  };
}
