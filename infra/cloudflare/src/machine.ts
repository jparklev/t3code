import type {
  DurableObjectNamespace,
  DurableObjectStorage,
  Request as WorkerRequest,
} from "@cloudflare/workers-types";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { AgentRuntime, Contracts, Remote } from "nanocode-ts";
import type { HandRelay } from "./worker.ts";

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
};

const maxFrameBytes = 4 * 1024 * 1024;
const wire = { upgrade: "websocket", [Remote.wireHeader]: Remote.wireProtocol };
const relayUrl = (role: "hand" | "brain", probe = false) =>
  `https://relay.internal/?role=${role}${probe ? "&probe=1" : ""}`;
const NO_SQL: Contracts.SqlHost = {
  transaction() {
    throw new Error("a hand runs no SQL");
  },
};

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

  async attach(request: WorkerRequest) {
    const params = new URL(request.url).searchParams;
    const name = params.get("name") ?? "";
    if (["auto", "cloudflare"].includes(name) || !/^[\w.-]{1,64}$/.test(name))
      return new Response(null, { status: 400 });
    this.storage.kv.put("machine:" + name, true);
    return this.relays
      .getByName(name)
      .fetch(relayUrl("hand", params.get("probe") === "1"), { headers: wire });
  }

  async hands(): Promise<Hand[]> {
    return Promise.all(
      this.names().map(async (name) => {
        const relay = this.relays.getByName(name);
        const alive =
          typeof relay.probe === "function"
            ? await relay.probe(1500).catch(() => false)
            : (await relay.status()).hands.length > 0;
        return { name, status: alive ? ("online" as const) : ("offline" as const) };
      }),
    );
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

export async function connectHands(
  relays: DurableObjectNamespace<HandRelay>,
  names: readonly string[],
  extras: Readonly<Record<string, HandExecutor>> = {},
): Promise<AttachedHands> {
  const executors = new Map<string, HandExecutor>(Object.entries(extras));
  await Promise.all(
    names.map(async (name) => {
      let timedOut = false;
      const attempt = Remote.connect(
        async () => {
          const { webSocket } = await relays.getByName(name).fetch(relayUrl("brain"), {
            headers: wire,
          });
          if (!webSocket) throw new Error("Hand relay refused brain connection");
          webSocket.accept();
          return webSocket as unknown as Contracts.MessageSocket;
        },
        { max_frame_bytes: maxFrameBytes, timeout_ms: 300_000 },
      )
        .then((executor) => {
          if (timedOut) {
            void executor.dispose().catch(() => {});
            return undefined;
          }
          return executor;
        })
        .catch(() => undefined);
      let timer: ReturnType<typeof setTimeout> | undefined;
      const timeout = new Promise<undefined>((resolve) => {
        // oxlint-disable-next-line effecttsgo/global-timers -- Bound only startup Hand handshake; keep 300s per-command execution deadline.
        timer = setTimeout(() => {
          timedOut = true;
          resolve(undefined);
        }, 800);
      });
      const executor = await Promise.race([attempt, timeout]);
      clearTimeout(timer);
      if (!executor) {
        if (timedOut)
          void relays
            .getByName(name)
            .probe(800, 0)
            .catch(() => {});
        return;
      }
      if (executor.catalog && Remote.toolsOnly(executor.catalog))
        return void (await executor.dispose().catch(() => {}));
      executors.set(name, executor);
    }),
  );
  const attached = Array.from(executors.keys())
    .toSorted()
    .map((name) => ({ connection: name, hand: name }));
  return {
    attached,
    remote: {
      failed: () => Array.from(executors.values()).every((e) => Boolean(e.failure)),
      async execute(request, id) {
        const { op, connection } = request as { op?: string; connection?: string };
        if (op === "remote_recover") return { status: "missing" };
        if (op === "remote_record") return null;
        const executor = connection ? executors.get(connection) : undefined;
        if (!executor) throw new Contracts.RemoteRefusalError("hand is not connected");
        return executor.execute(request, id);
      },
      cancel(id) {
        for (const executor of executors.values()) executor.cancel(id);
      },
      async dispose() {
        await Promise.all(Array.from(executors.values(), (e) => e.dispose().catch(() => {})));
        executors.clear();
      },
    },
  };
}
