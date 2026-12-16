import type {
  DurableObjectNamespace,
  DurableObjectStorage,
  Request as WorkerRequest,
} from "@cloudflare/workers-types";
import { Contracts, Remote } from "nanocode-ts";
import type { HandRelay } from "nanocode-ts/cloudflare";

export type NativeResult =
  | { output: Contracts.ShellOutput; target: string }
  | { unavailable: "offline" | "busy" | "lost" };

export type Hand = { name: string; status: "online" | "busy" | "offline" };

export type AttachedHands = {
  readonly attached: readonly { connection: string; hand: string }[];
  readonly remote: NonNullable<Contracts.RuntimeOptions["remote"]>;
};

const maxFrameBytes = 4 * 1024 * 1024;
const wire = { upgrade: "websocket", [Remote.wireHeader]: Remote.wireProtocol };
const relayUrl = (role: "hand" | "brain") => `https://relay.internal/?role=${role}`;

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
    const name = new URL(request.url).searchParams.get("name") ?? "";
    if (["auto", "cloudflare"].includes(name) || !/^[\w.-]{1,64}$/.test(name))
      return new Response(null, { status: 400 });
    this.storage.kv.put("machine:" + name, true);
    return this.relays.getByName(name).fetch(relayUrl("hand"), { headers: wire });
  }

  async hands(): Promise<Hand[]> {
    return Promise.all(
      this.names().map(async (name) => {
        const { hands } = await this.relays.getByName(name).status();
        return { name, status: hands.length ? "online" : "offline" };
      }),
    );
  }

  async onlineNames(): Promise<string[]> {
    return (await this.hands()).filter(({ status }) => status === "online").map(({ name }) => name);
  }

  async connected() {
    return (await this.onlineNames()).length;
  }
}

export async function connectHands(
  relays: DurableObjectNamespace<HandRelay>,
  names: readonly string[],
): Promise<AttachedHands> {
  const executors = new Map<string, Remote.Executor>();
  await Promise.all(
    names.map(async (name) => {
      const executor = await Remote.connect(
        async () => {
          const { webSocket } = await relays.getByName(name).fetch(relayUrl("brain"), {
            headers: wire,
          });
          if (!webSocket) throw new Error("Hand relay refused brain connection");
          webSocket.accept();
          return webSocket as unknown as Contracts.MessageSocket;
        },
        { max_frame_bytes: maxFrameBytes, timeout_ms: 5000 },
      ).catch(() => undefined);
      if (!executor) return;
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
