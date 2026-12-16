import type {
  DurableObjectNamespace,
  DurableObjectStorage,
  Request as WorkerRequest,
} from "@cloudflare/workers-types";
import { Remote, type Contracts } from "nanocode-ts";
import type { HandRelay } from "nanocode-ts/cloudflare";

export type NativeResult =
  | { output: Contracts.ShellOutput; target: string }
  | { unavailable: "offline" | "busy" | "lost" };

export type Hand = { name: string; status: "online" | "busy" | "offline" };

const wire = { upgrade: "websocket", [Remote.wireHeader]: Remote.wireProtocol };
const relayUrl = "https://relay.internal/?role=hand";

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

  // The caller authenticates the request. Only the name crosses to the relay.
  async attach(request: WorkerRequest) {
    const name = new URL(request.url).searchParams.get("name") ?? "";
    if (["auto", "cloudflare"].includes(name) || !/^[\w.-]{1,64}$/.test(name))
      return new Response(null, { status: 400 });
    this.storage.kv.put("machine:" + name, true);
    return this.relays.getByName(name).fetch(relayUrl, { headers: wire });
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
