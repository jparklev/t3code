import { nativeCommand } from "../cloud-test/commands.ts";
import type {
  DurableObjectNamespace,
  DurableObjectStorage,
  Request as WorkerRequest,
} from "@cloudflare/workers-types";
import * as NodeBuffer from "node:buffer";
import { Remote, type Contracts } from "nanocode-ts";
import type { FileSystem } from "nanocode-ts/bash";

export type File = { path: string; hash: string; data: string };
export async function checkout<T>(
  fs: FileSystem.FileSystem,
  encode: (path: string, data: Uint8Array) => Promise<T> | T,
) {
  const files: T[] = [];
  let bytes = 0;
  const visit = async (dir: string) => {
    for (const name of await fs.list("/workspace/" + dir)) {
      if ([".git", "target", "node_modules"].includes(name) || name.startsWith(".env")) continue;
      const path = dir + name;
      if (path.length > 512 || files.length >= 1024)
        throw new Error("Too many files or path too long.");
      const absolute = "/workspace/" + path;
      const stat = await fs.lstat?.(absolute);
      if (!stat || stat.kind === "symlink") throw new Error("Checkouts require regular files.");
      if (stat.kind === "directory") {
        await visit(path + "/");
        continue;
      }
      bytes += stat.size;
      if (bytes > 2 * 1024 * 1024) throw new Error("Checkout exceeds 2 MiB.");
      files.push(await encode(path, await fs.read(absolute)));
    }
  };
  await visit("");
  return files;
}

function snapshot(fs: FileSystem.FileSystem) {
  return checkout(fs, async (path, bytes) => {
    const data = NodeBuffer.Buffer.from(bytes);
    const hash = NodeBuffer.Buffer.from(await crypto.subtle.digest("SHA-256", data)).toString(
      "hex",
    );
    return { path, hash, data: data.toString("base64") };
  });
}

// "lost" means the connection dropped or timed out after dispatch. Tests change nothing outside
// their container, so the caller may run any unavailable test elsewhere.
export type NativeResult =
  | { output: Contracts.ShellOutput }
  | { unavailable: "offline" | "busy" | "lost" };

const unavailable = {
  offline: "Native test machine offline.",
  busy: "Native test machines busy.",
  lost: "Native test machine disconnected or timed out.",
};

const failure = (stderr: string): Contracts.ShellOutput => ({
  exit_code: 1,
  stdout: "",
  stderr,
  truncated: false,
});

export function nativeTests(
  host: Contracts.WorkspaceHost,
  fs: FileSystem.FileSystem,
  run: (command: string, files: File[]) => Promise<NativeResult>,
): Contracts.WorkspaceHost {
  return {
    ...host,
    instructions: [
      host.instructions,
      "At /workspace, run exactly cargo test, node --test, python -m pytest or t3 run NAME (a project task in pyproject.toml under [tool.t3.python]) as a standalone command for isolated, offline native tests. Only the test output returns. Python needs a uv.lock matching its fixed image; a mismatch lists the available versions. Choose tests with testpaths or addopts in pyproject.toml. All other commands use the virtual shell.",
    ].join("\n"),
    run: async (request, signal) => {
      // Models often restate the current directory. Never parse a general shell pipeline.
      const command = request.command.trim().replace(/^cd[ \t]+\/workspace\/?[ \t]*&&[ \t]*/, "");
      if (request.cwd !== "/workspace" || !nativeCommand(command) || request.stdin)
        return host.run(request, signal);
      try {
        signal.throwIfAborted();
        const result = await run(command, await snapshot(fs));
        return "output" in result ? result.output : failure(unavailable[result.unavailable]);
      } catch (error) {
        return failure(error instanceof Error ? error.message : "Native test failed.");
      }
    },
  };
}

const maxFrameBytes = 4 * 1024 * 1024;
const wire = { upgrade: "websocket", [Remote.wireHeader]: Remote.wireProtocol };
const relayUrl = (role: "hand" | "brain") => "https://relay.internal/?role=" + role;

// Each named machine keeps a tools-only Hand attached to its own HandRelay. A relay holds one
// brain at a time, so this class, in the single Environment object, gives each machine one test.
export class Machines {
  private readonly busy = new Set<string>();
  private readonly storage: DurableObjectStorage;
  private readonly relays: DurableObjectNamespace;
  constructor(storage: DurableObjectStorage, relays: DurableObjectNamespace) {
    this.storage = storage;
    this.relays = relays;
  }
  private names() {
    return Array.from(this.storage.kv.list({ prefix: "machine:" }), ([key]) => key.slice(8));
  }
  // The caller authenticates the request. Only the name crosses to the relay.
  async attach(request: WorkerRequest) {
    const name = new URL(request.url).searchParams.get("name") ?? "";
    if (!/^[\w.-]{1,64}$/.test(name)) return new Response(null, { status: 400 });
    this.storage.kv.put("machine:" + name, true);
    return this.relays.getByName(name).fetch(relayUrl("hand"), { headers: wire });
  }
  async connected() {
    const hands = await Promise.all(
      this.names().map(async (name) => {
        const response = await this.relays.getByName(name).fetch(relayUrl("hand"));
        return (await response.json<{ hands: string[] }>()).hands.length;
      }),
    );
    return hands.reduce((sum, count) => sum + count, 0);
  }
  async run(command: string, files: File[]): Promise<NativeResult> {
    let reason: "offline" | "busy" = "offline";
    for (const name of this.names()) {
      if (this.busy.has(name)) {
        reason = "busy";
        continue;
      }
      this.busy.add(name);
      try {
        const result = await this.test(name, command, files);
        if ("output" in result || result.unavailable === "lost") return result;
        if (result.unavailable === "busy") reason = "busy";
      } finally {
        this.busy.delete(name);
      }
    }
    return { unavailable: reason };
  }
  private async test(name: string, command: string, files: File[]): Promise<NativeResult> {
    const hand = await Remote.connect(
      async () => {
        const { webSocket } = await this.relays
          .getByName(name)
          .fetch(relayUrl("brain"), { headers: wire });
        if (!webSocket) throw new Error("Relay refused the connection");
        webSocket.accept();
        return webSocket as unknown as Contracts.MessageSocket;
      },
      { max_frame_bytes: maxFrameBytes, timeout_ms: 5000 },
    ).catch(() => undefined);
    if (!hand) return { unavailable: "offline" };
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound one exchange inside the Nanocode callback.
    const timer = setTimeout(() => hand.disconnected("timed out"), 45000);
    try {
      // Offer hashes first. The machine names the contents its cache lacks.
      let missing = new Set<string>();
      for (let attempt = 0; attempt < 2; attempt++) {
        const reply = await call(hand, {
          command,
          files: files.map(({ path, hash, data }) =>
            missing.has(hash) ? { path, hash, data } : { path, hash },
          ),
        });
        if (!("missing" in reply)) return reply;
        missing = new Set(reply.missing);
      }
      return { unavailable: "lost" };
    } catch {
      return { unavailable: "lost" };
    } finally {
      clearTimeout(timer);
      await hand.dispose();
    }
  }
}

// One direct tool call in Nanocode's hand protocol, without a model on this side.
async function call(
  hand: Remote.Executor,
  input: unknown,
): Promise<NativeResult | { missing: string[] }> {
  const id = crypto.getRandomValues(new Uint32Array(1))[0]!;
  const context = {
    model: "",
    session_id: "native-tests",
    call_id: String(id),
    output_token_budget: 2 ** 31, // The machine's WebAssembly build reads 32 bits.
  };
  const operation = { Call: { name: "native_test", input, context } };
  hand.sendFrame(JSON.stringify({ type: "request", id, operation }));
  while (true) {
    const { frames } = (await hand.execute({ op: "remote_poll" }, id)) as { frames?: string[] };
    if (!frames) throw new Error("Hand disconnected");
    for (const text of frames) {
      const frame = JSON.parse(text);
      if (frame.type !== "reply" || frame.id !== id) continue;
      if (!frame.result.Ok?.success) throw new Error("Native test failed");
      return frame.result.Ok.structured_result;
    }
  }
}
