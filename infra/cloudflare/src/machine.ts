import type { WebSocket } from "@cloudflare/workers-types";
import * as NodeBuffer from "node:buffer";
import * as SecureRandom from "effect/crypto/SecureRandom";
import type { Contracts } from "nanocode-ts";
import type { FileSystem } from "nanocode-ts/bash";

export type File = { path: string; hash: string; data: string };
async function snapshot(fs: FileSystem.FileSystem) {
  const files: File[] = [];
  let bytes = 0;
  const visit = async (dir: string) => {
    for (const name of await fs.list("/workspace/" + dir)) {
      if ([".git", "target", "node_modules"].includes(name) || name.startsWith(".env")) continue;
      const path = dir + name;
      if (path.length > 512 || files.length >= 1024)
        throw new Error("Too many files or path too long.");
      const absolute = "/workspace/" + path;
      const stat = await fs.lstat?.(absolute);
      if (!stat || stat.kind === "symlink") throw new Error("Native tests require regular files.");
      if (stat.kind === "directory") {
        await visit(path + "/");
        continue;
      }
      bytes += stat.size;
      if (bytes > 2 * 1024 * 1024) throw new Error("Native test checkout exceeds 2 MiB.");
      const data = NodeBuffer.Buffer.from(await fs.read(absolute));
      const hash = NodeBuffer.Buffer.from(await crypto.subtle.digest("SHA-256", data)).toString(
        "hex",
      );
      files.push({ path, hash, data: data.toString("base64") });
    }
  };
  await visit("");
  return files;
}

const failure = (stderr: string): Contracts.ShellOutput => ({
  exit_code: 1,
  stdout: "",
  stderr,
  truncated: false,
});

export function nativeTests(
  host: Contracts.WorkspaceHost,
  fs: FileSystem.FileSystem,
  run: (command: string, files: File[]) => Promise<Contracts.ShellOutput>,
): Contracts.WorkspaceHost {
  return {
    ...host,
    instructions: [
      host.instructions,
      "At /workspace, run exactly cargo test or node --test as a standalone command for isolated, offline native tests. Only the test output returns. All other commands use the virtual shell.",
    ].join("\n"),
    run: async (request, signal) => {
      const command = request.command.trim();
      if (
        request.cwd !== "/workspace" ||
        !["cargo test", "node --test"].includes(command) ||
        request.stdin
      )
        return host.run(request, signal);
      try {
        signal.throwIfAborted();
        return await run(command, await snapshot(fs));
      } catch (error) {
        return failure(error instanceof Error ? error.message : "Native test failed.");
      }
    },
  };
}

// Each outbound socket owns one test slot and a cache of the last accepted manifest.
export class MachinePool {
  private slots = new Map<WebSocket, { known: Set<string>; busy: boolean }>();
  attach(socket: WebSocket) {
    socket.accept();
    this.slots.set(socket, { known: new Set(), busy: false });
    socket.addEventListener("close", () => this.slots.delete(socket));
  }
  get size() {
    return this.slots.size;
  }
  async run(command: string, manifest: File[]) {
    const available = Array.from(this.slots).find(
      ([socket, slot]) => !slot.busy && socket.readyState === 1,
    );
    if (!available)
      return failure(this.size ? "Native test machines busy." : "Native test machine offline.");
    const [socket, slot] = available;
    slot.busy = true;
    const files = manifest.map((file) =>
      slot.known.has(file.hash) ? { path: file.path, hash: file.hash } : file,
    );
    try {
      const id = SecureRandom.uuidV4Unsafe();
      let cleanup: () => void;
      const result = await new Promise<Contracts.ShellOutput>((resolve, reject) => {
        const stop = () => reject(new Error("Native test machine unavailable or timed out."));
        // oxlint-disable-next-line effecttsgo/global-timers -- Bound a single WebSocket exchange inside the Nanocode callback.
        const timer = setTimeout(stop, 45000);
        const received = (event: { data: string | ArrayBuffer }) => {
          if (typeof event.data !== "string") return;
          const response = JSON.parse(event.data);
          if (response.id === id) resolve(response.result);
        };
        cleanup = () => {
          clearTimeout(timer);
          socket.removeEventListener("message", received);
          socket.removeEventListener("close", stop);
        };
        socket.addEventListener("message", received);
        socket.addEventListener("close", stop);

        try {
          socket.send(JSON.stringify({ id, command, files }));
        } catch {
          stop();
        }
      }).finally(() => cleanup());
      slot.known = new Set(files.map((file) => file.hash));
      return result;
    } catch (error) {
      slot.known.clear();
      return failure(error instanceof Error ? error.message : "Native test failed.");
    } finally {
      slot.busy = false;
    }
  }
}
