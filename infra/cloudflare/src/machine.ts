import type { WebSocket } from "@cloudflare/workers-types";
import * as NodeBuffer from "node:buffer";
import * as SecureRandom from "effect/crypto/SecureRandom";
import type { Contracts } from "nanocode-ts";
import type { FileSystem } from "nanocode-ts/bash";

type File = { path: string; hash: string; data?: string };
async function snapshot(fs: FileSystem.FileSystem, known: Set<string>) {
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
      files.push({ path, hash, ...(known.has(hash) ? {} : { data: data.toString("base64") }) });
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

// A single authenticated outbound connection. A reconnect always starts with an empty cache.
export class Machine {
  private socket?: WebSocket;
  private known = new Set<string>();
  private busy = false;
  attach(socket: WebSocket) {
    this.socket?.close(1000, "Replaced");
    this.socket = socket;
    this.known.clear();
    socket.accept();
  }
  get connected() {
    return this.socket?.readyState === 1;
  }
  workspace(host: Contracts.WorkspaceHost, fs: FileSystem.FileSystem): Contracts.WorkspaceHost {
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
        const socket = this.socket;
        if (!socket || !this.connected) return failure("Native test machine offline.");
        if (this.busy) return failure("Native test machine busy.");
        this.busy = true;
        try {
          const files = await snapshot(fs, this.known);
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
              signal.removeEventListener("abort", stop);
            };
            socket.addEventListener("message", received);
            socket.addEventListener("close", stop);
            signal.addEventListener("abort", stop);
            try {
              signal.throwIfAborted();
              socket.send(JSON.stringify({ id, command, files }));
            } catch {
              stop();
            }
          }).finally(() => cleanup());
          if (this.socket === socket) this.known = new Set(files.map((file) => file.hash));
          return result;
        } catch (error) {
          this.known.clear();
          return failure(error instanceof Error ? error.message : "Native test failed.");
        } finally {
          this.busy = false;
        }
      },
    };
  }
}
