// Native Nanocode Hand for a local machine: outbound WSS, zero open ports, root-confined.
// Usage: node hand.mjs <Worker origin> [hand name]
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { Hand, Remote } from "nanocode-ts";
import WebSocket from "ws";

const maxFrameBytes = 4 * 1024 * 1024;
const maxOutputBytes = 256 * 1024;
const defaultTimeoutMs = 120_000;

const tokenFile = NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/machine");
const token =
  process.env.T3CODE_HAND_TOKEN?.trim() ||
  (NodeFS.existsSync(tokenFile) ? NodeFS.readFileSync(tokenFile, "utf8").trim() : "");
const origin = process.argv[2] ?? process.env.T3CODE_HAND_URL;
const name = process.argv[3] ?? process.env.T3CODE_HAND_NAME ?? NodeOS.hostname();
const runtimeMode = process.env.T3CODE_HAND_MODE === "read-only" ? "read-only" : "full-access";

if (!origin || !token) throw new Error("Expected Worker origin and hand token.");
const base = new URL(origin);
if (base.protocol !== "https:" && base.hostname !== "127.0.0.1" && base.hostname !== "localhost")
  throw new Error("Expected an HTTPS Worker origin (or localhost for dev).");
if (!/^[\w.-]{1,64}$/.test(name))
  throw new Error("Use letters, digits, '.', '_' or '-' in the hand name.");

const rawRoots = (process.env.T3CODE_HAND_ROOTS ?? "")
  .split(",")
  .map((entry) => entry.trim())
  .filter(Boolean);
const cwd = NodePath.resolve(process.env.T3CODE_HAND_CWD ?? rawRoots[0] ?? process.cwd());
const allowedRoots = (rawRoots.length ? rawRoots : [cwd]).map((root) => {
  const resolved = NodePath.resolve(root);
  try {
    return NodeFS.realpathSync(resolved);
  } catch {
    return resolved;
  }
});

function insideRoot(targetPath, root) {
  return targetPath === root || targetPath.startsWith(root + NodePath.sep);
}

function assertAllowed(rawPath) {
  const resolved = NodePath.resolve(cwd, rawPath);
  let canonical = resolved;
  try {
    canonical = NodeFS.realpathSync(resolved);
  } catch {
    let probe = NodePath.dirname(resolved);
    while (probe !== NodePath.dirname(probe)) {
      try {
        const real = NodeFS.realpathSync(probe);
        canonical = NodePath.join(real, NodePath.relative(probe, resolved));
        break;
      } catch {
        probe = NodePath.dirname(probe);
      }
    }
  }
  if (!allowedRoots.some((root) => insideRoot(canonical, root))) {
    throw new Error(`Path outside allowed hand roots: ${rawPath}`);
  }
  return resolved;
}

const workspace = {
  async read(path) {
    const full = assertAllowed(path);
    try {
      return await NodeFSP.readFile(full, "utf8");
    } catch (error) {
      if (error && typeof error === "object" && "code" in error && error.code === "ENOENT")
        return null;
      throw error;
    }
  },
  async readBytes(path) {
    const full = assertAllowed(path);
    try {
      return new Uint8Array(await NodeFSP.readFile(full));
    } catch (error) {
      if (error && typeof error === "object" && "code" in error && error.code === "ENOENT")
        return null;
      throw error;
    }
  },
  async write(path, content) {
    if (runtimeMode === "read-only") throw new Error("Hand is in read-only mode.");
    const full = assertAllowed(path);
    await NodeFSP.mkdir(NodePath.dirname(full), { recursive: true });
    await NodeFSP.writeFile(full, content, "utf8");
  },
  async writeBytes(path, bytes, append) {
    if (runtimeMode === "read-only") throw new Error("Hand is in read-only mode.");
    const full = assertAllowed(path);
    await NodeFSP.mkdir(NodePath.dirname(full), { recursive: true });
    if (append) await NodeFSP.appendFile(full, bytes);
    else await NodeFSP.writeFile(full, bytes);
  },
  async remove(path) {
    if (runtimeMode === "read-only") throw new Error("Hand is in read-only mode.");
    const full = assertAllowed(path);
    await NodeFSP.rm(full, { force: true, recursive: true });
  },
  async run(request, signal) {
    if (runtimeMode === "read-only") {
      return {
        stdout: "",
        stderr: "Hand is in read-only mode.",
        exit_code: 1,
        truncated: false,
      };
    }
    const workdir = assertAllowed(request.cwd || cwd);
    const timeoutMs = Math.min(Math.max(1000, request.timeout_ms ?? defaultTimeoutMs), 900_000);
    return new Promise((resolve) => {
      const child = NodeChildProcess.spawn("bash", ["-lc", request.command], {
        cwd: workdir,
        env: { ...process.env, ...request.env },
        stdio: ["pipe", "pipe", "pipe"],
      });
      let stdout = "";
      let stderr = "";
      let total = 0;
      let truncated = false;
      const collect = (target, chunk) => {
        const text = chunk.toString("utf8");
        if (total + text.length > maxOutputBytes) {
          const room = Math.max(0, maxOutputBytes - total);
          if (room > 0) {
            if (target === "out") stdout += text.slice(0, room);
            else stderr += text.slice(0, room);
          }
          total = maxOutputBytes;
          truncated = true;
          return;
        }
        total += text.length;
        if (target === "out") stdout += text;
        else stderr += text;
      };
      child.stdout.on("data", (chunk) => collect("out", chunk));
      child.stderr.on("data", (chunk) => collect("err", chunk));
      if (request.stdin) child.stdin.write(request.stdin);
      child.stdin.end();
      const timer = setTimeout(() => {
        truncated = true;
        child.kill("SIGKILL");
      }, timeoutMs);
      const onAbort = () => child.kill("SIGKILL");
      signal?.addEventListener("abort", onAbort, { once: true });
      child.on("close", (code) => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        resolve({ stdout, stderr, exit_code: code ?? 1, truncated });
      });
      child.on("error", (error) => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        resolve({ stdout, stderr: error.message, exit_code: 1, truncated });
      });
    });
  },
};

class Socket extends WebSocket {
  decoder = new Remote.WireDecoder(maxFrameBytes);
  encoder = new Remote.WireEncoder();
  constructor(url) {
    super(url, {
      headers: { authorization: "Bearer " + token, [Remote.wireHeader]: Remote.wireProtocol },
      maxPayload: 8 * 1024 * 1024,
      handshakeTimeout: 10000,
    });
    let alive = true;
    const heartbeat = setInterval(() => {
      if (!alive) this.terminate();
      else if (this.readyState === WebSocket.OPEN) {
        alive = false;
        this.ping();
      }
    }, 25000);
    this.on("pong", () => {
      alive = true;
    });
    this.on("close", () => clearInterval(heartbeat));
  }
  send(bytes) {
    super.send(this.encoder.encodeBatch(this.decoder.decode(bytes)));
  }
}

const url = new URL("/machine", base);
url.protocol = base.protocol === "https:" ? "wss:" : "ws:";
url.searchParams.set("name", name);

const wasm = new URL(import.meta.resolve("nanocode-ts/nanocode_wasm.wasm"));
const hand = await Hand.connect(await WebAssembly.compile(NodeFS.readFileSync(wasm)), {
  url: url.href,
  name,
  cwd,
  workspace,
  maxFrameBytes,
  WebSocket: Socket,
  environment: { shell: "bash" },
  onStatus: ({ state, reason }) =>
    console.log(`[hand:${name}] ${state}${reason ? ` (${reason})` : ""}`),
});

for (const sig of ["SIGINT", "SIGTERM"]) {
  process.on(sig, () => {
    hand.close();
  });
}

await hand.closed;
