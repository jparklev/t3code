// Native Nanocode Hand: outbound WSS, zero open ports, root-confined workspace.
// Usage: node hand.mjs <Worker origin> [hand name]
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import { Hand, Remote } from "nanocode-ts";
import WebSocket from "ws";

const execFile = NodeUtil.promisify(NodeChildProcess.execFile);
const maxFrameBytes = 4 * 1024 * 1024;
const tokenFile = NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/machine");
const token =
  process.env.T3CODE_HAND_TOKEN?.trim() ||
  (NodeFS.existsSync(tokenFile) ? NodeFS.readFileSync(tokenFile, "utf8").trim() : "");
const origin = process.argv[2] ?? process.env.T3CODE_HAND_URL;
const name = process.argv[3] ?? process.env.T3CODE_HAND_NAME ?? NodeOS.hostname();
const readOnly = process.env.T3CODE_HAND_MODE === "read-only";

if (!origin || !token) throw new Error("Expected Worker origin and hand token.");
const base = new URL(origin);
if (base.protocol !== "https:" && base.hostname !== "127.0.0.1" && base.hostname !== "localhost")
  throw new Error("Expected an HTTPS Worker origin (or localhost for dev).");
if (!/^[\w.-]{1,64}$/.test(name)) throw new Error("Invalid hand name.");

const real = (p) => {
  try {
    return NodeFS.realpathSync(p);
  } catch {
    return p;
  }
};
const envRoots = (process.env.T3CODE_HAND_ROOTS ?? "")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);
const cwd = NodePath.resolve(process.env.T3CODE_HAND_CWD ?? envRoots[0] ?? process.cwd());
const roots = (envRoots.length ? envRoots : [cwd]).map((r) => real(NodePath.resolve(r)));

function assertAllowed(rawPath) {
  const full = NodePath.resolve(cwd, rawPath);
  let probe = full;
  while (!NodeFS.existsSync(probe) && probe !== NodePath.dirname(probe))
    probe = NodePath.dirname(probe);
  const canonical = NodePath.join(real(probe), NodePath.relative(probe, full));
  if (!roots.some((r) => canonical === r || canonical.startsWith(r + NodePath.sep)))
    throw new Error(`Path outside allowed hand roots: ${rawPath}`);
  return full;
}

const ignoreMissing = (error) => {
  if (error?.code === "ENOENT") return null;
  throw error;
};
const writable = (rawPath) => {
  if (readOnly) throw new Error("Hand is in read-only mode.");
  return assertAllowed(rawPath);
};

const workspace = {
  read: (p) => NodeFSP.readFile(assertAllowed(p), "utf8").catch(ignoreMissing),
  readBytes: (p) =>
    NodeFSP.readFile(assertAllowed(p))
      .then((b) => new Uint8Array(b))
      .catch(ignoreMissing),
  async write(p, text) {
    const full = writable(p);
    await NodeFSP.mkdir(NodePath.dirname(full), { recursive: true });
    await NodeFSP.writeFile(full, text, "utf8");
  },
  async writeBytes(p, bytes, append) {
    const full = writable(p);
    await NodeFSP.mkdir(NodePath.dirname(full), { recursive: true });
    await (append ? NodeFSP.appendFile(full, bytes) : NodeFSP.writeFile(full, bytes));
  },
  remove: (p) => NodeFSP.rm(writable(p), { force: true, recursive: true }),
  async run(request, signal) {
    if (readOnly)
      return { stdout: "", stderr: "Hand is in read-only mode.", exit_code: 1, truncated: false };
    const timeout = Math.min(Math.max(1000, request.timeout_ms ?? 120_000), 900_000);
    try {
      const { stdout, stderr } = await execFile("bash", ["-lc", request.command], {
        cwd: assertAllowed(request.cwd || cwd),
        env: { ...process.env, ...request.env },
        timeout,
        maxBuffer: 256 * 1024,
        signal,
      });
      return { stdout, stderr, exit_code: 0, truncated: false };
    } catch (error) {
      const code = typeof error?.code === "number" ? error.code : 1;
      const truncated = Boolean(
        error?.killed || error?.code === "ERR_CHILD_PROCESS_STDIO_MAXBUFFER",
      );
      return {
        stdout: error?.stdout ?? "",
        stderr: error?.stderr ?? error?.message ?? "Command failed.",
        exit_code: code,
        truncated,
      };
    }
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
    const beat = setInterval(() => {
      if (!alive) this.terminate();
      else if (this.readyState === WebSocket.OPEN) {
        alive = false;
        this.ping();
      }
    }, 25000);
    this.on("pong", () => (alive = true));
    this.on("close", () => clearInterval(beat));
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

for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, () => hand.close());
await hand.closed;
