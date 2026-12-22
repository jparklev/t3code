// Native Nanocode Hand: outbound WSS, zero open ports, root-confined workspace.
// Usage: node hand.mjs <Worker origin> [hand name]
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";
import * as NodeUtil from "node:util";
import { Hand, Remote } from "nanocode-ts";
import WebSocket from "ws";

// The Hand runs as a child, so SIGHUP (`systemctl --user reload`) can start the code now on disk
// beside it. The relay lets threads finish on the old Hand before it closes that one.
if (!process.env.T3CODE_HAND_CHILD) {
  const hands = new Set();
  const start = () => {
    const child = NodeChildProcess.spawn(process.execPath, process.argv.slice(1), {
      env: { ...process.env, T3CODE_HAND_CHILD: "1" },
      stdio: "inherit",
    });
    hands.add(child);
    child.on("exit", (code) => {
      hands.delete(child);
      if (!hands.size) process.exit(code ?? 1);
    });
  };
  process.on("SIGHUP", start);
  for (const sig of ["SIGINT", "SIGTERM"])
    process.on(sig, () => hands.forEach((child) => child.kill(sig)));
  start();
  await new Promise(() => {});
}

const maxFrameBytes = 4 * 1024 * 1024;
const home = NodeOS.homedir();
const tokenFile = NodePath.join(home, ".config/t3-cloudflare/machine");
const token =
  process.env.T3CODE_HAND_TOKEN?.trim() ||
  (NodeFS.existsSync(tokenFile) ? NodeFS.readFileSync(tokenFile, "utf8").trim() : "");
const origin = process.argv[2] ?? process.env.T3CODE_HAND_URL;
const name = process.argv[3] ?? process.env.T3CODE_HAND_NAME ?? NodeOS.hostname();
const readOnly = process.env.T3CODE_HAND_MODE === "read-only";
const sandbox = process.env.T3CODE_HAND_SANDBOX ?? "";
const useBwrap = sandbox === "bwrap";
const useSeatbelt = sandbox === "seatbelt";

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
if ((useBwrap || useSeatbelt) && roots.some((r) => r === real(home)))
  throw new Error("Refusing to bind entire HOME under sandbox; list explicit project dirs.");

const safeBaseEnv = Object.fromEntries(
  Object.entries(process.env).filter(([k]) => !k.startsWith("T3CODE_HAND_")),
);

const toolchainDirs = [
  ".cargo",
  ".rustup",
  ".foundry",
  ".foundry-zksync",
  ".svm",
  ".local",
  ".cache",
  ".elan",
  ".zksync",
  ".npm",
];

function bwrapArgs(workdir, command) {
  const args = [
    "--unshare-pid",
    "--die-with-parent",
    "--ro-bind",
    "/",
    "/",
    "--dev",
    "/dev",
    "--proc",
    "/proc",
    "--tmpfs",
    "/tmp",
    "--tmpfs",
    home,
  ];
  for (const rel of toolchainDirs) {
    const dir = NodePath.join(home, rel);
    if (NodeFS.existsSync(dir)) args.push("--bind", dir, dir);
  }
  const gitconfig = NodePath.join(home, ".gitconfig");
  if (NodeFS.existsSync(gitconfig)) args.push("--ro-bind", gitconfig, gitconfig);
  const gitConfigDir = NodePath.join(home, ".config/git");
  if (NodeFS.existsSync(gitConfigDir)) args.push("--ro-bind", gitConfigDir, gitConfigDir);
  const ghConfigDir = NodePath.join(home, ".config/gh");
  if (NodeFS.existsSync(ghConfigDir)) args.push("--ro-bind", ghConfigDir, ghConfigDir);
  const handShare = NodePath.join(home, ".local/share/t3-cloudflare");
  if (NodeFS.existsSync(handShare)) args.push("--tmpfs", handShare);
  for (const root of roots) {
    if (NodeFS.existsSync(root)) args.push("--bind", root, root);
  }
  args.push("--chdir", workdir, "bash", "-c", command);
  return args;
}

const sbplString = (p) => JSON.stringify(p);

function seatbeltProfile() {
  const realHome = real(home);
  const allowSubpaths = [...roots];
  for (const rel of [
    ...toolchainDirs,
    "Library/Caches",
    "Library/pnpm",
    "Library/Application Support/svm",
  ]) {
    const dir = NodePath.join(home, rel);
    if (NodeFS.existsSync(dir)) allowSubpaths.push(real(dir));
  }
  const lines = [
    "(version 1)",
    "(allow default)",
    `(deny file-read-data file-write* (subpath ${sbplString(realHome)}))`,
    ...allowSubpaths.map((p) => `(allow file-read-data file-write* (subpath ${sbplString(p)}))`),
  ];
  const gitconfig = NodePath.join(home, ".gitconfig");
  if (NodeFS.existsSync(gitconfig))
    lines.push(`(allow file-read-data (literal ${sbplString(real(gitconfig))}))`);
  const gitConfigDir = NodePath.join(home, ".config/git");
  if (NodeFS.existsSync(gitConfigDir))
    lines.push(`(allow file-read-data (subpath ${sbplString(real(gitConfigDir))}))`);
  const ghConfigDir = NodePath.join(home, ".config/gh");
  if (NodeFS.existsSync(ghConfigDir))
    lines.push(`(allow file-read-data (subpath ${sbplString(real(ghConfigDir))}))`);
  const handShare = NodePath.join(home, ".local/share/t3-cloudflare");
  if (NodeFS.existsSync(handShare))
    lines.push(`(deny file-read-data file-write* (subpath ${sbplString(real(handShare))}))`);
  return lines.join("\n");
}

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

const run = NodeUtil.promisify(NodeChildProcess.execFile);
const gib = (bytes) => Math.round((bytes / 2 ** 30) * 10) / 10;
// What sets this machine apart, so agents can send each part of a job to the right one.
const about = {
  // oxlint-disable-next-line t3code/no-global-process-runtime -- A standalone script, without Effect.
  cpu: `${NodeOS.cpus()[0]?.model.trim()}, ${NodeOS.platform()} ${NodeOS.arch()}`,
  tools: NodeChildProcess.execFileSync("bash", [
    "-c",
    `for tool in forge cargo bazel lake uv node pnpm ffmpeg agent-browser ardia google-chrome nvidia-smi; do
       command -v $tool >/dev/null && echo $tool
     done
     [ -w /var/run/docker.sock ] && echo docker
     # macOS has an xcodebuild command even without Xcode.
     xcode-select -p 2>/dev/null | grep -q Xcode && echo xcode
     [ -d "/Applications/Google Chrome.app" ] && echo google-chrome
     true`,
  ])
    .toString()
    .trim()
    .split("\n"),
};
// Lasting facts agents write down: which accounts are signed in, which apps and data are here.
const notesPath = NodePath.join(NodeOS.homedir(), ".config/t3-machine.md");
async function load() {
  const total = NodeOS.totalmem();
  // macOS reports only untouched pages as free, so ask it how much it could reclaim.
  const free =
    // oxlint-disable-next-line t3code/no-global-process-runtime -- A standalone script, without Effect.
    NodeOS.platform() === "darwin"
      ? (total * Number(/(\d+)%/.exec((await run("memory_pressure", ["-Q"])).stdout)[1])) / 100
      : NodeOS.freemem();
  const disk = await NodeFSP.statfs(cwd);
  return {
    ...about,
    notes: (await NodeFSP.readFile(notesPath, "utf8").catch(() => "")).slice(0, 4000),
    cores: NodeOS.cpus().length,
    load1m: Math.round(NodeOS.loadavg()[0] * 10) / 10,
    memoryGiB: gib(total),
    freeGiB: gib(free),
    diskFreeGiB: gib(disk.bavail * disk.bsize),
  };
}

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
    const workdir = assertAllowed(request.cwd || cwd);
    const timeout = Math.min(Math.max(1000, request.timeout_ms ?? 120_000), 900_000);
    const [bin, args] = useBwrap
      ? ["bwrap", bwrapArgs(workdir, request.command)]
      : useSeatbelt
        ? ["sandbox-exec", ["-p", seatbeltProfile(), "bash", "-c", request.command]]
        : ["bash", ["-c", request.command]];
    return new Promise((resolve) => {
      const child = NodeChildProcess.spawn(bin, args, {
        cwd: workdir,
        env: { ...safeBaseEnv, ...request.env },
        detached: true,
        stdio: ["ignore", "pipe", "pipe"],
      });
      const maxBytes = 256 * 1024;
      let stdout = "";
      let stderr = "";
      let outBytes = 0;
      let errBytes = 0;
      let truncated = false;
      let timedOut = false;
      let aborted = false;
      let forceKill;
      const killGroup = (sig) => {
        if (!child.pid) return;
        try {
          process.kill(-child.pid, sig);
        } catch {
          try {
            child.kill(sig);
          } catch {}
        }
      };
      const terminate = () => {
        killGroup("SIGTERM");
        forceKill = setTimeout(() => killGroup("SIGKILL"), 3000);
        forceKill.unref?.();
      };
      const onChunk = (isErr) => (chunk) => {
        const used = isErr ? errBytes : outBytes;
        const left = maxBytes - used;
        if (left <= 0) {
          truncated = true;
          return;
        }
        const slice = chunk.byteLength > left ? chunk.subarray(0, left) : chunk;
        if (slice.byteLength < chunk.byteLength) truncated = true;
        const text = slice.toString("utf8");
        if (isErr) {
          errBytes += slice.byteLength;
          stderr += text;
        } else {
          outBytes += slice.byteLength;
          stdout += text;
        }
      };
      child.stdout?.on("data", onChunk(false));
      child.stderr?.on("data", onChunk(true));
      const timer = setTimeout(() => {
        timedOut = true;
        terminate();
      }, timeout);
      const onAbort = () => {
        aborted = true;
        terminate();
      };
      if (signal?.aborted) onAbort();
      else signal?.addEventListener("abort", onAbort, { once: true });
      let settled = false;
      const finish = (code, errMsg) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (forceKill) clearTimeout(forceKill);
        signal?.removeEventListener("abort", onAbort);
        if (timedOut) {
          const note = `Command timed out after ${timeout}ms (process group terminated).`;
          resolve({
            stdout,
            stderr: stderr ? `${stderr}\n${note}` : note,
            exit_code: 124,
            truncated,
          });
          return;
        }
        if (aborted) {
          resolve({ stdout, stderr: stderr || "Command aborted.", exit_code: 130, truncated });
          return;
        }
        resolve({
          stdout,
          stderr: errMsg ? (stderr ? `${stderr}\n${errMsg}` : errMsg) : stderr,
          exit_code: typeof code === "number" ? code : 1,
          truncated,
        });
      };
      child.once("error", (err) => finish(1, err?.message ?? "Command failed."));
      child.once("close", (code) => finish(code));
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
  addEventListener(type, listener, options) {
    if (type !== "message") return super.addEventListener(type, listener, options);
    super.addEventListener(
      type,
      (event) => {
        if (event.data === "ping") {
          // The Worker drops a Hand that answers late, so a slow measurement is left out.
          return void Promise.race([load(), NodeTimersPromises.setTimeout(1000)])
            .catch(() => undefined)
            .then((now) => super.send("pong" + (now ? JSON.stringify(now) : "")));
        }
        if (typeof event.data === "string" && event.data.startsWith("gate_run:")) {
          void (async () => {
            let id = "";
            try {
              const req = JSON.parse(event.data.slice("gate_run:".length));
              id = String(req?.id ?? "");
              const res = await workspace.run({
                command: String(req?.command ?? ""),
                timeout_ms: Math.min(Math.max(1000, Number(req?.timeout_ms) || 15_000), 300_000),
              });
              const output = [res.stdout, res.stderr]
                .filter(Boolean)
                .join("\n")
                .slice(0, Number(req?.max_chars) || 4000);
              super.send("gate_res:" + JSON.stringify({ id, exitCode: res.exit_code, output }));
            } catch (error) {
              super.send(
                "gate_res:" +
                  JSON.stringify({
                    id,
                    exitCode: 1,
                    output: error instanceof Error ? error.message : String(error),
                  }),
              );
            }
          })();
          return;
        }
        if (typeof event.data === "string" && event.data.startsWith("read_bytes:")) {
          void (async () => {
            let id = "";
            try {
              const req = JSON.parse(event.data.slice("read_bytes:".length));
              id = String(req?.id ?? "");
              const full = assertAllowed(String(req?.path ?? ""));
              const stat = await NodeFSP.stat(full);
              if (!stat.isFile()) throw new Error("Not a regular file.");
              if (stat.size > maxFrameBytes)
                throw new Error(`File exceeds ${maxFrameBytes} bytes.`);
              const buf = await NodeFSP.readFile(full);
              super.send(
                "read_bytes_res:" + JSON.stringify({ id, base64: buf.toString("base64") }),
              );
            } catch (error) {
              super.send(
                "read_bytes_res:" +
                  JSON.stringify({
                    id,
                    error: error instanceof Error ? error.message : String(error),
                  }),
              );
            }
          })();
          return;
        }
        if (typeof listener === "function") listener(event);
        else listener?.handleEvent(event);
      },
      options,
    );
  }
  send(bytes) {
    super.send(this.encoder.encodeBatch(this.decoder.decode(bytes)));
  }
}

const url = new URL("/machine", base);
url.protocol = base.protocol === "https:" ? "wss:" : "ws:";
url.searchParams.set("name", name);
url.searchParams.set("probe", "1");
url.searchParams.set("started", String(Date.now()));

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
