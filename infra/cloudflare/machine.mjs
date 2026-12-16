// A tools-only Nanocode Hand for a private T3 environment. No listening port or host shell.
// Usage: node machine.mjs <Worker origin> [machine name]
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import { Hand, Remote } from "nanocode-ts";
import WebSocket from "ws";

import { nativeCommand } from "./cloud-test/commands.ts";
const token = NodeFS.readFileSync(
  NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/machine"),
  "utf8",
).trim();
const base = new URL(process.argv[2]);
const name = process.argv[3] ?? NodeOS.hostname();
if ((base.protocol !== "https:" && base.hostname !== "127.0.0.1") || !token)
  throw new Error("Expected the HTTPS Worker origin and a machine token.");
if (!/^[\w.-]{1,64}$/.test(name))
  throw new Error("Use letters, digits, '.', '_' or '-' in the name.");
const execFile = NodeUtil.promisify(NodeChildProcess.execFile);

// The contents of the last accepted checkout, by hash.
let cache = new Map();
let busy = false;

async function test(job, signal) {
  const target = typeof job.command === "string" && nativeCommand(job.command);
  if (!target || job.files.length > 1024) throw new Error("Invalid test job");
  const { image, argv } = target;
  const missing = job.files.filter((f) => f.data === undefined && !cache.has(f.hash));
  if (missing.length) return { missing: missing.map((f) => f.hash) };
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-test-"));
  try {
    const next = new Map();
    let size = 0,
      changed = 0;
    for (const { path, hash, data } of job.files) {
      if (
        path.length > 512 ||
        path.split("/").some((part) => !part || part === "." || part === "..")
      )
        throw new Error("Invalid path");
      const bytes = data === undefined ? cache.get(hash) : Buffer.from(data, "base64");
      if (!bytes || NodeCrypto.createHash("sha256").update(bytes).digest("hex") !== hash)
        throw new Error("Invalid content");
      size += bytes.length;
      if (size > 2 * 1024 * 1024) throw new Error("Checkout too large");
      if (data !== undefined) changed++;
      next.set(hash, bytes);
      const file = NodePath.join(dir, path);
      NodeFS.mkdirSync(NodePath.dirname(file), { recursive: true });
      NodeFS.writeFileSync(file, bytes, { flag: "wx", mode: 0o600 });
    }
    const archive = NodeChildProcess.spawnSync("tar", ["--no-xattrs", "-C", dir, "-cf", "-", "."], {
      maxBuffer: 8 * 1024 * 1024,
      env: { PATH: process.env.PATH, COPYFILE_DISABLE: "1" },
    });
    if (archive.status !== 0) throw new Error("Could not pack checkout");
    cache = next;
    const container = NodePath.basename(dir);
    const running = execFile(
      "docker",
      [
        "run",
        "--rm",
        "--name",
        container,
        "--pull=never",
        "--network",
        "none",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--pids-limit",
        "128",
        "--memory",
        "1g",
        "--cpus",
        "2",
        "--user",
        "65534:65534",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,exec,nosuid,size=512m",
        "-e",
        "HOME=/tmp",
        "-e",
        "CARGO_HOME=/tmp/.cargo",
        "-w",
        "/tmp",
        "-i",
        image,
        "sh",
        "-c",
        'mkdir work && cd work && tar -xf - && timeout -k 2 30 "$@"',
        "sh",
        ...argv,
      ],
      { timeout: 38000, maxBuffer: 65536, signal },
    );
    running.child.stdin.on("error", () => {});
    running.child.stdin.end(archive.stdout);
    const result = await running.catch((error) => error);
    const code = result instanceof Error ? result.code : 0;
    // A Hand may have only the Node and Rust images. Let another target take this job.
    if (code === 125 && /No such image|Unable to find image/i.test(result.stderr))
      return { unavailable: "offline" };
    const exited = typeof code === "number";
    // Killing the Docker client can leave its container running.
    if (!exited) await execFile("docker", ["rm", "-f", container]).catch(() => {});
    console.log(job.command, "changed", changed, "of", job.files.length, "exit", code);
    return {
      output: {
        stdout: result.stdout ?? "",
        stderr: exited
          ? result.stderr
          : "Native test failed, timed out or exceeded the output limit.",
        exit_code: exited ? code : 1,
        truncated: !exited,
      },
    };
  } finally {
    NodeFS.rmSync(dir, { recursive: true, force: true });
  }
}

const maxFrameBytes = 4 * 1024 * 1024;
const denied = async () => {
  throw new Error("This machine only runs native tests.");
};

// Adds the credential and a heartbeat, which the Hand's own socket lacks.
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
  // The Hand's compressed frames depend on earlier ones, which the relay forgets when it
  // hibernates. Send them uncompressed so it can resume the stream.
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
  toolsOnly: true,
  // The Hand also publishes Nanocode's file and shell tools. Every one of them fails here.
  workspace: { read: denied, write: denied, remove: denied, run: denied },
  fetch: denied,
  maxFrameBytes,
  WebSocket: Socket,
  tools: {
    definitions: [
      {
        name: "native_test",
        description: "Run one fixed test command on a checkout in an offline container.",
        parameters: {
          type: "object",
          required: ["command", "files"],
          properties: {
            command: { type: "string" },
            files: { type: "array", items: { type: "object" } },
          },
        },
      },
    ],
    async call(tool, input, signal) {
      if (tool !== "native_test") return denied();
      if (busy) return { unavailable: "busy" };
      busy = true;
      try {
        return await test(input, signal);
      } finally {
        busy = false;
      }
    },
  },
  onStatus: ({ state, reason }) => console.log(name, state, reason ?? ""),
});
await hand.closed;
process.exit(1);
