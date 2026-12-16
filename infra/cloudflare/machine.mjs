// A tools-only Nanocode Hand for a private T3 environment. No listening port or host shell.
// Usage: node machine.mjs <Worker origin> [machine name]
import * as NodeChildProcess from "node:child_process";

import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import { Hand, Remote } from "nanocode-ts";
import WebSocket from "ws";

import { nativeCommand, validTimeout, unpack, downloadBytes } from "./cloud-test/commands.ts";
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
  const { timeoutSeconds: seconds, ticket } = job;
  if (!target || !validTimeout(seconds) || !/^[-a-f0-9]{36}$/.test(ticket))
    throw new Error("Invalid test job");
  const { image, argv } = target;
  // A Hand may have only the Node and Rust images. Let another target take this job.
  const inspected = await execFile("docker", [
    "image",
    "inspect",
    "--format",
    "{{.Architecture}}",
    image,
  ]).catch(() => null);
  if (!inspected) return { unavailable: "offline" };
  const response = await fetch(new URL("/machine/checkout", base), {
    method: "POST",
    redirect: "error",
    signal,
    headers: {
      Authorization: "Bearer " + ticket,
      "Content-Type": "application/json",
      "X-Arch": inspected.stdout.trim(),
    },
    body: JSON.stringify([...cache.keys()]),
  });
  if (!response.ok) throw new Error("Checkout unavailable");
  const pieces = [];
  let length = 0;
  for await (const piece of response.body) {
    length += piece.length;
    if (length > downloadBytes) throw new Error("Checkout too large");
    pieces.push(piece);
  }
  const { files, cache: next } = await unpack(Buffer.concat(pieces), cache);
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-test-"));
  try {
    let count = 0;
    for (const { path, bytes, mode } of files) {
      const file = NodePath.join(dir, path);
      NodeFS.mkdirSync(NodePath.dirname(file), { recursive: true });
      NodeFS.writeFileSync(file, bytes, { flag: "wx", mode: mode & 0o111 ? 0o700 : 0o600 });
      count++;
    }
    console.log(job.command, "checkout", count, "files,", length, "wire bytes");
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
        image.startsWith("t3-python:") ? "4g" : "1g",
        "--cpus",
        "2",
        "--user",
        "65534:65534",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,exec,nosuid,size=" + (image.startsWith("t3-python:") ? "3g" : "512m"),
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
        'mkdir work && cd work && tar -xf - && timeout -k 2 "$@"',
        "sh",
        String(seconds),
        ...argv,
      ],
      { timeout: (seconds + 10) * 1000, maxBuffer: 65536, signal },
    );
    running.child.stdin.on("error", () => {});
    const archive = NodeChildProcess.spawn("tar", ["--no-xattrs", "-C", dir, "-cf", "-", "."], {
      env: { PATH: process.env.PATH, COPYFILE_DISABLE: "1" },
      stdio: ["ignore", "pipe", "ignore"],
    });
    archive.stdout.pipe(running.child.stdin, { end: false });
    archive.on("error", () => running.child.stdin.destroy());
    archive.on("close", (code) => {
      if (code === 0) running.child.stdin.end();
      else running.child.stdin.destroy();
    });
    const result = await running.catch((error) => error);
    const code = result instanceof Error ? result.code : 0;
    const exited = typeof code === "number";
    // Killing the Docker client can leave its container running.
    if (!exited) await execFile("docker", ["rm", "-f", container]).catch(() => {});
    console.log(job.command, "exit", code);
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
          required: ["command", "ticket", "timeoutSeconds"],
          properties: {
            command: { type: "string" },
            ticket: { type: "string" },
            timeoutSeconds: { type: "integer" },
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
