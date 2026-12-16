// An outbound test adapter for a private T3 environment. No listening port or host shell.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import WebSocket from "ws";

const tests = new Map([
  ["cargo test", ["rust:1-slim", "cargo test --offline"]],
  ["node --test", ["node:24-slim", "node --test"]],
]);
const token = NodeFS.readFileSync(
  NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/machine"),
  "utf8",
).trim();
const base = new URL(process.argv[2]);
if (base.protocol !== "https:" || !token)
  throw new Error("Expected the HTTPS Worker origin and a machine token.");
const run = NodeChildProcess.spawnSync;

function test(job, cache) {
  const target = tests.get(job.command);
  if (!target || job.files.length > 1024) throw new Error("Invalid test job");
  const [image, command] = target;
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
    const archive = run("tar", ["--no-xattrs", "-C", dir, "-cf", "-", "."], {
      maxBuffer: 8 * 1024 * 1024,
      env: { PATH: process.env.PATH, COPYFILE_DISABLE: "1" },
    });
    if (archive.status !== 0) throw new Error("Could not pack checkout");
    const result = run(
      "docker",
      [
        "run",
        "--rm",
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
        "mkdir work && cd work && tar -xf - && timeout -k 2 30 " + command,
      ],
      { input: archive.stdout, timeout: 38000, maxBuffer: 65536, encoding: "utf8" },
    );
    console.log(job.command, "changed", changed, "of", job.files.length, "exit", result.status);
    return {
      next,
      result: {
        stdout: result.stdout ?? "",
        stderr: result.error
          ? "Native test failed, timed out or exceeded the output limit."
          : result.stderr,
        exit_code: result.status ?? 1,
        truncated: !!result.error,
      },
    };
  } finally {
    NodeFS.rmSync(dir, { recursive: true, force: true });
  }
}

function connect() {
  const socket = new WebSocket(new URL("/machine", base).href.replace(/^https:/, "wss:"), {
    headers: { authorization: "Bearer " + token },
    maxPayload: 4 * 1024 * 1024,
    handshakeTimeout: 10000,
  });
  let cache = new Map();
  let alive = true;
  const heartbeat = setInterval(() => {
    if (!alive) socket.terminate();
    else if (socket.readyState === WebSocket.OPEN) {
      alive = false;
      socket.ping();
    }
  }, 25000);
  socket.on("open", () => console.log("Connected to", base.host));
  socket.on("pong", () => {
    alive = true;
  });
  socket.on("message", (message) => {
    try {
      const job = JSON.parse(message.toString());
      const { next, result } = test(job, cache);
      cache = next;
      socket.send(JSON.stringify({ id: job.id, result }));
    } catch {
      socket.close(1008, "Invalid native test request");
    }
  });
  socket.on("error", () => socket.terminate());
  socket.on("close", () => {
    clearInterval(heartbeat);
    setTimeout(connect, 5000);
  });
}
connect();
