// Ephemeral Linux container runner for Cloudflare Containers (with normal package-install egress).
import { validCommand, validTimeout, unpack, downloadBytes } from "./commands.ts";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const PORT = Number(process.env.PORT || "8080") || 8080;
const MAX_OUTPUT_BYTES = 128_000;
const NOBODY = 65534;
const dropPrivileges = typeof process.getuid === "function" && process.getuid() === 0;
let busy = false;

const fail = (stderr, exit_code = 1, truncated = false) => ({
  stdout: "",
  stderr,
  exit_code,
  truncated,
});

function json(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(payload),
    "cache-control": "no-store",
  });
  res.end(payload);
}

async function readBody(req) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of req) {
    bytes += chunk.length;
    if (bytes > downloadBytes)
      throw Object.assign(new Error("Checkout too large."), { status: 413 });
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

function chownTree(target) {
  const stat = NodeFS.lstatSync(target);
  if (stat.isSymbolicLink()) return;
  NodeFS.chownSync(target, NOBODY, NOBODY);
  if (stat.isDirectory())
    for (const name of NodeFS.readdirSync(target)) chownTree(NodePath.join(target, name));
}

const CACHE_DIR = NodePath.join(NodeOS.tmpdir(), "t3-cloud-cache");
const cache = (name) => {
  const dir = NodePath.join(CACHE_DIR, name);
  NodeFS.mkdirSync(dir, { recursive: true, mode: 0o700 });
  if (dropPrivileges) {
    NodeFS.chownSync(CACHE_DIR, NOBODY, NOBODY);
    NodeFS.chownSync(dir, NOBODY, NOBODY);
  }
  return dir;
};

function runShellJob(command, files, abortSignal, seconds) {
  const runDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-cloud-run-"));
  const dir = (name) => NodePath.join(runDir, name);
  const workDir = dir("work");
  try {
    for (const name of ["work", "home", "tmp"]) NodeFS.mkdirSync(dir(name), { mode: 0o700 });
    for (const { path, bytes, mode } of files) {
      const dest = NodePath.resolve(workDir, path);
      if (!dest.startsWith(workDir + NodePath.sep))
        throw Object.assign(new Error("Path escapes workspace."), { status: 400 });
      NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o700 });
      NodeFS.writeFileSync(dest, bytes, { flag: "wx", mode: mode & 0o111 ? 0o700 : 0o600 });
    }
    if (dropPrivileges) {
      NodeFS.chmodSync(runDir, 0o700);
      chownTree(runDir);
    }
    return new Promise((resolve) => {
      const out = [];
      const err = [];
      let total = 0;
      let truncated = false;
      let timedOut = false;
      let done = false;
      const child = NodeChildProcess.spawn("bash", ["-c", command], {
        cwd: workDir,
        detached: true,
        stdio: ["ignore", "pipe", "pipe"],
        ...(dropPrivileges ? { uid: NOBODY, gid: NOBODY } : {}),
        env: {
          PATH: "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
          RUSTUP_HOME: "/usr/local/rustup",
          HOME: dir("home"),
          TMPDIR: dir("tmp"),
          CARGO_HOME: cache("cargo"),
          CARGO_TARGET_DIR: cache("target"),
          UV_CACHE_DIR: cache("uv-cache"),
          UV_PYTHON_INSTALL_DIR: cache("uv-python"),
          NPM_CONFIG_CACHE: cache("npm"),
          COREPACK_HOME: cache("corepack"),
          TERM: "dumb",
        },
      });
      const killGroup = (sig) => {
        try {
          if (child.pid) process.kill(-child.pid, sig);
        } catch {}
      };
      let killTimer;
      const stop = () => {
        killGroup("SIGTERM");
        killTimer = setTimeout(() => killGroup("SIGKILL"), 2_000);
      };
      const timer = setTimeout(() => {
        timedOut = truncated = true;
        stop();
      }, seconds * 1000);
      const onAbort = () => {
        truncated = true;
        stop();
      };
      abortSignal.addEventListener("abort", onAbort, { once: true });
      const finish = (result) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        clearTimeout(killTimer);
        abortSignal.removeEventListener("abort", onAbort);
        NodeFS.rmSync(runDir, { recursive: true, force: true });
        resolve(result);
      };
      const collect = (chunks) => (chunk) => {
        const room = MAX_OUTPUT_BYTES - total;
        if (room <= 0) return (truncated = true);
        chunks.push(chunk.length > room ? chunk.subarray(0, room) : chunk);
        total += Math.min(chunk.length, room);
        if (chunk.length > room) truncated = true;
      };
      child.stdout.on("data", collect(out));
      child.stderr.on("data", collect(err));
      child.on("error", (e) => finish(fail(e.message)));
      child.on("close", (code, sig) => {
        const stdout = Buffer.concat(out).toString("utf8");
        let stderr = Buffer.concat(err).toString("utf8");
        if (timedOut) stderr = `${stderr}${stderr ? "\n" : ""}Command timed out after ${seconds}s.`;
        else if (sig) stderr = `${stderr}${stderr ? "\n" : ""}Command terminated by signal ${sig}.`;
        finish({ stdout, stderr, exit_code: code ?? 1, truncated });
      });
    });
  } catch (error) {
    NodeFS.rmSync(runDir, { recursive: true, force: true });
    throw error;
  }
}

NodeHttp.createServer(async (req, res) => {
  if (req.method === "GET" && req.url === "/health") return json(res, 200, { ok: true });
  if (req.method !== "POST" || req.url !== "/run") return json(res, 404, fail("Not found."));
  if (busy) return json(res, 409, fail("Container busy."));
  const command = typeof req.headers["x-command"] === "string" ? req.headers["x-command"] : "";
  const seconds = Number(req.headers["x-timeout"] ?? "0");
  if (!validCommand(command) || !validTimeout(seconds))
    return json(res, 400, fail("Invalid command or timeout."));
  busy = true;
  const controller = new AbortController();
  req.on("close", () => !res.writableEnded && controller.abort());
  try {
    const { files } = await unpack(await readBody(req));
    json(res, 200, await runShellJob(command, files, controller.signal, seconds));
  } catch (error) {
    const status = typeof error?.status === "number" ? error.status : 400;
    json(res, status, fail(error instanceof Error ? error.message : "Container run failed."));
  } finally {
    busy = false;
  }
}).listen(PORT, "0.0.0.0", () => console.log(`Cloud container runner listening on ${PORT}`));
