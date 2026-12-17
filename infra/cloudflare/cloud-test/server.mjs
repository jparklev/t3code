// Lazy persistent Linux container workspace for Cloudflare Containers (with warm package caches).
import { validCommand, validTimeout, unpack, downloadBytes } from "./commands.ts";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const PORT = Number(process.env.PORT || "8080") || 8080;
const MAX_OUTPUT_BYTES = 128_000;
const MAX_FS_BYTES = 4 * 1024 * 1024;
const NOBODY = 65534;
const dropPrivileges = typeof process.getuid === "function" && process.getuid() === 0;

const WORK_DIR = NodePath.join(NodeOS.tmpdir(), "t3-cloud-work");
const CACHE_DIR = NodePath.join(NodeOS.tmpdir(), "t3-cloud-cache");
const HOME_DIR = NodePath.join(CACHE_DIR, "home");
const TMP_DIR = NodePath.join(CACHE_DIR, "tmp");

const ensureDir = (dir) => {
  NodeFS.mkdirSync(dir, { recursive: true, mode: 0o700 });
  if (dropPrivileges) NodeFS.chownSync(dir, NOBODY, NOBODY);
  return dir;
};

const cache = (name) => {
  ensureDir(CACHE_DIR);
  return ensureDir(NodePath.join(CACHE_DIR, name));
};

ensureDir(WORK_DIR);
ensureDir(CACHE_DIR);
ensureDir(HOME_DIR);
ensureDir(TMP_DIR);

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

async function readBody(req, limit) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of req) {
    bytes += chunk.length;
    if (bytes > limit) throw Object.assign(new Error("Payload too large."), { status: 413 });
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

function chownTree(target) {
  if (!dropPrivileges) return;
  const stat = NodeFS.lstatSync(target);
  if (stat.isSymbolicLink()) return;
  NodeFS.chownSync(target, NOBODY, NOBODY);
  if (stat.isDirectory())
    for (const name of NodeFS.readdirSync(target)) chownTree(NodePath.join(target, name));
}

function resolveWorkPath(rawPath = ".") {
  const trimmed = String(rawPath || ".").trim();
  const rel =
    trimmed === "/workspace"
      ? "."
      : trimmed.startsWith("/workspace/")
        ? trimmed.slice("/workspace/".length)
        : trimmed.startsWith("/")
          ? trimmed.slice(1)
          : trimmed;
  const dest = NodePath.resolve(WORK_DIR, rel);
  if (dest !== WORK_DIR && !dest.startsWith(WORK_DIR + NodePath.sep))
    throw Object.assign(new Error("Path escapes workspace."), { status: 400 });
  return dest;
}

function runShellJob(command, cwdPath, abortSignal, seconds, stdin) {
  const workdir = resolveWorkPath(cwdPath || ".");
  if (!NodeFS.existsSync(workdir)) ensureDir(workdir);
  return new Promise((resolve) => {
    const out = [];
    const err = [];
    let total = 0;
    let truncated = false;
    let timedOut = false;
    let done = false;
    const hasStdin = typeof stdin === "string";
    const child = NodeChildProcess.spawn("bash", ["-c", command], {
      cwd: workdir,
      detached: true,
      stdio: [hasStdin ? "pipe" : "ignore", "pipe", "pipe"],
      ...(dropPrivileges ? { uid: NOBODY, gid: NOBODY } : {}),
      env: {
        PATH: "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        RUSTUP_HOME: "/usr/local/rustup",
        HOME: HOME_DIR,
        TMPDIR: TMP_DIR,
        CARGO_HOME: cache("cargo"),
        CARGO_TARGET_DIR: cache("target"),
        UV_CACHE_DIR: cache("uv-cache"),
        UV_PYTHON_INSTALL_DIR: cache("uv-python"),
        NPM_CONFIG_CACHE: cache("npm"),
        COREPACK_HOME: cache("corepack"),
        TERM: "dumb",
      },
    });
    if (hasStdin && child.stdin) {
      child.stdin.on("error", () => {});
      child.stdin.end(stdin, "utf8");
    }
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
      resolve(result);
    };
    const collect = (target) => (chunk) => {
      const remaining = MAX_OUTPUT_BYTES - total;
      if (remaining <= 0) {
        truncated = true;
        return;
      }
      if (chunk.length > remaining) {
        target.push(chunk.subarray(0, remaining));
        total += remaining;
        truncated = true;
        return;
      }
      target.push(chunk);
      total += chunk.length;
    };
    child.stdout.on("data", collect(out));
    child.stderr.on("data", collect(err));
    child.on("error", (error) => finish(fail(error.message)));
    child.on("close", (code, signal) => {
      const stderr = Buffer.concat(err).toString("utf8");
      finish({
        stdout: Buffer.concat(out).toString("utf8"),
        stderr: timedOut ? (stderr ? stderr + "\n" : "") + "Timed out." : stderr,
        exit_code: typeof code === "number" ? code : signal ? 128 : 1,
        truncated,
      });
    });
  });
}

async function handleFs(payload) {
  const op = payload?.op;
  const full = resolveWorkPath(payload?.path);
  if (op === "read") {
    try {
      return { text: await NodeFSP.readFile(full, "utf8") };
    } catch (error) {
      if (error?.code === "ENOENT") return { text: null };
      throw error;
    }
  }
  if (op === "readBytes") {
    try {
      const buf = await NodeFSP.readFile(full);
      return { bytesBase64: buf.toString("base64") };
    } catch (error) {
      if (error?.code === "ENOENT") return { bytesBase64: null };
      throw error;
    }
  }
  if (op === "write") {
    await NodeFSP.mkdir(NodePath.dirname(full), { recursive: true, mode: 0o700 });
    await NodeFSP.writeFile(full, String(payload.contents ?? ""), "utf8");
    chownTree(NodePath.dirname(full));
    return { ok: true };
  }
  if (op === "writeBytes") {
    const bytes = Buffer.from(String(payload.bytesBase64 ?? ""), "base64");
    await NodeFSP.mkdir(NodePath.dirname(full), { recursive: true, mode: 0o700 });
    if (payload.append) await NodeFSP.appendFile(full, bytes);
    else await NodeFSP.writeFile(full, bytes);
    chownTree(NodePath.dirname(full));
    return { ok: true };
  }
  if (op === "remove") {
    if (full === WORK_DIR)
      throw Object.assign(new Error("Cannot remove workspace root."), { status: 400 });
    await NodeFSP.rm(full, { force: true, recursive: true });
    return { ok: true };
  }
  throw Object.assign(new Error("Unknown fs operation."), { status: 400 });
}

NodeHttp.createServer(async (req, res) => {
  const url = new URL(req.url ?? "/", "http://runner.internal");
  if (req.method === "GET" && url.pathname === "/health") return json(res, 200, { ok: true });

  if (req.method === "POST" && url.pathname === "/sync") {
    try {
      const { files } = await unpack(await readBody(req, downloadBytes));
      let count = 0;
      for (const { path, bytes, mode } of files) {
        const dest = resolveWorkPath(path);
        NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o700 });
        NodeFS.writeFileSync(dest, bytes, { mode: mode & 0o111 ? 0o700 : 0o600 });
        count++;
      }
      chownTree(WORK_DIR);
      return json(res, 200, { ok: true, files: count });
    } catch (error) {
      return json(res, error?.status ?? 500, {
        ok: false,
        error: error?.message ?? "Sync failed.",
      });
    }
  }

  if (req.method === "POST" && url.pathname === "/fs") {
    try {
      const payload = JSON.parse((await readBody(req, MAX_FS_BYTES)).toString("utf8"));
      return json(res, 200, await handleFs(payload));
    } catch (error) {
      return json(res, error?.status ?? 500, { error: error?.message ?? "FS failed." });
    }
  }

  if (req.method === "POST" && url.pathname === "/run") {
    const abort = new AbortController();
    res.on("close", () => {
      if (!res.writableEnded) abort.abort();
    });
    try {
      const isJson = req.headers["content-type"]?.includes("application/json");
      let command = "";
      let cwdPath = ".";
      let seconds = 120;
      let stdin;
      if (isJson) {
        const payload = JSON.parse((await readBody(req, MAX_FS_BYTES)).toString("utf8"));
        command = String(payload?.command ?? "");
        cwdPath = String(payload?.cwd ?? ".");
        if (typeof payload?.stdin === "string") {
          if (Buffer.byteLength(payload.stdin, "utf8") > 64 * 1024)
            return json(res, 413, fail("stdin too large."));
          stdin = payload.stdin;
        }
        seconds = Math.min(
          Math.max(10, Math.ceil((Number(payload?.timeout_ms) || 120_000) / 1000)),
          900,
        );
      } else {
        command = String(req.headers["x-command"] ?? "");
        seconds = Number(req.headers["x-timeout"] ?? "");
        const { files } = await unpack(await readBody(req, downloadBytes));
        for (const { path, bytes, mode } of files) {
          const dest = resolveWorkPath(path);
          NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o700 });
          NodeFS.writeFileSync(dest, bytes, { mode: mode & 0o111 ? 0o700 : 0o600 });
        }
        chownTree(WORK_DIR);
      }
      if (!validCommand(command) || !validTimeout(seconds))
        return json(res, 400, fail("Invalid command or timeout."));
      return json(res, 200, await runShellJob(command, cwdPath, abort.signal, seconds, stdin));
    } catch (error) {
      return json(res, error?.status ?? 500, fail(error?.message ?? "Container error."));
    }
  }

  return json(res, 404, fail("Not found."));
}).listen(PORT, "0.0.0.0");
