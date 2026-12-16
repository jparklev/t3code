// Ephemeral Linux container runner for Cloudflare Containers (with normal package-install egress).
import { validCommand, validTimeout, unpack, downloadBytes } from "./commands.ts";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const PORT = Number(process.env.PORT || "8080") || 8080;
const MAX_OUTPUT_BYTES = 128_000;
const KILL_GRACE_MS = 2_000;
const NOBODY_UID = 65534;
const NOBODY_GID = 65534;

const dropPrivileges = typeof process.getuid === "function" && process.getuid() === 0;
let busy = false;

function json(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(payload),
    "cache-control": "no-store",
  });
  res.end(payload);
}

function failure(stderr, exitCode = 1, truncated = false) {
  return { stdout: "", stderr, exit_code: exitCode, truncated };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const contentLength = Number(req.headers["content-length"] ?? "0");
    if (Number.isFinite(contentLength) && contentLength > downloadBytes) {
      reject(Object.assign(new Error("Checkout too large."), { status: 413 }));
      req.resume();
      return;
    }
    const chunks = [];
    let bytes = 0;
    let done = false;
    req.on("data", (chunk) => {
      if (done) return;
      bytes += chunk.length;
      if (bytes > downloadBytes) {
        done = true;
        reject(Object.assign(new Error("Checkout too large."), { status: 413 }));
        req.resume();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (done) return;
      done = true;
      resolve(Buffer.concat(chunks));
    });
    req.on("error", (error) => {
      if (done) return;
      done = true;
      reject(error);
    });
  });
}

function chownTree(targetPath, uid, gid) {
  const stat = NodeFS.lstatSync(targetPath);
  if (stat.isSymbolicLink()) return;
  NodeFS.chownSync(targetPath, uid, gid);
  if (stat.isDirectory()) {
    for (const name of NodeFS.readdirSync(targetPath)) {
      chownTree(NodePath.join(targetPath, name), uid, gid);
    }
  }
}

function killProcessGroup(pid, signal) {
  if (!pid) return;
  try {
    process.kill(-pid, signal);
  } catch {
    // Process group already exited.
  }
}

function runShellJob(command, files, abortSignal, seconds) {
  const runDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-cloud-run-"));
  const workDir = NodePath.join(runDir, "work");
  const homeDir = NodePath.join(runDir, "home");
  const tmpDir = NodePath.join(runDir, "tmp");
  const cargoHomeDir = NodePath.join(runDir, "cargo");
  const targetDir = NodePath.join(runDir, "target");
  const uvCacheDir = NodePath.join(runDir, "uv-cache");

  try {
    for (const dir of [workDir, homeDir, tmpDir, cargoHomeDir, targetDir, uvCacheDir]) {
      NodeFS.mkdirSync(dir, { mode: 0o700 });
    }
    const workPrefix = workDir + NodePath.sep;
    for (const { path, bytes, mode } of files) {
      const dest = NodePath.resolve(workDir, path);
      if (!dest.startsWith(workPrefix)) {
        throw Object.assign(new Error("Path escapes workspace."), { status: 400 });
      }
      NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o700 });
      NodeFS.writeFileSync(dest, bytes, { flag: "wx", mode: mode & 0o111 ? 0o700 : 0o600 });
    }
    if (dropPrivileges) {
      NodeFS.chmodSync(runDir, 0o700);
      chownTree(runDir, NOBODY_UID, NOBODY_GID);
    }

    return new Promise((resolve) => {
      const stdoutChunks = [];
      const stderrChunks = [];
      let totalOutput = 0;
      let truncated = false;
      let timedOut = false;
      let settled = false;

      const child = NodeChildProcess.spawn("bash", ["-lc", command], {
        cwd: workDir,
        detached: true,
        stdio: ["ignore", "pipe", "pipe"],
        ...(dropPrivileges ? { uid: NOBODY_UID, gid: NOBODY_GID } : {}),
        env: {
          PATH: "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
          HOME: homeDir,
          TMPDIR: tmpDir,
          CARGO_HOME: cargoHomeDir,
          CARGO_TARGET_DIR: targetDir,
          UV_CACHE_DIR: uvCacheDir,
          UV_PYTHON_INSTALL_DIR: NodePath.join(homeDir, ".local/share/uv/python"),
          NPM_CONFIG_CACHE: NodePath.join(homeDir, ".npm"),
          COREPACK_HOME: NodePath.join(homeDir, ".corepack"),
          TERM: "dumb",
        },
      });

      const finish = (result) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutTimer);
        if (killTimer) clearTimeout(killTimer);
        abortSignal.removeEventListener("abort", onAbort);
        NodeFS.rmSync(runDir, { recursive: true, force: true });
        resolve(result);
      };

      let killTimer;
      const stop = () => {
        killProcessGroup(child.pid, "SIGTERM");
        killTimer = setTimeout(() => killProcessGroup(child.pid, "SIGKILL"), KILL_GRACE_MS);
      };
      const timeoutTimer = setTimeout(() => {
        timedOut = true;
        truncated = true;
        stop();
      }, seconds * 1000);
      const onAbort = () => {
        truncated = true;
        stop();
      };
      abortSignal.addEventListener("abort", onAbort, { once: true });

      const append = (chunks, chunk) => {
        if (totalOutput >= MAX_OUTPUT_BYTES) {
          truncated = true;
          return;
        }
        const room = MAX_OUTPUT_BYTES - totalOutput;
        if (chunk.length > room) {
          chunks.push(chunk.subarray(0, room));
          totalOutput = MAX_OUTPUT_BYTES;
          truncated = true;
          return;
        }
        chunks.push(chunk);
        totalOutput += chunk.length;
      };

      child.stdout.on("data", (chunk) => append(stdoutChunks, chunk));
      child.stderr.on("data", (chunk) => append(stderrChunks, chunk));
      child.on("error", (error) => finish(failure(error.message)));
      child.on("close", (code, signal) => {
        const stdout = Buffer.concat(stdoutChunks).toString("utf8");
        let stderr = Buffer.concat(stderrChunks).toString("utf8");
        if (timedOut) {
          stderr = `${stderr}${stderr ? "\n" : ""}Command timed out after ${seconds}s.`;
        } else if (signal) {
          stderr = `${stderr}${stderr ? "\n" : ""}Command terminated by signal ${signal}.`;
        }
        finish({ stdout, stderr, exit_code: code ?? 1, truncated });
      });
    });
  } catch (error) {
    NodeFS.rmSync(runDir, { recursive: true, force: true });
    throw error;
  }
}

const server = NodeHttp.createServer(async (req, res) => {
  if (req.method === "GET" && req.url === "/health") {
    json(res, 200, { ok: true });
    return;
  }
  if (req.method !== "POST" || req.url !== "/run") {
    json(res, 404, failure("Not found."));
    return;
  }
  if (busy) {
    json(res, 409, failure("Container busy."));
    return;
  }
  const command = typeof req.headers["x-command"] === "string" ? req.headers["x-command"] : "";
  const seconds = Number(req.headers["x-timeout"] ?? "0");
  if (!validCommand(command) || !validTimeout(seconds)) {
    json(res, 400, failure("Invalid command or timeout."));
    return;
  }
  busy = true;
  const controller = new AbortController();
  req.on("close", () => {
    if (!res.writableEnded) controller.abort();
  });
  try {
    const body = await readBody(req);
    const { files } = await unpack(body);
    const output = await runShellJob(command, files, controller.signal, seconds);
    json(res, 200, output);
  } catch (error) {
    const status = typeof error?.status === "number" ? error.status : 400;
    json(res, status, failure(error instanceof Error ? error.message : "Container run failed."));
  } finally {
    busy = false;
  }
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Cloud container runner listening on ${PORT}`);
});
