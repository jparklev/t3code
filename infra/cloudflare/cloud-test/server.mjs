// Ephemeral offline test runner service for Cloudflare Containers.
// Zero external dependencies; executes only `cargo test --offline` or `node --test`.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const PORT = Number(process.env.PORT || "8080") || 8080;
const MAX_BODY_BYTES = 4 * 1024 * 1024;
const MAX_FILES = 1024;
const MAX_PATH_LENGTH = 512;
const MAX_CHECKOUT_BYTES = 2 * 1024 * 1024;
const MAX_OUTPUT_BYTES = 65_536;
const TEST_TIMEOUT_MS = 30_000;
const KILL_GRACE_MS = 2_000;
const NOBODY_UID = 65534;
const NOBODY_GID = 65534;

const COMMANDS = new Map([
  ["cargo test", ["cargo", ["test", "--offline"]]],
  ["node --test", ["node", ["--test"]]],
]);

const SHA256_HEX = /^[0-9a-f]{64}$/;
const BASE64_RE = /^[A-Za-z0-9+/]*={0,2}$/;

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
    if (Number.isFinite(contentLength) && contentLength > MAX_BODY_BYTES) {
      reject(Object.assign(new Error("Request body exceeds 4 MiB limit."), { status: 413 }));
      req.resume();
      return;
    }
    const chunks = [];
    let bytes = 0;
    let done = false;
    req.on("data", (chunk) => {
      if (done) return;
      bytes += chunk.length;
      if (bytes > MAX_BODY_BYTES) {
        done = true;
        reject(Object.assign(new Error("Request body exceeds 4 MiB limit."), { status: 413 }));
        req.resume();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (done) return;
      done = true;
      resolve(Buffer.concat(chunks).toString("utf8"));
    });
    req.on("error", (error) => {
      if (done) return;
      done = true;
      reject(error);
    });
  });
}

function validateAndDecodeJob(body) {
  if (!body || typeof body !== "object") {
    throw Object.assign(new Error("Invalid JSON payload."), { status: 400 });
  }
  const { command, files } = body;
  if (typeof command !== "string" || !COMMANDS.has(command)) {
    throw Object.assign(new Error("Only 'cargo test' and 'node --test' are allowed."), {
      status: 400,
    });
  }
  if (!Array.isArray(files) || files.length > MAX_FILES) {
    throw Object.assign(new Error("Too many files or invalid file manifest."), { status: 400 });
  }
  const seen = new Set();
  const decoded = [];
  let totalBytes = 0;
  for (const entry of files) {
    if (!entry || typeof entry !== "object") {
      throw Object.assign(new Error("Invalid file entry."), { status: 400 });
    }
    const { path, hash, data } = entry;
    if (
      typeof path !== "string" ||
      path.length === 0 ||
      path.length > MAX_PATH_LENGTH ||
      path.includes("\0") ||
      path.includes("\\") ||
      path.split("/").some((part) => !part || part === "." || part === "..")
    ) {
      throw Object.assign(new Error("Invalid file path."), { status: 400 });
    }
    if (seen.has(path)) {
      throw Object.assign(new Error("Duplicate file path."), { status: 400 });
    }
    seen.add(path);
    if (typeof hash !== "string" || !SHA256_HEX.test(hash)) {
      throw Object.assign(new Error("Invalid file hash."), { status: 400 });
    }
    if (typeof data !== "string" || data.length % 4 !== 0 || !BASE64_RE.test(data)) {
      throw Object.assign(new Error("Invalid base64 file data."), { status: 400 });
    }
    const bytes = Buffer.from(data, "base64");
    totalBytes += bytes.length;
    if (totalBytes > MAX_CHECKOUT_BYTES) {
      throw Object.assign(new Error("Native test checkout exceeds 2 MiB."), { status: 400 });
    }
    const actualHash = NodeCrypto.createHash("sha256").update(bytes).digest("hex");
    if (actualHash !== hash) {
      throw Object.assign(new Error("File hash mismatch."), { status: 400 });
    }
    decoded.push({ path, bytes });
  }
  return { target: COMMANDS.get(command), files: decoded };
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

function runTestJob(target, files, abortSignal) {
  const [bin, args] = target;
  const runDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-cloud-test-"));
  const workDir = NodePath.join(runDir, "work");
  const homeDir = NodePath.join(runDir, "home");
  const tmpDir = NodePath.join(runDir, "tmp");
  const cargoHomeDir = NodePath.join(runDir, "cargo");
  const targetDir = NodePath.join(runDir, "target");

  try {
    for (const dir of [workDir, homeDir, tmpDir, cargoHomeDir, targetDir]) {
      NodeFS.mkdirSync(dir, { mode: 0o700 });
    }
    const workPrefix = workDir + NodePath.sep;
    for (const { path, bytes } of files) {
      const dest = NodePath.resolve(workDir, path);
      if (!dest.startsWith(workPrefix)) {
        throw Object.assign(new Error("Path escapes workspace."), { status: 400 });
      }
      NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o700 });
      NodeFS.writeFileSync(dest, bytes, { flag: "wx", mode: 0o600 });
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

      const env = {
        PATH: "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        HOME: homeDir,
        TMPDIR: tmpDir,
        CARGO_HOME: cargoHomeDir,
        CARGO_TARGET_DIR: targetDir,
        CARGO_NET_OFFLINE: "true",
        RUSTUP_HOME: "/usr/local/rustup",
        NO_COLOR: "1",
        RUST_BACKTRACE: "0",
      };

      const spawnOptions = {
        cwd: workDir,
        env,
        shell: false,
        detached: true,
        stdio: ["ignore", "pipe", "pipe"],
        ...(dropPrivileges ? { uid: NOBODY_UID, gid: NOBODY_GID } : {}),
      };

      const child = NodeChildProcess.spawn(bin, args, spawnOptions);

      let killTimer;
      const finish = (result) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutTimer);
        clearTimeout(killTimer);
        abortSignal.removeEventListener("abort", onAbort);
        killProcessGroup(child.pid, "SIGKILL");
        try {
          NodeFS.rmSync(runDir, { recursive: true, force: true });
        } catch {
          // Best-effort cleanup; container VM is also destroyed after this request.
        }
        resolve(result);
      };

      const onAbort = () => {
        killProcessGroup(child.pid, "SIGKILL");
        finish(failure("Native test request aborted.", 1, false));
      };
      abortSignal.addEventListener("abort", onAbort, { once: true });

      const timeoutTimer = setTimeout(() => {
        timedOut = true;
        killProcessGroup(child.pid, "SIGTERM");
        killTimer = setTimeout(() => killProcessGroup(child.pid, "SIGKILL"), KILL_GRACE_MS);
      }, TEST_TIMEOUT_MS);

      const collect = (chunks) => (chunk) => {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        const remaining = MAX_OUTPUT_BYTES - totalOutput;
        if (remaining <= 0) {
          truncated = true;
          return;
        }
        if (buf.length > remaining) {
          chunks.push(buf.subarray(0, remaining));
          totalOutput = MAX_OUTPUT_BYTES;
          truncated = true;
          return;
        }
        chunks.push(buf);
        totalOutput += buf.length;
      };

      child.stdout.on("data", collect(stdoutChunks));
      child.stderr.on("data", collect(stderrChunks));

      child.on("error", (error) => {
        finish(failure(error instanceof Error ? error.message : "Failed to start test runner."));
      });

      child.on("close", (code, sig) => {
        const stdout = Buffer.concat(stdoutChunks).toString("utf8");
        let stderr = Buffer.concat(stderrChunks).toString("utf8");
        if (timedOut) {
          const note = "Native test timed out after 30s.";
          stderr = stderr ? `${stderr}\n${note}` : note;
          finish({ stdout, stderr, exit_code: 124, truncated: true });
          return;
        }
        const exitCode = typeof code === "number" ? code : sig ? 128 : 1;
        finish({ stdout, stderr, exit_code: exitCode, truncated });
      });
    });
  } catch (error) {
    try {
      NodeFS.rmSync(runDir, { recursive: true, force: true });
    } catch {
      // Ignore cleanup error on early validation failure.
    }
    throw error;
  }
}

const server = NodeHttp.createServer(async (req, res) => {
  const url = new URL(req.url || "/", "http://runner.internal");
  if (
    req.method === "GET" &&
    (url.pathname === "/" || url.pathname === "/ping" || url.pathname === "/health")
  ) {
    res.writeHead(200, { "content-type": "text/plain", "cache-control": "no-store" });
    res.end("ok");
    return;
  }
  if (req.method !== "POST" || url.pathname !== "/run") {
    json(res, 404, failure("Not found."));
    return;
  }
  if (busy) {
    json(res, 409, failure("Cloud test runner busy."));
    return;
  }
  busy = true;
  const controller = new AbortController();
  res.on("close", () => {
    if (!res.writableEnded) controller.abort();
  });
  try {
    const raw = await readBody(req);
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch {
      json(res, 400, failure("Invalid JSON body."));
      return;
    }
    const { target, files } = validateAndDecodeJob(parsed);
    const output = await runTestJob(target, files, controller.signal);
    if (!res.writableEnded) json(res, 200, output);
  } catch (error) {
    const status = typeof error?.status === "number" ? error.status : 500;
    const message = error instanceof Error ? error.message : "Cloud test execution failed.";
    if (!res.writableEnded) json(res, status, failure(message));
  } finally {
    busy = false;
  }
});

server.requestTimeout = 40_000;
server.headersTimeout = 10_000;

server.listen(PORT, "0.0.0.0", () => {
  console.log(`cloud-test runner listening on :${PORT}`);
});

for (const signal of ["SIGTERM", "SIGINT"]) {
  process.on(signal, () => {
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 1_000).unref();
  });
}
