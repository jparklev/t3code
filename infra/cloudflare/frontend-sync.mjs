#!/usr/bin/env node
// Push or pull the custom T3 Code frontend bundle via Cloudflare R2 (/machine/frontend).
//   Push (build host): node frontend-sync.mjs push [apps/web/dist]
//   Pull (Macs):       node frontend-sync.mjs pull [~/.local/share/t3-nanocode-frontend]
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeStream from "node:stream";
import * as NodeStreamPromises from "node:stream/promises";

const DEFAULT_URL = "https://t3-nanocode.jparklev.workers.dev";
const DEFAULT_DEST = NodePath.join(NodeOS.homedir(), ".local", "share", "t3-nanocode-frontend");
const CONFIG_DIR = NodePath.join(NodeOS.homedir(), ".config", "t3-cloudflare");

function readToken(preferAdmin) {
  if (process.env.T3_ADMIN) return process.env.T3_ADMIN.trim();
  if (!preferAdmin && process.env.T3_MACHINE) return process.env.T3_MACHINE.trim();
  const adminPath = NodePath.join(CONFIG_DIR, "admin.json");
  if (NodeFS.existsSync(adminPath)) {
    const json = JSON.parse(NodeFS.readFileSync(adminPath, "utf8"));
    const token = preferAdmin ? json.T3_ADMIN || json.T3_RELEASE : json.T3_MACHINE || json.T3_ADMIN;
    if (token) return String(token).trim();
  }
  const machinePath = NodePath.join(CONFIG_DIR, "machine");
  if (!preferAdmin && NodeFS.existsSync(machinePath))
    return NodeFS.readFileSync(machinePath, "utf8").trim();
  throw new Error(`Missing token in ${CONFIG_DIR} (set T3_ADMIN or T3_MACHINE)`);
}

const [cmd = "pull", targetArg] = process.argv.slice(2);
const baseUrl = (process.env.T3_CLOUDFLARE_URL || DEFAULT_URL).replace(/\/$/, "");
const endpoint = `${baseUrl}/machine/frontend`;

if (cmd === "push") {
  const distDir = NodePath.resolve(targetArg || "apps/web/dist");
  if (!NodeFS.existsSync(NodePath.join(distDir, "index.html"))) {
    throw new Error(`Missing index.html in ${distDir}`);
  }
  const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-fe-push-"));
  const tarball = NodePath.join(tmp, "bundle.tar.gz");
  try {
    NodeChildProcess.execFileSync("tar", ["--exclude=*.map", "-czf", tarball, "-C", distDir, "."], {
      stdio: "inherit",
    });
    const sha = NodeCrypto.createHash("sha256")
      .update(NodeFS.readFileSync(tarball))
      .digest("hex")
      .slice(0, 16);
    const res = await fetch(endpoint, {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${readToken(true)}`,
        "Content-Type": "application/gzip",
        "x-bundle-sha": sha,
      },
      body: NodeStream.Readable.toWeb(NodeFS.createReadStream(tarball)),
      duplex: "half",
    });
    if (!res.ok) throw new Error(`Upload failed (${res.status}): ${await res.text()}`);
    console.log(`pushed ${sha} -> ${endpoint}`);
  } finally {
    NodeFS.rmSync(tmp, { recursive: true, force: true });
  }
} else if (cmd === "pull") {
  const destDir = NodePath.resolve(targetArg || DEFAULT_DEST);
  const shaFile = NodePath.join(destDir, ".bundle-sha");
  const currentSha = NodeFS.existsSync(shaFile) ? NodeFS.readFileSync(shaFile, "utf8").trim() : "";
  const headers = { Authorization: `Bearer ${readToken(false)}` };
  if (currentSha) headers["If-None-Match"] = `"${currentSha}"`;
  const res = await fetch(endpoint, { headers });
  if (res.status === 304) {
    console.log(`up to date (${currentSha})`);
    process.exit(0);
  }
  if (!res.ok || !res.body) throw new Error(`Download failed (${res.status})`);
  const nextSha = (res.headers.get("x-bundle-sha") || "").trim();
  const parent = NodePath.dirname(destDir);
  NodeFS.mkdirSync(parent, { recursive: true });
  const stage = NodeFS.mkdtempSync(NodePath.join(parent, ".t3-fe-stage-"));
  const tarball = NodePath.join(stage, "bundle.tar.gz");
  const unpack = NodePath.join(stage, "dist");
  NodeFS.mkdirSync(unpack);
  try {
    await NodeStreamPromises.pipeline(
      NodeStream.Readable.fromWeb(res.body),
      NodeFS.createWriteStream(tarball),
    );
    NodeChildProcess.execFileSync("tar", ["-xzf", tarball, "-C", unpack], { stdio: "inherit" });
    if (!NodeFS.existsSync(NodePath.join(unpack, "index.html")))
      throw new Error("Bundle missing index.html");
    if (nextSha) NodeFS.writeFileSync(NodePath.join(unpack, ".bundle-sha"), nextSha + "\n");
    const backup = `${destDir}.old-${process.pid}`;
    if (NodeFS.existsSync(destDir)) NodeFS.renameSync(destDir, backup);
    try {
      NodeFS.renameSync(unpack, destDir);
    } catch (error) {
      if (NodeFS.existsSync(backup) && !NodeFS.existsSync(destDir))
        NodeFS.renameSync(backup, destDir);
      throw error;
    }
    const now = new Date();
    NodeFS.utimesSync(NodePath.join(destDir, "index.html"), now, now);
    NodeFS.rmSync(backup, { recursive: true, force: true });
    console.log(`updated ${destDir} (${nextSha || "ok"})`);
  } finally {
    NodeFS.rmSync(stage, { recursive: true, force: true });
  }
} else {
  console.error("Usage: frontend-sync.mjs [push <distDir> | pull <destDir>]");
  process.exit(2);
}
