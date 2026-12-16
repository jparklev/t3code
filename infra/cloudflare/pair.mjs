import * as NodeReadlinePromises from "node:readline/promises";
import * as NodeTimersPromises from "node:timers/promises";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeOS from "node:os";
import { buildPairingAppLink } from "../../packages/shared/src/remote.ts";

const base = new URL(process.argv[2]);
const { T3_ADMIN } = JSON.parse(
  NodeFS.readFileSync(NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/admin.json"), "utf8"),
);
if (base.protocol !== "https:" || !T3_ADMIN)
  throw new Error("Expected the HTTPS Worker origin and T3_ADMIN.");
async function admin(path, method = "POST", body) {
  const response = await fetch(new URL(path, base), {
    method,
    redirect: "error",
    headers: {
      authorization: "Bearer " + T3_ADMIN,
      ...(body !== undefined ? { "content-type": "application/json" } : {}),
    },
    ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
  });
  if (!response.ok) throw new Error("Request failed (" + response.status + ")");
  return response.json();
}
if (process.argv[3] === "--antigravity" || process.argv[3] === "--claude") {
  const provider = process.argv[3].slice(2);
  const started = await admin("/admin/" + provider, "POST", {});
  if (started.authorization_url) {
    console.log("Open:", started.authorization_url);
    const rl = NodeReadlinePromises.createInterface({
      input: process.stdin,
      output: process.stdout,
    });
    const code = (await rl.question("Paste callback code or URL: ")).trim();
    rl.close();
    const completed = await admin("/admin/" + provider, "POST", { code });
    console.log(provider, completed.state);
  } else {
    console.log(provider, started.state);
  }
  process.exit(0);
}
if (process.argv[3] === "--codex") {
  let status = await admin("/admin/codex");
  if (status.state === "pending") {
    console.log("Visit", status.verification_url, "and enter", status.user_code);
    while (status.state === "pending") {
      await NodeTimersPromises.setTimeout(Math.max(1000, status.poll_after_ms));
      status = await admin("/admin/codex", "GET");
    }
  }
  if (status.state !== "authenticated") throw new Error("Codex login expired.");
  console.log("Codex is signed in.");
  process.exit(0);
}
const app = process.argv[3] ?? "T3 Code (Nightly)";
const slot = process.argv[4];
const query = slot
  ? "?app=" + encodeURIComponent(slot)
  : app === "T3 Code (Nightly)"
    ? ""
    : "?app=" + encodeURIComponent(app);
const { token } = await admin("/admin/pair" + query);
if (!token) throw new Error("Missing pairing token");
const result = NodeChildProcess.spawnSync(
  "open",
  ["-a", app, buildPairingAppLink(base.origin + "/#token=" + token)],
  { stdio: "ignore" },
);
if (result.status !== 0) throw new Error("Could not open T3 Code.");
