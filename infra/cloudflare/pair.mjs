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
const response = await fetch(new URL("/admin/pair", base), {
  method: "POST",
  redirect: "error",
  headers: { authorization: "Bearer " + T3_ADMIN },
});
if (!response.ok) throw new Error("Pairing failed (" + response.status + ")");
const { token } = await response.json();
if (!token) throw new Error("Missing pairing token");
const result = NodeChildProcess.spawnSync(
  "open",
  [
    "-a",
    process.argv[3] ?? "T3 Code (Nightly)",
    buildPairingAppLink(base.origin + "/#token=" + token),
  ],
  { stdio: "ignore" },
);
if (result.status !== 0) throw new Error("Could not open T3 Code.");
