// Move the shared environment to the version just deployed. Running turns finish on their own code.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodeTimersPromises from "node:timers/promises";

const origin = process.argv[2] ?? "https://t3-nanocode.jparklev.workers.dev";
const { T3_ADMIN } = JSON.parse(
  NodeFS.readFileSync(NodeOS.homedir() + "/.config/t3-cloudflare/admin.json", "utf8"),
);
const admin = (path, method) =>
  fetch(origin + "/admin/" + path, { method, headers: { authorization: "Bearer " + T3_ADMIN } });
const deployed = JSON.parse(
  NodeChildProcess.execFileSync("wrangler", ["deployments", "status", "-e", "hosted", "--json"]),
).versions[0].version_id;

for (let attempt = 0; attempt < 10; attempt++) {
  const { version } = await admin("status", "GET")
    .then((response) => response.json())
    .catch(() => ({}));
  if (version === deployed) {
    console.log("Live: " + version);
    process.exit();
  }
  // The restart drops this request too.
  await admin("reload", "POST").catch(() => {});
  await NodeTimersPromises.setTimeout(2000);
}
throw new Error("The environment did not move to " + deployed);
