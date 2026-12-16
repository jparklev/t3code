// Syncs upstream, tests and deploys when the Worker asks. The request carries only an id.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

const upstream = "https://github.com/pingdotgg/t3code.git";
const fork = "https://github.com/jparklev/t3code.git";
const branch = "cloudflare-do";
const base = new URL(process.argv[2]);
const { T3_ADMIN } = JSON.parse(
  NodeFS.readFileSync(NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/admin.json"), "utf8"),
);
if (base.protocol !== "https:" || !T3_ADMIN)
  throw new Error("Expected the HTTPS Worker origin and T3_ADMIN.");

async function api(result) {
  const response = await fetch(new URL("/admin/update", base), {
    method: result ? "POST" : "GET",
    redirect: "error",
    signal: AbortSignal.timeout(30000),
    headers: { authorization: "Bearer " + T3_ADMIN, "content-type": "application/json" },
    body: result && JSON.stringify(result),
  });
  if (!response.ok) throw new Error("Update API returned " + response.status);
  return result ? undefined : response.json();
}

const read = (dir, file) => NodeFS.readFileSync(NodePath.join(dir, file));
const schema = read(import.meta.dirname, "schema.json");
const config = read(import.meta.dirname, "wrangler.jsonc");

function release() {
  const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-update-"));
  const worker = NodePath.join(root, "infra/cloudflare");
  let stage = "",
    at = "";
  // Command output stays on this machine. Only the stage and commit are reported.
  const run = (name, cwd, command, capture) => {
    stage = name;
    const [file, ...args] = Array.isArray(command) ? command : command.split(" ");
    const { status, stdout } = NodeChildProcess.spawnSync(file, args, {
      cwd,
      encoding: "utf8",
      env: {
        HOME: NodeOS.homedir(),
        PATH: process.env.PATH,
        TMPDIR: NodeOS.tmpdir(),
        WRANGLER_SEND_METRICS: "false",
        GIT_TERMINAL_PROMPT: "0",
        CI: "1",
      },
      stdio: ["ignore", capture ? "pipe" : "inherit", "inherit"],
      timeout: 30 * 60000,
    });
    if (status !== 0) throw new Error("Command failed");
    return stdout?.trim();
  };
  // The live version's tag is the deployed commit, so a failed deployment is retried.
  const deployed = () => {
    const wrangler = (args) =>
      JSON.parse(
        run("Deployment check", import.meta.dirname, `pnpm exec wrangler ${args} --json`, true),
      );
    const { versions } = wrangler("deployments status -e hosted");
    return wrangler(`versions view ${versions[0].version_id} -e hosted`).annotations?.[
      "workers/tag"
    ];
  };
  try {
    run("Clone", root, `git clone --filter=blob:none --branch ${branch} ${fork} .`);
    run("Upstream fetch", root, `git fetch --no-tags ${upstream} main`);
    at = " for upstream " + run("Upstream fetch", root, "git rev-parse --short FETCH_HEAD", true);
    run("Merge", root, "git merge --no-edit FETCH_HEAD");
    const commit = run("Merge", root, "git rev-parse HEAD", true);
    at = " at " + commit.slice(0, 12) + at;
    if (deployed() === commit) return { ok: true, message: "Already current" + at };
    // Only the pinned local Wrangler and Git see host credentials. Build an archive without
    // Git metadata in a fresh container, then upload exactly the tested bundle.
    const out = NodePath.join(root, ".git", "bundle");
    NodeFS.mkdirSync(out);
    run("Archive", root, "git archive --output=.git/source.tar HEAD");
    run("Worker checks", root, [
      "docker",
      "run",
      "--rm",
      "--cpus=5",
      "--memory=8g",
      "-e",
      "CI=1",
      "-e",
      "WRANGLER_SEND_METRICS=false",
      "-v",
      root + "/.git/source.tar:/source.tar:ro",
      "-v",
      out + ":/out",
      "-w",
      "/repo",
      "node:26.14.0-slim",
      "sh",
      "-ec",
      `tar xf /source.tar
       npm install -g pnpm@12.26.0
       pnpm install --frozen-lockfile --ignore-scripts
       pnpm --dir infra/cloudflare run test
       pnpm exec effect-tsgo tsc --noEmit -p infra/cloudflare
       pnpm --dir infra/cloudflare run build -e hosted --outdir /out
       cp infra/cloudflare/schema.json /out/`,
    ]);
    stage = "Bundle validation";
    for (const entry of NodeFS.readdirSync(out, { withFileTypes: true })) {
      if (
        !entry.isFile() ||
        !/^(worker\.js(\.map)?|[a-f0-9]{40}-[a-z_]+\.wasm|README\.md|schema\.json)$/.test(
          entry.name,
        )
      )
        throw new Error("Unexpected build output");
    }
    if (!schema.equals(read(out, "schema.json")) || !config.equals(read(worker, "wrangler.jsonc")))
      return {
        ok: false,
        message: "Review the changed database schema or Worker configuration before deploying" + at,
      };
    // Without force, Git rejects this if the fork has moved.
    run("Push", root, `git push origin ${commit}:refs/heads/${branch}`);
    run("Deployment", import.meta.dirname, [
      "pnpm",
      "exec",
      "wrangler",
      "deploy",
      out + "/worker.js",
      "--config",
      "wrangler.jsonc",
      "-e",
      "hosted",
      "--no-bundle",
      "--secrets-file",
      NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/admin.json"),
      "--tag",
      commit,
    ]);
    stage = "Deployment verification";
    if (deployed() !== commit) throw new Error("Version mismatch");
    return { ok: true, message: "Deployed" + at };
  } catch {
    return { ok: false, message: stage + " failed" + at };
  } finally {
    NodeFS.rmSync(root, { recursive: true, force: true, maxRetries: 3 });
  }
}

// The Worker returns a request until it accepts the result, so a lost reply is sent again.
let result;
for (;;) {
  try {
    const job = await api();
    if (job) {
      if (job.id !== result?.id) {
        result = { id: job.id, ...release() };
        console.log(result.message);
      }
      await api(result);
    }
  } catch (error) {
    console.error(error.message);
  }
  await NodeTimersPromises.setTimeout(60000);
}
