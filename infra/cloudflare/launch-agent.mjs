// Keeps an adapter running under launchd for the signed-in Mac user.
// Usage: node launch-agent.mjs install machine <Worker origin> [machine name]
//        node launch-agent.mjs install peer <Worker origin> [environment ID] [scratch root]
//        node launch-agent.mjs uninstall machine|peer
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

const [action, role, origin, ...rest] = process.argv.slice(2);
const roles = {
  machine: { script: "machine.mjs", credential: "machine", extra: 1 },
  peer: { script: "peer.ts", credential: "agent", extra: 2 },
};
const adapter = Object.hasOwn(roles, role ?? "") ? roles[role] : undefined;
if (!NodeFS.existsSync("/bin/launchctl") || !adapter || !["install", "uninstall"].includes(action))
  throw new Error("On a Mac, use install or uninstall, then machine or peer.");

const home = NodeOS.homedir();
const label = "com.t3-cloudflare." + role;
const domain = "gui/" + process.getuid();
const service = domain + "/" + label;
const plist = NodePath.join(home, "Library/LaunchAgents", label + ".plist");
const log = NodePath.join(home, "Library/Logs/t3-cloudflare", role + ".log");
const launchctl = (...args) =>
  NodeChildProcess.spawnSync("/bin/launchctl", args, { encoding: "utf8" });
const loaded = () => launchctl("print", service).status === 0;

// bootout returns before the job is gone, and bootstrap fails until then.
async function unload() {
  if (!loaded()) return;
  launchctl("bootout", service);
  for (let i = 0; loaded(); i++) {
    if (i === 60) throw new Error(label + " did not stop.");
    await NodeTimersPromises.setTimeout(500);
  }
}

async function install() {
  const url = new URL(origin);
  if (
    url.href !== url.origin + "/" ||
    (url.protocol !== "https:" && url.hostname !== "127.0.0.1") ||
    rest.length > adapter.extra
  )
    throw new Error("Expected the HTTPS Worker origin and the adapter's own arguments.");
  if (role === "peer" && rest[1] && !NodePath.isAbsolute(rest[1]))
    throw new Error("Expected an absolute scratch root.");
  const credential = NodePath.join(home, ".config/t3-cloudflare", adapter.credential);
  const stat = NodeFS.statSync(credential);
  if (!stat.size || stat.uid !== process.getuid() || stat.mode & 0o077)
    throw new Error("Expected your own mode-600 credential at " + credential);

  // The current Node comes first. Homebrew's is the fallback if an upgrade removes it.
  const paths = [NodePath.dirname(process.execPath), "/opt/homebrew/bin"];
  if (role === "machine") {
    const docker = (process.env.PATH ?? "")
      .split(":")
      .find((dir) => NodePath.isAbsolute(dir) && NodeFS.existsSync(NodePath.join(dir, "docker")));
    if (!docker) throw new Error("Docker is not on PATH.");
    paths.push(docker);
  }
  paths.push("/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin");
  const env = { HOME: home, PATH: [...new Set(paths)].join(":") };
  if (
    role === "machine" &&
    NodeChildProcess.spawnSync("docker", ["version"], { env, stdio: "ignore" }).status !== 0
  )
    throw new Error("Docker does not answer with the environment launchd will use.");

  const definition = JSON.stringify({
    Label: label,
    ProgramArguments: [
      "/usr/bin/env",
      "node",
      NodePath.join(import.meta.dirname, adapter.script),
      url.origin,
      // The adapter defaults to the hostname, which can change with the network.
      ...(role === "machine" ? [rest[0] ?? NodeOS.hostname()] : rest),
    ],
    WorkingDirectory: import.meta.dirname,
    EnvironmentVariables: env,
    RunAtLoad: true,
    KeepAlive: true,
    ThrottleInterval: 10,
    Umask: 0o077,
    StandardOutPath: log,
    StandardErrorPath: log,
  });
  const xml = NodeChildProcess.execFileSync(
    "/usr/bin/plutil",
    ["-convert", "xml1", "-o", "-", "-"],
    { input: definition },
  );
  NodeFS.mkdirSync(NodePath.dirname(log), { recursive: true, mode: 0o700 });
  NodeFS.closeSync(NodeFS.openSync(log, "a", 0o600));
  NodeFS.chmodSync(log, 0o600);
  NodeFS.mkdirSync(NodePath.dirname(plist), { recursive: true });
  await unload();
  NodeFS.rmSync(plist, { force: true });
  NodeFS.writeFileSync(plist, xml, { flag: "wx", mode: 0o600 });
  const result = launchctl("bootstrap", domain, plist);
  if (result.status !== 0) throw new Error("launchd refused " + label + ": " + result.stderr);
  console.log("Installed", label + ". Log:", log);
}

if (action === "install") await install();
else {
  await unload();
  NodeFS.rmSync(plist, { force: true });
  console.log("Removed", label + ". Credentials, settings and the log remain.");
}
