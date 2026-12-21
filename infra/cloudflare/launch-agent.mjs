// Keeps Cloudflare Hand and custom frontend sync running under launchd on macOS.
// Usage: node launch-agent.mjs install hand <Worker origin> [hand name]
//        node launch-agent.mjs install frontend
//        node launch-agent.mjs uninstall hand|frontend
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

const [action, role, origin, name] = process.argv.slice(2);
if (
  !NodeFS.existsSync("/bin/launchctl") ||
  !["install", "uninstall"].includes(action ?? "") ||
  !["hand", "frontend"].includes(role ?? "")
)
  throw new Error("On macOS, use: install|uninstall hand|frontend [origin] [name]");

const home = NodeOS.homedir();
const label = "com.jparklev.t3-cloudflare-" + role;
const domain = "gui/" + process.getuid();
const service = domain + "/" + label;
const plist = NodePath.join(home, "Library/LaunchAgents", label + ".plist");
const log = NodePath.join(home, "Library/Logs/t3-cloudflare-" + role + ".log");
const launchctl = (...args) =>
  NodeChildProcess.spawnSync("/bin/launchctl", args, { encoding: "utf8" });
const loaded = () => launchctl("print", service).status === 0;

async function unload() {
  if (!loaded()) return;
  launchctl("bootout", service);
  for (let i = 0; loaded(); i++) {
    if (i === 60) throw new Error(label + " did not stop.");
    await NodeTimersPromises.setTimeout(500);
  }
}

async function install() {
  const pathEnv = [
    NodePath.dirname(process.execPath),
    "/opt/homebrew/bin",
    NodePath.join(home, ".local/bin"),
    "/usr/local/bin",
    "/usr/bin",
    "/bin",
  ];
  let programArguments;
  let schedule;
  if (role === "hand") {
    const url = new URL(origin);
    if (url.protocol !== "https:" && url.hostname !== "127.0.0.1")
      throw new Error("Expected an HTTPS Worker origin.");
    const token = NodePath.join(home, ".config/t3-cloudflare/machine");
    const stat = NodeFS.statSync(token);
    if (!stat.size || stat.uid !== process.getuid() || stat.mode & 0o077)
      throw new Error("Expected a mode-600 Hand token at " + token);
    programArguments = [process.execPath, "hand.mjs", url.origin, name ?? NodeOS.hostname()];
    schedule = { KeepAlive: true, ThrottleInterval: 10 };
  } else {
    programArguments = [process.execPath, "frontend-sync.mjs", "pull"];
    schedule = { StartInterval: 900 };
  }
  const xml = NodeChildProcess.execFileSync(
    "/usr/bin/plutil",
    ["-convert", "xml1", "-o", "-", "-"],
    {
      input: JSON.stringify({
        Label: label,
        WorkingDirectory: import.meta.dirname,
        ProgramArguments: programArguments,
        EnvironmentVariables: { HOME: home, PATH: [...new Set(pathEnv)].join(":") },
        RunAtLoad: true,
        ...schedule,
        StandardOutPath: log,
        StandardErrorPath: log,
      }),
    },
  );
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
  console.log("Removed", label + ".");
}
