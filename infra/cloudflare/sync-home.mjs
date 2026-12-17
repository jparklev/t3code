import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const home = NodeOS.homedir();
const config = await NodeFSP.readFile(
  NodePath.join(home, ".config/t3-cloudflare/admin.json"),
  "utf8",
)
  .then((text) => JSON.parse(text))
  .catch(() => ({}));
const admin = process.env.T3_ADMIN ?? config.T3_ADMIN;
const baseUrl = (
  process.env.T3_CLOUDFLARE_URL ?? "https://t3-nanocode.jparklev.workers.dev"
).replace(/\/$/, "");
if (!admin) throw new Error("Set T3_ADMIN or configure ~/.config/t3-cloudflare/admin.json");

let agentsMd;
for (const path of [
  process.env.T3_AGENTS_MD,
  NodePath.join(home, ".nanocode/AGENTS.override.md"),
  NodePath.join(home, ".nanocode/AGENTS.md"),
  NodePath.join(home, ".codex/AGENTS.md"),
  NodePath.join(home, ".claude/CLAUDE.md"),
].filter(Boolean)) {
  const text = await NodeFSP.readFile(path, "utf8").catch(() => "");
  if (text.trim()) {
    agentsMd = text.trim();
    break;
  }
}

const skills = {};
const SKIP_DIRS = new Set(["node_modules", "__pycache__", "dist", "build"]);
async function collect(dir, prefix) {
  for (const entry of await NodeFSP.readdir(dir, { withFileTypes: true }).catch(() => [])) {
    if (entry.name.startsWith(".") || (entry.isDirectory() && SKIP_DIRS.has(entry.name))) continue;
    const full = NodePath.join(dir, entry.name);
    const rel = `${prefix}/${entry.name}`;
    if (entry.isDirectory()) await collect(full, rel);
    else if (entry.isFile() && !(rel in skills)) {
      const text = await NodeFSP.readFile(full, "utf8").catch(() => undefined);
      if (text !== undefined) skills[rel] = text;
    }
  }
}
for (const root of [".nanocode/skills", ".agents/skills", ".claude/skills"]) {
  const base = NodePath.join(home, root);
  for (const entry of await NodeFSP.readdir(base, { withFileTypes: true }).catch(() => [])) {
    const dir = NodePath.join(base, entry.name);
    if (!entry.name.startsWith(".") && entry.isDirectory()) {
      const ok = await NodeFSP.stat(NodePath.join(dir, "SKILL.md")).then(
        (s) => s.isFile(),
        () => false,
      );
      if (ok) await collect(dir, entry.name);
    }
  }
}

const response = await fetch(`${baseUrl}/admin/home`, {
  method: "PUT",
  headers: { Authorization: `Bearer ${admin}`, "Content-Type": "application/json" },
  body: JSON.stringify({ ...(agentsMd ? { agentsMd } : {}), skills }),
});
if (!response.ok) throw new Error(`Sync failed (${response.status}): ${await response.text()}`);
console.log(await response.json());
