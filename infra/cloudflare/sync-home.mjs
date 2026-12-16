import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const home = NodeOS.homedir();
const configPath = NodePath.join(home, ".config/t3-cloudflare/admin.json");
const config = await NodeFSP.readFile(configPath, "utf8")
  .then((text) => JSON.parse(text))
  .catch(() => ({}));
const admin = process.env.T3_ADMIN ?? config.T3_ADMIN;
const baseUrl = (
  process.env.T3_CLOUDFLARE_URL ?? "https://t3-nanocode.jparklev.workers.dev"
).replace(/\/$/, "");
if (!admin) throw new Error("Set T3_ADMIN or configure ~/.config/t3-cloudflare/admin.json");

const instructionCandidates = [
  process.env.T3_AGENTS_MD,
  NodePath.join(home, ".nanocode/AGENTS.override.md"),
  NodePath.join(home, ".nanocode/AGENTS.md"),
  NodePath.join(home, ".codex/AGENTS.md"),
  NodePath.join(home, ".claude/CLAUDE.md"),
].filter(Boolean);

let agentsMd;
for (const path of instructionCandidates) {
  const text = await NodeFSP.readFile(path, "utf8").catch(() => undefined);
  if (text?.trim()) {
    agentsMd = text.trim();
    console.log(`Loaded global instructions from ${path}`);
    break;
  }
}

const skillRoots = [
  NodePath.join(home, ".nanocode/skills"),
  NodePath.join(home, ".agents/skills"),
  NodePath.join(home, ".claude/skills"),
];

const skills = {};
async function collect(dir, prefix) {
  const entries = await NodeFSP.readdir(dir, { withFileTypes: true }).catch(() => []);
  for (const entry of entries) {
    if (entry.name.startsWith(".")) continue;
    const full = NodePath.join(dir, entry.name);
    const rel = `${prefix}/${entry.name}`;
    if (entry.isDirectory()) {
      await collect(full, rel);
    } else if (entry.isFile()) {
      const text = await NodeFSP.readFile(full, "utf8").catch(() => undefined);
      if (text !== undefined && !(rel in skills)) skills[rel] = text;
    }
  }
}

for (const root of skillRoots) {
  const entries = await NodeFSP.readdir(root, { withFileTypes: true }).catch(() => []);
  for (const entry of entries) {
    if (entry.name.startsWith(".") || !entry.isDirectory()) continue;
    const skillDir = NodePath.join(root, entry.name);
    const hasSkill = await NodeFSP.stat(NodePath.join(skillDir, "SKILL.md"))
      .then((stat) => stat.isFile())
      .catch(() => false);
    if (!hasSkill) continue;
    await collect(skillDir, entry.name);
  }
}

const response = await fetch(`${baseUrl}/admin/home`, {
  method: "PUT",
  headers: {
    Authorization: `Bearer ${admin}`,
    "Content-Type": "application/json",
  },
  body: JSON.stringify({ ...(agentsMd ? { agentsMd } : {}), skills }),
});
if (!response.ok) throw new Error(`Sync failed (${response.status}): ${await response.text()}`);
console.log(await response.json());
