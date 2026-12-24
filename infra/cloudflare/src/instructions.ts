import type { DurableObjectStorage } from "@cloudflare/workers-types";
import type { AgentToolsSkill } from "@t3tools/contracts/agentTools";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderSkill } from "@t3tools/contracts/server";
import { MemoryFileSystem, Mount, type FileSystem } from "nanocode-ts/bash";

export const HOME_ROOT = "/home/user/.agents";
export const PROJECT_DOC_SEPARATOR = "\n\n--- project-doc ---\n\n";
const MAX_DOC = 32 * 1024;
const HOME_KEY = "home:bundle";

export interface HomeBundle {
  readonly agentsMd?: string | undefined;
  readonly skills: Readonly<Record<string, string>>;
}

export type DiscoveredSkill = ServerProviderSkill & { readonly scope: "project" | "user" };

const safeSkillPath = (path: string) => {
  const parts = path.split("/");
  return (
    parts.length >= 2 &&
    !path.includes("\\") &&
    !path.includes("\0") &&
    /^[A-Za-z0-9._-]+$/.test(parts[0]!) &&
    parts.every((part) => part.length > 0 && part !== "." && part !== "..")
  );
};

export function parseHomeBundle(input: unknown): HomeBundle {
  if (!input || typeof input !== "object") throw new Error("Expected a JSON object.");
  const { agentsMd: rawDoc, skills: rawSkills } = input as { agentsMd?: unknown; skills?: unknown };
  const agentsMd = typeof rawDoc === "string" ? rawDoc.trim() : "";
  if (rawDoc != null && typeof rawDoc !== "string") throw new Error("agentsMd must be a string.");
  if (agentsMd.length > 64 * 1024) throw new Error("agentsMd exceeds 64 KiB.");
  const skills: Record<string, string> = {};
  let total = agentsMd.length;
  if (rawSkills != null) {
    if (typeof rawSkills !== "object" || Array.isArray(rawSkills))
      throw new Error("skills must be an object.");
    const entries = Object.entries(rawSkills as Record<string, unknown>);
    if (entries.length > 128) throw new Error("skills exceeds 128 files.");
    for (const [key, value] of entries) {
      if (!safeSkillPath(key) || typeof value !== "string" || value.length > 128 * 1024)
        throw new Error(`Invalid skill entry: ${key}`);
      if ((total += value.length) > 2 * 1024 * 1024) throw new Error("Home bundle exceeds 2 MiB.");
      skills[key] = value;
    }
  }
  return { ...(agentsMd ? { agentsMd } : {}), skills };
}

export const readHome = (storage: DurableObjectStorage): HomeBundle =>
  storage.kv.get<HomeBundle>(HOME_KEY) ?? { skills: {} };

export function writeHome(storage: DurableObjectStorage, bundle: HomeBundle): void {
  if (!bundle.agentsMd && Object.keys(bundle.skills).length === 0) storage.kv.delete(HOME_KEY);
  else storage.kv.put(HOME_KEY, bundle);
}

export function mountHome(base: FileSystem.FileSystem, home: HomeBundle): FileSystem.FileSystem {
  const files: Record<string, string> = {};
  if (home.agentsMd) files["/AGENTS.md"] = home.agentsMd;
  for (const [path, text] of Object.entries(home.skills)) files["/skills/" + path] = text;
  return Object.keys(files).length
    ? Mount.create(base, { mounts: { [HOME_ROOT]: MemoryFileSystem.create({ files }) } })
    : base;
}

function parseFrontmatter(content: string): Record<string, string> {
  const match = content.match(/^---\r?\n([\s\S]*?)\r?\n---(?:\r?\n|$)/);
  if (!match) return {};
  const lines = match[1]!.split(/\r?\n/);
  const out: Record<string, string> = {};
  for (let i = 0; i < lines.length; i++) {
    const kv = lines[i]!.match(/^([A-Za-z0-9_-]+):[ \t]*(.*)$/);
    if (!kv) continue;
    const [, key, raw] = kv;
    const val = raw!.trim();
    if (/^[>|]-?$/.test(val)) {
      const block: string[] = [];
      while (i + 1 < lines.length && /^[ \t]+/.test(lines[i + 1]!)) block.push(lines[++i]!.trim());
      out[key!] = block.join(val.startsWith("|") ? "\n" : " ").trim();
    } else if (val) {
      out[key!] = val.replace(/^(['"])(.*)\1$/, "$2");
    }
  }
  return out;
}

function toSkill(
  content: string,
  fallback: string,
  path: string,
  scope: "project" | "user",
): DiscoveredSkill {
  const meta = parseFrontmatter(content);
  return {
    name: meta.name?.trim() || fallback,
    path,
    scope,
    enabled: true,
    ...(meta.description?.trim() ? { description: meta.description.trim() } : {}),
    ...(meta["display-name"]?.trim() ? { displayName: meta["display-name"].trim() } : {}),
    ...(meta["short-description"]?.trim()
      ? { shortDescription: meta["short-description"].trim() }
      : {}),
    ...(meta["disable-model-invocation"] === "true" ? { userInvocationOnly: true } : {}),
    ...(meta["user-invocable"] === "false" ? { userInvocable: false } : {}),
  };
}

export function discoverHomeSkills(home: HomeBundle): DiscoveredSkill[] {
  return Object.entries(home.skills)
    .filter(([key]) => /^[^/]+\/SKILL\.md$/.test(key))
    .map(([key, text]) => toSkill(text, key.split("/")[0]!, `${HOME_ROOT}/skills/${key}`, "user"))
    .toSorted((a, b) => a.name.localeCompare(b.name));
}

export async function discoverProjectSkills(
  fs: Pick<FileSystem.FileSystem, "list" | "read">,
  root = "/workspace",
): Promise<DiscoveredSkill[]> {
  const decoder = new TextDecoder();
  const byName = new Map<string, DiscoveredSkill>();
  for (const rel of [".agents/skills", ".claude/skills"]) {
    const base = `${root === "/" ? "" : root}/${rel}`;
    for (const dir of await fs.list(base).catch(() => [])) {
      const path = `${base}/${dir}/SKILL.md`;
      const bytes = await fs.read(path).catch(() => null);
      if (!bytes) continue;
      const skill = toSkill(decoder.decode(bytes), dir, path, "project");
      if (!byName.has(skill.name)) byName.set(skill.name, skill);
    }
  }
  return Array.from(byName.values()).toSorted((a, b) => a.name.localeCompare(b.name));
}

export const mergeSkills = (
  project: readonly DiscoveredSkill[],
  user: readonly DiscoveredSkill[],
): DiscoveredSkill[] =>
  Array.from(new Map([...user, ...project].map((skill) => [skill.name, skill])).values()).toSorted(
    (a, b) => a.name.localeCompare(b.name),
  );

export const toAgentToolsSkills = (
  skills: readonly DiscoveredSkill[],
  providers: readonly ProviderInstanceId[],
): AgentToolsSkill[] =>
  skills.map(({ name, description }) => ({
    name,
    ...(description ? { description } : {}),
    providers: [...providers],
    settingsEnabled: true,
    enabled: true,
  }));

export async function resolveInstructions(
  fs: Pick<FileSystem.FileSystem, "list" | "read">,
  home: HomeBundle,
  root = "/workspace",
): Promise<string | undefined> {
  const decoder = new TextDecoder();
  let projectDoc: string | undefined;
  for (const file of ["AGENTS.override.md", "AGENTS.md", "CLAUDE.md"]) {
    const bytes = await fs.read(`${root === "/" ? "" : root}/${file}`).catch(() => null);
    const text = bytes ? decoder.decode(bytes.subarray(0, MAX_DOC)).trim() : "";
    if (text) {
      projectDoc = text;
      break;
    }
  }
  const globalDoc = home.agentsMd?.slice(0, MAX_DOC).trim() || undefined;
  const base = [globalDoc, projectDoc].filter(Boolean).join(PROJECT_DOC_SEPARATOR) || undefined;
  const skills = mergeSkills(
    await discoverProjectSkills(fs, root),
    discoverHomeSkills(home),
  ).filter((skill) => !skill.userInvocationOnly);
  if (!skills.length) return base;
  const index = [
    "Available skills (read the referenced SKILL.md before applying a matching skill):",
    ...skills.map((s) => `- ${s.name} (${s.path})${s.description ? `: ${s.description}` : ""}`),
  ].join("\n");
  return base ? `${base}\n\n${index}` : index;
}
