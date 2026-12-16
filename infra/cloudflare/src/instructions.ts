import type { DurableObjectStorage } from "@cloudflare/workers-types";
import type { AgentToolsSkill, ProviderInstanceId, ServerProviderSkill } from "@t3tools/contracts";
import { MemoryFileSystem, Mount, type FileSystem } from "nanocode-ts/bash";

export const HOME_ROOT = "/home/user/.agents";
export const PROJECT_DOC_SEPARATOR = "\n\n--- project-doc ---\n\n";
const MAX_INSTRUCTION_BYTES = 32 * 1024;
const MAX_HOME_FILES = 128;
const MAX_HOME_FILE_BYTES = 128 * 1024;
const MAX_HOME_TOTAL_BYTES = 2 * 1024 * 1024;
const HOME_KEY = "home:bundle";

export interface HomeBundle {
  readonly agentsMd?: string | undefined;
  readonly skills: Readonly<Record<string, string>>;
}

export interface DiscoveredSkill {
  readonly name: string;
  readonly description?: string | undefined;
  readonly path: string;
  readonly scope: "project" | "user";
  readonly displayName?: string | undefined;
  readonly shortDescription?: string | undefined;
  readonly userInvocationOnly?: boolean | undefined;
  readonly userInvocable?: boolean | undefined;
}

const emptyHome: HomeBundle = { skills: {} };

const safeSkillPath = (path: string) => {
  if (!path || path.startsWith("/") || path.includes("\\") || path.includes("\0")) return false;
  const parts = path.split("/");
  return (
    parts.length >= 2 &&
    parts.every((part) => part.length > 0 && part !== "." && part !== "..") &&
    /^[A-Za-z0-9._-]+$/.test(parts[0]!)
  );
};

export function parseHomeBundle(input: unknown): HomeBundle {
  if (!input || typeof input !== "object") throw new Error("Expected a JSON object.");
  const raw = input as { agentsMd?: unknown; skills?: unknown };
  let total = 0;
  let agentsMd: string | undefined;
  if (raw.agentsMd !== undefined && raw.agentsMd !== null) {
    if (typeof raw.agentsMd !== "string") throw new Error("agentsMd must be a string.");
    const trimmed = raw.agentsMd.trim();
    if (trimmed.length > 64 * 1024) throw new Error("agentsMd exceeds 64 KiB.");
    if (trimmed) {
      agentsMd = trimmed;
      total += trimmed.length;
    }
  }
  const skills: Record<string, string> = {};
  if (raw.skills !== undefined && raw.skills !== null) {
    if (typeof raw.skills !== "object" || Array.isArray(raw.skills))
      throw new Error("skills must be an object mapping relative paths to file text.");
    const entries = Object.entries(raw.skills as Record<string, unknown>);
    if (entries.length > MAX_HOME_FILES) throw new Error(`skills exceeds ${MAX_HOME_FILES} files.`);
    for (const [key, value] of entries) {
      if (!safeSkillPath(key)) throw new Error(`Invalid skill file path: ${key}`);
      if (typeof value !== "string") throw new Error(`Skill file ${key} must be a string.`);
      if (value.length > MAX_HOME_FILE_BYTES) throw new Error(`Skill file ${key} exceeds 128 KiB.`);
      total += value.length;
      if (total > MAX_HOME_TOTAL_BYTES) throw new Error("Home bundle exceeds 2 MiB.");
      skills[key] = value;
    }
  }
  return { ...(agentsMd ? { agentsMd } : {}), skills };
}

export function readHome(storage: DurableObjectStorage): HomeBundle {
  return storage.kv.get<HomeBundle>(HOME_KEY) ?? emptyHome;
}

export function writeHome(storage: DurableObjectStorage, bundle: HomeBundle): void {
  if (!bundle.agentsMd && Object.keys(bundle.skills).length === 0) {
    storage.kv.delete(HOME_KEY);
    return;
  }
  storage.kv.put(HOME_KEY, bundle);
}

export function mountHome(base: FileSystem.FileSystem, home: HomeBundle): FileSystem.FileSystem {
  const files: Record<string, string> = {};
  if (home.agentsMd) files["/AGENTS.md"] = home.agentsMd;
  for (const [path, text] of Object.entries(home.skills)) files["/skills/" + path] = text;
  if (Object.keys(files).length === 0) return base;
  return Mount.create(base, {
    mounts: { [HOME_ROOT]: MemoryFileSystem.create({ files }) },
  });
}

function unquote(value: string): string {
  const trimmed = value.trim();
  if (trimmed.length >= 2 && trimmed.startsWith('"') && trimmed.endsWith('"')) {
    try {
      return JSON.parse(trimmed) as string;
    } catch {
      return trimmed.slice(1, -1);
    }
  }
  if (trimmed.length >= 2 && trimmed.startsWith("'") && trimmed.endsWith("'"))
    return trimmed.slice(1, -1).replace(/''/g, "'");
  return trimmed;
}

export function parseSkillFrontmatter(content: string): Record<string, string> {
  const match = content.match(/^---\r?\n([\s\S]*?)\r?\n---(?:\r?\n|$)/);
  if (!match) return {};
  const lines = match[1]!.split(/\r?\n/);
  const result: Record<string, string> = {};
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!;
    if (!line.trim() || line.trimStart().startsWith("#")) continue;
    const kv = line.match(/^([A-Za-z0-9_-]+):[ \t]*(.*)$/);
    if (!kv) continue;
    const key = kv[1]!;
    const rest = kv[2]!.trim();
    if (rest === ">" || rest === ">-" || rest === "|" || rest === "|-") {
      const block: string[] = [];
      while (i + 1 < lines.length && /^[ \t]+/.test(lines[i + 1]!)) {
        block.push(lines[++i]!.trim());
      }
      result[key] = block.join(rest.startsWith("|") ? "\n" : " ").trim();
    } else if (rest) {
      result[key] = unquote(rest);
    }
  }
  return result;
}

function toSkill(
  content: string,
  fallbackName: string,
  path: string,
  scope: "project" | "user",
): DiscoveredSkill {
  const meta = parseSkillFrontmatter(content);
  const name = meta.name?.trim() || fallbackName;
  const description = meta.description?.trim() || undefined;
  const displayName = meta["display-name"]?.trim() || undefined;
  const shortDescription = meta["short-description"]?.trim() || undefined;
  const userInvocationOnly = meta["disable-model-invocation"] === "true" ? true : undefined;
  const userInvocable = meta["user-invocable"] === "false" ? false : undefined;
  return {
    name,
    path,
    scope,
    ...(description ? { description } : {}),
    ...(displayName ? { displayName } : {}),
    ...(shortDescription ? { shortDescription } : {}),
    ...(userInvocationOnly !== undefined ? { userInvocationOnly } : {}),
    ...(userInvocable !== undefined ? { userInvocable } : {}),
  };
}

export function discoverHomeSkills(home: HomeBundle): DiscoveredSkill[] {
  const skills: DiscoveredSkill[] = [];
  for (const [key, content] of Object.entries(home.skills)) {
    const parts = key.split("/");
    if (parts.length !== 2 || parts[1] !== "SKILL.md") continue;
    const folder = parts[0]!;
    skills.push(toSkill(content, folder, `${HOME_ROOT}/skills/${key}`, "user"));
  }
  return skills.sort((a, b) => a.name.localeCompare(b.name));
}

const PROJECT_SKILL_ROOTS = [".agents/skills", ".claude/skills"] as const;

export async function discoverProjectSkills(
  fs: Pick<FileSystem.FileSystem, "list" | "read">,
  root = "/workspace",
): Promise<DiscoveredSkill[]> {
  const decoder = new TextDecoder();
  const seen = new Set<string>();
  const skills: DiscoveredSkill[] = [];
  for (const relRoot of PROJECT_SKILL_ROOTS) {
    const base = root === "/" ? "/" + relRoot : root + "/" + relRoot;
    const entries = await fs.list(base).catch(() => []);
    for (const folder of entries) {
      const skillPath = `${base}/${folder}/SKILL.md`;
      const bytes = await fs.read(skillPath).catch(() => null);
      if (!bytes) continue;
      const skill = toSkill(decoder.decode(bytes), folder, skillPath, "project");
      if (seen.has(skill.name)) continue;
      seen.add(skill.name);
      skills.push(skill);
    }
  }
  return skills.sort((a, b) => a.name.localeCompare(b.name));
}

export function mergeSkills(
  projectSkills: readonly DiscoveredSkill[],
  userSkills: readonly DiscoveredSkill[],
): DiscoveredSkill[] {
  const byName = new Map<string, DiscoveredSkill>();
  for (const skill of userSkills) byName.set(skill.name, skill);
  for (const skill of projectSkills) byName.set(skill.name, skill);
  return Array.from(byName.values()).sort((a, b) => a.name.localeCompare(b.name));
}

export function toProviderSkills(skills: readonly DiscoveredSkill[]): ServerProviderSkill[] {
  return skills.map((skill) => ({
    name: skill.name,
    path: skill.path,
    scope: skill.scope,
    enabled: true,
    ...(skill.description ? { description: skill.description } : {}),
    ...(skill.displayName ? { displayName: skill.displayName } : {}),
    ...(skill.shortDescription ? { shortDescription: skill.shortDescription } : {}),
    ...(skill.userInvocationOnly !== undefined
      ? { userInvocationOnly: skill.userInvocationOnly }
      : {}),
    ...(skill.userInvocable !== undefined ? { userInvocable: skill.userInvocable } : {}),
  }));
}

export function toAgentToolsSkills(
  skills: readonly DiscoveredSkill[],
  providers: readonly ProviderInstanceId[],
): AgentToolsSkill[] {
  return skills.map((skill) => ({
    name: skill.name,
    ...(skill.description ? { description: skill.description } : {}),
    providers: [...providers],
    settingsEnabled: true,
    enabled: true,
  }));
}

function truncateUtf8(text: string, maxBytes: number): string {
  const bytes = new TextEncoder().encode(text);
  if (bytes.length <= maxBytes) return text;
  return new TextDecoder().decode(bytes.subarray(0, maxBytes));
}

const PROJECT_INSTRUCTION_FILES = ["AGENTS.override.md", "AGENTS.md", "CLAUDE.md"] as const;

export async function resolveInstructions(
  fs: Pick<FileSystem.FileSystem, "list" | "read">,
  home: HomeBundle,
  root = "/workspace",
): Promise<string | undefined> {
  const decoder = new TextDecoder();
  let projectDoc: string | undefined;
  for (const file of PROJECT_INSTRUCTION_FILES) {
    const path = root === "/" ? "/" + file : root + "/" + file;
    const bytes = await fs.read(path).catch(() => null);
    if (!bytes) continue;
    const text = truncateUtf8(decoder.decode(bytes), MAX_INSTRUCTION_BYTES).trim();
    if (text) {
      projectDoc = text;
      break;
    }
  }
  const globalDoc = home.agentsMd
    ? truncateUtf8(home.agentsMd, MAX_INSTRUCTION_BYTES).trim()
    : undefined;
  const base =
    globalDoc && projectDoc
      ? `${globalDoc}${PROJECT_DOC_SEPARATOR}${projectDoc}`
      : (globalDoc ?? projectDoc);
  const projectSkills = await discoverProjectSkills(fs, root);
  const allSkills = mergeSkills(projectSkills, discoverHomeSkills(home)).filter(
    (skill) => !skill.userInvocationOnly,
  );
  if (allSkills.length === 0) return base;
  const skillIndex = [
    "Available skills (read the referenced SKILL.md before applying a matching skill):",
    ...allSkills.map(
      (skill) =>
        `- ${skill.name} (${skill.path})${skill.description ? `: ${skill.description}` : ""}`,
    ),
  ].join("\n");
  return base ? `${base}\n\n${skillIndex}` : skillIndex;
}
