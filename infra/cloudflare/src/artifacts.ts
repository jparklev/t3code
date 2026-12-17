import type { DurableObjectStorage, R2Bucket } from "@cloudflare/workers-types";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import type { Contracts } from "nanocode-ts";
import {
  clampHtmlRenderHeight,
  HTML_RENDER_ESCAPE_SCRIPT,
  HTML_RENDER_FULLSCREEN_PARAM,
  HTML_RENDER_LAYOUT_GUIDE,
  HTML_RENDER_MAX_HEIGHT,
  HTML_RENDER_MAX_TITLE_LENGTH,
  HTML_RENDER_MIN_HEIGHT,
  HTML_RENDER_THEME_GUIDE,
  injectHtmlRenderBootstrap,
  PUBLISH_ARTIFACT_TOOL_NAME,
} from "../../../packages/shared/src/htmlRender.ts";
import { validCommand } from "../cloud-test/commands.ts";
import plotBundle from "../plot-bundle.json" with { type: "json" };
import { checkoutStream } from "./checkout.ts";
import type { CloudTestNamespace } from "./cloudTest.ts";

const MAX_HTML_BYTES = 512 * 1024;
const MAX_QUERIES = 16;
const MAX_PARAMS_BYTES = 4 * 1024;
const MAX_QUERY_RESPONSE_BYTES = 256 * 1024;
const MAX_QUERIES_PER_MINUTE = 30;
const ASSET_TTL_MS = 30 * 60_000;
const nowMs = () => DateTime.toEpochMillis(DateTime.nowUnsafe());

const ARTIFACT_ATTACHMENT_RE = /^artifact:([a-f0-9-]{36}):([a-zA-Z0-9_-]{8,64})$/;
const QUERY_NAME_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const PARAM_NAME_RE = /^[a-zA-Z0-9_.-]{1,64}$/;
const CONNECTOR_TOOL_RE = /^[a-z][a-z0-9-]{0,23}__[A-Za-z0-9_-]+$/;

export const ARTIFACT_CSP =
  "sandbox allow-scripts allow-forms; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none'";

export type QueryParamType = "string" | "number" | "boolean";

export interface ArtifactQuerySpec {
  readonly connector?: string;
  readonly cmd?: string;
  readonly input?: Record<string, unknown>;
  readonly params?: Record<string, QueryParamType>;
  readonly description?: string;
}

export interface ArtifactMetadata {
  readonly artifactId: string;
  readonly projectId: string;
  readonly title: string;
  readonly summary?: string;
  readonly height: number;
  readonly libraries: readonly "plot"[];
  readonly queries: Record<string, ArtifactQuerySpec>;
  readonly createdAt: number;
}

export const publishArtifactTool: Contracts.HostTool = {
  name: PUBLISH_ARTIFACT_TOOL_NAME,
  description: [
    "Publish a self-contained interactive HTML page or Observable Plot chart inline in this thread, above your final reply.",
    "Pass libraries: ['plot'] to inline pinned window.d3 (D3 v7) and window.Plot (@observablehq/plot) offline (no external URLs; connect-src is none). With Plot, use y: { zero: true } instead of domain: [0, null].",
    "Optionally declare read-only queries that the page calls via await window.t3.query(name, params).",
    "Each query binds either a project MCP connector tool (connector: '<server>__<tool>', optional fixed input, optional typed params) or an isolated cloudflare container command (cmd: '<shell>', receiving validated params JSON on stdin — read with jq or node, never interpolated into shell strings).",
    HTML_RENDER_LAYOUT_GUIDE,
    HTML_RENDER_THEME_GUIDE,
  ].join(" "),
  effect: "external",
  parameters: {
    type: "object",
    required: ["title", "html", "height"],
    additionalProperties: false,
    properties: {
      title: {
        type: "string",
        description: `Short page title (1-${HTML_RENDER_MAX_TITLE_LENGTH} chars).`,
      },
      html: {
        type: "string",
        description: "Self-contained HTML document or fragment with inline <style> and <script>.",
      },
      height: {
        type: "integer",
        description: `Initial frame height in CSS pixels (${HTML_RENDER_MIN_HEIGHT}-${HTML_RENDER_MAX_HEIGHT}). The frame auto-fits content after load.`,
      },
      summary: {
        type: "string",
        description: "Optional one-line description of the artifact.",
      },
      libraries: {
        type: "array",
        items: { type: "string", enum: ["plot"] },
        description:
          "Optional bundled offline libraries to inject before page scripts ('plot' injects window.d3 and window.Plot).",
      },
      queries: {
        type: "object",
        description:
          "Optional map of named read-only queries callable from the artifact via window.t3.query(name, params).",
        additionalProperties: {
          type: "object",
          additionalProperties: false,
          properties: {
            connector: {
              type: "string",
              description: "Project MCP connector tool name (<connector>__<tool>).",
            },
            cmd: {
              type: "string",
              description:
                "Shell command run in the isolated cloudflare container; validated params arrive as JSON on stdin.",
            },
            input: {
              type: "object",
              description: "Fixed input arguments merged over caller params for a connector query.",
            },
            params: {
              type: "object",
              additionalProperties: { type: "string", enum: ["string", "number", "boolean"] },
              description: "Allowed caller parameter names and their primitive types.",
            },
            description: { type: "string" },
          },
        },
      },
    },
  },
};

export function artifactAttachmentId(projectId: string, artifactId: string): string {
  return `artifact:${projectId}:${artifactId}`;
}

export function parseArtifactAttachmentId(
  attachmentId: string,
): { readonly projectId: string; readonly artifactId: string } | null {
  const match = ARTIFACT_ATTACHMENT_RE.exec(attachmentId);
  if (!match) return null;
  return { projectId: match[1]!, artifactId: match[2]! };
}

export function artifactHtmlKey(projectId: string, artifactId: string): string {
  return `v1/${encodeURIComponent(projectId)}/artifacts/${artifactId}.html`;
}

export function artifactMetaKey(projectId: string, artifactId: string): string {
  return `v1/${encodeURIComponent(projectId)}/artifacts/${artifactId}.json`;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseQuerySpecs(raw: unknown): Record<string, ArtifactQuerySpec> | string {
  if (raw === undefined) return {};
  if (!isPlainObject(raw)) return "queries must be an object.";
  const entries = Object.entries(raw);
  if (entries.length > MAX_QUERIES) return `At most ${MAX_QUERIES} queries are allowed.`;
  const specs: Record<string, ArtifactQuerySpec> = {};
  for (const [name, value] of entries) {
    if (!QUERY_NAME_RE.test(name)) return `Invalid query name "${name}".`;
    if (!isPlainObject(value)) return `Query "${name}" must be an object.`;
    const connector = typeof value.connector === "string" ? value.connector.trim() : undefined;
    const cmd = typeof value.cmd === "string" ? value.cmd.trim() : undefined;
    if (Boolean(connector) === Boolean(cmd)) {
      return `Query "${name}" must set exactly one of connector or cmd.`;
    }
    if (connector && (connector.length > 64 || !CONNECTOR_TOOL_RE.test(connector))) {
      return `Query "${name}" has an invalid connector name.`;
    }
    if (cmd && (cmd.length > 4096 || !validCommand(cmd))) {
      return `Query "${name}" has an invalid command.`;
    }
    let params: Record<string, QueryParamType> | undefined;
    if (value.params !== undefined) {
      if (!isPlainObject(value.params)) return `Query "${name}" params must be an object.`;
      params = {};
      for (const [pKey, pType] of Object.entries(value.params)) {
        if (!PARAM_NAME_RE.test(pKey)) return `Invalid param name "${pKey}" in query "${name}".`;
        if (pType !== "string" && pType !== "number" && pType !== "boolean") {
          return `Param "${pKey}" in query "${name}" must be string, number, or boolean.`;
        }
        params[pKey] = pType;
      }
    }
    let input: Record<string, unknown> | undefined;
    if (value.input !== undefined) {
      if (!isPlainObject(value.input)) return `Query "${name}" input must be an object.`;
      input = value.input;
    }
    const description =
      typeof value.description === "string" ? value.description.trim().slice(0, 240) : undefined;
    specs[name] = {
      ...(connector ? { connector } : {}),
      ...(cmd ? { cmd } : {}),
      ...(input ? { input } : {}),
      ...(params ? { params } : {}),
      ...(description ? { description } : {}),
    };
  }
  return specs;
}

function injectLibraries(bootstrappedHtml: string, libraries: readonly "plot"[]): string {
  if (!libraries.includes("plot")) return bootstrappedHtml;
  const scripts = `<script>${plotBundle.d3}</script><script>${plotBundle.plot}</script>`;
  // Insert immediately after the injected T3 bootstrap <script>...</script> so libraries load before page scripts.
  const idx = bootstrappedHtml.indexOf("</script>");
  if (idx < 0) return scripts + bootstrappedHtml;
  const at = idx + "</script>".length;
  return bootstrappedHtml.slice(0, at) + scripts + bootstrappedHtml.slice(at);
}

export async function publishArtifact(
  bucket: R2Bucket,
  projectId: string,
  rawInput: unknown,
): Promise<unknown> {
  if (!isPlainObject(rawInput)) return { error: "Expected an object." };
  const title =
    typeof rawInput.title === "string"
      ? rawInput.title.trim().slice(0, HTML_RENDER_MAX_TITLE_LENGTH)
      : "";
  if (!title) return { error: "title is required." };
  const html = typeof rawInput.html === "string" ? rawInput.html : "";
  const htmlBytes = new TextEncoder().encode(html).byteLength;
  if (htmlBytes === 0 || htmlBytes > MAX_HTML_BYTES) {
    return { error: `html must be between 1 and ${MAX_HTML_BYTES} bytes.` };
  }
  const heightRaw = typeof rawInput.height === "number" ? rawInput.height : Number(rawInput.height);
  if (!Number.isFinite(heightRaw)) return { error: "height must be a finite number." };
  const height = clampHtmlRenderHeight(heightRaw);

  const libraries: "plot"[] = [];
  if (rawInput.libraries !== undefined) {
    if (!Array.isArray(rawInput.libraries)) return { error: "libraries must be an array." };
    for (const lib of rawInput.libraries) {
      if (lib !== "plot") return { error: `Unsupported library "${String(lib)}".` };
      if (!libraries.includes("plot")) libraries.push("plot");
    }
  }

  const queries = parseQuerySpecs(rawInput.queries);
  if (typeof queries === "string") return { error: queries };
  const summary =
    typeof rawInput.summary === "string" ? rawInput.summary.trim().slice(0, 300) : undefined;

  const artifactId = SecureRandom.uuidV4Unsafe().replaceAll("-", "").slice(0, 16);
  const renderedHtml = injectLibraries(injectHtmlRenderBootstrap(html), libraries);
  const metadata: ArtifactMetadata = {
    artifactId,
    projectId,
    title,
    ...(summary ? { summary } : {}),
    height,
    libraries,
    queries,
    createdAt: nowMs(),
  };

  await Promise.all([
    bucket.put(artifactHtmlKey(projectId, artifactId), renderedHtml, {
      httpMetadata: { contentType: "text/html; charset=utf-8" },
    }),
    bucket.put(artifactMetaKey(projectId, artifactId), JSON.stringify(metadata), {
      httpMetadata: { contentType: "application/json" },
    }),
  ]);

  return {
    htmlRender: {
      attachmentId: artifactAttachmentId(projectId, artifactId),
      title,
      height,
      artifact: { projectId, artifactId },
    },
    message: "Rendered inline above your reply.",
  };
}

function toBase64Url(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]!);
  return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/u, "");
}

function fromBase64Url(input: string): Uint8Array | null {
  if (!/^[A-Za-z0-9_-]+$/.test(input)) return null;
  const padded =
    input.replaceAll("-", "+").replaceAll("_", "/") + "=".repeat((4 - (input.length % 4)) % 4);
  try {
    const binary = atob(padded);
    const out = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) out[i] = binary.charCodeAt(i);
    return out;
  } catch {
    return null;
  }
}

async function hmacKey(secret: string) {
  return crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
}

async function signBytes(secret: string, data: Uint8Array): Promise<Uint8Array> {
  const key = await hmacKey(secret);
  const copy = new Uint8Array(data.byteLength);
  copy.set(data);
  const sig = await crypto.subtle.sign("HMAC", key, copy);
  return new Uint8Array(sig);
}

function constantTimeEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a[i]! ^ b[i]!;
  return diff === 0;
}

export function getAssetSigningSecret(storage: DurableObjectStorage): string {
  const existing = storage.kv.get<string>("asset-signing-key");
  if (existing) return existing;
  const bytes = new Uint8Array(32);
  crypto.getRandomValues(bytes);
  const created = toBase64Url(bytes);
  storage.kv.put("asset-signing-key", created);
  return created;
}

export async function signArtifactAssetUrl(
  secret: string,
  projectId: string,
  artifactId: string,
  fileName: string | undefined,
  ttlMs = ASSET_TTL_MS,
): Promise<{ readonly relativeUrl: string; readonly expiresAt: number }> {
  const expiresAt = nowMs() + ttlMs;
  const payload = toBase64Url(
    new TextEncoder().encode(JSON.stringify({ p: projectId, a: artifactId, e: expiresAt })),
  );
  const sig = toBase64Url(await signBytes(secret, new TextEncoder().encode(payload)));
  const safeName =
    (fileName ?? "artifact.html")
      .replace(/[^A-Za-z0-9._-]+/g, "-")
      .replace(/^\.+/, "")
      .slice(0, 120) || "artifact.html";
  return {
    relativeUrl: `/api/assets/${payload}.${sig}/${safeName}`,
    expiresAt,
  };
}

export async function serveArtifactAsset(
  request: { readonly method: string; readonly url: string },
  bucket: R2Bucket,
  secret: string,
): Promise<Response> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response(null, { status: 405 });
  }
  const url = new URL(request.url);
  const match = /^\/api\/assets\/([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\/[^/]+$/.exec(url.pathname);
  if (!match) return new Response(null, { status: 404 });
  const [, payloadB64, sigB64] = match;
  const providedSig = fromBase64Url(sigB64!);
  if (!providedSig) return new Response(null, { status: 403 });
  const expectedSig = await signBytes(secret, new TextEncoder().encode(payloadB64!));
  if (!constantTimeEqual(providedSig, expectedSig)) return new Response(null, { status: 403 });

  const decoded = fromBase64Url(payloadB64!);
  if (!decoded) return new Response(null, { status: 403 });
  let claims: { p?: unknown; a?: unknown; e?: unknown };
  try {
    claims = JSON.parse(new TextDecoder().decode(decoded)) as {
      p?: unknown;
      a?: unknown;
      e?: unknown;
    };
  } catch {
    return new Response(null, { status: 403 });
  }
  if (
    typeof claims.p !== "string" ||
    typeof claims.a !== "string" ||
    typeof claims.e !== "number" ||
    claims.e <= nowMs()
  ) {
    return new Response(null, { status: 403 });
  }
  const object = await bucket.get(artifactHtmlKey(claims.p, claims.a));
  if (!object) return new Response(null, { status: 404 });
  let body = await object.text();
  if (url.searchParams.has(HTML_RENDER_FULLSCREEN_PARAM)) {
    body += HTML_RENDER_ESCAPE_SCRIPT;
  }
  return new Response(request.method === "HEAD" ? null : body, {
    status: 200,
    headers: {
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": ARTIFACT_CSP,
      "X-Content-Type-Options": "nosniff",
      "Cache-Control": "private, max-age=300",
    },
  });
}

function validateQueryParams(
  spec: ArtifactQuerySpec,
  rawParams: Record<string, unknown> | undefined,
): Record<string, string | number | boolean> | string {
  const input = rawParams ?? {};
  const allowed = spec.params ?? {};
  if (new TextEncoder().encode(JSON.stringify(input)).byteLength > MAX_PARAMS_BYTES) {
    return "Query parameters exceed 4 KB limit.";
  }
  const validated: Record<string, string | number | boolean> = {};
  for (const [key, value] of Object.entries(input)) {
    const expected = allowed[key];
    if (!expected) return `Undeclared query parameter "${key}".`;
    if (expected === "string" && typeof value === "string") {
      validated[key] = value;
    } else if (expected === "number" && typeof value === "number" && Number.isFinite(value)) {
      validated[key] = value;
    } else if (expected === "boolean" && typeof value === "boolean") {
      validated[key] = value;
    } else {
      return `Parameter "${key}" must be a ${expected}.`;
    }
  }
  return validated;
}

function boundQueryData(data: unknown): { readonly data: unknown; readonly truncated: boolean } {
  const encoded = JSON.stringify(data) ?? "null";
  const bytes = new TextEncoder().encode(encoded).byteLength;
  if (bytes <= MAX_QUERY_RESPONSE_BYTES) return { data, truncated: false };
  return {
    data: { text: encoded.slice(0, MAX_QUERY_RESPONSE_BYTES) },
    truncated: true,
  };
}

function parseMaybeJson(text: string): unknown {
  const trimmed = text.trim();
  if (!trimmed) return null;
  if (/^[[{"]|^(?:true|false|null|-?\d)/.test(trimmed)) {
    try {
      return JSON.parse(trimmed);
    } catch {
      return text;
    }
  }
  return text;
}

export interface ArtifactQueryDeps {
  readonly bucket: R2Bucket;
  readonly cloudTest: CloudTestNamespace | undefined;
  readonly callConnector: (projectId: string, name: string, input: unknown) => Promise<unknown>;
  readonly currentRevision: (projectId: string) => Promise<string | null>;
}

export class ArtifactQueryRunner {
  private readonly inFlight = new Set<string>();
  private readonly hits = new Map<string, number[]>();
  private readonly syncedRevision = new Map<string, string>();

  async run(
    projectId: string,
    artifactId: string,
    name: string,
    params: Record<string, unknown> | undefined,
    deps: ArtifactQueryDeps,
  ): Promise<{ readonly data: unknown; readonly truncated: boolean }> {
    if (!/^[a-zA-Z0-9_-]{8,64}$/.test(artifactId)) throw new Error("Invalid artifact ID.");
    if (!QUERY_NAME_RE.test(name)) throw new Error("Invalid query name.");
    const limitKey = `${projectId}:${artifactId}`;
    if (this.inFlight.has(limitKey)) {
      throw new Error("A query is already running for this artifact.");
    }
    const now = nowMs();
    const recent = (this.hits.get(limitKey) ?? []).filter((at) => now - at < 60_000);
    if (recent.length >= MAX_QUERIES_PER_MINUTE) {
      throw new Error("Artifact query rate limit reached. Try again shortly.");
    }
    recent.push(now);
    this.hits.set(limitKey, recent);
    this.inFlight.add(limitKey);

    try {
      const metaObject = await deps.bucket.get(artifactMetaKey(projectId, artifactId));
      if (!metaObject) throw new Error("Artifact not found.");
      const meta = (await metaObject.json()) as ArtifactMetadata;
      const spec = meta.queries?.[name];
      if (!spec) throw new Error(`Unknown query "${name}".`);
      const validated = validateQueryParams(spec, params);
      if (typeof validated === "string") throw new Error(validated);

      if (spec.connector) {
        const merged = { ...validated, ...spec.input };
        const result = await deps.callConnector(projectId, spec.connector, merged);
        if (isPlainObject(result) && typeof result.error === "string") {
          throw new Error(result.error);
        }
        const raw = isPlainObject(result) && "result" in result ? result.result : result;
        const parsed = typeof raw === "string" ? parseMaybeJson(raw) : raw;
        return boundQueryData(parsed);
      }

      if (spec.cmd) {
        if (!deps.cloudTest) {
          throw new Error("Cloudflare container is unavailable for artifact queries.");
        }
        const box = deps.cloudTest.getByName(`artifact-${projectId}`);
        const revision = await deps.currentRevision(projectId).catch(() => null);
        if (revision && this.syncedRevision.get(projectId) !== revision) {
          const stream = await checkoutStream(deps.bucket, {
            projectId,
            revision,
            command: "sync",
            timeoutSeconds: 30,
            target: "cloudflare",
          });
          const synced = await box.syncWorkspace(stream);
          if (synced.ok) this.syncedRevision.set(projectId, revision);
        }
        const output = await box.exec({
          command: spec.cmd,
          cwd: ".",
          timeout_ms: 30_000,
          stdin: JSON.stringify(validated),
        });
        if (output.exit_code !== 0) {
          throw new Error(
            output.stderr.trim().slice(0, 400) || `Command exited with ${output.exit_code}.`,
          );
        }
        const trimmed = output.stdout.trim();
        const parsed = parseMaybeJson(trimmed);
        return boundQueryData(
          parsed === trimmed
            ? { stdout: output.stdout, stderr: output.stderr, exitCode: 0 }
            : parsed,
        );
      }

      throw new Error("Query has no target.");
    } finally {
      this.inFlight.delete(limitKey);
    }
  }
}
