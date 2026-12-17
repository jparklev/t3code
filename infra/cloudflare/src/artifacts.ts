import * as NodeBuffer from "node:buffer";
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

export const ARTIFACT_CSP =
  "sandbox allow-scripts allow-forms; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none'";

type ParamType = "string" | "number" | "boolean";
type QuerySpec = {
  connector?: string;
  cmd?: string;
  input?: Record<string, unknown>;
  params?: Record<string, ParamType>;
};
type Meta = {
  artifactId: string;
  projectId: string;
  title: string;
  height: number;
  libraries: "plot"[];
  queries: Record<string, QuerySpec>;
  createdAt: number;
};

const ARTIFACT_RE = /^artifact:([a-f0-9-]{36}):([a-zA-Z0-9_-]{8,64})$/;
const NAME_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const PARAM_RE = /^[a-zA-Z0-9_.-]{1,64}$/;
const CONNECTOR_RE = /^[a-z][a-z0-9-]{0,23}__[A-Za-z0-9_-]+$/;
const enc = new TextEncoder();
const nowMs = () => DateTime.toEpochMillis(DateTime.nowUnsafe());
const isObj = (v: unknown): v is Record<string, unknown> =>
  typeof v === "object" && v !== null && !Array.isArray(v);
const b64u = (v: string | Uint8Array) =>
  NodeBuffer.Buffer.from(typeof v === "string" ? enc.encode(v) : v).toString("base64url");
const hmac = (secret: string) =>
  crypto.subtle.importKey("raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, [
    "sign",
    "verify",
  ]);

export const artifactHtmlKey = (projectId: string, id: string) =>
  `v1/${encodeURIComponent(projectId)}/artifacts/${id}.html`;
export const artifactMetaKey = (projectId: string, id: string) =>
  `v1/${encodeURIComponent(projectId)}/artifacts/${id}.json`;

export function parseArtifactAttachmentId(id: string) {
  const m = ARTIFACT_RE.exec(id);
  return m ? { projectId: m[1]!, artifactId: m[2]! } : null;
}

export const publishArtifactTool: Contracts.HostTool = {
  name: PUBLISH_ARTIFACT_TOOL_NAME,
  effect: "external",
  description: [
    "Publish interactive HTML or Observable Plot charts inline above your reply.",
    "Pass libraries: ['plot'] to inline pinned window.d3 and window.Plot offline (connect-src is none; use y: { zero: true }, not domain: [0, null]).",
    "Declare optional read-only queries callable via await window.t3.query(name, params): either connector ('<server>__<tool>', optional fixed input) or cmd (isolated cloudflare container receiving validated params JSON on stdin).",
    HTML_RENDER_LAYOUT_GUIDE,
    HTML_RENDER_THEME_GUIDE,
  ].join(" "),
  parameters: {
    type: "object",
    required: ["title", "html", "height"],
    additionalProperties: false,
    properties: {
      title: { type: "string" },
      html: { type: "string" },
      height: {
        type: "integer",
        description: `${HTML_RENDER_MIN_HEIGHT}-${HTML_RENDER_MAX_HEIGHT}`,
      },
      libraries: { type: "array", items: { type: "string", enum: ["plot"] } },
      queries: {
        type: "object",
        additionalProperties: {
          type: "object",
          additionalProperties: false,
          properties: {
            connector: { type: "string" },
            cmd: { type: "string" },
            input: { type: "object" },
            params: {
              type: "object",
              additionalProperties: { type: "string", enum: ["string", "number", "boolean"] },
            },
            description: { type: "string" },
          },
        },
      },
    },
  },
};

function parseQueries(raw: unknown): Record<string, QuerySpec> | string {
  if (raw === undefined) return {};
  if (!isObj(raw)) return "queries must be an object.";
  const entries = Object.entries(raw);
  if (entries.length > 16) return "At most 16 queries are allowed.";
  const out: Record<string, QuerySpec> = {};
  for (const [name, v] of entries) {
    if (!NAME_RE.test(name) || !isObj(v)) return `Invalid query "${name}".`;
    const connector = typeof v.connector === "string" ? v.connector.trim() : undefined;
    const cmd = typeof v.cmd === "string" ? v.cmd.trim() : undefined;
    if (Boolean(connector) === Boolean(cmd)) return `Query "${name}" needs connector or cmd.`;
    if (connector && (connector.length > 64 || !CONNECTOR_RE.test(connector)))
      return `Invalid connector in "${name}".`;
    if (cmd && (cmd.length > 4096 || !validCommand(cmd))) return `Invalid command in "${name}".`;
    let params: Record<string, ParamType> | undefined;
    if (v.params !== undefined) {
      if (!isObj(v.params)) return `Invalid params in "${name}".`;
      params = {};
      for (const [k, t] of Object.entries(v.params)) {
        if (!PARAM_RE.test(k) || (t !== "string" && t !== "number" && t !== "boolean"))
          return `Invalid param "${k}" in "${name}".`;
        params[k] = t;
      }
    }
    if (v.input !== undefined && !isObj(v.input)) return `Invalid input in "${name}".`;
    out[name] = {
      ...(connector ? { connector } : {}),
      ...(cmd ? { cmd } : {}),
      ...(v.input ? { input: v.input } : {}),
      ...(params ? { params } : {}),
    };
  }
  return out;
}

export async function publishArtifact(bucket: R2Bucket, projectId: string, raw: unknown) {
  if (!isObj(raw)) return { error: "Expected an object." };
  const title =
    typeof raw.title === "string" ? raw.title.trim().slice(0, HTML_RENDER_MAX_TITLE_LENGTH) : "";
  const html = typeof raw.html === "string" ? raw.html : "";
  const heightRaw = typeof raw.height === "number" ? raw.height : Number(raw.height);
  if (!title) return { error: "title is required." };
  if (!html || enc.encode(html).byteLength > 512 * 1024) return { error: "Invalid html size." };
  if (!Number.isFinite(heightRaw)) return { error: "height must be a finite number." };
  const libs =
    raw.libraries === undefined ? [] : Array.isArray(raw.libraries) ? raw.libraries : null;
  if (!libs || libs.some((l) => l !== "plot")) return { error: "Unsupported libraries." };
  const queries = parseQueries(raw.queries);
  if (typeof queries === "string") return { error: queries };

  const height = clampHtmlRenderHeight(heightRaw);
  const libraries: "plot"[] = libs.length ? ["plot"] : [];
  const artifactId = SecureRandom.uuidV4Unsafe().replaceAll("-", "").slice(0, 16);
  let doc = injectHtmlRenderBootstrap(html);
  if (libraries.length) {
    const scripts = `<script>${plotBundle.d3}</script><script>${plotBundle.plot}</script>`;
    const at = doc.indexOf("</script>");
    doc = at < 0 ? scripts + doc : doc.slice(0, at + 9) + scripts + doc.slice(at + 9);
  }
  const meta: Meta = {
    artifactId,
    projectId,
    title,
    height,
    libraries,
    queries,
    createdAt: nowMs(),
  };
  await Promise.all([
    bucket.put(artifactHtmlKey(projectId, artifactId), doc, {
      httpMetadata: { contentType: "text/html; charset=utf-8" },
    }),
    bucket.put(artifactMetaKey(projectId, artifactId), JSON.stringify(meta), {
      httpMetadata: { contentType: "application/json" },
    }),
  ]);
  return {
    htmlRender: {
      attachmentId: `artifact:${projectId}:${artifactId}`,
      title,
      height,
      artifact: { projectId, artifactId },
    },
    message: "Rendered inline above your reply.",
  };
}

export function getAssetSigningSecret(storage: DurableObjectStorage): string {
  const existing = storage.kv.get<string>("asset-signing-key");
  if (existing) return existing;
  const created = b64u(crypto.getRandomValues(new Uint8Array(32)));
  storage.kv.put("asset-signing-key", created);
  return created;
}

export async function signArtifactAssetUrl(
  secret: string,
  projectId: string,
  artifactId: string,
  fileName: string | undefined,
  ttlMs = 30 * 60_000,
) {
  const expiresAt = nowMs() + ttlMs;
  const payload = b64u(JSON.stringify({ p: projectId, a: artifactId, e: expiresAt }));
  const sig = b64u(
    new Uint8Array(await crypto.subtle.sign("HMAC", await hmac(secret), enc.encode(payload))),
  );
  const safeName =
    (fileName ?? "artifact.html")
      .replace(/[^A-Za-z0-9._-]+/g, "-")
      .replace(/^\.+/, "")
      .slice(0, 120) || "artifact.html";
  return { relativeUrl: `/api/assets/${payload}.${sig}/${safeName}`, expiresAt };
}

export async function serveArtifactAsset(
  request: { readonly method: string; readonly url: string },
  bucket: R2Bucket,
  secret: string,
) {
  if (request.method !== "GET" && request.method !== "HEAD")
    return new Response(null, { status: 405 });
  const url = new URL(request.url);
  const m = /^\/api\/assets\/([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\/[^/]+$/.exec(url.pathname);
  if (!m) return new Response(null, { status: 404 });
  const ok = await crypto.subtle.verify(
    "HMAC",
    await hmac(secret),
    NodeBuffer.Buffer.from(m[2]!, "base64url"),
    enc.encode(m[1]!),
  );
  if (!ok) return new Response(null, { status: 403 });
  let claims: { p?: unknown; a?: unknown; e?: unknown };
  try {
    claims = JSON.parse(
      NodeBuffer.Buffer.from(m[1]!, "base64url").toString("utf8"),
    ) as typeof claims;
  } catch {
    return new Response(null, { status: 403 });
  }
  if (
    typeof claims.p !== "string" ||
    typeof claims.a !== "string" ||
    typeof claims.e !== "number" ||
    claims.e <= nowMs()
  )
    return new Response(null, { status: 403 });
  const obj = await bucket.get(artifactHtmlKey(claims.p, claims.a));
  if (!obj) return new Response(null, { status: 404 });
  const rawHtml = await obj.text();
  const themed = rawHtml.includes("--plot-background:")
    ? rawHtml
    : rawHtml +
      '<style>[class*="plot-"]{--plot-background:var(--popover);color:var(--foreground)}[class*="plot-"] [aria-label="tip"] path{stroke:var(--border)}</style>';
  const html =
    themed + (url.searchParams.has(HTML_RENDER_FULLSCREEN_PARAM) ? HTML_RENDER_ESCAPE_SCRIPT : "");
  return new Response(request.method === "HEAD" ? null : html, {
    status: 200,
    headers: {
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": ARTIFACT_CSP,
      "X-Content-Type-Options": "nosniff",
      "Cache-Control": "private, max-age=300",
    },
  });
}

function parseJsonOrText(text: string): unknown {
  const s = text.trim();
  if (!s) return null;
  if (/^[[{"]|^(?:true|false|null|-?\d)/.test(s)) {
    try {
      return JSON.parse(s);
    } catch {}
  }
  return text;
}

export class ArtifactQueryRunner {
  private readonly active = new Set<string>();
  private readonly hits = new Map<string, number[]>();
  private readonly synced = new Map<string, string>();

  async run(
    projectId: string,
    artifactId: string,
    name: string,
    rawParams: Record<string, unknown> | undefined,
    deps: {
      bucket: R2Bucket;
      cloudTest: CloudTestNamespace | undefined;
      callConnector: (projectId: string, name: string, input: unknown) => Promise<unknown>;
      currentRevision: (projectId: string) => Promise<string | null>;
    },
  ) {
    if (!/^[a-zA-Z0-9_-]{8,64}$/.test(artifactId) || !NAME_RE.test(name))
      throw new Error("Invalid artifact query.");
    const key = `${projectId}:${artifactId}`;
    if (this.active.has(key)) throw new Error("A query is already running for this artifact.");
    const now = nowMs();
    const recent = (this.hits.get(key) ?? []).filter((t) => now - t < 60_000);
    if (recent.length >= 30) throw new Error("Artifact query rate limit reached.");
    recent.push(now);
    this.hits.set(key, recent);
    this.active.add(key);

    try {
      const metaObj = await deps.bucket.get(artifactMetaKey(projectId, artifactId));
      if (!metaObj) throw new Error("Artifact not found.");
      const spec = ((await metaObj.json()) as Meta).queries?.[name];
      if (!spec) throw new Error(`Unknown query "${name}".`);

      const input = rawParams ?? {};
      if (enc.encode(JSON.stringify(input)).byteLength > 4096)
        throw new Error("Params exceed 4 KB.");
      const params: Record<string, string | number | boolean> = {};
      for (const [k, v] of Object.entries(input)) {
        const t = spec.params?.[k];
        if (!t) throw new Error(`Undeclared query parameter "${k}".`);
        if (typeof v !== t || (t === "number" && !Number.isFinite(v)))
          throw new Error(`Parameter "${k}" must be a ${t}.`);
        params[k] = v as string | number | boolean;
      }

      let data: unknown;
      if (spec.connector) {
        const res = await deps.callConnector(projectId, spec.connector, {
          ...params,
          ...spec.input,
        });
        if (isObj(res) && typeof res.error === "string") throw new Error(res.error);
        const val = isObj(res) && "result" in res ? res.result : res;
        data = typeof val === "string" ? parseJsonOrText(val) : val;
      } else if (spec.cmd) {
        if (!deps.cloudTest) throw new Error("Cloudflare container is unavailable.");
        const box = deps.cloudTest.getByName(`artifact-${projectId}`);
        const rev = await deps.currentRevision(projectId).catch(() => null);
        if (rev && this.synced.get(projectId) !== rev) {
          const stream = await checkoutStream(deps.bucket, {
            projectId,
            revision: rev,
            command: "sync",
            timeoutSeconds: 30,
            target: "cloudflare",
          });
          if ((await box.syncWorkspace(stream)).ok) this.synced.set(projectId, rev);
        }
        const out = await box.exec({
          command: spec.cmd,
          cwd: ".",
          timeout_ms: 30_000,
          stdin: JSON.stringify(params),
        });
        if (out.exit_code !== 0)
          throw new Error(
            out.stderr.trim().slice(0, 400) || `Command exited with ${out.exit_code}.`,
          );
        const parsed = parseJsonOrText(out.stdout);
        data =
          parsed === out.stdout ? { stdout: out.stdout, stderr: out.stderr, exitCode: 0 } : parsed;
      } else {
        throw new Error("Query has no target.");
      }

      const json = JSON.stringify(data) ?? "null";
      return enc.encode(json).byteLength <= 256 * 1024
        ? { data, truncated: false }
        : { data: { text: json.slice(0, 256 * 1024) }, truncated: true };
    } finally {
      this.active.delete(key);
    }
  }
}
