import * as NodeBuffer from "node:buffer";
import type { DurableObjectStorage, R2Bucket } from "@cloudflare/workers-types";
import {
  ATTACHMENT_UPLOAD_URL_TTL_MS,
  type AttachmentCreateUploadUrlInput,
} from "@t3tools/contracts/assets";
import { PROVIDER_SEND_TURN_MAX_FILE_BYTES } from "@t3tools/contracts/chatAttachment";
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
import { getPlotScripts } from "./plotBundle.ts";
import { checkoutStream } from "./checkout.ts";
import type { CloudTestNamespace } from "./cloudTest.ts";

export const ARTIFACT_CSP =
  "sandbox allow-scripts allow-forms; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none'";

type ParamType = "string" | "number" | "boolean";
type QuerySpec = {
  connector?: string;
  cmd?: string;
  hand?: string;
  tool?: string;
  input?: Record<string, unknown>;
  params?: Record<string, ParamType>;
};
type Meta = {
  artifactId: string;
  projectId: string;
  threadId?: string;
  title: string;
  height: number;
  libraries: "plot"[];
  queries: Record<string, QuerySpec>;
  createdAt: number;
};

const ARTIFACT_RE = /^artifact:([a-f0-9-]{36}):([a-zA-Z0-9_-]{8,64})$/;
const CHAT_ATTACHMENT_ID_RE = /^[a-z0-9_-]{8,128}$/i;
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

export const artifactPrefix = (projectId: string) =>
  `v1/${encodeURIComponent(projectId)}/artifacts/`;
export const artifactHtmlKey = (projectId: string, id: string) =>
  `${artifactPrefix(projectId)}${id}.html`;
export const artifactMetaKey = (projectId: string, id: string) =>
  `${artifactPrefix(projectId)}${id}.json`;
export const chatAttachmentKey = (attachmentId: string) => `attachments/${attachmentId}`;
export const isChatAttachmentId = (id: string) => CHAT_ATTACHMENT_ID_RE.test(id);

export type ArtifactSummary = {
  artifactId: string;
  threadId?: string;
  title: string;
  height: number;
  createdAt: number;
  hasQueries: boolean;
};

export async function listArtifacts(bucket: R2Bucket, projectId: string, limit = 50) {
  const prefix = artifactPrefix(projectId);
  const listed = await bucket.list({ prefix, include: ["customMetadata"] });
  const htmlObjects = listed.objects.filter((o) => o.key.endsWith(".html"));
  const items = await Promise.all(
    htmlObjects.map(async (obj): Promise<ArtifactSummary | null> => {
      const artifactId = obj.key.slice(prefix.length, -5);
      if (!artifactId) return null;
      const cm = obj.customMetadata;
      if (cm?.title) {
        return {
          artifactId,
          ...(cm.threadId ? { threadId: cm.threadId } : {}),
          title: cm.title,
          height: clampHtmlRenderHeight(Number(cm.height) || 400),
          createdAt: Number(cm.createdAt) || obj.uploaded.getTime(),
          hasQueries: cm.hasQueries === "1",
        };
      }
      const metaObj = await bucket.get(artifactMetaKey(projectId, artifactId)).catch(() => null);
      if (!metaObj) return null;
      const meta = (await metaObj.json().catch(() => null)) as Meta | null;
      if (!meta?.title) return null;
      return {
        artifactId,
        ...(meta.threadId ? { threadId: meta.threadId } : {}),
        title: meta.title,
        height: clampHtmlRenderHeight(meta.height),
        createdAt: meta.createdAt || obj.uploaded.getTime(),
        hasQueries: Object.keys(meta.queries ?? {}).length > 0,
      };
    }),
  );
  return items
    .filter((item): item is ArtifactSummary => item !== null)
    .toSorted((a, b) => b.createdAt - a.createdAt)
    .slice(0, limit);
}

export function parseArtifactAttachmentId(id: string) {
  const m = ARTIFACT_RE.exec(id);
  return m ? { projectId: m[1]!, artifactId: m[2]! } : null;
}

// Read-only tools an artifact may call.
const FLEET_TOOLS = ["execution_targets", "t3_thread_list"];

export const publishArtifactTool: Contracts.HostTool = {
  name: PUBLISH_ARTIFACT_TOOL_NAME,
  effect: "external",
  description: [
    "Publish interactive HTML or Observable Plot charts inline above your reply.",
    "Pass libraries: ['plot'] to inline pinned window.d3 and window.Plot offline (connect-src is none; use y: { zero: true }, not domain: [0, null]).",
    "Declare optional queries callable via await window.t3.query(name, params): either connector ('<server>__<tool>', optional fixed input) or cmd (isolated Cloudflare container with no Worker secrets, receiving validated params JSON on stdin), cmd with hand (a fixed command on that machine, without params; it runs again on every refresh, so it must only read), or tool ('execution_targets' for every machine's load and claims, 't3_thread_list' with input {query, needsUser} for threads everywhere). Returns {data}.",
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
            hand: { type: "string" },
            tool: { type: "string", enum: FLEET_TOOLS },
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
    const hand = typeof v.hand === "string" ? v.hand.trim() : undefined;
    const tool = typeof v.tool === "string" ? v.tool.trim() : undefined;
    const targetCount = Number(Boolean(connector)) + Number(Boolean(cmd)) + Number(Boolean(tool));
    if (targetCount !== 1) return `Query "${name}" needs one of connector, cmd or tool.`;
    if (connector && (connector.length > 64 || !CONNECTOR_RE.test(connector)))
      return `Invalid connector in "${name}".`;
    if (cmd && (cmd.length > 4096 || !validCommand(cmd))) return `Invalid command in "${name}".`;
    if (tool && !FLEET_TOOLS.includes(tool)) return `Invalid tool in "${name}".`;
    if (hand && (!cmd || v.params !== undefined || !/^[\w.-]{1,64}$/.test(hand)))
      return `Query "${name}" needs a fixed cmd without params to run on a Hand.`;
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
      ...(hand ? { hand } : {}),
      ...(tool ? { tool } : {}),
      ...(v.input ? { input: v.input } : {}),
      ...(params ? { params } : {}),
    };
  }
  return out;
}

export async function publishArtifact(
  bucket: R2Bucket,
  projectId: string,
  raw: unknown,
  threadId?: string,
) {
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
    const scripts = await getPlotScripts();
    const at = doc.indexOf("</script>");
    doc = at < 0 ? scripts + doc : doc.slice(0, at + 9) + scripts + doc.slice(at + 9);
  }
  const meta: Meta = {
    artifactId,
    projectId,
    ...(threadId ? { threadId } : {}),
    title,
    height,
    libraries,
    queries,
    createdAt: nowMs(),
  };
  await Promise.all([
    bucket.put(artifactHtmlKey(projectId, artifactId), doc, {
      httpMetadata: { contentType: "text/html; charset=utf-8" },
      customMetadata: {
        ...(threadId ? { threadId } : {}),
        title,
        height: String(height),
        createdAt: String(meta.createdAt),
        hasQueries: Object.keys(queries).length ? "1" : "0",
      },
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

const PREVIEW_MIME: Record<string, string> = {
  png: "image/png",
  jpg: "image/jpeg",
  jpeg: "image/jpeg",
  gif: "image/gif",
  webp: "image/webp",
  svg: "image/svg+xml",
  avif: "image/avif",
  ico: "image/x-icon",
  pdf: "application/pdf",
  html: "text/html; charset=utf-8",
  htm: "text/html; charset=utf-8",
  mp4: "video/mp4",
  webm: "video/webm",
  mov: "video/quicktime",
  mp3: "audio/mpeg",
  wav: "audio/wav",
  ogg: "audio/ogg",
  m4a: "audio/mp4",
};

export function previewMimeType(path: string): string | null {
  const dot = path.lastIndexOf(".");
  if (dot < 0 || dot < path.lastIndexOf("/")) return null;
  return PREVIEW_MIME[path.slice(dot + 1).toLowerCase()] ?? null;
}

export const MAX_HAND_COPY_BYTES = 4 * 1024 * 1024;

export const copyFromHandTool: Contracts.HostTool = {
  name: "copy_from_hand",
  effect: "external",
  description:
    "Copy a binary or text file (up to 4 MB, e.g. PNG screenshot, MP4 video, PDF) from a Hand (lab-1, mbp-m4, cloudflare) directly into /workspace/<dest> in one call without base64 chunking.",
  parameters: {
    type: "object",
    required: ["hand", "source", "dest"],
    additionalProperties: false,
    properties: {
      hand: { type: "string", description: "Hand name, e.g. lab-1, mbp-m4, or cloudflare." },
      source: { type: "string", description: "Path on the Hand (within its allowed roots)." },
      dest: {
        type: "string",
        description: "Destination path inside /workspace (e.g. shots/demo.mp4).",
      },
    },
  },
};

/** Creates the missing parents of a /workspace file; a parallel copy may create one first. */
export async function makeParents(
  fs: { stat(path: string): Promise<unknown>; mkdir(path: string): Promise<unknown> },
  fullPath: string,
) {
  const parts = fullPath.split("/");
  for (let i = 3; i < parts.length; i++) {
    const dir = parts.slice(0, i).join("/");
    if (await fs.stat(dir)) continue;
    await fs.mkdir(dir).catch(async (error: unknown) => {
      if (!(await fs.stat(dir))) throw error;
    });
  }
}

export async function copyFromHand(
  raw: unknown,
  deps: {
    readonly projectId: string;
    readonly readHandBytes: (
      hand: string,
      source: string,
    ) => Promise<{ readonly bytes?: Uint8Array; readonly error?: string }>;
    readonly writeWorkspaceBytes: (path: string, bytes: Uint8Array) => Promise<void>;
  },
): Promise<{ ok: true; path: string; bytes: number } | { error: string }> {
  if (!isObj(raw)) return { error: "Expected { hand, source, dest }." };
  const hand = typeof raw.hand === "string" ? raw.hand.trim() : "";
  const source = typeof raw.source === "string" ? raw.source.trim() : "";
  const dest = typeof raw.dest === "string" ? raw.dest.trim() : "";
  if (!hand || !/^[\w.-]{1,64}$/.test(hand)) return { error: "Invalid hand name." };
  if (!source || source.includes("\0")) return { error: "Invalid source path." };
  const norm = normalizeWorkspaceAssetPath(deps.projectId, dest);
  if (!norm.ok) return { error: "Destination must be a valid path inside /workspace." };
  const read = await deps.readHandBytes(hand, source);
  if (read.error || !read.bytes) return { error: read.error ?? "File not found." };
  if (read.bytes.byteLength > MAX_HAND_COPY_BYTES) {
    return { error: `File exceeds ${MAX_HAND_COPY_BYTES} bytes.` };
  }
  const fullPath = `/workspace/${norm.relativePath}`;
  await deps.writeWorkspaceBytes(fullPath, read.bytes);
  return { ok: true, path: fullPath, bytes: read.bytes.byteLength };
}

export function normalizeWorkspaceAssetPath(
  projectId: string,
  rawPath: string,
):
  | { readonly ok: true; readonly relativePath: string }
  | { readonly ok: false; readonly kind: "outside" | "invalid"; readonly checkedPath: string } {
  if (!rawPath || rawPath.includes("\0"))
    return { ok: false, kind: "invalid", checkedPath: rawPath };
  const projectPrefix = `/projects/${projectId}/`;
  let rel: string;
  if (rawPath.startsWith("/workspace/")) rel = rawPath.slice("/workspace/".length);
  else if (rawPath.startsWith(projectPrefix)) rel = rawPath.slice(projectPrefix.length);
  else if (rawPath.startsWith("/")) return { ok: false, kind: "outside", checkedPath: rawPath };
  else rel = rawPath.replace(/^(?:\.\/)+/, "");
  const parts = rel.split("/");
  if (!rel || parts.some((p) => !p || p === "." || p === ".." || p === ".git"))
    return { ok: false, kind: "invalid", checkedPath: rawPath };
  return { ok: true, relativePath: rel };
}

function safeAssetName(fileName: string | undefined, fallback: string) {
  return (
    (fileName ?? fallback)
      .replace(/[^A-Za-z0-9._-]+/g, "-")
      .replace(/^\.+/, "")
      .slice(0, 120) || fallback
  );
}

async function signAssetToken(
  secret: string,
  claims: Record<string, unknown>,
  fileName: string | undefined,
  fallback: string,
  expiresAt: number,
) {
  const payload = b64u(JSON.stringify(claims));
  const sig = b64u(
    new Uint8Array(await crypto.subtle.sign("HMAC", await hmac(secret), enc.encode(payload))),
  );
  return {
    relativeUrl: `/api/assets/${payload}.${sig}/${safeAssetName(fileName, fallback)}`,
    expiresAt,
  };
}

export async function signArtifactAssetUrl(
  secret: string,
  projectId: string,
  artifactId: string,
  fileName: string | undefined,
  ttlMs = 24 * 60 * 60_000,
) {
  const expiresAt = nowMs() + ttlMs;
  return signAssetToken(
    secret,
    { p: projectId, a: artifactId, e: expiresAt },
    fileName,
    "artifact.html",
    expiresAt,
  );
}

export async function signWorkspaceAssetUrl(
  secret: string,
  projectId: string,
  relativePath: string,
  disposition?: "attachment",
  ttlMs = 24 * 60 * 60_000,
) {
  const expiresAt = nowMs() + ttlMs;
  const baseName = relativePath.slice(relativePath.lastIndexOf("/") + 1);
  const signed = await signAssetToken(
    secret,
    {
      k: "ws",
      p: projectId,
      f: relativePath,
      ...(disposition ? { d: disposition } : {}),
      e: expiresAt,
    },
    baseName,
    "asset",
    expiresAt,
  );
  return { ...signed, sourcePath: `/workspace/${relativePath}` };
}

export async function signAttachmentUploadUrl(
  secret: string,
  input: AttachmentCreateUploadUrlInput,
) {
  const attachmentId = "att_" + SecureRandom.uuidV4Unsafe().replaceAll("-", "");
  const expiresAt = nowMs() + ATTACHMENT_UPLOAD_URL_TTL_MS;
  const payload = b64u(
    JSON.stringify({
      a: attachmentId,
      t: input.type ?? "image",
      n: input.name,
      m: input.mimeType,
      s: input.sizeBytes,
      e: expiresAt,
    }),
  );
  const sig = b64u(
    new Uint8Array(await crypto.subtle.sign("HMAC", await hmac(secret), enc.encode(payload))),
  );
  return {
    attachmentId,
    relativeUrl: `/api/attachments/upload/${payload}.${sig}`,
    expiresAt,
  };
}

export async function handleAttachmentUpload(
  request: {
    readonly method: string;
    readonly url: string;
    readonly headers: { get(name: string): string | null };
    arrayBuffer(): Promise<ArrayBuffer>;
  },
  bucket: R2Bucket,
  secret: string,
) {
  if (request.method !== "POST") return new Response(null, { status: 405 });
  const m = /^\/api\/attachments\/upload\/([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)$/.exec(
    new URL(request.url).pathname,
  );
  if (!m) return new Response("Not Found", { status: 404 });
  const ok = await crypto.subtle.verify(
    "HMAC",
    await hmac(secret),
    NodeBuffer.Buffer.from(m[2]!, "base64url"),
    enc.encode(m[1]!),
  );
  if (!ok) return new Response("Not Found", { status: 404 });
  let claims: { a?: unknown; t?: unknown; n?: unknown; m?: unknown; s?: unknown; e?: unknown };
  try {
    claims = JSON.parse(
      NodeBuffer.Buffer.from(m[1]!, "base64url").toString("utf8"),
    ) as typeof claims;
  } catch {
    return new Response("Not Found", { status: 404 });
  }
  if (
    typeof claims.a !== "string" ||
    !CHAT_ATTACHMENT_ID_RE.test(claims.a) ||
    (claims.t !== "image" && claims.t !== "file") ||
    typeof claims.n !== "string" ||
    typeof claims.m !== "string" ||
    typeof claims.s !== "number" ||
    !Number.isInteger(claims.s) ||
    claims.s < 1 ||
    typeof claims.e !== "number" ||
    claims.e <= nowMs()
  )
    return new Response("Not Found", { status: 404 });
  if (claims.s > PROVIDER_SEND_TURN_MAX_FILE_BYTES)
    return new Response("This connection accepts files up to 50 MB.", { status: 413 });
  const contentLength = request.headers.get("content-length");
  if (contentLength !== null && Number(contentLength) !== claims.s)
    return new Response("Content-Length must match the upload size.", { status: 400 });
  const bytes = new Uint8Array(await request.arrayBuffer());
  if (bytes.byteLength > PROVIDER_SEND_TURN_MAX_FILE_BYTES)
    return new Response("This connection accepts files up to 50 MB.", { status: 413 });
  if (bytes.byteLength !== claims.s)
    return new Response("Uploaded size does not match declared size.", { status: 400 });
  await bucket.put(chatAttachmentKey(claims.a), bytes, {
    httpMetadata: { contentType: claims.m },
    customMetadata: {
      type: claims.t,
      name: claims.n,
      mimeType: claims.m,
      sizeBytes: String(claims.s),
    },
  });
  return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
}

export async function signChatAttachmentUrl(
  secret: string,
  attachmentId: string,
  options?: { fileName?: string; mimeType?: string; disposition?: "inline" | "attachment" },
  ttlMs = 24 * 60 * 60_000,
) {
  const expiresAt = nowMs() + ttlMs;
  return signAssetToken(
    secret,
    {
      k: "att",
      a: attachmentId,
      ...(options?.fileName ? { n: options.fileName } : {}),
      ...(options?.mimeType ? { m: options.mimeType } : {}),
      ...(options?.disposition ? { d: options.disposition } : {}),
      e: expiresAt,
    },
    options?.fileName,
    "attachment",
    expiresAt,
  );
}

export async function serveArtifactAsset(
  request: { readonly method: string; readonly url: string },
  bucket: R2Bucket,
  secret: string,
  readWorkspaceFile?: (projectId: string, relativePath: string) => Promise<Uint8Array | null>,
) {
  if (request.method !== "GET" && request.method !== "HEAD")
    return new Response(null, { status: 405 });
  const url = new URL(request.url);
  const m = /^\/api\/assets\/([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\/([^/]+)$/.exec(url.pathname);
  if (!m) return new Response(null, { status: 404 });
  const ok = await crypto.subtle.verify(
    "HMAC",
    await hmac(secret),
    NodeBuffer.Buffer.from(m[2]!, "base64url"),
    enc.encode(m[1]!),
  );
  if (!ok) return new Response(null, { status: 403 });
  let claims: {
    k?: unknown;
    p?: unknown;
    a?: unknown;
    f?: unknown;
    n?: unknown;
    m?: unknown;
    d?: unknown;
    e?: unknown;
  };
  try {
    claims = JSON.parse(
      NodeBuffer.Buffer.from(m[1]!, "base64url").toString("utf8"),
    ) as typeof claims;
  } catch {
    return new Response(null, { status: 403 });
  }
  if (typeof claims.e !== "number" || claims.e <= nowMs())
    return new Response(null, { status: 403 });
  if (claims.k === "att") {
    if (typeof claims.a !== "string" || !CHAT_ATTACHMENT_ID_RE.test(claims.a))
      return new Response(null, { status: 403 });
    const obj = await bucket.get(chatAttachmentKey(claims.a));
    if (!obj) return new Response(null, { status: 404 });
    const mime =
      (typeof claims.m === "string" && claims.m) ||
      obj.httpMetadata?.contentType ||
      obj.customMetadata?.mimeType ||
      "application/octet-stream";
    const fileName = safeAssetName(
      (typeof claims.n === "string" ? claims.n : undefined) ?? obj.customMetadata?.name,
      "attachment",
    );
    const inline =
      claims.d !== "attachment" && (claims.d === "inline" || mime.startsWith("image/"));
    const headers: Record<string, string> = {
      "Content-Type": mime,
      "Content-Security-Policy": "sandbox; default-src 'none'",
      "X-Content-Type-Options": "nosniff",
      "Cache-Control": "private, max-age=300",
    };
    if (!inline) headers["Content-Disposition"] = `attachment; filename="${fileName}"`;
    const body = request.method === "HEAD" ? null : await obj.arrayBuffer();
    return new Response(body, { status: 200, headers });
  }
  if (typeof claims.p !== "string") return new Response(null, { status: 403 });
  if (claims.k === "ws") {
    if (typeof claims.f !== "string" || !readWorkspaceFile)
      return new Response(null, { status: 404 });
    const mime = previewMimeType(claims.f);
    if (!mime) return new Response(null, { status: 403 });
    const bytes = await readWorkspaceFile(claims.p, claims.f);
    if (!bytes) return new Response(null, { status: 404 });
    const fileName = safeAssetName(claims.f.slice(claims.f.lastIndexOf("/") + 1), "asset");
    const headers: Record<string, string> = {
      "Content-Type": mime,
      "Content-Security-Policy":
        mime === "text/html; charset=utf-8" ? ARTIFACT_CSP : "sandbox; default-src 'none'",
      "X-Content-Type-Options": "nosniff",
      "Cache-Control": "private, max-age=60",
    };
    if (claims.d === "attachment")
      headers["Content-Disposition"] = `attachment; filename="${fileName}"`;
    return new Response(request.method === "HEAD" ? null : bytes.slice(), { status: 200, headers });
  }
  if (typeof claims.a !== "string") return new Response(null, { status: 403 });
  const obj = await bucket.get(artifactHtmlKey(claims.p, claims.a));
  if (!obj) return new Response(null, { status: 404 });
  const rawHtml = await obj.text();
  const hasPlotV2 = rawHtml.includes("t3-plot-v2") || rawHtml.includes('"-axis tick label"');
  const themed = hasPlotV2
    ? rawHtml
    : rawHtml +
      '<style data-t3-plot="t3-plot-v2">[class*="plot-"]{--plot-background:var(--background);color:var(--foreground);font-family:var(--font-sans)}[class*="plot-"] [aria-label$="-axis tick label"],[class*="plot-"] [aria-label$="-axis label"]{fill:var(--muted-foreground)}[class*="plot-"] [aria-label$="-axis tick"],[class*="plot-"] [aria-label$="-grid"]{stroke:var(--muted-foreground);stroke-opacity:.22}[class*="plot-"] [aria-label="tip"]{--plot-background:var(--popover);color:var(--popover-foreground)}[class*="plot-"] [aria-label="tip"] path{stroke:color-mix(in srgb,var(--foreground) 18%,var(--popover));filter:drop-shadow(0 4px 12px color-mix(in srgb,black 28%,transparent))}</style>';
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
      fleet: (tool: string, input: unknown) => Promise<unknown>;
      runOnHand: (hand: string, cmd: string) => Promise<{ ok: boolean; output: string }>;
    },
  ) {
    if (!/^[a-zA-Z0-9_-]{8,64}$/.test(artifactId) || !NAME_RE.test(name))
      throw new Error("Invalid artifact query.");
    const hitKey = `${projectId}:${artifactId}`;
    const now = nowMs();
    const recent = (this.hits.get(hitKey) ?? []).filter((t) => now - t < 60_000);
    if (recent.length >= 30) throw new Error("Artifact query rate limit reached.");
    recent.push(now);
    this.hits.set(hitKey, recent);
    let locked = false;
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
      if (spec.tool) {
        data = await deps.fleet(spec.tool, spec.input ?? {});
        if (isObj(data) && typeof data.error === "string") throw new Error(data.error);
      } else if (spec.hand && spec.cmd) {
        const out = await deps.runOnHand(spec.hand, spec.cmd);
        if (!out.ok) throw new Error(out.output.trim().slice(0, 400) || "The command failed.");
        data = parseJsonOrText(out.output);
      } else if (spec.connector) {
        const res = await deps.callConnector(projectId, spec.connector, {
          ...params,
          ...spec.input,
        });
        if (isObj(res) && typeof res.error === "string") throw new Error(res.error);
        const val = isObj(res) && "result" in res ? res.result : res;
        data = typeof val === "string" ? parseJsonOrText(val) : val;
      } else if (spec.cmd) {
        if (!deps.cloudTest) throw new Error("Cloudflare container is unavailable.");
        // Lock per project so two artifacts cannot interleave syncWorkspace and exec on the shared container.
        if (this.active.has(projectId))
          throw new Error("A query is already running for this project.");
        this.active.add(projectId);
        locked = true;
        const box = deps.cloudTest.getByName(`artifact-${projectId}`);
        const rev = await deps.currentRevision(projectId).catch(() => null);
        if (rev && !(await box.hasSyncedRevision(rev))) {
          const stream = await checkoutStream(deps.bucket, {
            projectId,
            revision: rev,
            command: "sync",
            timeoutSeconds: 30,
            target: "cloudflare",
          });
          const sync = await box.syncWorkspace(stream, rev);
          if (!sync.ok) throw new Error(sync.error ?? "Cloud container sync failed.");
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
        if (out.truncated) throw new Error("Artifact query output was truncated at 128 KB.");
        const parsed = parseJsonOrText(out.stdout);
        data =
          parsed === out.stdout ? { stdout: out.stdout, stderr: out.stderr, exitCode: 0 } : parsed;
      } else {
        throw new Error("Query has no target.");
      }

      const json = JSON.stringify(data) ?? "null";
      if (enc.encode(json).byteLength > 256 * 1024)
        throw new Error("Artifact query result exceeded 256 KB.");
      return { data, truncated: false };
    } finally {
      if (locked) this.active.delete(projectId);
    }
  }
}
