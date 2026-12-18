import type { DurableObjectStorage, Request } from "@cloudflare/workers-types";
import {
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  ORCHESTRATION_PROTOCOL_VERSION,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  ServerSettings,
  authScopeResponse,
  type ServerConfig,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";

const decodeSettings = Schema.decodeUnknownOption(ServerSettings);
export const readSettings = (storage: DurableObjectStorage): ServerSettings =>
  Option.getOrElse(
    decodeSettings(storage.kv.get<unknown>("settings")),
    () => DEFAULT_SERVER_SETTINGS,
  );

export const environment: ServerConfig["environment"] = {
  environmentId: EnvironmentId.make("cloudflare"),
  label: "Cloudflare",
  platform: { os: "unknown", arch: "other" },
  serverVersion: "0.1.16-cloudflare",
  orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
  capabilities: {
    repositoryIdentity: false,
    connectionProbe: true,
    oneTimeSchedules: true,
    scheduledTaskThreadModes: true,
    scheduledTaskGateScripts: true,
    cloudProjectResources: true,
    attachmentUploads: true,
    fileAttachments: { maxUploadBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES },
    inlineMessageContext: true,
    sideChats: true,
    threadSettlement: true,
    threadSnooze: true,
    threadGroups: true,
    threadStop: true,
  },
};

export const auth: ServerConfig["auth"] = {
  policy: "loopback-browser",
  bootstrapMethods: ["one-time-token"],
  sessionMethods: ["browser-session-cookie", "bearer-access-token"],
  sessionCookieName: "t3-cloudflare",
};
export const permissions = authScopeResponse([
  "orchestration:read",
  "orchestration:operate",
  "filesystem:read",
  "filesystem:write",
  "source-control:write",
]);
type Session = { key: string; id: string; expires: number; origin: string };
const lifetime = 8 * 60 * 60;

// The optional browser flow is local only. A new launcher rotates the one-time credential.
export async function browser(request: Request, storage: DurableObjectStorage, pairing: string) {
  const url = new URL(request.url);
  const origin = request.headers.get("origin");
  const deny = () => new Response(null, { status: 403 });
  if (!["127.0.0.1", "localhost"].includes(url.hostname) || (origin && origin !== url.origin))
    return deny();
  const now = DateTime.toEpochMillis(DateTime.nowUnsafe());
  const cookie = auth.sessionCookieName + "=";
  const method = "browser-session-cookie";
  const reply = (value: unknown, headers?: Record<string, string>) =>
    Response.json(value, { headers: { "Cache-Control": "no-store", ...headers } });
  if (url.pathname === "/api/auth/browser-session" && request.method === "POST") {
    if (!origin || !request.headers.get("Content-Type")?.startsWith("application/json"))
      return deny();
    const body = await request.json<{ credential?: string }>().catch(() => null);
    if (body?.credential !== pairing || storage.kv.get<Session>("browser")?.key === pairing)
      return deny();
    const id = SecureRandom.uuidV4Unsafe();
    const expires = now + lifetime * 1000;
    storage.kv.put("browser", { key: pairing, id, expires, origin });
    return reply(
      {
        authenticated: true,
        ...permissions,
        sessionMethod: method,
        expiresAt: DateTime.formatIso(DateTime.makeUnsafe(expires)),
      },
      {
        "Set-Cookie": cookie + id + "; HttpOnly; SameSite=Strict; Path=/; Max-Age=" + lifetime,
      },
    );
  }
  const current = storage.kv.get<Session>("browser");
  const authenticated =
    current?.key === pairing &&
    current.origin === url.origin &&
    current.expires > now &&
    !!request.headers
      .get("Cookie")
      ?.split(/;\s*/)
      .includes(cookie + current.id);
  if (url.pathname === "/api/auth/session" && request.method === "GET")
    return reply(
      authenticated
        ? { authenticated, auth, ...permissions, sessionMethod: method }
        : { authenticated: false, auth },
    );
  if (
    authenticated &&
    request.method === "GET" &&
    (url.pathname !== "/ws" || origin === url.origin)
  )
    return;
  return deny();
}
