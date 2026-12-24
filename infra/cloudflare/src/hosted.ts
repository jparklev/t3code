import type { Env as LoaderEnv } from "nanocode-ts/cloudflare/loader-cells";
import type {
  DurableObjectNamespace,
  DurableObjectStorage,
  Request as WorkerRequest,
} from "@cloudflare/workers-types";
import {
  AuthAccessTokenType,
  authScopeResponse,
  AuthEnvironmentMaintainScope,
  AuthEnvironmentBootstrapTokenType,
  AuthTokenExchangeGrantType,
} from "@t3tools/contracts/auth";
import * as DateTime from "effect/DateTime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import { Egress } from "nanocode-ts/plans/cloudflare";
import { relay } from "nanocode-ts/plans/cloudflare/container";
import type { PlanDispatch } from "./agent.ts";
import { auth, permissions as basePermissions } from "./browser.ts";
import { encodePage, readPage } from "./copy.ts";
import { discoverHomeSkills, parseHomeBundle, readHome, writeHome } from "./instructions.ts";
import { account, planRequest } from "./planRequest.ts";
const permissions = authScopeResponse([
  ...basePermissions.permissions,
  AuthEnvironmentMaintainScope,
]);

export interface Hosted extends LoaderEnv {
  PLANS: DurableObjectNamespace;
  VERSION?: { id: string };
  RELAY: Parameters<typeof relay>[0];
  T3_ADMIN: string;
}

const plans = Egress.durable<Hosted>((env) => env.PLANS);
const gateway = Egress.binding<Hosted>({ plans, relay: (env) => relay(env.RELAY) });

// Only this fixed vault and the Codex socket are accessible to the runtime.
export function codexSocket(env: Hosted) {
  const binding = gateway(env);
  return (headers: [string, string][]) =>
    binding.fetch(
      new Request("https://egress.internal/socket", {
        headers: {
          upgrade: "websocket",
          "x-nanocode-socket": JSON.stringify({
            provider: "codex",
            authority: { account_id: account },
            // They name the session, which leads back to the machine that holds its prompt cache.
            headers,
          }),
        },
      }),
    );
}

export function planModel(env: Hosted, provider: Parameters<typeof planRequest>[0]): PlanDispatch {
  const binding = gateway(env);
  return async (request, signal) => binding.fetch(await planRequest(provider, request, signal));
}

const digest = async (s: string) => {
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s));
  return Array.from(new Uint8Array(bytes), (n) => n.toString(16).padStart(2, "0")).join("");
};
type Grant = { hash: string; expires: number };
const uuid = SecureRandom.uuidV4Unsafe;

// The default slot retains existing Nightly pairings. Each named client can re-pair independently.
export async function hosted(
  request: WorkerRequest,
  storage: DurableObjectStorage,
  env: Hosted,
  machines: number,
) {
  const url = new URL(request.url);
  const path = url.pathname;
  const authorization = request.headers.get("Authorization");
  const admin = authorization === "Bearer " + env.T3_ADMIN;
  const now = DateTime.toEpochMillis(DateTime.nowUnsafe());
  const ok = (value: unknown) => Response.json(value, { headers: { "Cache-Control": "no-store" } });
  const deny = () => new Response(null, { status: 401 });
  const hash = (value: string) => digest(env.T3_ADMIN + ":" + value);
  const kv = storage.kv;
  const desktops = () => kv.list<Grant>({ prefix: "desktop" });
  if (admin && path === "/admin/codex") {
    const vault = plans(env, account);
    let { codex } = await vault.status();
    // Starting device login replaces a credential. Never do that for a signed-in owner.
    if (request.method === "POST" && (codex.state === "signed_out" || codex.state === "expired")) {
      const login = await vault.signIn({ provider: "codex" });
      if (login.provider === "codex") codex = login.status;
    }
    return ok(codex.state === "pending" ? codex : { state: codex.state });
  }
  if (admin && (path === "/admin/antigravity" || path === "/admin/claude")) {
    const provider = path === "/admin/antigravity" ? "antigravity" : "claude";
    const vault = plans(env, account);
    if (request.method === "POST") {
      const body = await request.json<{ code?: string }>().catch(() => ({}) as { code?: string });
      if (body.code) {
        return ok(await vault.complete({ provider, code: body.code }));
      }
      const status = (await vault.status())[provider];
      if (status.state === "authenticated" || status.state === "unavailable")
        return ok({ state: status.state });
      return ok(await vault.signIn({ provider }));
    }
    const status = (await vault.status())[provider];
    return ok(status.state === "pending" ? status : { state: status.state });
  }
  if (admin && path === "/admin/home") {
    if (request.method === "DELETE") writeHome(storage, { skills: {} });
    else if (request.method === "PUT") {
      try {
        writeHome(storage, parseHomeBundle(await request.json()));
      } catch (error) {
        return new Response(error instanceof Error ? error.message : "Invalid home bundle.", {
          status: 400,
        });
      }
    }
    const home = readHome(storage);
    return ok({
      agentsMdBytes: home.agentsMd ? new TextEncoder().encode(home.agentsMd).length : 0,
      fileCount: Object.keys(home.skills).length,
      skills: discoverHomeSkills(home).map(({ name, description, path }) => ({
        name,
        description,
        path,
      })),
    });
  }
  if (admin && path === "/admin/copy")
    return new Response(
      encodePage(
        readPage(
          storage,
          url.searchParams.get("table") ?? undefined,
          url.searchParams.get("after") ?? "",
        ),
      ),
      { headers: { "Cache-Control": "no-store" } },
    );
  if (admin && path === "/admin/status") {
    const [status, trace] = await Promise.all([
      plans(env, account).status(),
      // oxlint-disable-next-line effecttsgo/global-fetch -- The hosted Worker's admin routes run outside Effect.
      fetch("https://www.cloudflare.com/cdn-cgi/trace").then((r) => r.text()),
    ]);
    return ok({
      version: env.VERSION?.id,
      colo: /colo=(\w+)/.exec(trace)?.[1],
      machines,
      codex: status.codex.state === "authenticated",
      antigravity: status.antigravity.state === "authenticated",
      claude: status.claude.state === "authenticated",
      paired: Array.from(desktops()).some(([, grant]) => grant.expires > now),
      connectedAt: kv.get("connectedAt"),
    });
  }
  if (admin && path === "/admin/pair" && request.method === "POST") {
    const token = uuid();
    const app = url.searchParams.get("app");
    if (app && app.length > 128) return deny();
    const slot = app ? "desktop:" + app : "desktop";
    kv.put("pair", { hash: await hash(token), expires: now + 120000, slot });
    return ok({ token });
  }
  if (path === "/oauth/token" && request.method === "POST") {
    const form = new URLSearchParams(await request.text());
    if (
      form.get("subject_token_type") !== AuthEnvironmentBootstrapTokenType ||
      form.get("grant_type") !== AuthTokenExchangeGrantType ||
      form.get("requested_token_type") !== AuthAccessTokenType ||
      form.has("scope")
    )
      return deny();
    const token = uuid();
    const expires = 30 * 86400;
    const grant = { hash: await hash(token), expires: now + expires * 1000 };
    const candidate = await hash(form.get("subject_token") ?? "");
    const pair = kv.get<Grant & { slot?: string }>("pair");
    if (!pair || pair.expires <= now || pair.hash !== candidate) return deny();
    kv.delete("pair");
    const slot = pair.slot ?? "desktop";
    for (const [key, ticket] of kv.list<{ slot?: string }>({ prefix: "ticket:" })) {
      if ((ticket.slot ?? "desktop") === slot) kv.delete(key);
    }
    kv.put(slot, grant);
    return ok({
      access_token: token,
      issued_token_type: AuthAccessTokenType,
      token_type: "Bearer",
      expires_in: expires,
      scope: permissions.permissions.join(" "),
    });
  }
  if (admin) return;
  const ticket = path === "/ws" && url.searchParams.get("wsTicket");
  const token = ticket || (authorization?.startsWith("Bearer ") && authorization.slice(7));
  if (!token) return deny();
  const candidate = await hash(token);
  const [slot, grant] = ticket
    ? [undefined, kv.get<Grant>("ticket:" + candidate)]
    : (Array.from(desktops()).find(([, value]) => value.hash === candidate) ?? []);
  if (!grant || grant.expires <= now || grant.hash !== candidate) return deny();
  if (path === "/api/auth/session")
    return ok({
      authenticated: true,
      auth: { ...auth, policy: "remote-reachable", sessionMethods: ["bearer-access-token"] },
      ...permissions,
      sessionMethod: "bearer-access-token",
      expiresAt: DateTime.formatIso(DateTime.makeUnsafe(grant.expires)),
    });
  if (
    request.method === "POST" &&
    ["/api/auth/websocket-ticket", "/api/auth/websocket-ticket/rpc"].includes(path)
  ) {
    const ticket = uuid();
    const expires = Math.min(now + 30000, grant.expires);
    const key = await hash(ticket);
    if (!slot || kv.get<Grant>(slot)?.hash !== grant.hash) return deny();
    for (const [key, grant] of kv.list<Grant>({ prefix: "ticket:" }))
      if (grant.expires <= now) kv.delete(key);
    kv.put("ticket:" + key, { hash: key, expires, slot });
    return ok({ ticket, expiresAt: DateTime.formatIso(DateTime.makeUnsafe(expires)) });
  }
  if (path === "/ws" && request.headers.get("upgrade")?.toLowerCase() === "websocket") {
    if (ticket) kv.delete("ticket:" + candidate);
    kv.put("connectedAt", now);
  }
}
