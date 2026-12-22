import type { Fetcher, Request } from "@cloudflare/workers-types";
import { environment } from "./environment.ts";
import type { Env } from "./worker.ts";

const cors = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "*",
  "Access-Control-Max-Age": "7200",
};

// What a client reaches first. It must stay tiny: a cold start of the whole server takes about a second.
export async function front(request: Request, env: Pick<Env, "ENVIRONMENT">) {
  const path = new URL(request.url).pathname;
  // The stock web client sends trace batches even with tracing disabled. Discard them here.
  if (path === "/api/observability/v1/traces" && request.method === "POST")
    return new Response(null, { status: 204, headers: cors });
  if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: cors });
  if (path === "/.well-known/t3/environment") return Response.json(environment, { headers: cors });
  const response = await env.ENVIRONMENT.getByName("default").fetch(request);
  if (response.status === 101) return response;
  const headers = new Headers(response.headers);
  for (const [key, value] of Object.entries(cors)) headers.set(key, value);
  return new Response(response.body, { status: response.status, headers });
}

export default {
  // Hands and their bundles stay with the main Worker.
  fetch: (request: Request, env: Pick<Env, "ENVIRONMENT"> & { MAIN: Fetcher }) =>
    new URL(request.url).pathname.startsWith("/machine")
      ? env.MAIN.fetch(request)
      : front(request, env),
};
