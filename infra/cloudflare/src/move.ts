import type { Env } from "./worker.ts";

// Moves the shared environment to a new object near `locationHint`: check /status/<new>, then POST
// /freeze/<new>, /freeze/<old>, /become/<new>/<old>, /thaw/<new> and ship environment.ts with the new
// name. The old object stays whole. To go back, freeze the new one, thaw the old one and restore its name.
export default {
  async fetch(request: Request, env: Pick<Env, "ENVIRONMENT"> & { T3_ADMIN: string }) {
    if (request.headers.get("Authorization") !== "Bearer " + env.T3_ADMIN)
      return new Response(null, { status: 401 });
    const [, action, name = "", from = ""] = new URL(request.url).pathname.split("/");
    const at = env.ENVIRONMENT.getByName(name, { locationHint: "enam" });
    if (action === "status")
      return at.fetch("https://environment/admin/status", {
        headers: { Authorization: "Bearer " + env.T3_ADMIN },
      });
    if (request.method !== "POST") return new Response(null, { status: 405 });
    if (action === "become") return Response.json(await at.become(from));
    // Freezing restarts the object, which drops the call.
    const said = await at.freeze(action === "freeze").catch((error: Error) => error.message);
    return Response.json(said);
  },
};
