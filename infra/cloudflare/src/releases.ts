import type { DurableObjectStorage, Request } from "@cloudflare/workers-types";
import { Board } from "nanocode-ts";
import { Sql } from "nanocode-ts/cloudflare";
import wasm from "nanocode-ts/nanocode_board.wasm";
import type { Answer } from "./project.ts";

// Only this provisioned T3 task maps to the fixed release operation. No prompt or shell
// input crosses the boundary to the machine that holds the deployment credentials.
export const releaseTask = "scheduled-task:cloudflare-upstream-v1";
type Release = { id: string; threadId: string };
export class Releases {
  private board?: Promise<Board.Board>;
  private readonly storage;
  constructor(storage: DurableObjectStorage) {
    this.storage = storage;
  }
  private open() {
    return (this.board ??= Board.open({
      module: wasm,
      sql: Sql.create(this.storage),
      scope: "releases",
      actor: "agent:updater",
    }));
  }
  async enqueue(job: Release) {
    const board = await this.open();
    const posted = await board.post({ id: job.id, spec: "sync-test-deploy" }, { key: job.id });
    if (!posted.ok) throw new Error("Could not post release");
    this.storage.kv.put("release", job);
  }
  async handle(
    request: Request,
    finish: (threadId: string, runId: string, answer: Answer) => Promise<void>,
  ) {
    const job = this.storage.kv.get<Release>("release");
    const reply = (data: unknown) =>
      Response.json(data, { headers: { "Cache-Control": "no-store" } });
    if (!job) return reply(null);
    const board = await this.open();
    const task = await board.task(job.id);
    if (!task) throw new Error("Missing release");
    if (request.method === "GET" && !task.outcome) {
      if (
        task.stage !== "held" &&
        !(await board.claim(job.id, { leaseMs: 2 * 60 * 60 * 1000, cap: 1 })).ok
      )
        return reply(null);
      return reply({ id: job.id });
    }
    let outcome = task.outcome;
    if (!outcome) {
      if (request.method !== "POST" || !task.claim) return new Response(null, { status: 409 });
      const body = await request.json<{ id: string; message: string; ok: boolean }>();
      if (body.id !== job.id) return reply(null);
      if (
        typeof body.ok !== "boolean" ||
        typeof body.message !== "string" ||
        !body.message ||
        body.message.length > 512
      )
        return new Response(null, { status: 400 });
      outcome = body.ok ? { done: body.message } : { failed: body.message };
      if (!(await board.finish(job.id, task.claim, outcome)).ok)
        return new Response(null, { status: 409 });
    }
    await finish(
      job.threadId,
      job.id,
      "done" in outcome ? { ok: true, text: outcome.done } : { ok: false, text: outcome.failed },
    );
    if (this.storage.kv.get<Release>("release")?.id === job.id) this.storage.kv.delete("release");
    return reply(null);
  }
}
