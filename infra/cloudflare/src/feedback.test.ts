import { Board } from "nanocode-ts";
import { describe, expect, it } from "vite-plus/test";
import { FeedbackStore } from "./feedback.ts";

describe("FeedbackStore backed by Nanocode Board", () => {
  it("posts reports to the Board, gates on readyCount, and supports claim/release/reply/finish", async () => {
    const sql = await Board.memorySql();
    let board: Board.Board | undefined;
    const store = new FeedbackStore(async () => {
      board ??= await Board.open({
        sql,
        scope: "fleet-feedback",
        actor: "agent:fleet",
      });
      return board;
    });

    expect(await store.readyCount()).toBe(0);

    const submitted = await store.submit({
      title: "Browser label drops across Bash calls",
      intent: "Reuse --label cdpv across calls",
      details: "bwrap killed the agent-browser daemon between calls.",
      workaround: "Run persistent t3-agent-browser.service",
      kind: "kink",
      host: "lab-1",
      provider: "claudeAgent",
      model: "claude-opus-5-5",
      project: "proj-1",
      thread_id: "thread-1",
    });

    expect(await store.readyCount()).toBe(1);

    const listed = (await store.boardAction({ action: "list", status: "open" })) as {
      tasks: { id: string; title: string; stage: string; kind?: string }[];
    };
    expect(listed.tasks).toHaveLength(1);
    expect(listed.tasks[0]).toMatchObject({
      id: submitted.id,
      title: "Browser label drops across Bash calls",
      stage: "open",
      kind: "kink",
      threadId: "thread-1",
    });
    expect(listed.tasks[0]).not.toHaveProperty("environmentId");

    const claimed = (await store.boardAction({ action: "claim", id: submitted.id })) as {
      ok: boolean;
      claim: string;
    };
    expect(claimed.ok).toBe(true);
    expect(claimed.claim).toBeTruthy();
    expect(await store.readyCount()).toBe(0);

    const released = (await store.boardAction({
      action: "release",
      id: submitted.id,
      summary: "Needs user input",
    })) as { ok: boolean; released: boolean };
    expect(released).toEqual({ ok: true, id: submitted.id, released: true });
    expect(await store.readyCount()).toBe(1);

    const reclaimed = (await store.boardAction({ action: "claim", id: submitted.id })) as {
      ok: boolean;
      claim: string;
    };
    expect(reclaimed.ok).toBe(true);

    await store.boardAction(
      { action: "reply", id: submitted.id, body: "Fixed via persistent t3-agent-browser.service." },
      "thread-9",
    );

    const finished = (await store.boardAction({
      action: "finish",
      id: submitted.id,
      claim: reclaimed.claim,
      outcome: "done",
      summary: "Verified label persistence across bwrap shells.",
    })) as { ok: boolean };
    expect(finished.ok).toBe(true);
    expect(await store.readyCount()).toBe(0);

    const done = (await store.boardAction({ action: "list", status: "done" })) as {
      tasks: {
        id: string;
        scope: string;
        title: string;
        stage: string;
        kind?: string;
        host?: string;
        outcome?: string;
        replies: { body: string }[];
      }[];
    };
    expect(done.tasks).toHaveLength(1);
    expect(done.tasks[0]).toMatchObject({
      id: submitted.id,
      scope: "fleet-feedback",
      title: "Browser label drops across Bash calls",
      stage: "done",
      kind: "kink",
      host: "lab-1",
      outcome: "Verified label persistence across bwrap shells.",
    });
    expect(done.tasks[0]?.replies.at(-1)?.body).toBe(
      "Fixed via persistent t3-agent-browser.service.\n\n(thread thread-9)",
    );

    // A report this Worker's own threads filed names the environment that can open it.
    const { id: _, created_at: __, ...report } = submitted;
    const own = await store.submit({ ...report, host: "t3-nanocode", thread_id: "thread-2" });
    const open = (await store.boardAction({ action: "list" })) as { tasks: { id: string }[] };
    expect(open.tasks.find((t) => t.id === own.id)).toMatchObject({
      threadId: "thread-2",
      environmentId: "cloudflare",
    });

    for (let i = 0; i < 50; i++) await store.submit({ ...report, title: `bulk ${i}` });
    const many = (await store.boardAction({ action: "list" })) as {
      count: number;
      tasks: unknown[];
    };
    expect(many.count).toBe(51);
    expect(many.tasks).toHaveLength(50);

    await board?.close();
    sql.close();
  });
});
