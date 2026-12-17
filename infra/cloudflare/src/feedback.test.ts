import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { Board } from "nanocode-ts";
import { describe, expect, it } from "vite-plus/test";
import { FeedbackStore } from "./feedback.ts";

function memoryStorage(): DurableObjectStorage {
  const map = new Map<string, unknown>();
  return {
    kv: {
      get: <T>(key: string) => map.get(key) as T | undefined,
      put: (key: string, value: unknown) => {
        map.set(key, value);
      },
      delete: (key: string) => map.delete(key),
      list: <T>({ prefix = "" }: { prefix?: string } = {}) =>
        Array.from(map.entries())
          .filter(([k]) => k.startsWith(prefix))
          .toSorted(([a], [b]) => a.localeCompare(b)) as [string, T][],
    },
  } as unknown as DurableObjectStorage;
}

describe("FeedbackStore backed by Nanocode Board", () => {
  it("posts reports to the Board, gates on readyCount, and supports claim/reply/finish lifecycle", async () => {
    const sql = await Board.memorySql();
    let board: Board.Board | undefined;
    const store = new FeedbackStore(memoryStorage(), async () => {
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
    });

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

    await store.boardAction({
      action: "reply",
      id: submitted.id,
      body: "Fixed via persistent t3-agent-browser.service.",
    });

    const finished = (await store.boardAction({
      action: "finish",
      id: submitted.id,
      claim: reclaimed.claim,
      outcome: "done",
      summary: "Verified label persistence across bwrap shells.",
    })) as { ok: boolean };
    expect(finished.ok).toBe(true);

    expect(await store.readyCount()).toBe(0);
    expect(store.list()).toHaveLength(0);

    const summary = await store.summary();
    expect(summary).toHaveLength(1);
    expect(summary[0]).toMatchObject({
      id: submitted.id,
      scope: "fleet-feedback",
      title: "Browser label drops across Bash calls",
      stage: "done",
      kind: "kink",
      host: "lab-1",
      outcome: "Verified label persistence across bwrap shells.",
    });
    expect(summary[0]?.replies.some((r) => r.body.includes("t3-agent-browser.service"))).toBe(true);

    await board?.close();
    sql.close();
  });
});
