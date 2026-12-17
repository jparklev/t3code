import { describe, expect, it } from "vite-plus/test";
import { FrameMux } from "./frameMux.ts";

describe("FrameMux", () => {
  it("routes overlapping client IDs from concurrent brains to distinct wire IDs and demuxes replies", () => {
    const mux = new FrameMux<string>();

    // Brain A and Brain B both send request id=1 simultaneously.
    const toHandA = mux.fromBrain("brainA", JSON.stringify({ type: "request", id: 1, cmd: "a" }));
    const toHandB = mux.fromBrain("brainB", JSON.stringify({ type: "request", id: 1, cmd: "b" }));
    expect(toHandA).toBeTruthy();
    expect(toHandB).toBeTruthy();

    const parsedA = JSON.parse(toHandA!) as { type: string; id: number; cmd: string };
    const parsedB = JSON.parse(toHandB!) as { type: string; id: number; cmd: string };
    expect(parsedA.id).not.toBe(parsedB.id);
    expect(parsedA.cmd).toBe("a");
    expect(parsedB.cmd).toBe("b");

    // Hand replies out of order: B's reply arrives first, then A's update and reply.
    const replyB = mux.fromHand(
      JSON.stringify({ type: "reply", id: parsedB.id, result: { Ok: "B" } }),
    );
    expect(replyB).toEqual({
      target: "brainB",
      frame: JSON.stringify({ type: "reply", id: 1, result: { Ok: "B" } }),
    });

    const updateA = mux.fromHand(
      JSON.stringify({ type: "update", id: parsedA.id, chunk: "partial" }),
    );
    expect(updateA).toEqual({
      target: "brainA",
      frame: JSON.stringify({ type: "update", id: 1, chunk: "partial" }),
    });

    const replyA = mux.fromHand(
      JSON.stringify({ type: "reply", id: parsedA.id, result: { Ok: "A" } }),
    );
    expect(replyA).toEqual({
      target: "brainA",
      frame: JSON.stringify({ type: "reply", id: 1, result: { Ok: "A" } }),
    });
  });

  it("rewrites ack IDs and drops frames for closed brains without affecting siblings", () => {
    const mux = new FrameMux<string>();
    const reqA = JSON.parse(
      mux.fromBrain("brainA", JSON.stringify({ type: "request", id: 7 }))!,
    ) as { id: number };
    const reqB = JSON.parse(
      mux.fromBrain("brainB", JSON.stringify({ type: "request", id: 7 }))!,
    ) as { id: number };

    // Brain A acks id=7; Hand sees Brain A's wire ID only.
    const ackA = mux.fromBrain("brainA", JSON.stringify({ type: "ack", ids: [7] }));
    expect(JSON.parse(ackA!)).toEqual({ type: "ack", ids: [reqA.id] });

    // Closing Brain A clears its state while Brain B still receives replies.
    mux.removeBrain("brainA");
    expect(mux.fromHand(JSON.stringify({ type: "reply", id: reqA.id }))).toBeNull();
    expect(mux.fromHand(JSON.stringify({ type: "reply", id: reqB.id, ok: true }))).toEqual({
      target: "brainB",
      frame: JSON.stringify({ type: "reply", id: 7, ok: true }),
    });
  });

  it("forwards empty handshake acks verbatim and preserves unique IDs without rewriting", () => {
    const mux = new FrameMux<string>();
    const ack = '{"type":"ack","ids":[]}';
    expect(mux.fromBrain("brainA", ack)).toBe(ack);

    const uniqueA = '{"type":"request","id":3656135137226884,"cmd":"a"}';
    const uniqueB = '{"type":"request","id":3656135137226885,"cmd":"b"}';
    expect(mux.fromBrain("brainA", uniqueA)).toBe(uniqueA);
    expect(mux.fromBrain("brainB", uniqueB)).toBe(uniqueB);

    const replyB = '{"type":"reply","id":3656135137226885,"ok":true}';
    expect(mux.fromHand(replyB)).toEqual({ target: "brainB", frame: replyB });
  });

  it("restores per-brain route snapshots after hibernation", () => {
    const mux = new FrameMux<string>();
    const reqA = JSON.parse(
      mux.fromBrain("brainA", JSON.stringify({ type: "request", id: 3 }))!,
    ) as { id: number };
    const snapshot = mux.snapshot("brainA");
    expect(snapshot).toEqual([[3, reqA.id]]);

    const restored = new FrameMux<string>();
    restored.restore("brainA", snapshot);
    expect(restored.fromHand(JSON.stringify({ type: "reply", id: reqA.id, ok: 1 }))).toEqual({
      target: "brainA",
      frame: JSON.stringify({ type: "reply", id: 3, ok: 1 }),
    });
  });
});
