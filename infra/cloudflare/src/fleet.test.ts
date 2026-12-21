import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { beforeEach, describe, expect, it, vi } from "vite-plus/test";
import { Fleet } from "./fleet.ts";
import type { Machines } from "./machine.ts";
import type { Env } from "./worker.ts";

const load = { cores: 32, load1m: 4, memoryGiB: 60, freeGiB: 45, diskFreeGiB: 300 };
const holder = (threadId: string) => ({ host: "lab-1", threadId });
const job = { action: "claim", machine: "lab-1", work: "bench", cores: 8, memoryGiB: 10 };

describe("Fleet", () => {
  let silentSince: number | null = null;
  let fleet: Fleet;
  beforeEach(() => {
    const kv = new Map<string, unknown>();
    const storage = {
      kv: {
        get: (key: string) => kv.get(key),
        put: (key: string, value: unknown) => kv.set(key, value),
        delete: (key: string) => kv.delete(key),
        list: ({ prefix }: { prefix: string }) => [...kv].filter(([key]) => key.startsWith(prefix)),
      },
    } as unknown as DurableObjectStorage;
    fleet = new Fleet(
      storage,
      {} as Env,
      {
        has: (name: string) => name === "lab-1",
        load: async () => load,
        hands: async () => [{ name: "lab-1", status: "online" }],
        silentSince: async () => silentSince,
      } as unknown as Machines,
    );
  });

  it("keeps cores, memory and paths from being claimed twice", async () => {
    // 45 GiB free less a 10 GiB reserve leaves 35, even though 60 are installed.
    expect(await fleet.claim({ ...job, memoryGiB: 36 }, holder("a"))).toHaveProperty("error");
    const paths = ["/data/cache/"];
    expect(
      await fleet.claim({ ...job, cores: 20, memoryGiB: 30, paths }, holder("a")),
    ).toHaveProperty("ok");
    expect(await fleet.claim({ ...job, cores: 13 }, holder("b"))).toMatchObject({
      error: "lab-1 has room for 12 cores and 20 GiB.",
    });
    for (const path of ["/data/cache", "/data/cache/bazel", "/data"])
      expect(await fleet.claim({ ...job, paths: [path] }, holder("b"))).toHaveProperty("heldBy");
    expect(await fleet.claim({ ...job, paths: ["/data/cache2"] }, holder("b"))).toHaveProperty(
      "ok",
    );
    // A thread can resize its own claim, and release it.
    expect(await fleet.claim({ ...job, cores: 24, paths }, holder("a"))).toHaveProperty("ok");
    const release = { action: "release", machine: "lab-1" };
    expect(await fleet.claim(release, holder("a"))).toEqual({ ok: true, released: true });
    expect((await fleet.targets())[0]).toMatchObject({ load, claims: [{ threadId: "b" }] });
  });

  it("drops expired claims and rejects malformed ones", async () => {
    vi.useFakeTimers();
    try {
      await fleet.claim({ ...job, hours: 1 }, holder("a"));
      vi.advanceTimersByTime(3_600_001);
      expect((await fleet.targets())[0]).toMatchObject({ claims: [] });
    } finally {
      vi.useRealTimers();
    }
    for (const bad of [{ paths: ["cache"] }, { paths: ["/"] }, { cores: -1 }, { hours: 48 }])
      expect(await fleet.claim({ ...job, ...bad }, holder("a"))).toHaveProperty("error");
    expect(await fleet.claim(null, holder("a"))).toHaveProperty("error");
    expect(await fleet.claim({ ...job, machine: "nope" }, holder("a"))).toHaveProperty("error");
  });

  it("reports each long silence once", async () => {
    const at = 1_800_000_000_000;
    vi.useFakeTimers({ now: at });
    try {
      expect(await fleet.wentSilent("lab-1")).toBeNull();
      silentSince = at - 60_000;
      expect(await fleet.wentSilent("lab-1")).toBeNull();
      for (const since of [at - 700_000, at - 650_000]) {
        silentSince = since;
        expect(await fleet.wentSilent("lab-1")).toMatch(/lab-1 last answered/);
        expect(await fleet.wentSilent("lab-1")).toBeNull();
      }
    } finally {
      vi.useRealTimers();
    }
  });
});
