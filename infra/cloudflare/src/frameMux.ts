// Rewrites per-brain frame IDs onto one monotonic wire namespace so N brains share 1 Hand cleanly.
export class FrameMux<B> {
  private nextId = 0;
  private readonly byWire = new Map<number, { brain: B; clientId: number }>();
  private readonly byBrain = new Map<B, Map<number, number>>();

  constructor(initialNextId = 0) {
    this.nextId = initialNextId;
  }

  get currentNextId() {
    return this.nextId;
  }

  restore(brain: B, routes: readonly [number, number][]) {
    if (!routes.length) return;
    let map = this.byBrain.get(brain);
    if (!map) {
      map = new Map();
      this.byBrain.set(brain, map);
    }
    for (const [clientId, wireId] of routes) {
      map.set(clientId, wireId);
      this.byWire.set(wireId, { brain, clientId });
      if (wireId > this.nextId) this.nextId = wireId;
    }
  }

  snapshot(brain: B): [number, number][] {
    return Array.from(this.byBrain.get(brain)?.entries() ?? []);
  }

  removeBrain(brain: B) {
    const map = this.byBrain.get(brain);
    if (!map) return;
    for (const wireId of map.values()) this.byWire.delete(wireId);
    this.byBrain.delete(brain);
  }

  clear() {
    this.byWire.clear();
    this.byBrain.clear();
  }

  fromBrain(brain: B, frame: string): string | null {
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(frame) as Record<string, unknown>;
    } catch {
      return frame;
    }
    if (!parsed || typeof parsed !== "object") return frame;
    if (parsed.type === "ack" && Array.isArray(parsed.ids)) {
      const map = this.byBrain.get(brain);
      if (!map) return null;
      const mapped: number[] = [];
      for (const id of parsed.ids) {
        if (typeof id !== "number") continue;
        const wireId = map.get(id);
        if (wireId === undefined) continue;
        mapped.push(wireId);
        map.delete(id);
        this.byWire.delete(wireId);
      }
      return mapped.length ? JSON.stringify({ ...parsed, ids: mapped }) : null;
    }
    if (typeof parsed.id === "number") {
      let map = this.byBrain.get(brain);
      if (!map) {
        map = new Map();
        this.byBrain.set(brain, map);
      }
      let wireId = map.get(parsed.id);
      if (wireId === undefined) {
        wireId = ++this.nextId;
        map.set(parsed.id, wireId);
        this.byWire.set(wireId, { brain, clientId: parsed.id });
      }
      return JSON.stringify({ ...parsed, id: wireId });
    }
    return frame;
  }

  fromHand(frame: string): { target: B | "broadcast"; frame: string } | null {
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(frame) as Record<string, unknown>;
    } catch {
      return { target: "broadcast", frame };
    }
    if (!parsed || typeof parsed !== "object" || typeof parsed.id !== "number") {
      return { target: "broadcast", frame };
    }
    const route = this.byWire.get(parsed.id);
    if (!route) return null;
    return { target: route.brain, frame: JSON.stringify({ ...parsed, id: route.clientId }) };
  }
}
