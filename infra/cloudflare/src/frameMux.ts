// Routes per-brain frames onto one Hand cleanly: passes unique 50-bit IDs through unchanged,
// rewrites only on collision, and forwards handshake acks (`ids: []`) verbatim.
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

  private allocWireId(): number {
    do {
      this.nextId++;
    } while (this.byWire.has(this.nextId));
    return this.nextId;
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
      if (parsed.ids.length === 0) return frame;
      const map = this.byBrain.get(brain);
      if (!map) return frame;
      let changed = false;
      const mapped: number[] = [];
      for (const id of parsed.ids) {
        if (typeof id !== "number") continue;
        const wireId = map.get(id);
        if (wireId === undefined) continue;
        if (wireId !== id) changed = true;
        mapped.push(wireId);
        map.delete(id);
        this.byWire.delete(wireId);
      }
      if (!mapped.length) return null;
      return changed ? JSON.stringify({ ...parsed, ids: mapped }) : frame;
    }
    // A brain back on a new connection still waits for these calls.
    if (parsed.type === "resume" && Array.isArray(parsed.pending)) {
      this.restore(
        brain,
        parsed.pending.map((id: number) => [id, id]),
      );
      return frame;
    }
    if (typeof parsed.id === "number") {
      let map = this.byBrain.get(brain);
      if (!map) {
        map = new Map();
        this.byBrain.set(brain, map);
      }
      let wireId = map.get(parsed.id);
      if (wireId === undefined) {
        const owner = this.byWire.get(parsed.id);
        wireId = !owner || owner.brain === brain ? parsed.id : this.allocWireId();
        map.set(parsed.id, wireId);
        this.byWire.set(wireId, { brain, clientId: parsed.id });
      }
      return wireId === parsed.id ? frame : JSON.stringify({ ...parsed, id: wireId });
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
    return {
      target: route.brain,
      frame:
        route.clientId === parsed.id ? frame : JSON.stringify({ ...parsed, id: route.clientId }),
    };
  }
}
