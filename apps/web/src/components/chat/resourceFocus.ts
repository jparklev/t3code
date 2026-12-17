import { Atom } from "effect/reactivity";

export const pinnedResource = Atom.family((_threadKey: string) =>
  Atom.make<string | null>(null).pipe(Atom.keepAlive),
);

export const hoveredResource = Atom.family((_threadKey: string) =>
  Atom.make<string | null>(null).pipe(Atom.keepAlive),
);

export const activeResource = Atom.family((threadKey: string) =>
  Atom.make((get) => get(pinnedResource(threadKey)) ?? get(hoveredResource(threadKey))),
);
