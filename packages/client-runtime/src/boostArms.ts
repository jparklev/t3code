import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

export interface BoostArmsController {
  readonly atom: Atom.Writable<Readonly<Record<string, number>>>;
  readonly arm: (threadKey: string) => void;
  /** With `arm`, clears only that arm, so a send never consumes one toggled while in flight. */
  readonly disarm: (threadKey: string, arm?: number) => void;
  readonly read: (threadKey: string) => number | undefined;
}

/**
 * Shared one-shot Boost arm state keyed by scoped thread key.
 * Used by Web, Mobile, and Nitro so arm/disarm race semantics stay identical across clients.
 */
export function createBoostArms(
  registry: AtomRegistry.AtomRegistry,
  label?: string,
): BoostArmsController {
  const base = Atom.make<Readonly<Record<string, number>>>({});
  const atom = (label ? base.pipe(Atom.withLabel(label)) : base).pipe(Atom.keepAlive);
  let nextToken = 1;

  return {
    atom,
    arm(threadKey: string): void {
      const token = nextToken;
      nextToken += 1;
      registry.set(atom, {
        ...registry.get(atom),
        [threadKey]: token,
      });
    },
    disarm(threadKey: string, arm?: number): void {
      const current = registry.get(atom);
      if (current[threadKey] === undefined || (arm !== undefined && current[threadKey] !== arm)) {
        return;
      }
      const { [threadKey]: _removed, ...rest } = current;
      registry.set(atom, rest);
    },
    read(threadKey: string): number | undefined {
      return registry.get(atom)[threadKey];
    },
  };
}
