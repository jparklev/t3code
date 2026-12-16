import type { DurableObjectStorage } from "@cloudflare/workers-types";
import {
  CLOUD_PROJECT_SHARES_MAX,
  CLOUD_PROJECT_TIMEOUT,
  CloudProjectError,
  type CloudProjectChange,
  type CloudProjectExecution,
  type CloudProjectResources,
  type ProjectId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ProjectStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import { catalog, toolKey } from "./connectors.ts";
import { cloud } from "./peerRpc.ts";
import type { Peers } from "./peers.ts";
import { configuredShares, sameThread, type Ref } from "./threads.ts";
import type { Turns } from "./turns.ts";
import type { Env } from "./worker.ts";

// What the owner chose in T3. The Worker secrets stay the outer limit on connectors.
type Saved = { shares: Ref[]; off: string[]; execution: CloudProjectExecution };
const key = (projectId: string) => "resources:" + projectId;
const saved = (storage: DurableObjectStorage, projectId: string): Saved => ({
  shares: [],
  off: [],
  execution: { target: "auto", timeoutSeconds: CLOUD_PROJECT_TIMEOUT.default },
  ...storage.kv.get<Saved>(key(projectId)),
});

export const executionDefaults = (
  storage: DurableObjectStorage,
  projectId: string,
): { target: string; timeoutSeconds: number } => saved(storage, projectId).execution;

export const disabledTools = (storage: DurableObjectStorage, projectId: string) =>
  saved(storage, projectId).off;

export const threadShares = (storage: DurableObjectStorage, projectId: string, config?: string) => {
  const managed = configuredShares(config, projectId);
  const own = saved(storage, projectId).shares;
  return [
    ...managed.map((ref) => ({ ...ref, managed: true })),
    ...own
      .filter((ref) => !managed.some((other) => sameThread(ref, other)))
      .map((ref) => ({ ...ref, managed: false })),
  ];
};

const unreachable = () => new CloudProjectError({ message: "Could not reach this project." });
const fail = (message: string) => Effect.fail(new CloudProjectError({ message }));
const reserved = ["auto", cloud.environmentId as string];

export const makeResources = Effect.fn("CloudProject.makeResources")(function* (
  storage: DurableObjectStorage,
  env: Pick<Env, "T3_CONNECTORS" | "T3_THREAD_SHARES">,
  peers: Peers,
  available: () => Promise<string[]>,
) {
  const projects = yield* ProjectStoreV2;
  const projections = yield* ProjectionStoreV2;
  const machines = Effect.tryPromise({ try: available, catch: unreachable }).pipe(
    Effect.timeout("5 seconds"),
    Effect.orElseSucceed((): string[] => []),
    Effect.map((names) => names.filter((name) => !reserved.includes(name))),
  );
  const known = Effect.fn("CloudProject.known")(function* (projectId: ProjectId) {
    if (Option.isNone(yield* projects.get(projectId).pipe(Effect.orDie)))
      return yield* fail("Unknown project.");
  });

  const read = Effect.fn("CloudProject.resources")(function* (projectId: ProjectId) {
    yield* known(projectId);
    const names = yield* machines;
    const connectors = yield* catalog(projectId, env.T3_CONNECTORS);
    const { off, execution } = saved(storage, projectId);
    return {
      threadShares: threadShares(storage, projectId, env.T3_THREAD_SHARES),
      connectors: connectors.map(({ tools, ...connector }) => ({
        ...connector,
        tools: tools.map((name) => ({
          name,
          enabled: !off.includes(toolKey(connector.name, name)),
        })),
      })),
      links: peers.links().map(({ environmentId, label }) => ({ environmentId, label })),
      execution,
      machines: names,
    } satisfies CloudProjectResources;
  });

  // The title comes from the thread where this host holds it. A linked thread must be readable now.
  const resolve = Effect.fn("CloudProject.resolveThread")(function* (
    projectId: ProjectId,
    { environmentId, threadId, title }: Ref,
  ) {
    if (environmentId === cloud.environmentId) {
      const thread = yield* projections.findThread(threadId).pipe(Effect.orDie);
      if (
        !thread ||
        thread.deletedAt ||
        thread.archivedAt ||
        thread.lineage.relationshipToParent === "subagent"
      )
        return yield* fail("That thread is not available.");
      if (thread.projectId === projectId)
        return yield* fail("This project can already read that thread.");
      return { environmentId, threadId, title: thread.title };
    }
    yield* peers.machine(environmentId).pipe(
      Effect.flatMap((client) => client.conversation({ environmentId, threadId })),
      Effect.timeout("20 seconds"),
      Effect.catch(() => fail("Could not read that thread. Check that its machine is online.")),
    );
    return { environmentId, threadId, title };
  });

  const apply = Effect.fn("CloudProject.change")(function* (
    projectId: ProjectId,
    change: CloudProjectChange,
  ) {
    yield* known(projectId);
    // Every check that waits comes first, so the read and write below cannot interleave.
    const save = (next: (current: Saved) => Partial<Saved>) => {
      const current = saved(storage, projectId);
      storage.kv.put(key(projectId), { ...current, ...next(current) });
    };
    switch (change.type) {
      case "share-thread": {
        const ref = yield* resolve(projectId, change);
        const shares = threadShares(storage, projectId, env.T3_THREAD_SHARES);
        if (shares.some((other) => sameThread(ref, other))) break;
        if (shares.length >= CLOUD_PROJECT_SHARES_MAX)
          return yield* fail("Remove a shared thread before adding another.");
        save((current) => ({ shares: [...current.shares, ref] }));
        break;
      }
      case "unshare-thread":
        if (
          configuredShares(env.T3_THREAD_SHARES, projectId).some((ref) => sameThread(ref, change))
        )
          return yield* fail("This thread is shared by the deployment's configuration.");
        save((current) => ({ shares: current.shares.filter((ref) => !sameThread(ref, change)) }));
        break;
      case "set-tools": {
        const connectors = yield* catalog(projectId, env.T3_CONNECTORS);
        const connector = connectors.find(({ name }) => name === change.connector);
        if (!connector || !change.tools.every((tool) => connector.tools.includes(tool)))
          return yield* fail("This project has no such connector tool.");
        const keys = change.tools.map((tool) => toolKey(change.connector, tool));
        save(({ off }) => {
          const others = off.filter((tool) => !keys.includes(tool));
          return { off: change.enabled ? others : [...others, ...keys] };
        });
        break;
      }
      case "set-execution": {
        const { target, timeoutSeconds } = change;
        const current = executionDefaults(storage, projectId).target;
        if (target !== current && ![...reserved, ...(yield* machines)].includes(target))
          return yield* fail("That machine is not connected.");
        save(() => ({ execution: { target, timeoutSeconds } }));
      }
    }
    return yield* read(projectId);
  });
  return { read, apply };
});

// Holding the environment's permit keeps a turn from starting between the check and the restore.
export const projectRevisions = (
  { serial, changed, active, open }: Turns["Service"],
  projectId: string,
  restore?: { revision: string; expected: string },
) =>
  serial(
    Effect.gen(function* () {
      if (restore && active(projectId)) return { error: "Restore requires an idle project." };
      const result = yield* Effect.tryPromise({
        try: async () => (await open(projectId)).revisions(restore),
        catch: unreachable,
      }).pipe(Effect.catch(({ message }) => Effect.succeed({ error: message })));
      if (restore && !("error" in result && result.error)) yield* changed;
      return result;
    }),
  );
