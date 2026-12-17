import type { DurableObjectStorage } from "@cloudflare/workers-types";
import {
  CLOUD_PROJECT_SHARES_MAX,
  CLOUD_PROJECT_TIMEOUT,
  CloudProjectError,
  type CloudProjectChange,
  type CloudProjectExecution,
  type CloudProjectResources,
  type CloudProjectTarget,
  type ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ProjectStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectStore.ts";
import { ProjectionStoreV2 } from "../../../apps/server/src/orchestration-v2/ProjectionStore.ts";
import { listArtifacts } from "./artifacts.ts";
import type { FeedbackStore } from "./feedback.ts";
import { catalog, toolKey } from "./connectors.ts";
import type { Hand } from "./machine.ts";
import { cloud, cloudNeon, type Target } from "./peerRpc.ts";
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

const agent = (
  { environmentId, label }: Pick<Target, "environmentId" | "label">,
  status: CloudProjectTarget["status"],
  access: CloudProjectTarget["access"],
  targets: readonly Target[],
): CloudProjectTarget => ({
  kind: "agent",
  id: environmentId,
  label,
  status,
  access,
  capabilities: [
    ...(targets.length ? (["tasks"] as const) : []),
    ...(targets.some((t) => t.projectFiles) ? (["project-files"] as const) : []),
    "threads",
  ],
  models: targets.map((t) => t.modelSelection.model),
});

// The one list behind execution_targets and the project's settings. Hands and T3 links are
// listed from their own grants and never matched up, even when their names are the same.
export const inventory = Effect.fn("CloudProject.inventory")(function* (
  projectId: string,
  env: Pick<
    Env,
    "CLOUD_TEST" | "T3_OPUS" | "T3_NEON" | "T3_ADMIN" | "T3_CLAUDE_PLAN" | "T3_ANTIGRAVITY_PLAN"
  >,
  peers: Pick<Peers, "links" | "targets">,
  hands: () => Promise<Hand[]>,
) {
  const machines = yield* Effect.tryPromise({ try: hands, catch: unreachable }).pipe(
    Effect.timeout("5 seconds"),
    Effect.orElseSucceed((): Hand[] => []),
  );
  const cloudModels = [
    ...(env.T3_OPUS || (env.T3_ADMIN && env.T3_CLAUDE_PLAN === "1") ? [cloud] : []),
    ...(env.T3_NEON || (env.T3_ADMIN && env.T3_ANTIGRAVITY_PLAN === "1") ? [cloudNeon] : []),
  ];
  return [
    {
      kind: "workspace",
      id: projectId,
      label: "Project workspace",
      status: "online",
      access: "full-access",
      capabilities: ["files"],
      models: [],
    },
    {
      kind: "container",
      id: "cloudflare",
      label: "Cloudflare container",
      status: env.CLOUD_TEST ? "online" : "offline",
      access: "isolated",
      capabilities: ["files", "commands"],
      models: [],
    },
    ...machines.map(({ name, status }): CloudProjectTarget => ({
      kind: "machine",
      id: name,
      label: name,
      status,
      access: "full-access",
      capabilities: ["files", "commands"],
      models: [],
    })),
    ...(cloudModels.length ? [agent(cloud, "online", "isolated", cloudModels)] : []),
    ...peers
      .links()
      .filter((link) => link.environmentId !== cloud.environmentId)
      .map((link) => {
        const readOnly = link.access === "read-only";
        return agent(
          link,
          link.status === "reachable" ? "online" : "offline",
          // The bridge starts every thread supervised, whatever more the link allows.
          readOnly ? "read-only" : "approval-required",
          readOnly ? [] : peers.targets().filter((t) => t.environmentId === link.environmentId),
        );
      }),
  ] satisfies CloudProjectTarget[];
});

export const makeResources = Effect.fn("CloudProject.makeResources")(function* (
  storage: DurableObjectStorage,
  env: Pick<
    Env,
    | "REVISIONS"
    | "T3_CONNECTORS"
    | "T3_THREAD_SHARES"
    | "CLOUD_TEST"
    | "T3_OPUS"
    | "T3_NEON"
    | "T3_ADMIN"
    | "T3_CLAUDE_PLAN"
    | "T3_ANTIGRAVITY_PLAN"
  >,
  peers: Peers,
  hands: () => Promise<Hand[]>,
  feedback?: FeedbackStore,
) {
  const projects = yield* ProjectStoreV2;
  const projections = yield* ProjectionStoreV2;
  const known = Effect.fn("CloudProject.known")(function* (projectId: ProjectId) {
    if (Option.isNone(yield* projects.get(projectId).pipe(Effect.orDie)))
      return yield* fail("Unknown project.");
  });

  const snapshot = Effect.fn("CloudProject.snapshot")(function* (projectId: ProjectId) {
    yield* known(projectId);
    const { off, execution } = saved(storage, projectId);
    const [connectors, targets, artifacts, board] = yield* Effect.all(
      [
        catalog(projectId, env.T3_CONNECTORS),
        inventory(projectId, env, peers, hands),
        Effect.tryPromise({
          try: () => listArtifacts(env.REVISIONS, projectId),
          catch: unreachable,
        }).pipe(Effect.orElseSucceed(() => [])),
        feedback
          ? Effect.tryPromise({
              try: () => feedback.summary(),
              catch: unreachable,
            }).pipe(Effect.orElseSucceed(() => []))
          : Effect.succeed([]),
      ],
      { concurrency: "unbounded" },
    );
    return {
      threadShares: threadShares(storage, projectId, env.T3_THREAD_SHARES),
      connectors: connectors.map(({ tools, ...connector }) => ({
        ...connector,
        tools: tools.map((name) => ({
          name,
          enabled: !off.includes(toolKey(connector.name, name)),
        })),
      })),
      execution,
      targets,
      artifacts: artifacts.map(({ threadId, ...rest }) => ({
        ...rest,
        ...(threadId ? { threadId: ThreadId.make(threadId) } : {}),
      })),
      ...(board.length ? { board } : {}),
    } satisfies CloudProjectResources;
  });
  const read = (projectId: ProjectId) => peers.refresh().pipe(Effect.andThen(snapshot(projectId)));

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
        if (
          ![current, "auto", "cloudflare"].includes(target) &&
          !(yield* inventory(projectId, env, peers, hands)).some(
            ({ kind, id, status }) => kind === "machine" && id === target && status !== "offline",
          )
        )
          return yield* fail("That machine is not connected.");
        save(() => ({ execution: { target, timeoutSeconds } }));
      }
    }
    return yield* snapshot(projectId);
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
