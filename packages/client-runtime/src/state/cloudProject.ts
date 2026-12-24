import { CLOUD_PROJECT_WS_METHODS } from "@t3tools/contracts/cloudProject";
import * as Effect from "effect/Effect";
import type * as Atom from "effect/reactivity/Atom";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import { createEnvironmentRpcCommand, createEnvironmentRpcQueryAtomFamily } from "./runtime.ts";

/** Callers check the `cloudProjectResources` capability first; other servers lack these methods. */
export function createCloudProjectEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const resources = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:cloud-project:resources",
    tag: CLOUD_PROJECT_WS_METHODS.resources,
    staleTimeMs: 0,
  });
  const revisions = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:cloud-project:revisions",
    tag: CLOUD_PROJECT_WS_METHODS.revisions,
    staleTimeMs: 0,
  });
  return {
    resources,
    revisions,
    update: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:cloud-project:update",
      tag: CLOUD_PROJECT_WS_METHODS.updateResources,
      onSettled: ({ environmentId, input: { projectId } }, registry) =>
        Effect.sync(() => registry.refresh(resources({ environmentId, input: { projectId } }))),
    }),
    /** A refused restore also refreshes: it usually means the list on screen is out of date. */
    restore: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:cloud-project:restore",
      tag: CLOUD_PROJECT_WS_METHODS.restoreRevision,
      onSettled: ({ environmentId, input: { projectId } }, registry) =>
        Effect.sync(() => registry.refresh(revisions({ environmentId, input: { projectId } }))),
    }),
    queryArtifact: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:cloud-project:query-artifact",
      tag: CLOUD_PROJECT_WS_METHODS.queryArtifact,
    }),
  };
}
