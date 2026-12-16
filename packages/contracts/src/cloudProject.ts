import * as Schema from "effect/Schema";
import { Rpc, RpcGroup } from "effect/rpc";

import { EnvironmentId, ProjectId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { EnvironmentAuthorizationError } from "./auth.ts";

/** Served only where `cloudProjectResources` is advertised; the stock server has none of these. */
export const CLOUD_PROJECT_WS_METHODS = {
  resources: "cloudProject.resources",
  updateResources: "cloudProject.updateResources",
  revisions: "cloudProject.revisions",
  restoreRevision: "cloudProject.restoreRevision",
} as const;

export const CLOUD_PROJECT_TIMEOUT = { min: 30, max: 900, default: 300 } as const;
export const CLOUD_PROJECT_SHARES_MAX = 50;

const threadRef = { environmentId: EnvironmentId, threadId: ThreadId };
const ShareTitle = TrimmedNonEmptyString.check(Schema.isMaxLength(256));

export const CloudProjectExecution = Schema.Struct({
  /** `auto`, `cloudflare`, or the name of a connected machine. */
  target: Schema.String.check(Schema.isPattern(/^[\w.-]{1,64}$/)),
  timeoutSeconds: Schema.Int.check(
    Schema.isBetween({ minimum: CLOUD_PROJECT_TIMEOUT.min, maximum: CLOUD_PROJECT_TIMEOUT.max }),
  ),
});
export type CloudProjectExecution = typeof CloudProjectExecution.Type;

export const CloudProjectThreadShare = Schema.Struct({
  ...threadRef,
  title: Schema.String,
  /** Set in the deployment's configuration, so a client cannot remove it. */
  managed: Schema.Boolean,
});
export type CloudProjectThreadShare = typeof CloudProjectThreadShare.Type;

/** Names only. Upstream addresses and headers never reach a client. */
export const CloudProjectConnector = Schema.Struct({
  name: Schema.String,
  kind: Schema.Literals(["remote", "linked-mcp", "linked-t3"]),
  environmentId: Schema.optionalKey(EnvironmentId),
  tools: Schema.Array(Schema.Struct({ name: Schema.String, enabled: Schema.Boolean })),
});
export type CloudProjectConnector = typeof CloudProjectConnector.Type;

export const CloudProjectResources = Schema.Struct({
  threadShares: Schema.Array(CloudProjectThreadShare),
  connectors: Schema.Array(CloudProjectConnector),
  /** Linked T3 environments that are online now. */
  links: Schema.Array(Schema.Struct({ environmentId: EnvironmentId, label: Schema.String })),
  execution: CloudProjectExecution,
  machines: Schema.Array(Schema.String),
});
export type CloudProjectResources = typeof CloudProjectResources.Type;

export const CloudProjectChange = Schema.Union([
  Schema.Struct({ type: Schema.Literal("share-thread"), ...threadRef, title: ShareTitle }),
  Schema.Struct({ type: Schema.Literal("unshare-thread"), ...threadRef }),
  Schema.Struct({
    type: Schema.Literal("set-tools"),
    connector: Schema.String,
    tools: Schema.Array(Schema.String),
    enabled: Schema.Boolean,
  }),
  Schema.Struct({ type: Schema.Literal("set-execution"), ...CloudProjectExecution.fields }),
]);
export type CloudProjectChange = typeof CloudProjectChange.Type;

const RevisionDigest = Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/));
export const CloudProjectRevisions = Schema.Struct({
  current: RevisionDigest,
  /** Newest first. */
  revisions: Schema.Array(Schema.Struct({ revision: RevisionDigest, recordedAt: Schema.Number })),
});
export type CloudProjectRevisions = typeof CloudProjectRevisions.Type;

export class CloudProjectError extends Schema.TaggedError<CloudProjectError>()(
  "CloudProjectError",
  { message: Schema.String },
) {}

const error = Schema.Union([CloudProjectError, EnvironmentAuthorizationError]);

export const CloudProjectRpcGroup = RpcGroup.make(
  Rpc.make(CLOUD_PROJECT_WS_METHODS.resources, {
    payload: { projectId: ProjectId },
    success: CloudProjectResources,
    error,
  }),
  Rpc.make(CLOUD_PROJECT_WS_METHODS.updateResources, {
    payload: { projectId: ProjectId, change: CloudProjectChange },
    success: CloudProjectResources,
    error,
  }),
  Rpc.make(CLOUD_PROJECT_WS_METHODS.revisions, {
    payload: { projectId: ProjectId },
    success: CloudProjectRevisions,
    error,
  }),
  Rpc.make(CLOUD_PROJECT_WS_METHODS.restoreRevision, {
    payload: {
      projectId: ProjectId,
      revision: RevisionDigest,
      /** The current digest the user saw. The restore fails if the files changed since. */
      expected: RevisionDigest,
    },
    success: CloudProjectRevisions,
    error,
  }),
);
