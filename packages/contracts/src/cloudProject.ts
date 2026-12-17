import * as Schema from "effect/Schema";
import { Rpc, RpcGroup } from "effect/rpc";

import { EnvironmentId, ProjectId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { AuthMcpClientAccess, EnvironmentAuthorizationError } from "./auth.ts";

/** Served only where `cloudProjectResources` is advertised; the stock server has none of these. */
export const CLOUD_PROJECT_WS_METHODS = {
  resources: "cloudProject.resources",
  updateResources: "cloudProject.updateResources",
  revisions: "cloudProject.revisions",
  restoreRevision: "cloudProject.restoreRevision",
  queryArtifact: "cloudProject.queryArtifact",
} as const;

export const CLOUD_PROJECT_TIMEOUT = { min: 30, max: 900, default: 300 } as const;
export const CLOUD_PROJECT_SHARES_MAX = 50;

const threadRef = { environmentId: EnvironmentId, threadId: ThreadId };
const ShareTitle = TrimmedNonEmptyString.check(Schema.isMaxLength(256));

export const CloudProjectExecution = Schema.Struct({
  /** `auto`, or the id of a target with the `commands` capability. */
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

/**
 * One place a project's work can go. Ids are unique only within a kind. A computer that runs both
 * a Hand and a linked T3 server is a `machine` and an `agent`, because neither grant implies the
 * other.
 */
export const CloudProjectTarget = Schema.Struct({
  kind: Schema.Literals(["workspace", "container", "machine", "agent"]),
  id: Schema.String,
  label: Schema.String,
  status: Schema.Literals(["online", "busy", "offline"]),
  /** What work there may touch. `isolated` work gets a private copy of the project's files. */
  access: Schema.Literals([...AuthMcpClientAccess.literals, "isolated"]),
  capabilities: Schema.Array(
    Schema.Literals(["files", "commands", "tasks", "project-files", "threads"]),
  ),
  /** Models an agent target accepts tasks for. */
  models: Schema.Array(Schema.String),
});
export type CloudProjectTarget = typeof CloudProjectTarget.Type;

export const CloudProjectArtifact = Schema.Struct({
  artifactId: Schema.String,
  threadId: Schema.optionalKey(ThreadId),
  title: Schema.String,
  height: Schema.Number,
  createdAt: Schema.Number,
  hasQueries: Schema.Boolean,
});
export type CloudProjectArtifact = typeof CloudProjectArtifact.Type;

export const CloudProjectBoardTask = Schema.Struct({
  id: Schema.String,
  scope: Schema.String,
  title: Schema.String,
  stage: Schema.String,
  kind: Schema.optionalKey(Schema.String),
  host: Schema.optionalKey(Schema.String),
  details: Schema.optionalKey(Schema.String),
  outcome: Schema.optionalKey(Schema.String),
  replies: Schema.Array(Schema.Struct({ by: Schema.String, body: Schema.String })),
  createdAt: Schema.optionalKey(Schema.String),
});
export type CloudProjectBoardTask = typeof CloudProjectBoardTask.Type;

export const CloudProjectResources = Schema.Struct({
  threadShares: Schema.Array(CloudProjectThreadShare),
  connectors: Schema.Array(CloudProjectConnector),
  execution: CloudProjectExecution,
  targets: Schema.Array(CloudProjectTarget),
  artifacts: Schema.optionalKey(Schema.Array(CloudProjectArtifact)),
  board: Schema.optionalKey(Schema.Array(CloudProjectBoardTask)),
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

export const CloudProjectArtifactQueryResult = Schema.Struct({
  data: Schema.Unknown,
  truncated: Schema.Boolean,
});
export type CloudProjectArtifactQueryResult = typeof CloudProjectArtifactQueryResult.Type;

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
  Rpc.make(CLOUD_PROJECT_WS_METHODS.queryArtifact, {
    payload: {
      projectId: ProjectId,
      artifactId: TrimmedNonEmptyString.check(Schema.isMaxLength(128)),
      name: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
      params: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
    },
    success: CloudProjectArtifactQueryResult,
    error,
  }),
);
