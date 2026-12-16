import {
  EnvironmentId,
  ModelSelection,
  OrchestrationV2DelegatedFrom,
  PeerLinkSummary,
  ProviderDriverKind,
  RunId,
  ThreadId,
  CloudflarePeerReads,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { Rpc, RpcGroup } from "effect/rpc";

export const modelIds = ["claude-opus-5-5", "gemini-4-neon-high"] as const;
export const Target = Schema.Struct({
  environmentId: EnvironmentId,
  label: Schema.String,
  driver: ProviderDriverKind,
  modelSelection: ModelSelection,
});
export type Target = typeof Target.Type;
export const Delegation = Schema.Struct({
  machine: EnvironmentId,
  model: Schema.Literals(modelIds),
  title: Schema.Trimmed.check(Schema.isMinLength(1), Schema.isMaxLength(160)),
  task: Schema.Trimmed.check(Schema.isMinLength(1), Schema.isMaxLength(16000)),
});
export type Delegation = typeof Delegation.Type;
export const Child = Schema.Struct({ threadId: ThreadId, runId: Schema.NullOr(RunId) });
export const Outcome = Schema.Struct({
  status: Schema.Literals([
    "running",
    "waiting",
    "completed",
    "failed",
    "interrupted",
    "cancelled",
  ]),
  result: Schema.NullOr(Schema.String),
});
export type Outcome = typeof Outcome.Type;
const ref = Schema.Struct({ environmentId: EnvironmentId, ...Child.fields });
export const PeerRpc = RpcGroup.make(
  Rpc.make("discover", {
    success: Schema.Struct({ links: Schema.Array(PeerLinkSummary), targets: Schema.Array(Target) }),
  }),
  Rpc.make("launch", {
    payload: { input: Delegation, requestId: Schema.String, parent: OrchestrationV2DelegatedFrom },
    success: Child,
    error: Schema.String,
  }),
  Rpc.make("follow", { payload: ref, success: Outcome, error: Schema.String }),
  Rpc.make("stop", { payload: ref, success: Schema.Void, error: Schema.String }),
).merge(CloudflarePeerReads);
