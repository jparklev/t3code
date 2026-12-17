import {
  EnvironmentId,
  ProviderInstanceId,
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

export const modelIds = [
  "gpt-6.3-astra",
  "claude-opus-5-5",
  "gemini-4-neon",
  "gemini-4-neon-high",
] as const;
export const Target = Schema.Struct({
  environmentId: EnvironmentId,
  label: Schema.String,
  driver: ProviderDriverKind,
  projectFiles: Schema.optional(Schema.Boolean),
  modelSelection: ModelSelection,
});
export type Target = typeof Target.Type;
export const cloudCodex: Target = {
  environmentId: EnvironmentId.make("cloudflare"),
  label: "Cloudflare · Nanocode",
  driver: ProviderDriverKind.make("codex"),
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" },
  projectFiles: true,
};
export const cloud: Target = {
  environmentId: EnvironmentId.make("cloudflare"),
  label: "Cloudflare · Nanocode",
  driver: ProviderDriverKind.make("claudeAgent"),
  modelSelection: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude-opus-5-5" },
  projectFiles: true,
};
export const cloudNeon: Target = {
  environmentId: EnvironmentId.make("cloudflare"),
  label: "Cloudflare · Nanocode",
  driver: ProviderDriverKind.make("antigravity"),
  modelSelection: { instanceId: ProviderInstanceId.make("antigravity"), model: "gemini-4-neon" },
  projectFiles: true,
};
export const Delegation = Schema.Struct({
  machine: EnvironmentId,
  model: Schema.Literals(modelIds),
  title: Schema.Trimmed.check(Schema.isMinLength(1), Schema.isMaxLength(160)),
  task: Schema.Trimmed.check(Schema.isMinLength(1), Schema.isMaxLength(16000)),
});
export type Delegation = typeof Delegation.Type;
const Files = Schema.Array(Schema.Struct({ path: Schema.String, text: Schema.String })).check(
  Schema.isMaxLength(1024),
);
export type Files = typeof Files.Type;
export const Replacements = Schema.Array(
  Schema.Struct({ path: Schema.String, text: Schema.NullOr(Schema.String) }),
).check(Schema.isMaxLength(32));
export type Replacements = typeof Replacements.Type;
export const Submission = Schema.Struct({ answer: Schema.String, changes: Replacements });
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
  replacements: Schema.optional(Replacements),
});
export type Outcome = typeof Outcome.Type;
export const ToolInfo = Schema.Struct({
  name: Schema.String,
  description: Schema.String,
  parameters: Schema.Record(Schema.String, Schema.Unknown),
});
export type ToolInfo = typeof ToolInfo.Type;
export const ToolOutput = Schema.Struct({
  result: Schema.optionalKey(Schema.String),
  error: Schema.optionalKey(Schema.String),
});
export type ToolOutput = typeof ToolOutput.Type;
// Separate from tools and callTool, so an older bridge cannot mistake these for T3 tools.
export const McpTools = Schema.Struct({
  projectId: Schema.String,
  server: Schema.String,
  names: Schema.Array(Schema.String),
});
export const McpCall = Schema.Struct({
  projectId: Schema.String,
  server: Schema.String,
  name: Schema.String,
  input: Schema.Record(Schema.String, Schema.Unknown),
});
const ref = Schema.Struct({ environmentId: EnvironmentId, ...Child.fields });
export const Discovery = Schema.Struct({
  links: Schema.Array(PeerLinkSummary),
  targets: Schema.Array(Target),
});
export const PeerRpc = RpcGroup.make(
  Rpc.make("discover", {
    success: Discovery,
  }),
  Rpc.make("launch", {
    payload: {
      input: Delegation,
      requestId: Schema.String,
      parent: OrchestrationV2DelegatedFrom,
      independent: Schema.optional(Schema.Boolean),
      files: Schema.optional(Files),
    },
    success: Child,
    error: Schema.String,
  }),
  Rpc.make("conversation", {
    payload: {
      environmentId: EnvironmentId,
      threadId: ThreadId,
      send: Schema.optional(
        Schema.Struct({
          sender: OrchestrationV2DelegatedFrom,
          message: Schema.String,
          requestId: Schema.String,
        }),
      ),
    },
    success: Schema.Struct({
      ...Child.fields,
      status: Schema.String,
      messages: Schema.Array(Schema.Struct({ role: Schema.String, text: Schema.String })),
    }),
    error: Schema.String,
  }),
  Rpc.make("follow", {
    payload: { ...ref.fields, projectFiles: Schema.optional(Schema.Boolean) },
    success: Outcome,
    error: Schema.String,
  }),
  Rpc.make("stop", { payload: ref, success: Schema.Void, error: Schema.String }),
  Rpc.make("tools", {
    payload: { environmentId: EnvironmentId, names: Schema.Array(Schema.String) },
    success: Schema.Array(ToolInfo),
    error: Schema.String,
  }),
  Rpc.make("mcpTools", {
    payload: McpTools,
    success: Schema.Array(ToolInfo),
    error: Schema.String,
  }),
  Rpc.make("callMcpTool", { payload: McpCall, success: ToolOutput, error: Schema.String }),
  Rpc.make("callTool", {
    payload: {
      environmentId: EnvironmentId,
      name: Schema.String,
      input: Schema.Record(Schema.String, Schema.Unknown),
    },
    success: ToolOutput,
    error: Schema.String,
  }),
).merge(CloudflarePeerReads);
