import {
  EnvironmentId,
  EventId,
  ModelSelection,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import type * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";

export const modelIds = [
  "gpt-6.3-astra",
  "claude-opus-5-6",
  "claude-sonnet-5-6",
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
  modelSelection: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude-opus-5-6" },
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

export type ToolInfo = {
  readonly name: string;
  readonly description: string;
  readonly parameters: Readonly<Record<string, unknown>>;
};
export type ToolOutput = {
  readonly result?: string;
  readonly error?: string;
};

export function childEvents(task: OrchestrationV2Subagent): OrchestrationV2DomainEvent[] {
  const {
    threadId,
    runId,
    driver,
    providerInstanceId,
    childThreadId,
    remoteChild,
    origin,
    prompt,
    result,
    status,
    title,
    startedAt,
    completedAt,
    updatedAt,
  } = task;
  const context = { threadId, occurredAt: updatedAt };
  const base = {
    threadId,
    runId: runId!,
    status,
    startedAt,
    completedAt,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
  };
  const id = () => EventId.make(SecureRandom.uuidV4Unsafe());
  return [
    {
      ...context,
      id: id(),
      type: "node.updated",
      payload: {
        ...base,
        id: task.id,
        parentNodeId: task.parentNodeId,
        rootNodeId: task.parentNodeId,
        kind: "subagent",
        countsForRun: false,
        runtimeRequestId: null,
        checkpointScopeId: null,
      },
    },
    { ...context, id: id(), type: "subagent.updated", payload: task },
    {
      ...context,
      id: id(),
      type: "turn-item.updated",
      payload: {
        ...base,
        type: "subagent",
        nodeId: task.id,
        subagentId: task.id,
        id: TurnItemId.make("item:" + task.id),
        parentItemId: null,
        ordinal: 0,
        title,
        updatedAt,
        origin,
        driver,
        providerInstanceId,
        childThreadId,
        remoteChild,
        prompt,
        result,
      },
    },
  ];
}

export function childTask(
  run: OrchestrationV2Run,
  callId: string,
  input: Delegation,
  target: Target,
  now: DateTime.Utc,
  childThreadId: OrchestrationV2Subagent["childThreadId"],
  remoteChild: OrchestrationV2Subagent["remoteChild"],
): OrchestrationV2Subagent {
  return {
    id: NodeId.make(callId),
    threadId: run.threadId,
    runId: run.id,
    parentNodeId: NodeId.make(run.id),
    origin: "app_owned",
    createdBy: "agent",
    driver: target.driver,
    providerInstanceId: target.modelSelection.instanceId,
    providerThreadId: null,
    childThreadId,
    ...(remoteChild ? { remoteChild } : {}),
    nativeTaskRef: null,
    prompt: input.task,
    title: input.title,
    model: input.model,
    modelSelection: target.modelSelection,
    status: "running",
    result: null,
    startedAt: now,
    completedAt: null,
    updatedAt: now,
  };
}
