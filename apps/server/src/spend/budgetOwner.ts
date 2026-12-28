import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";

import type * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";

const MAX_ANCESTOR_DEPTH = 16;

/**
 * Single lineage walker for both root-thread ownership and originating root run ID.
 * Walks ONLY `subagent` links so delegated sub-agents share their root thread's budget and
 * run-scoped Boost, while forked threads always receive independent budgets.
 */
export const resolveBudgetContext = Effect.fn("Spend.resolveBudgetContext")(function* (
  projections: ProjectionStore.ProjectionStoreV2Shape,
  threadId: ThreadId,
  activeRunId: string | undefined,
) {
  let currentThread = threadId;
  let currentRunId: string | undefined = activeRunId;
  for (let depth = 0; depth < MAX_ANCESTOR_DEPTH; depth += 1) {
    const thread = yield* projections
      .getThread(currentThread)
      .pipe(Effect.orElseSucceed(() => undefined));
    const lineage = thread?.lineage;
    if (
      !lineage ||
      lineage.relationshipToParent !== "subagent" ||
      !lineage.parentThreadId ||
      lineage.parentThreadId === currentThread
    ) {
      break;
    }
    const parentThreadId = lineage.parentThreadId;
    const parentRecords = yield* projections
      .getThreadRecords(parentThreadId, ["subagents"])
      .pipe(Effect.orElseSucceed(() => undefined));
    const spawningSubagent = parentRecords?.subagents.find(
      (sub) => sub.childThreadId === currentThread,
    );
    currentRunId = spawningSubagent?.runId ?? undefined;
    currentThread = parentThreadId;
  }
  return { rootThreadId: currentThread, originRunId: currentRunId };
});

export const resolveBudgetOwner = Effect.fn("Spend.resolveBudgetOwner")(function* (
  projections: ProjectionStore.ProjectionStoreV2Shape,
  threadId: ThreadId,
) {
  const { rootThreadId } = yield* resolveBudgetContext(projections, threadId, undefined);
  return rootThreadId;
});
