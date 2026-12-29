import * as Schema from "effect/Schema";
import { IsoDateTime, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const SpendSource = Schema.Literals(["tempo", "openrouter", "mercator"]);
export type SpendSource = typeof SpendSource.Type;

export const SpendApprovalMode = Schema.Literals(["included_first", "boost_only", "ask"]);
export type SpendApprovalMode = typeof SpendApprovalMode.Type;

export const SpendCharge = Schema.Struct({
  id: TrimmedNonEmptyString,
  rootThreadId: ThreadId,
  threadId: ThreadId,
  providerTurnId: Schema.NullOr(TrimmedNonEmptyString),
  threadTitle: Schema.optionalKey(TrimmedNonEmptyString),
  source: SpendSource,
  label: TrimmedNonEmptyString,
  reason: Schema.optionalKey(TrimmedNonEmptyString),
  heldUsd: Schema.Number.check(Schema.isFinite()),
  spentUsd: Schema.Number.check(Schema.isFinite()),
  inputTokens: Schema.optionalKey(Schema.Int),
  outputTokens: Schema.optionalKey(Schema.Int),
  confirmed: Schema.Boolean,
  estimated: Schema.optionalKey(Schema.Boolean),
  url: Schema.optionalKey(TrimmedNonEmptyString),
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type SpendCharge = typeof SpendCharge.Type;

export const SpendThreadBudget = Schema.Struct({
  rootThreadId: ThreadId,
  title: Schema.optionalKey(TrimmedNonEmptyString),
  spentUsd: Schema.Number.check(Schema.isFinite()),
  heldUsd: Schema.Number.check(Schema.isFinite()),
  activePaidRuns: Schema.Int,
  includedOnly: Schema.optionalKey(Schema.Boolean),
});
export type SpendThreadBudget = typeof SpendThreadBudget.Type;

export const SpendWalletBalance = Schema.Struct({
  source: SpendSource,
  label: TrimmedNonEmptyString,
  availableUsd: Schema.NullOr(Schema.Number.check(Schema.isFinite())),
  unit: Schema.optionalKey(TrimmedNonEmptyString),
  dailyRemainingUsd: Schema.optionalKey(Schema.Number.check(Schema.isFinite())),
  dailyLimitUsd: Schema.optionalKey(Schema.Number.check(Schema.isFinite())),
  resetsAt: Schema.optionalKey(IsoDateTime),
  expiresAt: Schema.optionalKey(IsoDateTime),
  account: Schema.optionalKey(TrimmedNonEmptyString),
  manageUrl: Schema.optionalKey(TrimmedNonEmptyString),
  addFundsUrl: Schema.optionalKey(TrimmedNonEmptyString),
});
export type SpendWalletBalance = typeof SpendWalletBalance.Type;

export const SpendTempoPendingConnect = Schema.Struct({
  verificationUrl: TrimmedNonEmptyString,
  userCode: Schema.optionalKey(TrimmedNonEmptyString),
  kind: Schema.optionalKey(Schema.Literals(["connect", "budget"])),
});
export type SpendTempoPendingConnect = typeof SpendTempoPendingConnect.Type;

export const BoostSuggestion = Schema.Struct({
  capabilityId: TrimmedNonEmptyString,
  label: TrimmedNonEmptyString,
  prompt: TrimmedNonEmptyString,
  estimatedUsd: Schema.optionalKey(Schema.Number),
  confidence: Schema.Number,
});
export type BoostSuggestion = typeof BoostSuggestion.Type;

export const SpendSnapshot = Schema.Struct({
  paused: Schema.Boolean,
  tempoWalletConnected: Schema.Boolean,
  pendingTempoConnect: Schema.optionalKey(SpendTempoPendingConnect),
  lastConnectError: Schema.optionalKey(TrimmedNonEmptyString),
  unsettledChannelCount: Schema.optionalKey(Schema.Int),
  monthlyAllowanceUsd: Schema.Number.check(Schema.isFinite()),
  monthlyUsedUsd: Schema.Number.check(Schema.isFinite()),
  monthlyHeldUsd: Schema.Number.check(Schema.isFinite()),
  monthResetsAt: IsoDateTime,
  approvalMode: SpendApprovalMode,
  currentThreadIncludedOnly: Schema.optionalKey(Schema.Boolean),
  boostBlockedRunId: Schema.optionalKey(TrimmedNonEmptyString),
  boostSuggestion: Schema.optionalKey(
    Schema.Struct({ runId: TrimmedNonEmptyString, ...BoostSuggestion.fields }),
  ),
  currentThreadBudget: Schema.optionalKey(SpendThreadBudget),
  balances: Schema.Array(SpendWalletBalance),
  budgets: Schema.Array(SpendThreadBudget),
  charges: Schema.Array(SpendCharge),
});
export type SpendSnapshot = typeof SpendSnapshot.Type;

export const SpendSubscribeInput = Schema.Struct({
  threadId: Schema.optionalKey(ThreadId),
  activeThreadId: Schema.optionalKey(ThreadId),
});
export type SpendSubscribeInput = typeof SpendSubscribeInput.Type;

export const SpendSetThreadIncludedOnlyInput = Schema.Struct({
  threadId: ThreadId,
  includedOnly: Schema.Boolean,
});
export type SpendSetThreadIncludedOnlyInput = typeof SpendSetThreadIncludedOnlyInput.Type;

export const SpendConnectTempoInput = Schema.Struct({
  chainId: Schema.optionalKey(Schema.Int),
  allowanceUsd: Schema.optionalKey(Schema.Number.check(Schema.isFinite(), Schema.isGreaterThan(0))),
});
export type SpendConnectTempoInput = typeof SpendConnectTempoInput.Type;

export class SpendError extends Schema.TaggedError<SpendError>()("SpendError", {
  message: Schema.String,
}) {}
