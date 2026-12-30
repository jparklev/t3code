import {
  CommandId,
  IsoDateTime,
  RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  ProviderDriverKind,
  defaultInstanceIdForDriver,
} from "@t3tools/contracts/providerInstance";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderApprovalOption } from "@t3tools/contracts/providerPolicy";
import type { SpendSnapshot, SpendSource, SpendWalletBalance } from "@t3tools/contracts/spend";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";

import * as SpendApprovalCard from "../mcp/SpendApprovalCard.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { isTerminalRunStatus } from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import {
  resolveBudgetContext as resolveBudgetContextInStore,
  resolveBudgetOwner as resolveBudgetOwnerInStore,
} from "./budgetOwner.ts";
import * as BoostAdvisor from "./BoostAdvisor.ts";
import { suggestions, toolSummary } from "./BoostInstigator.ts";
import * as SpendLedger from "./SpendLedger.ts";
import * as TempoChannel from "./TempoChannel.ts";
import * as TempoWallet from "./TempoWallet.ts";

const utf8Encoder = new TextEncoder();
const AUTO_ENABLED_PI_KEY = "auto-enabled-pi";

export interface PaidModelTarget {
  readonly driver: string;
  readonly model: string;
}

export function isPaidSubagentTarget(target: PaidModelTarget): boolean {
  const model = target.model.trim().toLowerCase();
  if (model.startsWith("openrouter/")) return true;
  if (target.driver === "pi" && (model === "" || model.includes("/"))) return true;
  return false;
}

function formatPaidModelName(rawModel: string): string {
  const stripped = rawModel.replace(/^openrouter\//i, "").replace(/^~/, "");
  const slash = stripped.indexOf("/");
  const name = slash >= 0 ? stripped.slice(slash + 1) : stripped;
  return name.trim() || rawModel;
}

function formatUsdShort(usd: number): string {
  return Number.isInteger(usd) ? `$${usd}` : `$${usd.toFixed(2)}`;
}

function sourceDisplayName(source: SpendSource): string {
  switch (source) {
    case "tempo":
      return "Tempo";
    case "openrouter":
      return "OpenRouter";
    case "mercator":
      return "Mercator";
  }
}

export interface SpendReactorShape {
  readonly resolveBudgetOwner: (threadId: ThreadId) => Effect.Effect<ThreadId>;
  readonly gatePaidSubagent: (input: {
    readonly callerThreadId: ThreadId;
    readonly callerRunId?: string;
    readonly target: PaidModelTarget;
    readonly title?: string;
  }) => Effect.Effect<void, string>;
  readonly snapshot: (input?: {
    readonly threadId?: ThreadId;
    readonly activeThreadId?: ThreadId;
  }) => Effect.Effect<SpendSnapshot>;
  readonly start: () => Effect.Effect<void>;
  readonly handleEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
}

export class SpendReactor extends Context.Service<SpendReactor, SpendReactorShape>()(
  "t3/spend/SpendReactor",
) {}

const make = Effect.gen(function* () {
  const reactorScope = yield* Effect.scope;
  const ledger = yield* SpendLedger.SpendLedger;
  const wallet = yield* TempoWallet.TempoWallet;
  const tempoChannel = yield* TempoChannel.TempoChannel;
  const spendCard = yield* SpendApprovalCard.SpendApprovalCard;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settingsService = yield* ServerSettingsService;
  const digest = yield* Digest.Digest;
  const usageLimitsOpt = yield* Effect.serviceOption(UsageLimitSources.UsageLimitSources);
  const providerRegistryOpt = yield* Effect.serviceOption(
    ProviderInstanceRegistry.ProviderInstanceRegistry,
  );
  const run = Effect.runPromiseWith(yield* Effect.context<never>());

  let pendingBudgetPasskey:
    | { readonly verificationUrl: string; readonly userCode?: string; readonly kind: "budget" }
    | undefined;
  let started = false;
  const threadTitleCache = new Map<ThreadId, string>();

  const forkScoped = <A, E>(effect: Effect.Effect<A, E>) =>
    Effect.forkIn(effect.pipe(Effect.ignore), reactorScope, { startImmediately: true });

  const hashId = (value: string) =>
    digest
      .digest(Digest.sha256, utf8Encoder.encode(value))
      .pipe(Effect.map((bytes) => Hex.encode(bytes).slice(0, 16)));

  const resolveBudgetOwner = Effect.fn("SpendReactor.resolveBudgetOwner")((threadId: ThreadId) =>
    resolveBudgetOwnerInStore(projections, threadId),
  );

  const findActiveRunContext = Effect.fn("SpendReactor.findActiveRunContext")(function* (
    threadId: ThreadId,
    rootThreadId: ThreadId,
  ) {
    const candidates = threadId === rootThreadId ? [threadId] : [threadId, rootThreadId];
    for (const candidateId of candidates) {
      const records = yield* projections
        .getThreadRecords(candidateId, ["runs", "providerThreads", "providerTurns"])
        .pipe(Effect.orElseSucceed(() => undefined));
      if (!records) continue;
      const activeRun =
        records.runs.findLast((r) => !isTerminalRunStatus(r.status)) ?? records.runs.at(-1);
      if (!activeRun) continue;
      const providerThread = records.providerThreads.find(
        (pt) => pt.id === activeRun.providerThreadId,
      );
      if (!providerThread || providerThread.providerSessionId === null) continue;
      const activeTurn =
        records.providerTurns.findLast(
          (t) => t.providerThreadId === providerThread.id && t.status === "running",
        ) ?? records.providerTurns.findLast((t) => t.providerThreadId === providerThread.id);
      if (!activeTurn) continue;
      return {
        threadId: candidateId,
        run: activeRun,
        providerThread: {
          ...providerThread,
          providerSessionId: providerThread.providerSessionId,
        },
        providerTurn: activeTurn,
      };
    }
    return undefined;
  });

  const stopThreadQuietly = Effect.fn("SpendReactor.stopThreadQuietly")(function* (
    threadId: ThreadId,
    reason: string,
  ) {
    const ms = yield* Clock.currentTimeMillis;
    yield* orchestrator
      .dispatch({
        type: "thread.stop",
        commandId: CommandId.make(`spend-stop:${threadId}:${ms}`),
        threadId,
      })
      .pipe(
        Effect.catch((cause) =>
          Effect.logWarning("spend reactor failed to stop thread", { threadId, reason, cause }),
        ),
      );
  });

  const handleShortfall = Effect.fn("SpendReactor.handleShortfall")(function* (
    shortfall: SpendLedger.SpendShortfall,
  ) {
    const context = yield* findActiveRunContext(shortfall.threadId, shortfall.rootThreadId);
    if (!context) {
      yield* ledger.deny(shortfall.rootThreadId, "No active thread to approve paid work.");
      return;
    }

    const allowanceUsd = SpendLedger.microToUsd(shortfall.monthlyAllowanceMicro);
    const threadSpentUsd = SpendLedger.microToUsd(shortfall.threadSpentMicro);
    const appName = sourceDisplayName(shortfall.source);
    const reasonLine = shortfall.reason ? `\nReason: ${shortfall.reason}` : "";

    let heading: string;
    let prompt: string;
    let options: Array<ProviderApprovalOption>;

    switch (shortfall.kind) {
      case "refresh_key":
        heading = `Refresh Tempo spending key`;
        prompt = `${shortfall.label}\n\nThis thread's Tempo spending key allowance is exhausted, though your monthly allowance still has room. Authorize a fresh key with your passkey to continue.`;
        options = [
          { decision: "accept", label: "Authorize fresh key" },
          { decision: "decline", label: "Stop here" },
        ];
        break;
      case "monthly_allowance_reached":
        // Do NOT mutate account-wide allowance from a thread approval card (requires settings:write in Wallet).
        // If the user raises the monthly allowance in Wallet while this card is open, `shortfall.cancelled`
        // automatically dismisses the card and resumes the waiting call.
        heading = `Monthly allowance reached · ${formatUsdShort(allowanceUsd)}`;
        prompt = `${shortfall.label}${reasonLine}\n\nYour ${formatUsdShort(allowanceUsd)} monthly allowance is used up. Raise your monthly allowance in the Wallet to continue automatically, or stop here.`;
        options = [{ decision: "decline", label: "Stop here" }];
        break;
      case "unusual_thread":
        heading = `High thread spend · ${formatUsdShort(threadSpentUsd)} of ${formatUsdShort(allowanceUsd)}/mo`;
        prompt = `${shortfall.label}${reasonLine}\n\nThis thread is passing a quarter of your monthly allowance. Let it keep using paid tools, or switch it to default tools only.`;
        options = [
          { decision: "accept", label: "Allow this thread" },
          { decision: "decline", label: "Default tools only" },
        ];
        break;
      case "ask_thread":
        heading = `Allow paid tools on this thread?`;
        prompt = `${shortfall.label}${reasonLine}\n\nCovered by your ${formatUsdShort(allowanceUsd)} monthly allowance.`;
        options = [
          { decision: "accept", label: "Allow this thread" },
          { decision: "decline", label: "Default tools only" },
        ];
        break;
    }

    const ms = yield* Clock.currentTimeMillis;
    const hash = yield* hashId(
      `spend:${shortfall.kind}:${shortfall.rootThreadId}:${shortfall.monthlyUsedMicro}:${ms}`,
    );
    const requestId = RuntimeRequestId.make(`spend-budget:${hash}`);

    const result = yield* spendCard
      .request({
        threadId: context.threadId,
        run: context.run,
        providerThread: context.providerThread,
        providerTurn: context.providerTurn,
        requestId,
        heading,
        appName,
        prompt,
        options,
        revoked: shortfall.cancelled,
      })
      .pipe(Effect.orElseSucceed(() => ({ kind: "declined" as const })));

    if (result.kind === "revoked") {
      return;
    }

    if (result.kind !== "approved") {
      if (shortfall.kind === "unusual_thread" || shortfall.kind === "ask_thread") {
        yield* ledger.setThreadIncludedOnly(shortfall.rootThreadId, true).pipe(Effect.ignore);
      } else {
        yield* ledger.deny(shortfall.rootThreadId, "Stopped at allowance limit.");
        yield* stopThreadQuietly(shortfall.threadId, "allowance_limit_stop");
      }
      return;
    }

    if (shortfall.kind === "refresh_key") {
      const remaining = yield* ledger.remainingMicro(shortfall.rootThreadId);
      const keyLimitMicro = Math.max(shortfall.neededMicro, remaining, 2_000_000);
      const challenge = `t3-key:${shortfall.rootThreadId}:${ms}`;
      const verified = yield* wallet
        .authorizeThreadBudgetPasskey({
          rootThreadId: shortfall.rootThreadId,
          grantMicro: keyLimitMicro,
          challenge,
          onCode: (code) => {
            pendingBudgetPasskey = { ...code, kind: "budget" };
            void run(ledger.notifyChanged().pipe(Effect.ignore));
          },
        })
        .pipe(
          Effect.ensuring(
            Effect.sync(() => {
              pendingBudgetPasskey = undefined;
            }).pipe(Effect.andThen(ledger.notifyChanged().pipe(Effect.ignore))),
          ),
          Effect.catch((error) =>
            ledger.deny(shortfall.rootThreadId, error.message).pipe(Effect.as(false)),
          ),
        );
      if (!verified) {
        yield* ledger.deny(shortfall.rootThreadId, "Passkey confirmation was not completed.");
        return;
      }
      yield* ledger.completeKeyReauthorization(shortfall.rootThreadId);
      return;
    }

    if (shortfall.kind === "ask_thread") {
      yield* ledger.allowThread(shortfall.rootThreadId, "ask").pipe(Effect.ignore);
      return;
    }

    if (shortfall.kind === "unusual_thread") {
      yield* ledger.allowThread(shortfall.rootThreadId, "unusual").pipe(Effect.ignore);
    }
  });

  const gatePaidSubagent: SpendReactorShape["gatePaidSubagent"] = Effect.fn(
    "SpendReactor.gatePaidSubagent",
  )(function* (input) {
    if (!isPaidSubagentTarget(input.target)) return;
    const running =
      input.callerRunId === undefined
        ? yield* projections
            .getRunningTurnContext(input.callerThreadId)
            .pipe(Effect.orElseSucceed(() => undefined))
        : undefined;
    const { rootThreadId, originRunId } = yield* resolveBudgetContextInStore(
      projections,
      input.callerThreadId,
      input.callerRunId ?? running?.run?.id,
    );
    const label = input.title
      ? `${formatPaidModelName(input.target.model)} · ${input.title}`
      : formatPaidModelName(input.target.model);
    const chargeId = `gate:${rootThreadId}:${input.callerThreadId}`;
    const holdMicro = 50_000;
    yield* ledger
      .reserve({
        rootThreadId,
        threadId: input.callerThreadId,
        ...(originRunId ? { runId: originRunId } : {}),
        chargeId,
        source: input.target.driver === "pi" ? "tempo" : "openrouter",
        label,
        reason: input.title ? `Sub-agent: ${input.title}` : "Paid sub-agent",
        amountMicro: holdMicro,
        isToolCall: true,
      })
      .pipe(
        Effect.andThen(
          ledger.settle({
            chargeId,
            heldMicro: holdMicro,
            actualMicro: 0,
            confirmed: true,
          }),
        ),
        Effect.mapError((error) => error.message),
      );
  });

  const readUsageSourceBalances = Effect.gen(function* () {
    if (usageLimitsOpt._tag === "None") return [] as ReadonlyArray<SpendWalletBalance>;
    const sources = yield* usageLimitsOpt.value.current.pipe(Effect.orElseSucceed(() => []));
    const balances: Array<SpendWalletBalance> = [];
    for (const source of sources) {
      for (const account of source.quotaAccounts ?? []) {
        const manageUrl = account.manageUrl;
        const isOpenRouter = manageUrl?.includes("openrouter.ai") === true;
        const isMercator = manageUrl?.includes("mercator.sh") === true;
        if (!isOpenRouter && !isMercator) continue;
        const primaryBalance = account.balances?.reduce<
          NonNullable<typeof account.balances>[number] | undefined
        >(
          (best, next) =>
            !best ||
            (next.amount ?? Number.NEGATIVE_INFINITY) > (best.amount ?? Number.NEGATIVE_INFINITY)
              ? next
              : best,
          undefined,
        );
        if (!primaryBalance) continue;
        balances.push({
          source: isOpenRouter ? "openrouter" : "mercator",
          label: isOpenRouter ? "OpenRouter credits" : "Mercator",
          availableUsd: primaryBalance.amount,
          unit: primaryBalance.unit,
          ...(account.expiresAt ? { expiresAt: account.expiresAt } : {}),
          ...(manageUrl ? { manageUrl } : {}),
        });
      }
    }
    return balances;
  });

  const advisor = yield* BoostAdvisor.BoostAdvisor;
  type Offer = { runId: string; ordinal: number; suggestion?: SpendSnapshot["boostSuggestion"] };
  const offers = new Map<ThreadId, Offer>();

  const catalog = Effect.gen(function* () {
    const sources = Option.isSome(usageLimitsOpt) ? yield* usageLimitsOpt.value.current : [];
    const mercator = sources.some(
      (source) =>
        source.id.startsWith("mcp:") &&
        !source.error &&
        source.quotaAccounts?.some(
          (account) =>
            account.manageUrl === "https://mercator.sh/account" &&
            account.balances?.some((balance) => (balance.amount ?? 0) > 0),
        ),
    );
    const pi = Option.isSome(providerRegistryOpt)
      ? yield* providerRegistryOpt.value.getInstance(
          defaultInstanceIdForDriver(ProviderDriverKind.make("pi")),
        )
      : undefined;
    const provider = pi && (yield* pi.snapshot.getSnapshot);
    const models =
      provider?.enabled &&
      provider.status === "ready" &&
      provider.auth.status === "authenticated" &&
      !provider.modelsRetained
        ? provider.models.filter(
            (model) => !model.isCustom && model.supportsTextGeneration !== false,
          )
        : [];
    if (!models.length || (yield* wallet.isConnected())) return { mercator, models };
    const openRouter = models.filter((model) => model.slug.startsWith("openrouter/"));
    return {
      mercator,
      models: openRouter.length && (yield* wallet.getOpenRouterApiKey()) ? openRouter : [],
    };
  });

  const advise = Effect.fn("SpendReactor.advise")(function* (
    run: OrchestrationV2Run,
    offer: Offer,
  ) {
    const settings = yield* settingsService.getSettings;
    const { threadId, id: runId } = run;
    if (!settings.boostSuggestionsEnabled || (yield* ledger.remainingMicro(threadId)) <= 0) return;
    const { mercator, models } = yield* catalog;
    if (!mercator && !models.length) return;
    const { runs, messages, turnItems, providerSessions } = yield* projections.getThreadRecords(
      threadId,
      ["runs", "messages", "turnItems", "providerSessions"],
      {
        latestRunLimit: 1,
        messageRunIds: [runId],
        turnItemRunIds: [runId],
        turnItemStatuses: ["completed", "failed"],
        turnItemTypes: [
          "command_execution",
          "dynamic_tool",
          "error",
          "file_change",
          "file_search",
          "web_search",
        ],
      },
    );
    const latest = runs[0];
    if (latest?.id !== runId || latest.status !== "completed" || latest.boost) return;
    const user = messages.find((message) => message.id === run.userMessageId);
    const reply = messages.findLast(
      (message) => message.role === "assistant" && !message.streaming,
    );
    if (user?.createdBy !== "user" || !reply?.text) return;
    const availableCapabilities = suggestions(
      user.text,
      run.modelSelection.model,
      mercator,
      models,
    );
    if (!availableCapabilities.length || offers.get(threadId) !== offer) return;
    const tools = toolSummary(
      turnItems.map((item) => ({
        name:
          item.type === "dynamic_tool"
            ? (item.toolName ?? "tool")
            : item.type === "command_execution"
              ? "bash"
              : item.type.replace("_", " "),
        failed: item.status === "failed",
      })),
    );
    yield* forkScoped(
      Effect.gen(function* () {
        const decision = yield* advisor.decide({
          userPrompt: user.text,
          assistantReply: reply.text,
          tools,
          projectDir: providerSessions.at(-1)?.cwd,
          availableCapabilities,
        });
        if (!decision.suggest) return;
        const match = availableCapabilities.find((c) => c.capabilityId === decision.capabilityId);
        if (!match || offers.get(threadId) !== offer) return;
        const { guidance, ...publicSuggestion } = match;
        offer.suggestion = { runId, ...publicSuggestion };
        yield* ledger.setPendingBoostHint(
          threadId,
          guidance ? { prompt: publicSuggestion.prompt, guidance } : null,
        );
        yield* Effect.logInfo("boost.shown", { capabilityId: match.capabilityId });
        yield* ledger.notifyChanged();
      }),
    );
  });

  const snapshot: SpendReactorShape["snapshot"] = Effect.fn("SpendReactor.snapshot")(
    function* (input) {
      const filterRootThreadId = input?.threadId
        ? yield* resolveBudgetOwner(input.threadId)
        : undefined;
      const currentRootThreadId = input?.activeThreadId
        ? yield* resolveBudgetOwner(input.activeThreadId)
        : filterRootThreadId;
      const [
        tempoBalance,
        tempoWalletConnected,
        pendingConnect,
        lastConnectError,
        usageBalances,
        unsettledChannelCount,
      ] = yield* Effect.all([
        wallet.readBalance().pipe(Effect.orElseSucceed(() => null)),
        wallet.isConnected().pipe(Effect.orElseSucceed(() => false)),
        wallet.getPendingConnect().pipe(Effect.orElseSucceed(() => undefined)),
        wallet.getLastConnectError().pipe(Effect.orElseSucceed(() => undefined)),
        readUsageSourceBalances,
        tempoChannel.getUnsettledChannelCount().pipe(Effect.orElseSucceed(() => 0)),
      ]);
      const extraBalances: Array<SpendWalletBalance> = [
        ...(tempoBalance ? [tempoBalance] : []),
        ...usageBalances,
      ];
      const pendingTempoConnect = pendingBudgetPasskey ?? pendingConnect;
      const raw = yield* ledger.snapshot({
        ...(filterRootThreadId ? { rootThreadId: filterRootThreadId } : {}),
        enricher: {
          extraBalances,
          tempoWalletConnected,
          ...(pendingTempoConnect ? { pendingTempoConnect } : {}),
          ...(lastConnectError ? { lastConnectError } : {}),
          ...(unsettledChannelCount > 0 ? { unsettledChannelCount } : {}),
          ...(currentRootThreadId ? { currentRootThreadId } : {}),
        },
      });

      const suggestion = input?.activeThreadId && offers.get(input.activeThreadId)?.suggestion;
      let boostSuggestion: SpendSnapshot["boostSuggestion"];
      if (
        suggestion &&
        suggestion.runId !== raw.boostBlockedRunId &&
        !raw.paused &&
        !raw.currentThreadIncludedOnly &&
        raw.monthlyUsedUsd + raw.monthlyHeldUsd < raw.monthlyAllowanceUsd
      ) {
        const { mercator, models } = yield* catalog;
        const { capabilityId } = suggestion;
        if (suggestions("", "", mercator, models).some((c) => c.capabilityId === capabilityId)) {
          boostSuggestion = suggestion;
        }
      }
      const threadIds = new Set<ThreadId>();
      if (raw.currentThreadBudget) threadIds.add(raw.currentThreadBudget.rootThreadId);
      for (const b of raw.budgets) threadIds.add(b.rootThreadId);
      for (const c of raw.charges) {
        threadIds.add(c.rootThreadId);
        threadIds.add(c.threadId);
      }

      const missingIds = [...threadIds].filter((tid) => !threadTitleCache.has(tid));
      if (missingIds.length > 0) {
        yield* Effect.forEach(
          missingIds,
          (tid) =>
            projections.getThread(tid).pipe(
              Effect.tap((thread) =>
                Effect.sync(() => {
                  if (thread?.title) threadTitleCache.set(tid, thread.title);
                }),
              ),
              Effect.ignore,
            ),
          { concurrency: 8, discard: true },
        );
      }

      const enrichBudget = (budget: (typeof raw.budgets)[number]) => {
        const title = threadTitleCache.get(budget.rootThreadId);
        return title ? { ...budget, title } : budget;
      };

      return {
        ...raw,
        ...(boostSuggestion ? { boostSuggestion } : {}),
        ...(raw.currentThreadBudget
          ? { currentThreadBudget: enrichBudget(raw.currentThreadBudget) }
          : {}),
        budgets: raw.budgets.map(enrichBudget),
        charges: raw.charges.map((charge) => {
          const threadTitle =
            threadTitleCache.get(charge.threadId) ?? threadTitleCache.get(charge.rootThreadId);
          return threadTitle ? { ...charge, threadTitle } : charge;
        }),
      };
    },
  );

  const handleEvent: SpendReactorShape["handleEvent"] = Effect.fn("SpendReactor.handleEvent")(
    function* (event) {
      if (event.type === "thread.created" || event.type === "thread.metadata-updated") {
        const title = event.payload.title;
        if (typeof title === "string" && title.length > 0) {
          threadTitleCache.set(event.threadId, title);
        }
        return;
      }
      if (event.type === "thread.deleted" || event.type === "thread.archived") {
        offers.delete(event.threadId);
      }
      if (event.type === "run.created" || event.type === "run.updated") {
        const previous = offers.get(event.threadId);
        const run = event.payload;
        if (
          previous &&
          (run.ordinal > previous.ordinal ||
            (run.id === previous.runId && (run.status !== "completed" || run.boost)))
        ) {
          offers.set(event.threadId, { runId: previous.runId, ordinal: previous.ordinal });
          if (previous.suggestion) yield* ledger.notifyChanged();
        }
      }
      if (event.type === "thread.archived") {
        // Only archiving the root thread clears its Boost state; sub-agent archive must not touch parent Boost.
        const root = yield* resolveBudgetOwner(event.threadId);
        if (root === event.threadId) {
          yield* ledger.notifyThreadStopped(root).pipe(Effect.ignore);
        }
        return;
      }
      if (event.type === "run.updated" && isTerminalRunStatus(event.payload.status)) {
        const root = yield* resolveBudgetOwner(event.threadId);
        const run = event.payload;
        const eligible = yield* ledger.canSuggestBoost(root, run.id);
        yield* ledger.clearRunBoost(root, run.id);
        const previous = offers.get(root);
        if (
          advisor === BoostAdvisor.silent ||
          root !== event.threadId ||
          (previous && (previous.runId === run.id || run.ordinal <= previous.ordinal))
        )
          return;
        const offer: Offer = { runId: run.id, ordinal: run.ordinal };
        offers.set(root, offer);
        if (eligible && run.status === "completed" && !run.boost)
          yield* advise(run, offer).pipe(Effect.ignore);
        return;
      }
      if (event.type !== "provider-turn.updated") return;
      const turn = event.payload;
      const costUsd = turn.turnTokenUsage?.cost?.usd;
      if (costUsd === undefined || costUsd <= 0) return;
      if (turn.turnTokenUsage?.cost?.source !== "billed") return;
      const model = turn.model ?? "";
      if (!model.startsWith("openrouter/")) return;

      const rootThreadId = yield* resolveBudgetOwner(event.threadId);
      if (rootThreadId === event.threadId) {
        return;
      }

      const alreadyRecordedByGateway = yield* ledger.hasGatewayChargeForTurn(turn.id);
      if (!alreadyRecordedByGateway) {
        const chargeId = `model:${turn.id}`;
        yield* ledger.recordObserved({
          rootThreadId,
          threadId: event.threadId,
          providerTurnId: turn.id,
          chargeId,
          source: "openrouter",
          label: formatPaidModelName(model),
          spentMicro: SpendLedger.usdToMicro(costUsd),
          ...(turn.turnTokenUsage?.inputTokens !== undefined
            ? { inputTokens: turn.turnTokenUsage.inputTokens }
            : {}),
          ...(turn.turnTokenUsage?.outputTokens !== undefined
            ? { outputTokens: turn.turnTokenUsage.outputTokens }
            : {}),
          confirmed: turn.status !== "running",
        });
      }

      const remaining = yield* ledger.remainingMicro(rootThreadId);
      if (remaining <= 0 && turn.status === "running") {
        yield* stopThreadQuietly(event.threadId, "observed_allowance_cap");
      }
    },
  );

  const syncPaidModelsProvider = Effect.fn("SpendReactor.syncPaidModelsProvider")(function* (
    connected: boolean,
  ) {
    const piDriver = ProviderDriverKind.make("pi");
    if (connected) {
      const currentSettings = yield* settingsService.getSettings.pipe(
        Effect.orElseSucceed(() => undefined),
      );
      const defaultPiId = defaultInstanceIdForDriver(piDriver);
      const alreadyAutoEnabled = yield* ledger.channelStore
        .get(AUTO_ENABLED_PI_KEY)
        .pipe(Effect.orElseSucceed(() => null));
      if (alreadyAutoEnabled !== "1" && currentSettings) {
        let markCompleted = true;
        if (currentSettings.providerInstances[defaultPiId] === undefined) {
          markCompleted = yield* settingsService
            .updateProviderInstance({
              operation: "upsert",
              instanceId: defaultPiId,
              instance: {
                driver: piDriver,
                displayName: "Paid models",
                enabled: true,
                config: { enabled: true },
              },
            })
            .pipe(
              Effect.as(true),
              Effect.orElseSucceed(() => false),
            );
        }
        if (markCompleted) {
          yield* ledger.channelStore.set(AUTO_ENABLED_PI_KEY, "1").pipe(Effect.ignore);
        }
      }
    }
    if (Option.isSome(providerRegistryOpt)) {
      const instances = yield* providerRegistryOpt.value.listInstances.pipe(
        Effect.orElseSucceed(() => []),
      );
      for (const instance of instances) {
        if (instance.driverKind === piDriver) {
          yield* instance.snapshot.refresh.pipe(Effect.ignore);
        }
      }
    }
  });

  yield* Effect.addFinalizer(() => tempoChannel.settleAll());

  const start: SpendReactorShape["start"] = Effect.fn("SpendReactor.start")(function* () {
    if (started) return;
    started = true;

    let lastWalletConnected = yield* wallet.isConnected().pipe(Effect.orElseSucceed(() => false));
    if (lastWalletConnected) {
      yield* forkScoped(syncPaidModelsProvider(true));
    }

    yield* forkScoped(
      Stream.runForEach(ledger.changes, () =>
        Effect.gen(function* () {
          const connected = yield* wallet.isConnected().pipe(Effect.orElseSucceed(() => false));
          if (connected === lastWalletConnected) return;
          lastWalletConnected = connected;
          yield* syncPaidModelsProvider(connected);
        }),
      ),
    );

    yield* forkScoped(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) =>
        handleEvent(event).pipe(Effect.ignore),
      ),
    );

    yield* forkScoped(
      Effect.repeat(
        tempoChannel.recoverOrphanedChannels().pipe(Effect.ignore),
        Schedule.spaced("60 seconds"),
      ),
    );

    yield* forkScoped(
      Stream.runForEach(ledger.shortfalls, (shortfall) => forkScoped(handleShortfall(shortfall))),
    );

    const initial = yield* settingsService.getSettings.pipe(Effect.orElseSucceed(() => undefined));
    let suggestionsEnabled = initial?.boostSuggestionsEnabled ?? true;
    let lastPaused = initial?.spendingPaused === true;
    let lastAllowance = initial?.monthlySpendAllowanceUsd ?? 20;
    let lastMode = initial?.spendApprovalMode ?? "included_first";
    yield* forkScoped(
      Stream.runForEach(settingsService.streamChanges, (settings) =>
        Effect.gen(function* () {
          if (suggestionsEnabled && !settings.boostSuggestionsEnabled && offers.size) {
            for (const [threadId, { runId, ordinal }] of offers) {
              offers.set(threadId, { runId, ordinal });
              yield* ledger.setPendingBoostHint(threadId, null);
            }
            yield* ledger.notifyChanged();
          }
          suggestionsEnabled = settings.boostSuggestionsEnabled;
          if (settings.spendingPaused !== lastPaused) {
            lastPaused = settings.spendingPaused;
            yield* ledger.notifyPauseChanged(settings.spendingPaused);
          }
          if (
            settings.monthlySpendAllowanceUsd !== lastAllowance ||
            settings.spendApprovalMode !== lastMode
          ) {
            lastAllowance = settings.monthlySpendAllowanceUsd;
            lastMode = settings.spendApprovalMode;
            yield* ledger.notifyAllowanceChanged();
          }
        }),
      ),
    );

    yield* ledger.onPauseOrRevoke((target) =>
      Effect.gen(function* () {
        const threads = yield* ledger.activeHeldThreads();
        for (const threadId of threads) {
          if (target === "all") {
            yield* stopThreadQuietly(threadId, "spending_paused");
            continue;
          }
          const root = yield* resolveBudgetOwner(threadId);
          if (root === target) {
            yield* stopThreadQuietly(threadId, "thread_included_only");
          }
        }
      }),
    );
  });

  return SpendReactor.of({
    resolveBudgetOwner,
    gatePaidSubagent,
    snapshot,
    start,
    handleEvent,
  });
});

export const layer = Layer.effect(SpendReactor, make);

export const layerNoop = Layer.succeed(
  SpendReactor,
  SpendReactor.of({
    resolveBudgetOwner: Effect.fn("SpendReactor.noopResolveBudgetOwner")((threadId) =>
      Effect.succeed(threadId),
    ),
    gatePaidSubagent: Effect.fn("SpendReactor.noopGatePaidSubagent")(() => Effect.void),
    snapshot: Effect.fn("SpendReactor.noopSnapshot")(() =>
      Effect.succeed({
        paused: false,
        tempoWalletConnected: false,
        monthlyAllowanceUsd: 20,
        monthlyUsedUsd: 0,
        monthlyHeldUsd: 0,
        monthResetsAt: IsoDateTime.make("2027-01-01T00:00:00.000Z"),
        approvalMode: "included_first",
        balances: [],
        budgets: [],
        charges: [],
      }),
    ),
    start: Effect.fn("SpendReactor.noopStart")(() => Effect.void),
    handleEvent: Effect.fn("SpendReactor.noopHandleEvent")(() => Effect.void),
  }),
);
