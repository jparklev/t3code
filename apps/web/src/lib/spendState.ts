import { useAtomValue } from "@effect/atom-react";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSettingsWriteScope,
} from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { SpendCharge, SpendSnapshot } from "@t3tools/contracts/spend";
import * as Cause from "effect/Cause";
import { useMessages } from "gt-react";

import { environmentPresentations } from "../state/presentation";
import { useEnvironmentQuery } from "../state/query";
import { serverEnvironment } from "../state/server";
import { useEnvironmentScope } from "../state/session";
import { useAtomCommand } from "../state/use-atom-command";

export interface EnvironmentSpendState {
  readonly data: SpendSnapshot | null;
  readonly isSupported: boolean;
  readonly canOperate: boolean;
  readonly canManageWallet: boolean;
  readonly setThreadIncludedOnly: (threadId: ThreadId, includedOnly: boolean) => Promise<void>;
  readonly connectTempo: (input?: {
    readonly chainId?: number;
    readonly allowanceUsd?: number;
  }) => Promise<{ readonly verificationUrl: string; readonly userCode?: string }>;
  readonly cancelConnectTempo: () => Promise<void>;
  readonly disconnectTempo: () => Promise<void>;
}

function useSpendSupported(environmentId: EnvironmentId | null): boolean {
  return useAtomValue(environmentPresentations.serverConfigsAtom, (configs) => {
    if (environmentId === null) return false;
    return configs.get(environmentId)?.environment.capabilities?.spendLedger === true;
  });
}

export function useEnvironmentSpend(
  environmentId: EnvironmentId | null,
  activeThreadId?: ThreadId,
): EnvironmentSpendState {
  const isSupported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canManageWallet = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const resolve = useMessages();

  const query = useEnvironmentQuery(
    environmentId === null || !isSupported || !canRead
      ? null
      : serverEnvironment.spend({
          environmentId,
          input: activeThreadId ? { activeThreadId } : {},
        }),
    resolve,
  );

  const setIncludedOnlyCommand = useAtomCommand(serverEnvironment.setSpendThreadIncludedOnly, {
    reportFailure: true,
  });
  const connectCommand = useAtomCommand(serverEnvironment.connectTempoWallet, {
    reportFailure: true,
  });
  const cancelConnectCommand = useAtomCommand(serverEnvironment.cancelConnectTempoWallet, {
    reportFailure: false,
  });
  const disconnectCommand = useAtomCommand(serverEnvironment.disconnectTempoWallet, {
    reportFailure: true,
  });

  const setThreadIncludedOnly = async (targetThreadId: ThreadId, includedOnly: boolean) => {
    if (environmentId === null) return;
    await setIncludedOnlyCommand({
      environmentId,
      input: { threadId: targetThreadId, includedOnly },
    });
  };

  const connectTempo = async (input?: {
    readonly chainId?: number;
    readonly allowanceUsd?: number;
  }) => {
    if (environmentId === null) {
      throw new Error("No environment selected.");
    }
    const result = await connectCommand({ environmentId, input: input ?? {} });
    if (result._tag === "Failure") {
      throw Cause.squash(result.cause);
    }
    return result.value;
  };

  const cancelConnectTempo = async () => {
    if (environmentId === null) return;
    await cancelConnectCommand({ environmentId, input: {} });
  };

  const disconnectTempo = async () => {
    if (environmentId === null) return;
    await disconnectCommand({ environmentId, input: {} });
  };

  return {
    data: query.data,
    isSupported,
    canOperate,
    canManageWallet,
    setThreadIncludedOnly,
    connectTempo,
    cancelConnectTempo,
    disconnectTempo,
  };
}

export function useThreadSpendCharges(
  environmentId: EnvironmentId | null,
  threadId: ThreadId | null,
): ReadonlyArray<SpendCharge> | undefined {
  const isSupported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const resolve = useMessages();
  const query = useEnvironmentQuery(
    environmentId === null || threadId === null || !isSupported || !canRead
      ? null
      : serverEnvironment.spend({ environmentId, input: { threadId } }),
    resolve,
  );
  return query.data?.charges;
}

export function useThreadSpendSnapshot(
  environmentId: EnvironmentId | null,
  activeThreadId: ThreadId | null,
): SpendSnapshot | null {
  const isSupported = useSpendSupported(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const resolve = useMessages();
  const query = useEnvironmentQuery(
    environmentId === null || activeThreadId === null || !isSupported || !canRead
      ? null
      : serverEnvironment.spend({ environmentId, input: { activeThreadId } }),
    resolve,
  );
  return query.data;
}
