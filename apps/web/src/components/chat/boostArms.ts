import { useAtomValue } from "@effect/atom-react";
import { createBoostArms } from "@t3tools/client-runtime/boost-arms";

import { appAtomRegistry } from "../../rpc/atomRegistry";

const boostArms = createBoostArms(appAtomRegistry);

export const armBoost = boostArms.arm;
export const disarmBoost = boostArms.disarm;
export const readBoostArm = boostArms.read;

export function useBoostArmed(threadKey: string | null | undefined): boolean {
  const arms = useAtomValue(boostArms.atom);
  return threadKey != null && arms[threadKey] !== undefined;
}
