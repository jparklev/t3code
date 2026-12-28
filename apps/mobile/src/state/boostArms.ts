import { createBoostArms } from "@t3tools/client-runtime/boost-arms";

import { appAtomRegistry } from "./atom-registry";

const mobileBoostArms = createBoostArms(appAtomRegistry);

export const mobileBoostArmsAtom = mobileBoostArms.atom;
export const armMobileBoost = mobileBoostArms.arm;
export const disarmMobileBoost = mobileBoostArms.disarm;
export const readMobileBoostArm = mobileBoostArms.read;
