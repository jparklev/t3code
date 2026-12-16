import { createCloudProjectEnvironmentAtoms } from "@t3tools/client-runtime/state/cloudProject";

import { connectionAtomRuntime } from "../connection/runtime";

export const cloudProjectEnvironment = createCloudProjectEnvironmentAtoms(connectionAtomRuntime);
