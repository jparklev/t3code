import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import type { Env } from "./worker.ts";

// Without the contracts at run time, so the front Worker stays small. The protocol test checks these two values.
// The shared environment's object. It stays where it was first created; move.ts moves it to another name.
export const environmentOf = (env: Pick<Env, "ENVIRONMENT">) =>
  env.ENVIRONMENT.getByName("us-east-1");

export const environment: ServerConfig["environment"] = {
  environmentId: "cloudflare" as EnvironmentId,
  label: "Cloudflare",
  platform: { os: "unknown", arch: "other" },
  serverVersion: "0.1.16-cloudflare",
  orchestrationProtocolVersion: 2,
  capabilities: {
    repositoryIdentity: false,
    connectionProbe: true,
    oneTimeSchedules: true,
    scheduledTaskThreadModes: true,
    scheduledTaskGateScripts: true,
    cloudProjectResources: true,
    attachmentUploads: true,
    fileAttachments: { maxUploadBytes: 50 * 1024 * 1024 },
    inlineMessageContext: true,
    sideChats: true,
    threadSettlement: true,
    threadSnooze: true,
    threadGroups: true,
    threadStop: true,
  },
};
