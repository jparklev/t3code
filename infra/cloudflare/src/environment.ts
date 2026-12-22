import type { EnvironmentId, ServerConfig } from "@t3tools/contracts";

// Without the contracts at run time, so the front Worker stays small. The protocol test checks these two values.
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
