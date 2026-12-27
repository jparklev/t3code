import {
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { mergePaymentReceipts, paymentReceiptFromToolItem } from "./paymentReceipt.ts";

const NOW = DateTime.makeUnsafe("2026-12-26T03:48:00.000Z");
const SHARE_URL =
  "https://mercator.sh/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f";
const TX_URL =
  "https://explore.tempo.xyz/tx/0xc403748301d554966ebf9ac40767165cd1e8aa51d9036a5c1c09274e0f62b007";

function makeToolItem(
  overrides: Partial<Extract<OrchestrationV2TurnItem, { readonly type: "dynamic_tool" }>>,
): OrchestrationV2TurnItem {
  return {
    id: TurnItemId.make("item:1"),
    threadId: ThreadId.make("thread:1"),
    runId: RunId.make("run:1"),
    nodeId: NodeId.make("node:1"),
    providerThreadId: ProviderThreadId.make("pthread:1"),
    providerTurnId: ProviderTurnId.make("pturn:1"),
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    type: "dynamic_tool",
    toolName: "mcp__mercator__get_job",
    status: "completed",
    title: "get_job",
    input: {},
    output: null,
    startedAt: NOW,
    completedAt: NOW,
    updatedAt: NOW,
    ...overrides,
  };
}

const VALID_JOB_PAYLOAD = {
  job: {
    jobId: "8982738e-9415-43b6-901f-fa322bd71335",
    connection: {
      type: "hosted_oauth",
      walletAddress: "0x3b098a4bd4fd4414be203c39057a82a00cd0d33f",
      accessKeyAddress: "0x9cad8ea6ce1acfae674898ed05b1c795b714a72c",
    },
    usage: {
      charged: "0.00012",
      netCharged: "0.00012",
      currency: "0x20c000000000000000000000b9537d11c60e8b50",
    },
    payments: {
      complete: true,
      legs: [
        {
          serviceId: "openrouter",
          explorerUrl: TX_URL,
          payer: "0x72c573fd7de6a3dec3035d48db938ebf733d159b",
          recipient: "0xca4e835f803cb0b7c428222b3a3b98518d4779fe",
        },
      ],
    },
    shareCard: {
      url: SHARE_URL,
    },
  },
};

describe("paymentReceiptFromToolItem", () => {
  it("preserves the unit of a Mercator job paid in MACH", () => {
    const job = VALID_JOB_PAYLOAD.job;
    const usage = { ...job.usage, currency: "0x20c000000000000000000000f37de3740adec032" };
    const receipt = paymentReceiptFromToolItem(
      makeToolItem({
        toolName: "mercator.create_job",
        output: [{ type: "text", text: JSON.stringify({ job: { ...job, usage } }) }],
      }),
    );
    expect(receipt?.unit).toBe("MACH");
  });

  it.each([
    "mcp__mercator__get_job",
    "mcp__mercator__create_job",
    "mercator.get_job",
    "mercator.create_job",
    "mercator_get_job",
    "create_job",
    "get_job",
  ])("extracts receipt for allowed tool name %s and strips sensitive fields", (toolName) => {
    const receipt = paymentReceiptFromToolItem(
      makeToolItem({
        toolName,
        output: [
          { type: "resource_link", uri: "https://mercator.sh/v1/artifacts/abc" },
          { type: "text", text: JSON.stringify(VALID_JOB_PAYLOAD) },
        ],
      }),
    );

    expect(receipt).toEqual({
      url: SHARE_URL,
      usd: 0.00012,
      services: ["openrouter"],
      transactionUrls: [TX_URL],
    });
    const serialized = JSON.stringify(receipt);
    expect(serialized).not.toContain("8982738e-9415-43b6-901f-fa322bd71335");
    expect(serialized).not.toContain("0x3b098a4bd4fd4414be203c39057a82a00cd0d33f");
    expect(serialized).not.toContain("0x9cad8ea6ce1acfae674898ed05b1c795b714a72c");
    expect(serialized).not.toContain("0x72c573fd7de6a3dec3035d48db938ebf733d159b");
  });

  it.each(["mcp__mercator__list_jobs", "mercator.get_job_details", "create_job_review"])(
    "ignores non-receipt tool %s",
    (toolName) => {
      expect(
        paymentReceiptFromToolItem(makeToolItem({ toolName, output: VALID_JOB_PAYLOAD })),
      ).toBeUndefined();
    },
  );

  it.each([
    "https://mercator.sh.evil.com/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f",
    "http://mercator.sh/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f",
    "https://user@mercator.sh/jobs/shared/a35c9d692fa454785b67420a127c0d4315fa50afba1308d6c0d9b3240aa2bc5f",
    "https://mercator.sh/jobs/shared/not-hex",
  ])("rejects untrusted shareCard url %s", (badUrl) => {
    expect(
      paymentReceiptFromToolItem(
        makeToolItem({
          output: {
            job: {
              ...VALID_JOB_PAYLOAD.job,
              shareCard: { url: badUrl },
            },
          },
        }),
      ),
    ).toBeUndefined();
  });

  it("drops untrusted transaction links individually while keeping valid receipt", () => {
    const receipt = paymentReceiptFromToolItem(
      makeToolItem({
        output: {
          job: {
            ...VALID_JOB_PAYLOAD.job,
            payments: {
              legs: [
                {
                  serviceId: "openrouter",
                  explorerUrl:
                    "https://explore.tempo.xyz.evil.com/tx/0xc403748301d554966ebf9ac40767165cd1e8aa51d9036a5c1c09274e0f62b007",
                },
                {
                  serviceId: "exa",
                  explorerUrl: TX_URL,
                },
              ],
            },
          },
        },
      }),
    );

    expect(receipt).toEqual({
      url: SHARE_URL,
      usd: 0.00012,
      services: ["openrouter", "exa"],
      transactionUrls: [TX_URL],
    });
  });

  it("drops zero-charge or pending items", () => {
    expect(
      paymentReceiptFromToolItem(
        makeToolItem({
          output: {
            job: {
              ...VALID_JOB_PAYLOAD.job,
              usage: { netCharged: "0" },
            },
          },
        }),
      ),
    ).toBeUndefined();

    expect(
      paymentReceiptFromToolItem(
        makeToolItem({
          status: "running",
          output: VALID_JOB_PAYLOAD,
        }),
      ),
    ).toBeUndefined();
  });

  it("merges receipts by url and skips identical updates", () => {
    const first = {
      url: SHARE_URL,
      usd: 0.00012,
      services: ["openrouter"],
      transactionUrls: [],
    };
    const merged = mergePaymentReceipts(undefined, first);
    expect(merged).toEqual([first]);
    expect(mergePaymentReceipts(merged, first)).toBeUndefined();
    const updated = { ...first, transactionUrls: [TX_URL] };
    expect(mergePaymentReceipts(merged, updated)).toEqual([updated]);
  });
});
