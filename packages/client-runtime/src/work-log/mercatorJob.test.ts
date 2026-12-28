import { describe, expect, it } from "vite-plus/test";

import { formatMercatorJobOutput, formatMercatorPlanInput } from "./mercatorJob.ts";

describe("mercatorJob formatting", () => {
  it("formats a multi-node Mercator plan cleanly", () => {
    const formatted = formatMercatorPlanInput({
      idempotency_key: "park-slope-1",
      max_total: "0.009",
      plan: {
        nodes: [
          {
            id: "battle",
            serviceId: "glyphcall",
            method: "GET",
            path: "/ai/model/deepseek-flash",
            input: { prompt: "Summarize the Battle of Brooklyn" },
          },
          {
            id: "park",
            serviceId: "glyphcall",
            method: "GET",
            path: "/ai/model/deepseek-flash",
            input: { prompt: "Summarize Prospect Park" },
          },
          {
            id: "search",
            serviceId: "exa",
            method: "POST",
            path: "/search",
            input: { query: "Park Slope history" },
          },
        ],
      },
    });
    expect(formatted).toContain("glyphcall ×2, exa · up to $0.009");
    expect(formatted).toContain("battle  glyphcall · GET /ai/model/deepseek-flash");
    expect(formatted).toContain('{"prompt":"Summarize the Battle of Brooklyn"}');
    expect(formatted).toContain("search  exa · POST /search");
  });

  it("formats a real Mercator job response with per-node cost, previews, skipped/pending markers, and failures", () => {
    const output = {
      content: [
        {
          type: "text",
          text: JSON.stringify({
            job: {
              status: "partially_succeeded",
              summary: { succeeded: 1, failed: 1, skipped: 1 },
              usage: { netCharged: "0.006" },
              payments: {
                legs: [
                  { nodeId: "battle", serviceId: "glyphcall", amount: "0.003" },
                  { nodeId: "battle", serviceId: "glyphcall", amount: "0.003" },
                  { nodeId: "park", serviceId: "glyphcall", amount: "0" },
                  { nodeId: "skipped_node", serviceId: "exa", amount: "0" },
                ],
              },
              failures: [{ nodeId: "park", message: "Upstream timed out" }],
              result: {
                battle: {
                  response: "On August 27, 1776, the Battle of Brooklyn took place.",
                },
              },
            },
          }),
        },
      ],
    };

    const formatted = formatMercatorJobOutput("mcp__mercator__get_job", output);
    expect(formatted).toContain("Partially succeeded · 1 of 3 · $0.006");
    expect(formatted).toContain("✓ battle        glyphcall · $0.006");
    expect(formatted).toContain("On August 27, 1776, the Battle of Brooklyn took place.");
    expect(formatted).toContain("✗ park          glyphcall · $0");
    expect(formatted).toContain("Upstream timed out");
    expect(formatted).toContain("• skipped_node  exa · $0");
  });

  it("shows top-level job errors when a job fails without per-node results", () => {
    const formatted = formatMercatorJobOutput("mercator.create_job", {
      job: {
        status: "failed",
        summary: { succeeded: 0, failed: 1, skipped: 0 },
        usage: { netCharged: "0.003" },
        error: "Insufficient wallet balance",
      },
    });
    expect(formatted).toContain("Failed · 0 of 1 · $0.003");
    expect(formatted).toContain("✗ Insufficient wallet balance");
  });

  it("handles summary mode with no node payloads", () => {
    const formatted = formatMercatorJobOutput("mercator.create_job", {
      job: {
        status: "succeeded",
        summary: { succeeded: 3, failed: 0, skipped: 0 },
        usage: { netCharged: "0.009" },
      },
    });
    expect(formatted).toBe("Succeeded · 3 of 3 · $0.009");
  });

  it("returns null for non-Mercator tools", () => {
    expect(formatMercatorJobOutput("bash", { status: "succeeded" })).toBeNull();
    expect(formatMercatorPlanInput({ command: "ls" })).toBeNull();
  });
});
