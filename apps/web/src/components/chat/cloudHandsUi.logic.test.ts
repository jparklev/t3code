import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";
import {
  codeCells,
  formatResourceLabel,
  isCodeModeChildItem,
  parseHandWorkLabel,
  scopeCloudArtifacts,
  selectCloudStripTargets,
  workEntryResourceKeys,
  type CloudTarget,
  type CodeCellEntryLike,
} from "./cloudHandsUi.logic";

describe("parseHandWorkLabel", () => {
  it("extracts the Hand prefix from preview text", () => {
    expect(parseHandWorkLabel("lab-1 · Run forge test", undefined)).toEqual({
      hand: "lab-1",
      label: "Run forge test",
    });
  });

  it("falls back to raw command input when command title is generic", () => {
    const item = {
      type: "command_execution",
      title: "lab-1 · Command",
      input: "cast block-number --rpc-url https://eth.llamarpc.com",
    } as unknown as OrchestrationV2TurnItem;
    expect(parseHandWorkLabel("lab-1 · Command", item)).toEqual({
      hand: "lab-1",
      label: "cast block-number --rpc-url https://eth.llamarpc.com",
    });
  });

  it("reads Hand prefix from item title when preview text already shows the command", () => {
    const item = {
      type: "command_execution",
      title: "com-0101 · Run tests",
      input: "forge test",
    } as unknown as OrchestrationV2TurnItem;
    expect(parseHandWorkLabel("forge test", item)).toEqual({
      hand: "com-0101",
      label: "forge test",
    });
  });

  it("reads Hand name from dynamic_tool input fallback and ignores local", () => {
    const remote = {
      type: "dynamic_tool",
      title: null,
      input: { hand: "cloudflare", cmd: "uv run pytest" },
    } as unknown as OrchestrationV2TurnItem;
    const local = {
      type: "dynamic_tool",
      title: null,
      input: { hand: "local", cmd: "ls" },
    } as unknown as OrchestrationV2TurnItem;
    expect(parseHandWorkLabel("uv run pytest", remote)).toEqual({
      hand: "cloudflare",
      label: "uv run pytest",
    });
    expect(parseHandWorkLabel("ls", local)).toEqual({
      hand: null,
      label: "ls",
    });
  });
});

describe("isCodeModeChildItem", () => {
  it("detects /code-<n> inner Code Mode items and ignores parent js rows", () => {
    expect(isCodeModeChildItem("run-1:toolu_abc/code-1", undefined)).toBe(true);
    expect(isCodeModeChildItem("run-1:toolu_abc/code-12", undefined)).toBe(true);
    expect(isCodeModeChildItem("run-1:toolu_abc", undefined)).toBe(false);
  });
});

describe("selectCloudStripTargets", () => {
  it("orders online Hands, online agent peers, lazy container, then offline Hands", () => {
    const targets: CloudTarget[] = [
      {
        kind: "workspace",
        id: "proj-1",
        label: "Project workspace",
        status: "online",
        access: "full-access",
        capabilities: ["files"],
        models: [],
      },
      {
        kind: "container",
        id: "cloudflare",
        label: "Cloudflare container",
        status: "online",
        access: "isolated",
        capabilities: ["files", "commands"],
        models: [],
      },
      {
        kind: "machine",
        id: "mac-old",
        label: "mac-old",
        status: "offline",
        access: "full-access",
        capabilities: ["files", "commands"],
        models: [],
      },
      {
        kind: "machine",
        id: "lab-1",
        label: "lab-1",
        status: "online",
        access: "full-access",
        capabilities: ["files", "commands"],
        models: [],
      },
      {
        kind: "agent",
        id: "cloudflare",
        label: "Cloudflare · Nanocode",
        status: "online",
        access: "isolated",
        capabilities: ["tasks"],
        models: ["claude-opus-5-5"],
      },
      {
        kind: "agent",
        id: "env-lab-1",
        label: "lab-1",
        status: "online",
        access: "approval-required",
        capabilities: ["tasks", "project-files", "threads"],
        models: ["claude-opus-5-5", "gemini-4-neon"],
      },
    ];
    expect(selectCloudStripTargets(targets).map((t) => `${t.kind}:${t.id}`)).toEqual([
      "machine:lab-1",
      "agent:env-lab-1",
      "container:cloudflare",
      "machine:mac-old",
    ]);
  });
});

describe("workEntryResourceKeys and codeCells", () => {
  const ts = (ms: number) => DateTime.makeUnsafe(ms);

  it("extracts hand and connector keys and formats resource labels", () => {
    const cmd: CodeCellEntryLike = {
      id: "e1",
      label: "lab-1 · cast block-number",
      projectedItem: {
        item: {
          id: "run-1:tool-1/code-1",
          type: "command_execution",
          title: "lab-1 · cast block-number",
          input: "cast block-number",
        } as unknown as OrchestrationV2TurnItem,
      },
    };
    const mcp: CodeCellEntryLike = {
      id: "e2",
      label: "Search docs",
      projectedItem: {
        item: {
          id: "run-1:tool-1/code-2",
          type: "dynamic_tool",
          toolName: "docs__search",
          title: "Search docs",
          input: { q: "workers" },
        } as unknown as OrchestrationV2TurnItem,
      },
    };
    expect(workEntryResourceKeys(cmd)).toEqual(["hand:lab-1"]);
    expect(workEntryResourceKeys(mcp)).toEqual(["connector:docs"]);
    expect(formatResourceLabel("hand:lab-1")).toBe("lab-1");
    expect(formatResourceLabel("connector:docs")).toBe("docs");
  });

  it("computes parallel lanes and parent wall time for 2+ /code-<n> children", () => {
    const base = 1_700_000_000_000;
    const entries: CodeCellEntryLike[] = [
      {
        id: "parent",
        label: "Run JavaScript",
        projectedItem: {
          item: {
            id: "run-1:js-1",
            type: "dynamic_tool",
            toolName: "js",
            status: "completed",
            startedAt: ts(base),
            completedAt: ts(base + 2_000),
          } as unknown as OrchestrationV2TurnItem,
        },
      },
      {
        id: "c1",
        label: "lab-1 · uname -a",
        projectedItem: {
          item: {
            id: "run-1:js-1/code-1",
            type: "command_execution",
            title: "lab-1 · uname -a",
            input: "uname -a",
            status: "completed",
            startedAt: ts(base),
            completedAt: ts(base + 1_000),
          } as unknown as OrchestrationV2TurnItem,
        },
      },
      {
        id: "c2",
        label: "mac-t3 · uname -a",
        projectedItem: {
          item: {
            id: "run-1:js-1/code-2",
            type: "command_execution",
            title: "mac-t3 · uname -a",
            input: "uname -a",
            status: "failed",
            startedAt: ts(base + 500),
            completedAt: ts(base + 2_000),
          } as unknown as OrchestrationV2TurnItem,
        },
      },
    ];

    const cells = codeCells(entries);
    expect(cells.get("parent")).toEqual({
      keys: ["hand:lab-1", "hand:mac-t3"],
      wallMs: 2_000,
    });
    expect(cells.get("c1")?.lane).toEqual({
      offset: 0,
      width: 50,
      ms: 1_000,
      failed: false,
    });
    expect(cells.get("c2")?.lane).toEqual({
      offset: 25,
      width: 75,
      ms: 1_500,
      failed: true,
    });
  });

  it("omits lanes for single-child Code Mode cells while preserving parent keys", () => {
    const base = 1_700_000_000_000;
    const entries: CodeCellEntryLike[] = [
      {
        id: "parent",
        label: "Run JavaScript",
        projectedItem: {
          item: {
            id: "run-1:js-2",
            type: "dynamic_tool",
            toolName: "js",
            status: "completed",
            startedAt: ts(base),
            completedAt: ts(base + 500),
          } as unknown as OrchestrationV2TurnItem,
        },
      },
      {
        id: "c1",
        label: "cloudflare · ls",
        projectedItem: {
          item: {
            id: "run-1:js-2/code-1",
            type: "command_execution",
            title: "cloudflare · ls",
            input: "ls",
            status: "completed",
            startedAt: ts(base),
            completedAt: ts(base + 500),
          } as unknown as OrchestrationV2TurnItem,
        },
      },
    ];
    const cells = codeCells(entries);
    expect(cells.get("parent")).toEqual({ keys: ["hand:cloudflare"] });
    expect(cells.get("c1")?.lane).toBeUndefined();
  });
});

describe("scopeCloudArtifacts", () => {
  const items = [
    { artifactId: "a1", threadId: "t1" },
    { artifactId: "a2", threadId: "t2" },
    { artifactId: "a3", threadId: "t3" },
    { artifactId: "a4" },
  ];

  it("filters to the active thread by default", () => {
    expect(scopeCloudArtifacts(items, "t1")).toEqual({
      scope: "thread",
      scoped: [{ artifactId: "a1", threadId: "t1" }],
      otherCount: 3,
    });
  });

  it("filters to all sibling threads when in a multi-thread group", () => {
    expect(scopeCloudArtifacts(items, "t1", new Set(["t1", "t2"]))).toEqual({
      scope: "group",
      scoped: [
        { artifactId: "a1", threadId: "t1" },
        { artifactId: "a2", threadId: "t2" },
      ],
      otherCount: 2,
    });
  });

  it("falls back to thread scope for a single-thread group", () => {
    expect(scopeCloudArtifacts(items, "t1", new Set(["t1"]))).toEqual({
      scope: "thread",
      scoped: [{ artifactId: "a1", threadId: "t1" }],
      otherCount: 3,
    });
  });
});
