import type { OrchestrationV2TurnItem } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import {
  isCodeModeChildItem,
  parseHandWorkLabel,
  selectCloudStripTargets,
  type CloudTarget,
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
