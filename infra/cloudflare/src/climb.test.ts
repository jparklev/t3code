import { ProviderInstanceId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import {
  buildClimbArtifactHtml,
  isBetter,
  parseClimbStartInput,
  parseRefereeVerdict,
  parseScore,
  stretchTarget,
} from "./climb.ts";

describe("climb helpers", () => {
  it("parses all nanoclimb score formats", () => {
    expect(parseScore("ran ok\nNANOCLIMB_SCORE=873.5\n")).toBe(873.5);
    expect(parseScore("SCORE: 448\n")).toBe(448);
    expect(parseScore('log\n{"score": 12.25}\n')).toBe(12.25);
    expect(parseScore("cycles: 912\n")).toBe(912);
    expect(parseScore("no number here")).toBeNull();
  });

  it("compares scores by optimization direction", () => {
    expect(isBetter(10, null, "minimize")).toBe(true);
    expect(isBetter(9, 10, "minimize")).toBe(true);
    expect(isBetter(10, 10, "minimize")).toBe(false);
    expect(isBetter(11, 10, "maximize")).toBe(true);
    expect(isBetter(9, 10, "maximize")).toBe(false);
  });

  it("generates distinct numeric stretch targets across slots and legs", () => {
    const s0 = stretchTarget(1000, "minimize", 0, 1);
    const s1 = stretchTarget(1000, "minimize", 1, 1);
    const s2 = stretchTarget(1000, "minimize", 2, 1);
    expect(s0).toBe(920);
    expect(s1).toBe(840);
    expect(s2).toBe(720);
    expect(stretchTarget(100, "maximize", 1, 1)).toBe(116);
  });

  it("parses stateless plateau referee verdicts", () => {
    expect(
      parseRefereeVerdict('{"verdict":"RESET","confidence":92,"reason":"repeating sweeps"}'),
    ).toEqual({
      verdict: "RESET",
      confidence: 92,
      reason: "repeating sweeps",
    });
    expect(parseRefereeVerdict("not json")).toBeNull();
  });

  it("validates climb_start input and resolves cross-provider models", () => {
    const fallback = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-6.3-astra",
    };
    const parsed = parseClimbStartInput(
      {
        goal: "Minimize cycles",
        keep: ["./schedule.py"],
        eval: "python3 eval.py",
        direction: "minimize",
        unit: "cycles",
        workers: 3,
        maxLegs: 9,
        models: ["claude-opus-5-5", "gpt-6.3-astra", "gemini-4-neon"],
      },
      ["codex", "claudeAgent", "antigravity"],
      fallback,
    );
    expect("error" in parsed).toBe(false);
    if (!("error" in parsed)) {
      expect(parsed.keep).toEqual(["schedule.py"]);
      expect(parsed.models.map((m) => m.instanceId)).toEqual([
        "claudeAgent",
        "codex",
        "antigravity",
      ]);
    }
    expect(
      parseClimbStartInput(
        {
          goal: "Bad path",
          keep: ["../etc/passwd"],
          eval: "true",
          direction: "minimize",
        },
        ["codex"],
        fallback,
      ),
    ).toHaveProperty("error");
  });

  it("renders a live Observable Plot climb artifact", () => {
    const html = buildClimbArtifactHtml({
      climbId: "abc12345def67890",
      projectId: "proj-1",
      threadId: "thread-1",
      runId: "run-1",
      goal: "Minimize schedule cycles",
      keep: ["schedule.py"],
      evalCmd: "python3 eval.py",
      direction: "minimize",
      unit: "cycles",
      target: "wasm",
      workers: 2,
      maxLegs: 6,
      models: [{ instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.3-astra" }],
      legTimeoutSec: 240,
      refereeEvery: 6,
      baseRevision: "rev-1",
    });
    expect(html).toContain('window.t3.query("state")');
    expect(html).toContain("Plot.plot");
  });
});
