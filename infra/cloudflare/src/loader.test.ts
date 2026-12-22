import { afterEach, beforeEach, expect, it, vi } from "vite-plus/test";
import { queueCells } from "./loader.ts";

const refusal =
  "Dynamic worker concurrency limit exceeded: each request may have up to 4 concurrent dynamic worker invocations";

function cell(run: () => Promise<unknown>, stopped = () => false) {
  const loader = { get: () => ({ getEntrypoint: () => ({ run }) }) };
  const queued = queueCells(loader as never, stopped).get("cell", (() => ({})) as never);
  return (queued.getEntrypoint() as unknown as { run(): Promise<unknown> }).run();
}

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());

it("waits for a dynamic worker slot instead of failing the cell", async () => {
  const run = vi
    .fn()
    .mockRejectedValueOnce(new Error(refusal))
    .mockRejectedValueOnce(new Error(refusal))
    .mockResolvedValue({ ok: true });
  const result = cell(run);
  await vi.runAllTimersAsync();
  expect(await result).toEqual({ ok: true });
  expect(run).toHaveBeenCalledTimes(3);

  // Sibling subagents can hold every slot for minutes: 80 refusals take about 5.
  let refusals = 80;
  const late = cell(async () => {
    if (refusals-- > 0) throw new Error(refusal);
    return "late";
  });
  const settled = expect(late).resolves.toBe("late");
  await vi.runAllTimersAsync();
  await settled;
});

it("never repeats a cell that ran", async () => {
  const lost = vi.fn().mockRejectedValue(new Error("Network connection lost."));
  await expect(cell(lost)).rejects.toThrow("Network connection lost.");
  expect(lost).toHaveBeenCalledTimes(1);

  const inner = { ok: false, error: { message: refusal } };
  const failed = vi.fn().mockResolvedValue(inner);
  expect(await cell(failed)).toBe(inner);
  expect(failed).toHaveBeenCalledTimes(1);
});

it("gives up when no slot frees or the turn stops", async () => {
  const full = vi.fn().mockRejectedValue(new Error(refusal));
  const result = expect(cell(full)).rejects.toThrow(refusal);
  await vi.runAllTimersAsync();
  await result;
  expect(full.mock.calls.length).toBeGreaterThan(10);

  let stopped = false;
  const run = vi.fn().mockRejectedValue(new Error(refusal));
  const halted = expect(cell(run, () => stopped)).rejects.toThrow(refusal);
  stopped = true;
  await vi.runAllTimersAsync();
  await halted;
  expect(run).toHaveBeenCalledTimes(1);
});
