import * as Effect from "effect/Effect";
import type { Env } from "nanocode-ts/cloudflare/loader-cells";

const limited = /^(Error: )?Dynamic worker concurrency limit exceeded/;

// Cloudflare runs up to 4 dynamic workers per request, and a turn shares one request with its
// subagents. A refused cell never started, so wait for a slot. Errors thrown inside a cell come
// back as values, not rejections, so a cell that ran is never repeated.
export function queueCells(
  loader: Env["LOADER"],
  stopped: () => boolean,
  waitMs = 600_000,
): Env["LOADER"] {
  const run = async (
    id: string | null,
    code: Parameters<typeof loader.get>[1],
    args: unknown[],
  ) => {
    for (let waited = 0, delay = 250; ; waited += delay, delay = Math.min(delay * 2, 4_000)) {
      try {
        const cell = loader
          .get(waited ? `${id}-${waited}` : id, code)
          .getEntrypoint() as unknown as {
          run(...args: unknown[]): Promise<unknown>;
        };
        return await cell.run(...args);
      } catch (error) {
        if (!limited.test(String(error)) || waited >= waitMs || stopped()) throw error;
        await Effect.runPromise(Effect.sleep(delay));
        if (stopped()) throw error;
      }
    }
  };
  return {
    get: (id: string | null, code: Parameters<typeof loader.get>[1]) => ({
      getEntrypoint: () => ({ run: (...args: unknown[]) => run(id, code, args) }),
    }),
  } as unknown as Env["LOADER"];
}
