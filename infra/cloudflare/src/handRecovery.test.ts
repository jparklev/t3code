import * as NodeAssert from "node:assert/strict";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import { unstable_dev } from "wrangler";

// The real Nanocode runtime, relay and Hand process, with a scripted model.
const setup = Effect.fn("test.setup")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = path.dirname(import.meta.dirname);
  const dir = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
  const main = path.join(root, "src/handRecovery.worker.ts");
  const stub = path.join(root, "src/sea.ts");
  const config = path.join(dir, "wrangler.json");
  yield* fs.writeFileString(
    config,
    JSON.stringify({
      name: "t3-hand-recovery",
      main,
      compatibility_date: "2026-10-01",
      compatibility_flags: ["nodejs_compat"],
      alias: {
        "node:sea": stub,
        "@t3tools/shared/nodeSqliteClient": path.join(root, "src/sqlite.ts"),
        "./plotBundle.ts": path.join(root, "src/plotBundle.worker.ts"),
        "nanocode-ts/nanocode_wasm_front.wasm": stub,
        "nanocode-ts/nanocode_resume.wasm": stub,
      },
      durable_objects: {
        bindings: [
          { name: "HANDS", class_name: "HandRelay" },
          { name: "AGENT", class_name: "Agent" },
        ],
      },
      worker_loaders: [{ binding: "LOADER" }],
      migrations: [{ tag: "v1", new_sqlite_classes: ["HandRelay", "Agent"] }],
    }),
  );
  const worker = yield* Effect.acquireRelease(
    Effect.promise(() =>
      unstable_dev(main, {
        config,
        ip: "127.0.0.1",
        port: 0,
        inspectorPort: 0,
        local: true,
        logLevel: "error",
        persist: false,
        envFiles: [],
        experimental: {
          disableDevRegistry: true,
          disableExperimentalWarning: true,
          watch: false,
        },
      }),
    ),
    (running) => Effect.promise(() => running.stop()),
  );
  const hand = yield* ChildProcess.make(
    process.execPath,
    [path.join(root, "hand.mjs"), `http://127.0.0.1:${worker.port}`, "test"],
    {
      env: { T3CODE_HAND_TOKEN: "test", T3CODE_HAND_ROOTS: dir, T3CODE_HAND_SANDBOX: "none" },
      extendEnv: true,
    },
  );
  const get = (route: string, body?: object) =>
    Effect.promise(async () =>
      (await worker.fetch(route, body && { method: "POST", body: JSON.stringify(body) })).json(),
    );
  NodeAssert.partialDeepStrictEqual(yield* get("/status"), { connected: true });
  return {
    // The Hand reconnects by itself.
    drop: get("/drop"),
    // A second Hand starts from the code on disk, as on `systemctl reload`.
    update: Effect.promise(async () => {
      const runtime = async () =>
        ((await (await worker.fetch("/status")).json()) as { runtime_id: string }).runtime_id;
      const old = await runtime();
      process.kill(hand.pid, "SIGHUP");
      await expect.poll(runtime, { timeout: 15_000 }).not.toBe(old);
    }),
    retire: get("/retire"),
    started: fs.watch(dir).pipe(
      Stream.filter((event) => event.path.endsWith("log")),
      Stream.runHead,
    ),
    log: fs.readFileString(path.join(dir, "log")),
    // A slice whose call is still running lasts twice maxSliceMs.
    slice: (calls: object[], maxSliceMs: number, agent = "agent") =>
      Effect.map(
        get("/" + agent, { calls, maxSliceMs }),
        (result) => result as { text: string | null; yielded: boolean; bodies: string[] },
      ),
  };
});

const cmd = "echo ran >> log; sleep 4; echo done >> log; echo finished-$((40 + 2))";
const exec = (pragma = "") => ({
  name: "exec",
  input: `${pragma}text(await tools.exec_command(${JSON.stringify({ hand: "test", cmd })}))`,
});
const wait = { name: "wait", arguments: JSON.stringify({ cell_id: "1", yield_time_ms: 20_000 }) };

it.live.each([
  { name: "a running command", calls: [exec()] },
  { name: "a command whose Hand reconnects", calls: [exec()], between: "drop" },
  { name: "a command whose Hand is updated", calls: [exec()], between: "update" },
  {
    name: "a command in the background",
    calls: [exec('// @exec: {"yield_time_ms": 500}\n'), wait],
  },
  {
    name: "a command in the background whose Hand is updated",
    calls: [exec('// @exec: {"yield_time_ms": 500}\n'), wait],
    between: "update",
  },
] as const)("hands $name to the next slice without stopping or repeating it", (test) =>
  Effect.gen(function* () {
    const { slice, log, ...hand } = yield* setup();
    const calls = [...test.calls];
    NodeAssert.partialDeepStrictEqual(yield* slice(calls, 1000), { text: null, yielded: true });
    NodeAssert.equal(yield* log, "ran\n");
    if ("between" in test) yield* hand[test.between];
    const { text, bodies } = yield* slice(calls, 60_000);
    NodeAssert.match(bodies.at(-1)!, /finished-42/);
    NodeAssert.equal(text, "DONE");
    NodeAssert.equal(yield* log, "ran\ndone\n");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live.each(["drop", "update"] as const)("keeps a command's result after a Hand %s", (event) =>
  Effect.gen(function* () {
    const { slice, log, started, retire, ...hand } = yield* setup();
    const [{ text, bodies }] = yield* Effect.all(
      [slice([exec()], 60_000), Effect.andThen(started, Effect.andThen(hand[event], retire))],
      { concurrency: "unbounded" },
    );
    NodeAssert.match(bodies.at(-1)!, /finished-42/);
    NodeAssert.equal(text, "DONE");
    NodeAssert.equal(yield* log, "ran\ndone\n");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("closes the old Hand once its threads are done", () =>
  Effect.gen(function* () {
    const { slice, update, retire } = yield* setup();
    const finishes = (agent: string) =>
      Effect.map(slice([exec()], 60_000, agent), ({ bodies }) =>
        NodeAssert.match(bodies.at(-1)!, /finished-42/),
      );
    yield* finishes("one");
    yield* update;
    NodeAssert.equal(yield* retire, 1);
    NodeAssert.equal(yield* retire, 0);
    yield* finishes("two");
  }).pipe(Effect.provide(NodeServices.layer)),
);
