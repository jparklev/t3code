# T3 in a Durable Object

This experiment runs a single T3 environment inside Cloudflare's local Worker runtime.
The integration test connects two instances of T3's RPC client, edits files, makes
commits on two branches, observes a thread creation, restarts the Worker and
checks the database, command receipt and workspace again.

## Try it

From the repository root with the [T3 prerequisites](../../README.md) installed, run

```sh
vp i
cd infra/cloudflare
pnpm run test
pnpm run build
```

The test creates a temporary database and token. The build runs a Wrangler dry run.
Neither command needs a Cloudflare account.

For a persistent local session, create a private `.dev.vars` file here with a random
`T3_TOKEN` value, then run `pnpm run dev`. Connect to the printed loopback address
at `/ws` with an `Authorization: Bearer <token>` header. See [the client setup](protocol.test.ts).
The token grants full access to the one environment. Keep this on loopback.

## What runs where

- At build time, [schema.ts](schema.ts) runs T3's SQLite migrations in memory and
  extracts the empty orchestration schema. Only fresh databases are supported.
- At runtime, [the Worker](src/worker.ts) authenticates the WebSocket upgrade.
  The object owns T3's Effect runtime, SQLite stores, event sink and subscriptions.
  T3's project planner handles creation. A small command handler emits the
  initial event for idle threads. Subscribers receive fresh snapshots on changes.
- [The RPC handlers](src/handlers.ts) map each project to a separate Nanocode
  SQL filesystem scope in that same object. Local Git runs through Nanocode's
  WASM shell. Commits require an explicit message and include all files.

This is a server subset. No pairing flow, web UI hosting, model turns, native
processes, remotes, machine delegation or WebSocket hibernation are implemented.
The test exercises the protocol directly. A working desktop connection and a
deployment on Cloudflare are still unverified.
