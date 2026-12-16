# T3 and Nanocode in a Durable Object

One SQLite Durable Object hosts the T3 project and thread stores, the Nanocode
Codex agent loop, and a separate virtual filesystem per project. The agent
edits files and runs shell commands and Git inside the Worker. Model inference
runs at OpenAI.

## Use Cloudflare from T3 Code desktop

This is a private, single-user environment. The hosted configuration in
[wrangler.jsonc](wrangler.jsonc) binds to an existing Nanocode PlanVault and
RelayContainer in the same account. Set both script names to your deployment,
sign in to Codex in Nanocode as `owner`, and enable Worker Loader. The Worker
uses those bindings for subscription inference. No desktop auth file is uploaded.

From this directory, with dependencies installed and Wrangler signed in, create
`~/.config/t3-cloudflare/admin.json` (mode 600) with a random `T3_ADMIN` string.
Only the deployment machine needs this file. For native tests add a separate
random `T3_MACHINE` string. Keep these secrets stable across deploys.

```sh
pnpm run deploy:hosted
pnpm run pair https://YOUR-WORKER.workers.dev
```

Pairing opens T3 Code (Nightly) on macOS. Pass a different app name as the
second argument if needed. Confirm within two minutes. A new pairing replaces
the previous desktop grant for future connections. Pair again after 30 days.
Use **Cloudflare** when creating a project. **Update all** in T3 skips this
custom backend. Redeploy with `pnpm run deploy:hosted` between turns. The
desktop and native test process reconnect after the Worker restarts.

Use **Current checkout**, **Full access**, and default interaction mode.
Luna remains the project default. GPT-6.3 Astra offers Persistent under
Reasoning. Changing model or reasoning starts a new Nanocode session in
the same T3 thread with up to 32,000 characters of recent completed dialogue.
The entire transcript and checkout stay in the Durable Object.

### Scheduled tasks

Choose Cloudflare and a project in T3's scheduled task settings. Once,
interval and fixed-time tasks run on the Durable Object alarm even when
the desktop is offline. Fixed times use UTC. A task can create a thread,
continue one, or use a fresh model session in the same thread. The latter
keeps the project files. Tasks wait for the active turn. A fixed-time slot
missed by more than ten minutes is skipped. Successful one-time tasks leave
the list. The result stays in the thread. Webhooks, gate scripts, worktrees
and automatic steering are unsupported.

### Optional native tests

A trusted machine needs Docker, Node, tar and a mode-600 file containing just
the `T3_MACHINE` value at `~/.config/t3-cloudflare/machine`. Keep the following
process running on one machine per environment.

```sh
docker pull rust:1-slim
docker pull node:24-slim
pnpm run machine https://YOUR-WORKER.workers.dev
```

The adapter opens an outbound WebSocket. Only standalone `cargo test` and
`node --test` commands at `/workspace` trigger a fresh offline container.
There are no host mounts. Cargo runs offline, so dependencies must be vendored
or unnecessary. The first request sends the virtual checkout, subsequent
requests send a manifest and changed contents. Reconnecting clears the cache.
The machine receives project files, so use a machine you trust. The adapter
omits `.git`, `.env*`, `target` and `node_modules` and rejects symbolic links.
Keep checkouts under 2 MiB and 1,024 files. Only output and exit status return.
Tests have 30 seconds. Stopping the adapter leaves virtual tools available.

## Run the local T3 web app

Start in the repository root with the [T3 prerequisites](../../README.md) installed.

```sh
vp i
cd infra/cloudflare
pnpm run ui
```

Open the single-use URL printed by the launcher. It grants access to this local
environment and your signed-in Codex account for inference. Keep it private.
The browser session lasts eight hours or until you stop the launcher. To return
later, run `pnpm run start:ui` and use the new link. Rebuild with `pnpm run ui`
after changing the web app. The UI uses a separate persistent Wrangler environment.

Choose **Start**, then **Add project → New project** or **Start without a project**.
Keep **Luna**, **Current checkout** and **Full access**. Try asking Nanocode to
write, run and commit a shell script. Open **Files** in the right panel to inspect
or edit it. Scratch threads share a scratch workspace. Each named project has
its own virtual Git repository. The app cannot open folders on your machine.

This runs the unmodified T3 web client and the Worker on one loopback origin.
It requires a local Codex ChatGPT sign-in. The Node relay below runs automatically.

## Verify the Worker

From `infra/cloudflare`, run

```sh
pnpm run test
pnpm run test:codex
pnpm run build
```

- `test` runs offline with no credentials. It checks browser pairing, snapshots, the T3 connection, subscriptions,
  workspace isolation, local Git, command receipts, restart recovery and rejection
  of model requests when no provider is configured.
- `test:codex` uses the local ChatGPT sign-in from `CODEX_HOME/auth.json`
  (default `~/.codex/auth.json`) and consumes real model turns, including a scheduled turn. It uses a
  disposable project. The first turn writes and runs a shell program and commits
  the results. The sending client disconnects after acceptance. A second client
  sees the reply. After a full Worker restart, the test checks the files, retries
  the same command, and asks the agent to run the program on new input and recall
  a codeword. See [protocol.test.ts](protocol.test.ts).
- `build` runs Wrangler in dry-run mode. It does not deploy anything.

## Connect an RPC client without the UI

Create a private `.dev.vars` in this directory with a random `T3_TOKEN`. Run
`pnpm run dev:codex` for the local Codex subscription path. [The Node relay](codex.ts)
keeps the ChatGPT credential in Node and forwards model WebSocket frames over an
authenticated loopback connection. The relay must stay online during inference.
It reads the sign-in at startup and does not refresh it.

For direct OpenAI Responses API access, put a funded `OPENAI_API_KEY` in
`.dev.vars` and run `pnpm run dev`. This mode needs no relay. Without a key,
that command starts the project and Git services alone.

Use the T3 RPC client with the printed loopback address at `/ws` and an
`Authorization: Bearer <token>` header. The token grants full access to the
environment, including model usage. Keep this prototype on loopback.

## How a turn runs

1. [The Worker](src/worker.ts) authenticates the connection. [The handlers](src/handlers.ts)
   accept T3's `orchestration.launchThread` with an initial message or an idle
   `thread.create`. Follow up with plain text `message.dispatch` in
   `start_immediately` mode. Select a supported `codex` model, `full-access` and
   `default`. Full access applies to the virtual workspace.
2. [The turn service](src/turns.ts) arms a DO alarm and commits the user message,
   running state and command receipt through T3's event sink. The alarm reads the
   persisted run independently of the client socket.
3. [Nanocode](src/agent.ts) uses the T3 run ID as the request ID and a persistent
   session per thread. The alarm records the answer and terminal run status.
   Subscribers receive updated snapshots. Replaying a command ID returns its receipt.

[Schema generation](schema.ts) applies T3 migrations to an empty in-memory database
and extracts the table definitions at build time. Only fresh databases are supported.

This prototype allows one active turn per environment and locks workspace RPCs
during a turn. It reports branch and dirty state but omits line counts. Some stock
controls are still visible for unsupported features, including native terminals,
worktrees, remote Git and cancellation. There is no live token streaming,
general machine delegation or WebSocket hibernation. Open connections keep
the object active. A restart can retry a pending turn. External side effects
during interrupted tools are not guaranteed to run exactly once.
