# T3 and Nanocode in a Durable Object

One SQLite Durable Object hosts the T3 project and thread stores, the Nanocode
Codex agent loop, and a separate virtual filesystem per project. The agent
edits files and runs shell commands and Git inside the Worker. Model inference
runs at OpenAI.

## Try a real turn

Start in the repository root with the [T3 prerequisites](../../README.md) installed.

```sh
vp i
cd infra/cloudflare
pnpm run test
pnpm run test:codex
pnpm run build
```

- `test` runs offline with no credentials. It checks the T3 connection, subscriptions,
  workspace isolation, local Git, command receipts, restart recovery and rejection
  of model requests when no provider is configured.
- `test:codex` uses the local ChatGPT sign-in from `CODEX_HOME/auth.json`
  (default `~/.codex/auth.json`) and consumes two real model turns. It uses a
  disposable project. The first turn writes and runs a shell program and commits
  the results. The sending client disconnects after acceptance. A second client
  sees the reply. After a full Worker restart, the test checks the files, retries
  the same command, and asks the agent to run the program on new input and recall
  a codeword. See [protocol.test.ts](protocol.test.ts).
- `build` runs Wrangler in dry-run mode. It does not deploy anything.

## Run a persistent local environment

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
   accept an idle `thread.create`, followed by a plain text `message.dispatch`
   in `start_immediately` mode. Select `codex`, `gpt-6-luna`, `full-access` and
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
during a turn. It has no pairing or desktop bootstrap, approval prompts, live token
streaming, cancellation, native processes, remote Git, machine delegation or
WebSocket hibernation. Recovery after completed turns is tested. Crash recovery
mid-tool and a deployment on Cloudflare remain unverified.
