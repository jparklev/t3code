# T3 and Nanocode on Cloudflare

One environment Durable Object owns T3's event log, projections, schedules and
desktop connections. Every project owns a SQLite checkout, virtual Git, shared notes,
and a Nanocode Board. Each root thread gets a separate Durable Object on its first
turn. It owns its Nanocode journal, alarm and private changes. Different threads
can work on the same project concurrently. A thread runs one turn at a time.

Each turn starts from a pinned revision. Successful turns merge into the project
automatically after checking the bytes, modes and parent directories of all touched
files. Independent edits compose. A stale write fails the whole merge. When the
text fits the proposal limits, T3 offers a review against the latest files.
Accepting replaces those files. Failed merges do not transfer Git metadata.
Root merges are limited to 32 MiB of old and new bytes together. Empty directories,
timestamps, links, and changes outside the eligible tree and Git are not preserved.

A Worker service runs the agent loop and accesses project storage by RPC. Ordinary
shell commands and Git stay virtual. Codex, Claude and Gemini can each run a thread
or coordinate a batch of children.

## Use Cloudflare from T3 Code desktop

This is a private, single-user environment. The T3 Worker uses two internal services.
`t3-codex` owns Nanocode's PlanVault and on-demand relay. `t3-native-tests` runs
isolated containers. Neither service needs a public route. Enable Worker Loader
and use a Wrangler account with Containers and R2.

For the vault, create `~/.config/t3-cloudflare/subscription.json` (mode 600)
with a `PLAN_SECRET` string generated from at least 32 random bytes. Keep it
stable and backed up. Changing it makes existing sign-ins unreadable. The
device flow signs in the owner directly, without uploading a desktop auth file.

From this directory, with dependencies installed and Wrangler signed in, create
`~/.config/t3-cloudflare/admin.json` (mode 600) with a random `T3_ADMIN` string.
Only the deployment machine needs this file. For Hands add a separate
random `T3_MACHINE` string. Keep these secrets stable across deploys.

```sh
pnpm exec wrangler r2 bucket create t3-nanocode-revisions  # once, keep private
pnpm run deploy:all
pnpm run pair https://YOUR-WORKER.workers.dev --codex
pnpm run pair https://YOUR-WORKER.workers.dev
```

For routine updates, `deploy:hosted` replaces only the main Worker. It is safe
while turns run: a running turn keeps its code until it ends, for up to a day,
and so do the commands it started. The app reconnects within seconds to the new
code. Old and new code call each other during that day, so keep the methods they
share compatible. Use
`deploy:subscription` for changes to the vault or relay and `deploy:build` for
the container image. Both container builds require Docker.

Pairing opens T3 Code (Nightly) on macOS. Pass a different app name as the
second argument if needed. Confirm within two minutes. Pairing again replaces only
that app’s grant for future connections. Nightly and the fork can stay paired
at the same time. Pair again after 30 days.
Use **Cloudflare** when creating a project. The
desktop and Hands reconnect after the Worker restarts.

Use **Current checkout**, **Full access**, and default interaction mode.
[models.ts](src/models.ts) lists the models. Hosted roots use JavaScript
Code Mode. Children and local environments without Worker Loader call tools directly. Changing reasoning effort updates the current Nanocode session in place, retaining tool history. Changing the model starts
a new Nanocode session in the same T3 thread with up to 32,000 characters
of recent completed dialogue.
The Durable Object keeps the transcript and checkout. New turns stream
commentary, commands, Code Mode cells, tool output and the final reply into
the T3 timeline. Codex subscription turns request public reasoning summaries.
Some turns have none. API-key turns omit reasoning. Tool input and output
are each clipped to 16,000 characters. Older threads may need one more turn
on their existing provider before the client enables provider switching.

### Project settings in T3

In T3 web or desktop, open the project's settings and find **Cloud project**.
Share single threads read-only, turn configured MCP tools on or off, and choose
the default machine and time limit (30 to 900 seconds) for native commands.
**Refresh** checks the same target inventory that agents read with `execution_targets`.
**File history** lists checkpoints and can restore one.

Worker secrets set the outer limit. The panel can narrow `T3_CONNECTORS` grants
but cannot add one, and it never receives URLs or headers. It cannot remove
threads listed in `T3_THREAD_SHARES`.

### Project memory and MCP

Use `git log` and `git show` for committed work. The root can search past
user and assistant messages with `t3_thread_search`. It returns up to 20 literal
matches with dates and T3 links from this project's active top-level threads,
including the current conversation. It omits tool traces. [Machines and threads](#machines-and-threads) covers searching further.

Ask a root to use `project_memory` to save, read, list or forget a shared note.
Each project can hold 100 notes of up to 4,096 characters. Edits check the note
version. A saved note is visible immediately to other roots and scheduled turns,
even if the writer's later file merge fails. Do not put secrets in notes.
Children receive only context the root passes to them.

The optional `T3_CONNECTORS` Worker secret is a JSON map of project IDs to grants.
Use `pnpm exec wrangler secret put T3_CONNECTORS -e hosted` to configure it.
A grant names an HTTPS MCP endpoint, with optional static `headers`. For example,

```json
{
  "PROJECT_UUID": {
    "docs": { "url": "https://example.org/mcp", "tools": ["search"] }
  }
}
```

The Worker checks the project grant and the server's `readOnlyHint` before calling
any tool. The hint is self-reported. Use trusted servers that keep secrets out of
results. T3's `tools.list` shows configured grants. Roots see available tools as
`docs__search`, etc. Removing a grant takes effect without an agent restart.
There is no automatic import of desktop MCP settings, stdio servers or OAuth tokens.

### Scheduled tasks

Choose Cloudflare and a project in T3's scheduled task settings. Once,
interval and fixed-time tasks run on the Durable Object alarm even when
the desktop is offline. Fixed times use UTC. A task can create a thread,
continue one, or use a fresh model session in the same thread. The latter
keeps the project files. Tasks wait for the active turn in their project. A fixed-time slot
missed by more than ten minutes is skipped. Successful one-time tasks leave
the list. The result stays in the thread. Worktrees and automatic steering are
unsupported.

A webhook task runs when its URL receives a POST, with optional HMAC signature,
filters and a replay key. Any task can have a gate script that decides, without a
model call, whether to wake the thread: shell in the project's virtual workspace,
`@board:fleet-feedback`, `@hand:NAME:COMMAND` on a connected machine, or
`@offline:NAME`. Exit 0 wakes the thread and adds the output to its prompt. An offline
Hand counts as a skip. `@offline:NAME` wakes the thread once per outage, when that
machine has been silent for ten minutes. Agents set the same kind of watch on their own
thread with `watch_set`.

### Fleet feedback

Agents here file reports with `submit_feedback`. Agents elsewhere use the
`fleet-feedback` MCP server, which posts to `/machine/feedback` with the machine
token. Every report lands on one Board. The "Triage Fleet Feedback" task checks it
every six hours and works through it with `fleet_board`.

### Machines and threads

A Hand connects one machine: it reports cores, load, free memory and free disk each time
the Worker checks that it is alive. `execution_targets` shows these with every active
claim. Before heavy work an agent calls `machine_claim` with the cores, memory and paths
it needs. The Worker refuses a claim the machine has no room for, or a path another
thread holds. Claims expire, and nothing on the machine enforces them.

`t3_thread_list` and `t3_thread_search` cover the current project by default. With
`where: "all"` they also query T3's own database on every online machine, through its
Hand (`sqlite3` must be installed). `needsUser: true` lists threads that wait for the
user or hold a finished run they haven't opened. `t3_thread_read` reads any of these.

Agents on the machines get the same tools from the `fleet-feedback` MCP server, which
posts to `/machine/fleet` with the machine token. That token can therefore read every
thread. Artifact queries can call `execution_targets` and `t3_thread_list`, or run a
fixed command on a named Hand.

### Independent conversations

`t3_thread_launch` starts a top-level thread from the project's latest published
files. It merges its own successful changes. `t3_thread_send` follows up in an
idle project thread. `t3_thread_wait` waits up to 15 seconds for the latest run.
For a launch or send, reuse the same clientRequestId for retries within a turn. A user
or schedule can initiate up to ten such operations per turn. A cloud turn started by
another agent cannot start further threads or delegate. Use delegation below for
isolated proposals that require review.

### Delegating from Cloudflare

Try asking the Cloudflare parent to “Delegate two independent proposals for
the parser in this project. Have a third child review both proposals together.”
A batch can have up to ten children. Nanocode Board tracks dependencies.
Project children start from the same snapshot, including uncommitted files.
A dependent child sees its prerequisites’ proposed edits. Conflicting inputs
stop that child. No repository clone or build container is needed.

Review each proposal in the parent after the turn ends. Apply prerequisites
first. T3 checks every touched path before writing and rejects a stale
proposal as a unit. **Apply changes** edits the checkout without committing.
**Discard** leaves it alone. Both targets limit proposals to 32 UTF-8 files
and 128 KiB including original text.

#### Cloudflare children

Claude and Gemini run on the signed-in subscriptions. To pay per token instead, set
the `T3_OPUS` (Anthropic) or `T3_NEON` (Gemini) Worker secret to an API key.

Each child has a separate Durable Object in the project namespace, a Nanocode
session and a private copy-on-write filesystem. T3 displays its thread and tool activity.
The child can edit its virtual files directly. Only proposed text changes
return. Send follow-ups to the parent. Children cannot delegate again.

#### Shared project revisions

The first root turn or history request after a checkout change publishes a revision
to the private `REVISIONS` R2 bucket. The live checkout and virtual Git stay in
project SQLite. Git packs are available only to roots.
Local Wrangler uses its own emulated bucket.

A revision is the SHA-256 digest of a sorted index of paths, modes, sizes and
content hashes. The Worker groups adjacent files into packs of up to
1 MiB or 1,024 files. A larger file gets its own pack. Nanocode’s R2 store writes packs
before the index, verifies hashes on read, and reuses existing objects within
each project. Nanocode's MemoryFileSystem loads directories and file contents on
demand. The thread stores a SQL mutation log for recovery, then discards it on
completion. Each Board batch layers the parent's pending text changes and any
prerequisite edits over the pinned revision. Each layer must fit the proposal
limits.

The listing is limited to 50,000 files and 6 MiB of JSON. Cloud snapshots
skip symlinks, `.git`, `.env*`, `node_modules` and `target`. Keep secrets out
of all other files too. Uncommitted files are included. A new publication reads the eligible tree.
Very large trees can exhaust Worker memory or subrequest limits.
Native tests have their own checkout limits.

#### History and restore

Ask the root for `project_history` to see its base and recent revisions. Use
**File history** in the project's settings or the
owner CLI for a fresh checkpoint or restore. Supply the project UUID from the
workspace path. The current digest is marked with an asterisk.

```sh
pnpm run history https://YOUR-WORKER.workers.dev PROJECT_UUID
pnpm run history https://YOUR-WORKER.workers.dev PROJECT_UUID RESTORE_SHA CURRENT_SHA
```

Restore requires an idle project and the exact current digest. It checkpoints
the current files first, verifies all target packs, and atomically replaces
eligible files, including removing files absent from the target. It refuses more
than 32 MiB of changed file contents. Use the previous digest to undo. Git, links,
excluded files, conversations, and notes stay in place. This is file history,
not a Git reset. A checkpoint can contain uncommitted work.

A daily project alarm runs cleanup when there are no active turns. It retains
the latest 20 distinct revisions and everything recorded in the last 30 days.
It protects shared packs and untracked revisions, including those created before
history tracking. Interrupted uploads and old untracked objects can persist.

### Hands

A Hand runs an agent's commands on a machine as the user who started it, with that
user's files and credentials. It needs Node and a mode-600 file containing just the
`T3_MACHINE` value at `~/.config/t3-cloudflare/machine`:

```sh
node hand.mjs https://YOUR-WORKER.workers.dev my-mac
```

`T3CODE_HAND_ROOTS` limits which paths the file tools accept. Shell commands are not
limited unless `T3CODE_HAND_SANDBOX` is `bwrap` (Linux) or `seatbelt` (macOS). The
`cloudflare` Hand is an isolated container that starts on first use. Checkouts there
allow 128 MiB and 50,000 files, excluding Git, symlinks, `.env*`, `target` and
`node_modules`.

To populate a new empty cloud project from a trusted local checkout, review
the paths first. The owner import accepts up to 16 MiB including metadata.
It imports working files without Git history. For example, from the checkout:

```sh
git ls-files -z | node /path/to/infra/cloudflare/seed.mjs HTTPS_ORIGIN PROJECT_UUID
```

### Keep a Hand and frontend sync running

`lab-1` runs its Hand from this directory in the `t3-cloudflare-hand` systemd user
service. After changing `hand.mjs` or `nanocode-ts`, run
`systemctl --user reload t3-cloudflare-hand` at any time. The new Hand takes new work, and the
old one closes once its threads have been quiet for ten minutes. A restart stops running commands.

To start the Cloudflare Hand and custom frontend auto-sync at login under
launchd, enroll each role from `~/.local/share/t3-cloudflare-hand` (or this
directory) after placing your mode-600 token at `~/.config/t3-cloudflare/machine`:

```sh
node launch-agent.mjs install hand https://YOUR-WORKER.workers.dev mbp-m4
node launch-agent.mjs install frontend
```

Logs go to `~/Library/Logs/t3-cloudflare-hand.log` and
`~/Library/Logs/t3-cloudflare-frontend.log`. The plists hold no credentials.

```sh
launchctl print gui/$(id -u)/com.jparklev.t3-cloudflare-hand
launchctl kill HUP gui/$(id -u)/com.jparklev.t3-cloudflare-hand # start the new hand.mjs beside it
node launch-agent.mjs uninstall hand
```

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

This runs the fork’s T3 web client and the Worker on one loopback origin.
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
  a sample ID. See [protocol.test.ts](protocol.test.ts).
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
   `thread.create`. Follow up with `message.dispatch`. Select a supported model,
   `full-access` and `default`. Full access applies to the virtual workspace.
2. [The turn service](src/turns.ts) arms a DO alarm and commits the user message,
   running state and command receipt through T3's event sink. The alarm reads the
   persisted run independently of the client socket.
3. [Nanocode](src/agent.ts) uses the T3 run ID as the request ID and a persistent
   session per thread. A [thread alarm](src/project.ts) retries interrupted turns.
   The runner reports provider start, shell commands and partial text. The
   environment records the final answer and terminal run status.
   Subscribers receive updated snapshots. Replaying a command ID returns its receipt.

[Schema generation](schema.ts) applies T3 migrations to an empty in-memory database
and extracts the table definitions at build time. The first access to an older
project copies the scoped filesystem and Git history to its project object and
keeps the original rows. The first new session uses recent T3 messages for context.
Other schema changes need an explicit migration.

Workspace RPCs lock during a turn in that project. Git status omits line counts.
Some stock controls remain visible for unsupported features, including native
terminals, worktrees and remote Git. Desktop connections with live RPC subscriptions keep the environment active.
The Hand relay supports WebSocket hibernation. The Codex relay
shuts down after two idle minutes. An interrupted tool with external effects may run more than once.
