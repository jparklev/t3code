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
shell commands and Git stay virtual. Choose Codex or Claude Opus 5.5 for the
parent in T3. Either can coordinate a batch of children. Cloud children use
the Anthropic Messages API when enabled.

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
Only the deployment machine needs this file. For native tests add a separate
random `T3_MACHINE` string. Keep these secrets stable across deploys.

```sh
pnpm exec wrangler r2 bucket create t3-nanocode-revisions  # once, keep private
pnpm run deploy:all
pnpm run pair https://YOUR-WORKER.workers.dev --codex
pnpm run pair https://YOUR-WORKER.workers.dev
```

For routine updates, `deploy:hosted` replaces only the main Worker. Use
`deploy:subscription` for changes to the vault or relay and `deploy:build` for
the native test image. Both container builds require Docker. The scheduled
updater replaces only the main Worker.

Pairing opens T3 Code (Nightly) on macOS. Pass a different app name as the
second argument if needed. Confirm within two minutes. Pairing again replaces only
that app’s grant for future connections. Nightly and the fork can stay paired
at the same time. Pair again after 30 days.
Use **Cloudflare** when creating a project. The
desktop and native test process reconnect after the Worker restarts.

Use **Current checkout**, **Full access**, and default interaction mode.
Luna remains the project default. GPT-6.3 Astra offers Persistent under
Reasoning. With `T3_OPUS` configured, choose **Nanocode · Claude** for
Opus 5.5, including scheduled work. Hosted Codex and Opus roots use JavaScript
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
A T3 link and a native runner on the same machine have separate permissions.
**File history** lists checkpoints and can restore one.

Worker secrets set the outer limit. The panel can narrow `T3_CONNECTORS` grants
but cannot add one, and it never receives URLs or headers. It cannot remove
threads listed in `T3_THREAD_SHARES`. A linked thread can be shared only while its
machine is online.

### Project memory and MCP

Use `git log` and `git show` for committed work. The root can search past
user and assistant messages with `t3_thread_search`. It returns up to 20 literal
matches with dates and T3 links from this project's active top-level threads,
including the current conversation. It omits tool traces and shared threads.

Ask a root to use `project_memory` to save, read, list or forget a shared note.
Each project can hold 100 notes of up to 4,096 characters. Edits check the note
version. A saved note is visible immediately to other roots and scheduled turns,
even if the writer's later file merge fails. Do not put secrets in notes.
Children receive only context the root passes to them.

The optional `T3_CONNECTORS` Worker secret is a JSON map of project IDs to grants.
Use `pnpm exec wrangler secret put T3_CONNECTORS -e hosted` to configure it.
A grant names either an HTTPS MCP endpoint (optional static `headers`) or a linked
machine's T3 environment ID. For example,

```json
{
  "PROJECT_UUID": {
    "docs": { "url": "https://example.org/mcp", "tools": ["search"] },
    "data": { "t3": "ENVIRONMENT_ID", "server": "acumen", "tools": ["stats"] },
    "mac": { "t3": "ENVIRONMENT_ID", "tools": ["t3_thread_read"] }
  }
}
```

For linked tools also set `~/.config/t3-cloudflare/tools.json` on the bridge host
(mode 600). Restart the bridge after upgrading its code. It rereads grants on each call.

```json
{
  "mcp": {
    "PROJECT_UUID": {
      "acumen": { "url": "http://127.0.0.1:8080/mcp", "tools": ["stats"] }
    }
  },
  "ENVIRONMENT_ID": ["t3_thread_read"]
}
```

The `data` grant routes to the bridge for the selected environment. The URL and optional
`headers` stay on the bridge host. Only tools in both lists are eligible. Loopback refers
to that host. Use HTTPS elsewhere. The separate `mac` grant above enables a built-in
T3 tool across the entire machine link. Omit that grant and its environment list
if you want only project-scoped access.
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
the list. The result stays in the thread. Webhooks, gate scripts, worktrees
and automatic steering are unsupported.

### Scheduled Worker updates

Use a dedicated **T3 Updates** project. The hosted environment recognizes the
task created with `scheduledTasks.upsert` and command ID `cloudflare-upstream-v1`.
Use a daily fixed time, a continuing thread and the current checkout. Only this
task queues the fixed release operation on Nanocode Board. Editing its prompt
does not change the commands. **Run now** requests a check from any paired client.
In this fork, **Update all** also queues the enabled task when updating the fleet.
The thread reports success or failure after the desktop can safely disconnect.

On one trusted machine with Docker, Wrangler and write access to the fork,
run the following from a clean checkout of the deployed branch.

```sh
node schema.ts
pnpm run updater https://YOUR-WORKER.workers.dev
```

The [updater](update.mjs) polls once per minute. It merges upstream main into
`jparklev/t3code`'s `cloudflare-do` branch in a temporary clone and skips the build
if the deployed tag matches. A fresh container receives a Git archive and an empty
output directory. It installs frozen dependencies, runs offline protocol tests,
typechecks the Worker and builds the hosted bundle. The host checks the schema
and Wrangler configuration, pushes without force and deploys the built bundle.
The job survives the deployment and records the verified Git revision in T3.

This trusts the fork and upstream code with the Worker's runtime privileges. The
build container has network access and receives no deployment credentials.
Changes to the schema or deployment configuration need a manual review and an
updater restart. Keep the polling process running. If it stops, the release waits
on Cloudflare. Disable the schedule to stop future automatic checks.

### Running the updater without a laptop

The [release workflow](../../.github/workflows/cloudflare-release.yml) can replace
the polling process. Install it on the fork's default branch (`main`). Restrict
the `t3-cloudflare` Actions environment to that branch. Provision a dedicated
`T3_RELEASE` Worker secret and put its value in that environment along with a
`CLOUDFLARE_API_TOKEN` scoped to this account. Set the environment variables
`CLOUDFLARE_ACCOUNT_ID`, `T3_RELEASE_REF` (a reviewed full commit hash for the
updater and Wrangler configuration) and `T3_SCHEMA_SHA256` (SHA-256 of the
deployed schema.json). Stop the laptop poller before enabling this workflow.

The environment alarm still owns the schedule. Actions checks for a pending job
hourly at minute 17 UTC or on manual dispatch. GitHub can delay scheduled
workflows. A failed push, including one that needs permission to change a
workflow, stops the release before deployment. A failed check is recorded
in the T3 thread. The build gets neither the repository token nor Worker secrets.

### Independent conversations

Ask a root agent to find a design discussion and start a separate investigation.
`t3_thread_list` searches titles and cloud messages in this project (up to 50 recent
matches), plus the titles of linked or shared threads. `t3_thread_read` returns
the latest 12 messages, up to 3,500 characters each. `t3_thread_wait` waits up to
15 seconds for the latest run. A thread can continue after its caller finishes.

`t3_thread_launch` starts a top-level thread. Cloud Opus starts from the project's
latest published files and merges its own successful changes. A linked Opus or
Neon starts in an empty T3 scratch folder under the link's approval settings.
`t3_thread_send` follows up in an idle project Opus or Neon thread. For either
operation, reuse the same clientRequestId for retries within a turn. A user or
schedule can initiate up to ten such operations per turn. A cloud turn started
by another agent cannot start further threads or delegate. Use delegation below
for isolated proposals that require review.

For read-only access to a conversation from another project or linked machine,
share it in the project's settings. To fix a share at deploy time instead, set
the `T3_THREAD_SHARES` Worker secret. Give the receiving
project only the specific references it needs. The example shows a cloud thread.
Use the linked machine's environment ID for an external thread.

```json
{
  "PROJECT_UUID": [
    { "environmentId": "cloudflare", "threadId": "THREAD_ID", "title": "Design decisions" }
  ]
}
```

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

Set the optional Worker secret `T3_OPUS` to an Anthropic API key. This enables
metered Claude Opus 5.5 for parents and children, including scheduled turns.
No linked machine is required. Remove the secret to disable both uses.
Keep the secret out of the checkout and deployment logs.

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
limits. Linked machines receive a bounded text copy of the same snapshot.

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

#### Linked T3 agents

Use a dedicated link store at `~/.config/t3-cloudflare/peer`. Pair only the
machines you want available through `t3 environment link --base-dir
"$HOME/.config/t3-cloudflare/peer" --from - --access approval-required`.
Set a separate random `T3_PEER` in the deployment secrets and put only that
value in `~/.config/t3-cloudflare/agent` (mode 600) on the bridge host.

```sh
pnpm run peer https://YOUR-WORKER.workers.dev
```

The bridge dials out to the Worker. It uses T3's own peer links, limits and
thread relay. Only Opus 5.5 and Neon High appear, subject to availability.
Restart the bridge after changing the link inventory. With just the URL,
each child starts with an empty scratch folder and the task description.

To share project snapshots, run a bridge on the same host as the target T3
server. Pass its environment ID and the absolute path to its scratch root
(default `~/.config/t3-cloudflare/runner/scratch`). Only the named target on
that bridge receives files. Use a separate link store per bridge.

```sh
pnpm run peer https://YOUR-WORKER.workers.dev ENVIRONMENT_ID /absolute/path/to/scratch
```

The bridge populates a private T3 scratch folder before sending the prompt.
It requests a structured answer and replacement files via T3’s
`t3_submit_output`. A null replacement deletes a file. Direct edits on the
machine stay there.

Use trusted machines. Scratch copies remain there with the child thread.
The snapshot includes up to 1,024 UTF-8 files and 512 KiB of JSON, excluding
`.git`, `.env*`, `node_modules` and `target`. Keep other secrets out of the
project. Symlinks, ambiguous names and binary files block a snapshot.

Open children from the parent timeline. T3 can read a linked child while the
bridge and its machine are online. A disconnected machine can keep working.
Check its thread before retrying a lost delegation. Approvals happen on the
target. A read-only peer cannot receive tasks.

### Optional native tests

A trusted machine needs Docker, Node, tar and a mode-600 file containing just
the `T3_MACHINE` value at `~/.config/t3-cloudflare/machine`. Keep the following
process running on each machine you want in the pool. Each accepts one test at a time.

```sh
docker pull rust:1-slim
docker pull node:24-slim
node cloud-test/prepare-env.mjs /path/to/trusted/python/project
docker build --target python -t t3-python:3.13-v4 cloud-test
pnpm run machine https://YOUR-WORKER.workers.dev my-mac
```

The adapter connects a tools-only Nanocode Hand to its own HandRelay. Standalone `cargo test`,
`node --test`, `python -m pytest` and `t3 run NAME` at `/workspace` trigger a fresh offline container.
Define Python tasks in the project's `pyproject.toml`. Each task supplies an argument
list to Python inside the container. For example, run `t3 run standing` with this table.

```toml
[tool.t3.python]
standing = ["-m", "pytest", "-q", "tests/test_v2_views.py", "tests/test_v2_rebuild.py"]
```

Run `t3 prepare` as a standalone command once for each `uv.lock`. An offline
job selects wheels for Linux arm64 and amd64. The Worker downloads them from
`files.pythonhosted.org`, checks each hash from the lock and stores them in R2. Later Python
jobs with the same lock use them in any project or thread and on any
supported target. Each job installs into its own temporary environment. This
needs no image rebuild. All groups and extras are included. The project itself
isn't installed. Every package needs a public PyPI wheel for Python 3.13.11.
Source builds, Git packages and private indexes fail by name. Each architecture
allows 400 wheels and 256 MiB.

Staging is optional. `prepare-env.mjs` builds an environment into the image
for a trusted project with larger or source-only dependencies, or to skip the
install in each job. Each SHA-256 of `uv.lock` selects
an environment under `/opt/python/envs`. The image build uses Python 3.13.11 and
`uv sync --frozen --all-groups --all-extras --no-install-local`. The build can
execute dependency installers. Keep secrets out of manifests. The ignored staging
directory is local. Repeat staging on other builders. Use `pnpm run deploy:build`
for the Cloudflare image. A built environment takes priority over stored wheels. Without
either, jobs use the smaller default profile in
[requirements.txt](cloud-test/requirements.txt) if versions agree. Other imports
may fail. Jobs cannot install over the network.

Use `execution_targets` to discover the pool. Use `run_project` to choose one
machine, `cloudflare`, or `auto`, plus 30–900 seconds (project default 300).
A named target never falls back. Automatic routing tries a Hand first. A lost
response can repeat an offline job on Cloudflare. Test failures are final.
Four Cloudflare slots run disposable standard-1 containers. Linking a T3 agent
does not grant permission to use its Docker daemon.

Each job references an immutable R2 revision plus up to 32 MiB of private edits.
The Worker streams hashed packs through a one-use ticket to a Hand, or directly
to the container. The Hand reuses unchanged packs from the last checkout. Temporary edits are deleted
after the job. For crash cleanup, add an R2 lifecycle rule with
`pnpm exec wrangler r2 bucket lifecycle add t3-nanocode-revisions expire-native-overlays native/ --expire-days 1`.
Only output and exit status return. Checkouts allow 128 MiB and 50,000 files,
excluding Git, symlinks, `.env*`, `target` and `node_modules`. Cargo needs
vendored dependencies. No host mounts are shared. Trust each Hand with the files.

To populate a new empty cloud project from a trusted local checkout, review
the paths first. The owner import accepts up to 16 MiB including metadata.
It imports working files without Git history. For example, from the checkout:

```sh
git ls-files -z | node /path/to/infra/cloudflare/seed.mjs HTTPS_ORIGIN PROJECT_UUID
```

### Keep a Mac adapter running

To start an adapter at login and restart it after a crash, enroll it with
launchd. Each role is optional and separate. First set up its credential as
above and stop any copy you started by hand.

```sh
node launch-agent.mjs install machine https://YOUR-WORKER.workers.dev my-mac
node launch-agent.mjs install peer https://YOUR-WORKER.workers.dev ENVIRONMENT_ID /absolute/path/to/scratch
```

The arguments match `pnpm run machine` and `pnpm run peer`. Run install again
to change them, or after you move the checkout or change Node or Docker. The
adapter runs from this checkout, so keep it in place. Logs go to
`~/Library/Logs/t3-cloudflare`. The agent definition holds no credentials.

```sh
launchctl print gui/$(id -u)/com.t3-cloudflare.machine
launchctl kickstart -k gui/$(id -u)/com.t3-cloudflare.machine
node launch-agent.mjs uninstall machine
```

These show, restart and remove one role. Use `peer` for the bridge. Restarting
drops a running job. Uninstall keeps credentials, links and logs. The agents run
only while you are signed in. Docker and the linked T3 server must start on their own.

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
   `thread.create`. Follow up with plain text `message.dispatch` in
   `start_immediately` mode. Select a supported `codex` model, `full-access` and
   `default`. Full access applies to the virtual workspace.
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
terminals, worktrees, remote Git and cancellation. Desktop connections with live RPC subscriptions keep the environment active.
Peer bridges and the Hand relay support WebSocket hibernation. The Codex relay
shuts down after two idle minutes. An interrupted tool with external effects may run more than once.
