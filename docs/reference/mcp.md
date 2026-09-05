# MCP reference

Every tool the MCP face advertises, and every argument it accepts.

**This page is generated.** It is rendered from the same tool router the server
answers `tools/list` from, so the names, the argument names, the types and the
required/optional split are the ones a client will be validated against rather
than a description of them. A tool or an argument without a doc comment fails
the generator.

## Reaching it

`spacedeck mcp --stdio` for an agent on this machine, or `/mcp` on a running
`spacedeck serve` for one somewhere else. Same tools either way.

## The rails, which are not arguments

Two things shape every call and appear in no table here.

**Plan then confirm.** A mutating tool called without `plan_token` returns the
expanded plan and a one-shot token instead of acting; call it again with the
token to execute. The token is minted for one verb *and one plan* — re-using it
for a different host set or a different command is refused, not silently obeyed.
`limits.autoconfirm_max_hosts` skips the round trip for calls below that host
count, scoped by host count alone.

**The inventory is the allowlist.** A host that is not in `config.toml` is
refused, and there is no override — `--unsafe-any-host` exists on the CLI and
deliberately has no counterpart here.

**What the trail records about you.** Every action a client takes through this
face is an audit record, and since 2026-09-05 the record carries what the
client declared at `initialize`: its name and version, the protocol version the
two sides settled on, and the extension identifiers it listed under
`capabilities.extensions`, sorted — under a `client` key, absent on records
from the other faces. That is how "does the user's client support
`io.modelcontextprotocol/tasks`" is answered from `spacedeck history --json`
rather than from a vendor's announcement, and it is the measurement the
long-running-task shapes wait on. A client that
declares no extension has no `extensions` key. Reading the schema resource is
not an action and leaves no record.

**Resources, and what a subscription buys.** The fleet, the active jobs and a
job's log are resources as well as tools: `resources/read` of
`spacedeck://fleet/status`, `spacedeck://jobs` or `spacedeck://jobs/<id>/log`
answers what `fleet_status`, `job_status` and `job_logs` answer with their
defaults, from the same code. Subscribing turns two polls into notifications — a
job reaching a terminal state, a host changing reachability, a watched log
growing — through `subscriptions/listen` under 2026-07-28 and
`resources/subscribe` before it. The watching is done by this connection on a
five-second cadence, one active-index read per host and one sweep, and ends
with the connection: over stdio that is the conversation.

One tool named in the MCP spec's design table is deliberately absent: `watch`, which would
attach supervision to a gang. Supervision is a property of a live client, and
over MCP that client is the conversation — it ends when you do. A gang
launched from here is `unsupervised`, `job_status` says so when asked with a
`gang_id`, and `on_worker_exit` is not enforced for it. `spacedeck watch <id>`
from a shell inside a session is what attaches it.

<!-- Begin auto-generated mcp -->

## The tools

| Tool | Reads or writes | What it does |
|------|-----------------|--------------|
| [`config_check`](#config_check) | read-only | Whether each host can carry detached jobs, and what it is missing. |
| [`fleet_status`](#fleet_status) | read-only | Per-host reachability, load, memory, disk and GPU snapshot. |
| [`free_slots`](#free_slots) | read-only | Placement candidates: hosts and how many capacity slots each has free. |
| [`history`](#history) | read-only | What was run against this fleet, newest first. |
| [`job_cancel`](#job_cancel) | mutating — plan then confirm | Stop a job, killing its whole process group. |
| [`job_logs`](#job_logs) | read-only | A slice of one job's log, with the offset to ask for next. |
| [`job_status`](#job_status) | read-only | Lifecycle state, placement, timing and `result_line` for jobs. |
| [`list_sessions`](#list_sessions) | read-only | Terminal sessions per host: who is working where, and on what. |
| [`peek_session`](#peek_session) | read-only | The text a session is currently showing, without attaching to it. |
| [`plans_list`](#plans_list) | read-only | The plan tokens this fleet has minted and not yet consumed. |
| [`plans_revoke`](#plans_revoke) | mutating — plan then confirm | Withdraw a plan token before it is used or expires. |
| [`resume`](#resume) | mutating — plan then confirm | Re-adopt a half-drained manifest and place what is left. |
| [`run`](#run) | mutating — plan then confirm | Run one command across a host set and fold identical answers together. |
| [`submit`](#submit) | mutating — plan then confirm | Queue a manifest's jobs onto the fleet. |
| [`sync`](#sync) | mutating — plan then confirm | Execute a named sync profile. |
| [`sync_plan`](#sync_plan) | read-only | What a sync profile would transfer, without transferring it. |

### `config_check`

Whether each host can carry detached jobs, and what it is missing.
The `config check` verb, which had no tool at all — so an agent could
place work on a host and only then discover that it has no `setsid`, or
push to one that has no `rsync`. Read-only, and it answers before a
transfer rather than during one.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |

### `fleet_status`

Per-host reachability, load, memory, disk and GPU snapshot.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`. Defaults to every inventory host that is not tagged `no-exec`. |

### `free_slots`

Placement candidates: hosts and how many capacity slots each has free.
Named for capacity rather than GPUs, so it answers a fleet with none.
Occupancy is read from the hosts, not remembered here, so a
second operator's jobs are visible.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `min_free_mem_mb` | `integer` | no | Mebibytes of memory a candidate must have available.  A slot says how many jobs a host will take, not how much memory each one needs. A host with a free slot and 400 MiB left will accept a job and then have it OOM-killed, which spacedeck reports faithfully as a job that died — true, and not the answer that helps. |
| `require` | `array of string` | no | Tags every candidate must carry, as bare names. |

### `history`

What was run against this fleet, newest first.
Reads the audit log rather than a second store: every mutating action is
already one line there, and the design guarantees no secret is, because values
that must not be readable travel as channel data and never enter argv.
The question it answers is "what did I run on that host yesterday",
which an agent otherwise has no way to ask at all.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `action` | `string` | no | Only this verb. |
| `all_actors` | `boolean` | no | Every actor, not only the one running this server. Off by default, as the CLI verb's `--all-actors` is. |
| `host` | `string` | no | Only records naming this host among the ones an action reached. |
| `limit` | `integer` | no | How many records to return. Defaults to 20, capped at 200. |
| `plans` | `boolean` | no | Include actions that were only planned. Off by default. |

### `job_cancel`

Stop a job, killing its whole process group.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `gang_id` | `string` | no | Every rank of one gang. Ranks are co-scheduled, so they stop together. |
| `grace_secs` | `integer` | no | Seconds between `SIGTERM` and `SIGKILL`. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job to stop. Give exactly one of this, `manifest_id` or `gang_id`. |
| `manifest_id` | `string` | no | Every job of one manifest. A sweep is stopped as a unit. |
| `plan_token` | `string` | no | A token from a previous call's plan. |

### `job_logs`

A slice of one job's log, with the offset to ask for next.
The offset is the whole point: an agent following a two-hour run pays
for new bytes only. A slice that would end inside a multi-byte character
holds the partial sequence back rather than returning a broken one.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | yes | The job. |
| `max_bytes` | `integer` | no | Most bytes to return. |
| `offset` | `integer` | no | Byte offset to read from. Pass back `next_offset` to pay only for new output. |
| `stderr` | `boolean` | no | Read the error stream instead of the output stream. |

### `job_status`

Lifecycle state, placement, timing and `result_line` for jobs.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `gang_id` | `string` | no | Every rank of one gang, with its supervision state. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job. Omit to list what is active. |
| `manifest_id` | `string` | no | Every job from one manifest. |

### `list_sessions`

Terminal sessions per host: who is working where, and on what.
Sessions are a person's interactive presence, not spacedeck jobs. This
is how an agent answers "is somebody already on that machine" before
asking for its GPUs.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `include_exited` | `boolean` | no | Include sessions that have already exited. Defaults to false.  zellij keeps an exited session listed so it can be resurrected, and they accumulate: on the reference fleet 151 of 154 were dead. An agent asking "is somebody working here" is answered wrongly by those, and pays for them in context. |

### `peek_session`

The text a session is currently showing, without attaching to it.
Read-only in both backends, which is what makes it safe to hand an
agent with no plan-then-confirm rail: it cannot move the focus of
whoever is sitting at that machine, and it cannot send it a key.
What comes back is the session's *focused pane*, not its whole layout —
neither multiplexer offers a version-independent way to ask for one
pane, and getting there by sending focus commands would stop this being
read-only.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `backend` | `string` | no | Which multiplexer, when one name exists in both. Usually unnecessary. |
| `host` | `string` | yes | The host the session is on. |
| `lines` | `integer` | no | How many lines of the pane to return. Defaults to 200. |
| `session` | `string` | yes | The session name, as `list_sessions` reported it. |

### `plans_list`

The plan tokens this fleet has minted and not yet consumed.
An agent that issued a plan and changed its mind had no way to see it,
let alone withdraw it — so the token sat until it expired, still able to
authorise the call.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|

### `plans_revoke`

Withdraw a plan token before it is used or expires.
Not destructive in the sense the annotation means: revoking a token
removes an *authorisation*, so the failure mode is that something does
not happen. That is the safe direction, and it is why this needs no gate
of its own.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `plan_token` | `string` | yes | The token to revoke. |

### `resume`

Re-adopt a half-drained manifest and place what is left.
The whole point, reachable from an agent: the manifest's text and
every job it produced live on the targets, so this works from a process
that has never seen the file. An agent whose session ended mid-drain had
no way back before this — the jobs kept running, and nothing would ever
place the rest of the queue.
It places what fits and returns, rather than draining to completion. A
tool call that blocked for the length of a sweep is not a tool an agent
can use; poll `job_status`, and call this again for the rest.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search and place on. Defaults to `@all`. |
| `manifest_id` | `string` | yes | The manifest's name, as its `[manifest] name` gives it. |
| `plan` | `boolean` | no | Report what is left and place nothing. |
| `plan_token` | `string` | no | A token from a previous `resume` answer, to confirm it. |

### `run`

Run one command across a host set and fold identical answers together.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `command` | `array of string` | no | The command, as an argv array. Element zero is the program. Omit it when `script` carries the payload. |
| `hosts` | `string` | yes | Host-set expression. |
| `max_concurrent` | `integer` | no | Hosts to operate on at once. May lower the configured cap, never raise. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `script` | `string` | no | A shell script to run instead of a command: the body itself, not a path. It runs under `sh` with `set -e`, so the first failing line ends it and is the host's exit status. At most 65536 bytes. One of `command` and `script`, never both. |
| `timeout_secs` | `integer` | no | Seconds before a host is given up on. Zero means no limit. |

### `submit`

Queue a manifest's jobs onto the fleet.
`idempotency_token` is required rather than optional: an agent that
retries after a timeout is the ordinary case, and without a token the
retry launches a second copy of work that is already running.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `drain` | `boolean` | no | Run the queue to completion rather than placing what fits and returning. |
| `hosts` | `string` | no | Host-set expression, overriding the manifest's own. |
| `idempotency_token` | `string` | yes | Required. Submitting twice with the same token submits once. |
| `manifest` | `string` | yes | The manifest, as inline TOML. |
| `plan_token` | `string` | no | A token from a previous call's plan. |

### `sync`

Execute a named sync profile.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `profile` | `string` | yes | Profile name, as declared under `[sync.<name>]`. |

### `sync_plan`

What a sync profile would transfer, without transferring it.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `profile` | `string` | yes | Profile name, as declared under `[sync.<name>]`. |

## The resources

Read with `resources/read`; listed by `resources/list` from the same table.

| URI | Type | What it holds |
|-----|------|---------------|
| `spacedeck://schema` | `application/json` | Every verb of the `spacedeck` binary with its arguments, flags and defaults; which of the two machine-readable shapes each prints and the JSON Schema of those shapes; the exit codes; one example per verb. The same document `spacedeck schema` prints and `GET /api/v1/schema` serves. |
| `spacedeck://fleet/status` | `application/json` | Per-host reachability, load, memory, disk and GPU snapshot of every host not tagged `no-exec` — what `fleet_status` answers. Subscribed, it updates when a host's reachability changes. |
| `spacedeck://jobs` | `application/json` | Every job in the active index of every host, with its status — what `job_status` answers with no arguments. Subscribed, it updates when a job reaches a terminal state. |

Templates, read by filling the placeholder:

| URI template | Type | What it holds |
|--------------|------|---------------|
| `spacedeck://jobs/{id}/log` | `text/plain` | The job's standard output from the beginning, up to a mebibyte — the same bytes `logs <id>` prints. Subscribed, it updates when the log grows and when the job ends. |

Subscribe to `spacedeck://jobs`, `spacedeck://fleet/status` or a job's log — `subscriptions/listen` under 2026-07-28, `resources/subscribe` before it — and `notifications/resources/updated` arrives when a job reaches a terminal state, a host changes reachability, or the log grows. The watching is done by this connection, on a fixed cadence, and ends with it.

<!-- End auto-generated mcp -->
