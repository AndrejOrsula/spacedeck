# MCP reference

Every tool the MCP face advertises, and every argument it accepts.

**This page is generated.** It is rendered from the same tool router the server
answers `tools/list` from, so the names, the argument names, the types and the
required/optional split are the ones a client will be validated against rather
than a description of them. A tool or an argument without a doc comment fails
the generator.

## Reaching it

`spacedeck mcp --stdio` for an agent on this machine, or `/mcp` on a running
`spacedeck serve` for one somewhere else. Stdio and full-grant HTTP expose
the same tools; a read-only HTTP grant exposes only tools marked read-only.

## Shared controls

The tool schemas describe individual inputs. These controls apply across the face.

**Plan then confirm.** Workload mutation tools expose their approval fields in
the schemas below. An explicit plan request previews without executing, even
below `limits.autoconfirm_max_hosts`. When confirmation is required, the answer
contains a one-shot token; repeat the same effective request with `plan_token`
to execute. The token binds the action, options and target identities, so a
changed command or wider host set is refused. Watch heartbeats and stopping an
existing watch use its operation identity and control credential rather than
minting another workload approval.

**The inventory is the allowlist.** A host that is not in `config.toml` is
refused, and there is no override — `--unsafe-any-host` exists on the CLI and
deliberately has no counterpart here.

**What the trail records about you.** Audit records from this face carry what the
client declared at `initialize`: its name and version, the protocol version the
two sides settled on, and the extension identifiers it listed under
`capabilities.extensions`, sorted — under a `client` key, absent on records
from the other faces. That is how "does the user's client support
`io.modelcontextprotocol/tasks`" is answered from `spacedeck history --json`
rather than from a vendor's announcement. These declarations record client
capabilities; they do not enable task or elicitation support in spacedeck.
A client that declares no extension has no `extensions` key.

The record also carries what the client declared it can be *asked* to do, as a
sorted `capabilities` list beside `extensions`: `elicitation`,
`elicitation.form`, `elicitation.url`, `roots` and `sampling`, dotted where the
capability has a shape beneath it, and absent when the client declared none. A
capability is negotiated at `initialize` rather than listed as an extension,
but a reader of the trail asks the same question of both, and
`elicitation.form` is the one that decides whether the plan gate can become a
dialog rather than a second call. Over streamable HTTP the peer is rebuilt from
each request's `_meta`, which carries the protocol version and the capabilities
but not the client's identity, so a record from `/mcp` names the SDK rather
than the client. Reading the schema resource is not an action and leaves no
record.

**Resources, and what a subscription buys.** The fleet, the active jobs and a
job's log are resources as well as tools: `resources/read` of
`spacedeck://fleet/status`, `spacedeck://jobs` or `spacedeck://jobs/<id>/log`
answers what `fleet_status`, `job_status` and `job_logs` answer with their
defaults, from the same code. Subscribing provides notifications of a
job reaching a terminal state, a host changing reachability, a watched log
growing — through `subscriptions/listen` under 2026-07-28 and
`resources/subscribe` before it. Subscriptions belong to the connection and end
when it closes; the bounded polling implementation and its current verification
are recorded in the architecture document and PLAN.

`watch_start` attaches a bounded sync watch or gang supervisor. Keep its lease
alive with `watch_heartbeat`, read progress with `watch_status`, and detach with
`watch_stop`. Gang policy applies while that supervisor remains attached.
Stopping or expiring its lease detaches supervision without cancelling the gang
merely because the watching client disappeared.

<!-- Begin auto-generated mcp -->

## Refusals

Every refusal carries a `code` from `errors.md`. An argument that does not deserialize — a missing field, a misspelled one, a value of the wrong type — is a tool result with `isError: true`, the channel the MCP specification gives input validation so a model can correct its call; its text begins `invalid_arguments: ` and names the problem, and it carries no `structuredContent`, which would have to match the tool's `outputSchema`. Every other refusal is a JSON-RPC error whose `data.code` names it (`not_found`, `unknown_host`, `plan_refused`, `unreachable` with `host` and `retryable`, ...). A `job_status` or `list_sessions` listing that reached no host is an `isError` result carrying its own listing with `ok: false` and `code: "unreachable"`; a partial answer is `ok: false` without a `code` and is not an error.

## Large answers

A tool answer carries its JSON twice, as `structuredContent` and as a text block. A result that would pass 15 MiB keeps `structuredContent` whole and replaces the text with the notice `{"notice":"text_omitted","read":"structuredContent","result_bytes":N,"limit_bytes":15728640}`, so a `run` whose output reached the 8 MiB bound fits the 16 MiB one message may have in the official SDK clients. An answer whose structured content alone passes that limit does not fit: narrow the hosts, or submit a job and read its log by offset.

## Browser origins over HTTP

The served mount (`/mcp`) checks the `Origin` header before the token. A client that sends none, as the SDK clients do, is admitted. A browser page is admitted when its origin is the address the request was sent to (`Origin: https://deck.example` with `Host: deck.example`), or when the operator declared it with `serve --mcp-origin <ORIGIN>`, which a page needs behind a proxy that rewrites `Host`. Any other origin, `null` included, gets 403 with code `refused` and a message naming the origin. The bearer token is required in every case.

## The tools

| Tool | Reads or writes | What it does |
|------|-----------------|--------------|
| [`config_check`](#config_check) | read-only | Whether each host can carry detached jobs, and what it is missing. |
| [`copy`](#copy) | mutating | Send local files to a host set, without a profile. |
| [`doctor`](#doctor) | read-only | Why this machine cannot do what it is being asked to do. |
| [`fetch`](#fetch) | mutating | Bring a path back from each host, without a profile. |
| [`fleet_status`](#fleet_status) | read-only | Per-host reachability, load, memory, disk, GPU and measured job-support snapshot. |
| [`free_slots`](#free_slots) | read-only | Placement candidates: hosts and how many effective capacity slots each has free. |
| [`gpus_idle`](#gpus_idle) | read-only | The GPUs the telemetry ring saw idle for a whole window. |
| [`history`](#history) | read-only | What was run against this fleet, newest first. |
| [`job_cancel`](#job_cancel) | mutating | Stop a job, killing its whole process group. |
| [`job_logs`](#job_logs) | read-only | A slice of one job's log, with the offset to ask for next. |
| [`job_status`](#job_status) | read-only | Lifecycle state, placement, timing and `result_line` for jobs. |
| [`ledger`](#ledger) | read-only | Who ran what, where, and for how long, over the last few days. |
| [`list_sessions`](#list_sessions) | read-only | Terminal sessions per host: who is working where, and on what. |
| [`peek_session`](#peek_session) | read-only | The text a session is currently showing, without attaching to it. |
| [`ping`](#ping) | read-only | A fresh round trip to every host of a set, and whether to try again. |
| [`plans_list`](#plans_list) | read-only | The plan tokens this fleet has minted and not yet consumed. |
| [`plans_revoke`](#plans_revoke) | mutating | Withdraw a plan token before it is used or expires. |
| [`replay`](#replay) | mutating | Run an earlier record again, exactly as it ran. |
| [`resume`](#resume) | mutating | Re-adopt a coordinated run and place what is left. |
| [`run`](#run) | mutating | Run one command across a host set and fold identical answers together. |
| [`submit`](#submit) | mutating | Queue a manifest's jobs onto the fleet. |
| [`sync`](#sync) | mutating | Execute a named sync profile. |
| [`sync_plan`](#sync_plan) | read-only | What a sync profile would transfer, without transferring it. |
| [`wake`](#wake) | mutating | Wake hosts that are off, by wake-on-LAN. |
| [`watch_heartbeat`](#watch_heartbeat) | mutating | Renew an attached watch lease. |
| [`watch_start`](#watch_start) | mutating | Start an owned, bounded sync or gang watch. |
| [`watch_status`](#watch_status) | read-only | Read an owned watch's lifecycle and bounded event history. |
| [`watch_stop`](#watch_stop) | mutating | Stop an owned watch, detaching gang supervision when applicable. |
| [`workflow_control`](#workflow_control) | mutating | Acquire, renew, fence or release one target-owned workflow lease. |
| [`workflow_copy`](#workflow_copy) | mutating | Push one prepared source through a configured, non-deleting workflow sync profile and a guarded rsync server. |
| [`workflow_query`](#workflow_query) | read-only | Query one exact host's target-owned workflow capability and lease. |
| [`workflow_submit`](#workflow_submit) | mutating | Launch one zero-slot detached job under a target-owned workflow guard. |

### `config_check`

Whether each host can carry detached jobs, and what it is missing.
The `config check` verb, which had no tool at all — so an agent could
place work on a host and only then discover that it has no `setsid`, or
push to one that has no `rsync`. Read-only, and it answers before a
transfer rather than during one.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One report per host. |
| `schema` | `string` | The contract version. |

### `copy`

Send local files to a host set, without a profile.
The one-off half of `sync`: a model file to every Queue, where writing
a `[sync.<name>]` block first would be ceremony. It builds the same
profile type in memory and hands it to the same transfer, so the bytes
move exactly as a written profile's would.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `destination` | `string` | yes | The destination directory on each host. |
| `exclude` | `array of string` | no | Patterns to skip, as `rsync` spells them. |
| `hosts` | `string` | yes | Host-set expression: where the files go. |
| `mkpath` | `boolean` | no | Create missing remote destination parents before a push.  The mode is opt-in and is part of the approval binding. Omitted wire values remain the historical `false` default. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without transferring files. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `sources` | `array of string` | yes | Local paths to send. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `ok` | `boolean` | Whether every host's transfer succeeded, apart from a source missing on some hosts but not all. |
| `schema` | `string` | The contract version. |
| `transfers` | `array of object` | One row per host. |

### `doctor`

Why this machine cannot do what it is being asked to do.
The same report `spacedeck doctor` prints, from the same checks: the
state directory and whether `$HOME` is shared, the SSH agent, the
audit trail, the counter, the ring, the ledger, the plan store, and —
unless `probe` is false — every host as the first-contact probe
measures it. An agent that is refused by a host should be able to ask
why without a human reading a terminal.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `probe` | `boolean` | no | Probe every host as well, which costs one connection each. Defaults to true; false reports this machine only. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `checks` | `array of object` | Every check, in the order they ran. |
| `ok` | `boolean` | Whether every check passed. |
| `schema` | `string` | The contract version. |
| `summary` | `object` | The verdicts, counted. |
| `worst` | `string` | The worst verdict any check reached. |

### `fetch`

Bring a path back from each host, without a profile.
`{host}` in `into` is what keeps the hosts apart, and a set of more
than one host without it is refused: the shape this is used for is
`~/runs` from every machine, where the file names are the same on all
of them and the last one would win.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `exclude` | `array of string` | no | Patterns to skip, as `rsync` spells them. |
| `hosts` | `string` | yes | Host-set expression: where the files come from. |
| `into` | `string` | yes | Local destination. Put `{host}` in it to keep the hosts apart; a set of more than one host is refused without it. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without transferring files. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `remote` | `string` | yes | The path on each host. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `ok` | `boolean` | Whether every host's transfer succeeded, apart from a source missing on some hosts but not all. |
| `schema` | `string` | The contract version. |
| `transfers` | `array of object` | One row per host. |

### `fleet_status`

Per-host reachability, load, memory, disk, GPU and measured job-support
snapshot. Each GPU may carry an optional `memory` marker with
`supported`, `unsupported` or `unknown`; its numeric memory fields stay
unchanged. A successful capability probe reports `supported`,
`degraded` or `unsupported`; a failed or timed-out probe keeps the
telemetry row and reports the uncertainty in `job_support_error`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`. Defaults to every inventory host that is not tagged `no-exec`. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One sample per host, in inventory order. Each GPU may carry an optional `memory` marker (`supported`, `unsupported` or `unknown`) beside its unchanged numeric memory fields; `unknown` preserves an unreadable or malformed sample without turning it into zero. A sample may also carry the fresh GPU-recovery capacity policy, including its effective slots and any warning. |
| `schema` | `string` | The contract version. |
| `trends` | `object` | The last few activity points per host, as the cockpit draws them. |

### `free_slots`

Placement candidates: hosts and how many effective capacity slots each
has free. Reachable rows preserve the fresh GPU-recovery policy and any
warning beside that count.
Named for capacity rather than GPUs, so it answers a fleet with none.
Occupancy is read from the hosts, not remembered here, so a
second operator's jobs are visible. Recovery uncertainty remains a
reachable `Free` row with its policy diagnostic; it is not rewritten as
`Unreachable`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `min_free_mem_mb` | `integer` | no | Mebibytes of memory a candidate must have available.  A slot says how many jobs a host will take, not how much memory each one needs. A host with a free slot and 400 MiB left will accept a job and then have it OOM-killed, which spacedeck reports faithfully as a job that died — true, and not the answer that helps. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |
| `require` | `array of string` | no | Tags every candidate must carry, as bare names. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `candidates` | `array of object` | Every host that passed the filters, whether or not it answered. |
| `schema` | `string` | The contract version. |

### `gpus_idle`

The GPUs the telemetry ring saw idle for a whole window.
What `gpus --idle` answers, from the same ring and the same rule: a
card counts as idle only when every sample in the window is at or under
the threshold, so one busy minute disqualifies it. A host the sweep
could not reach contributes no samples and therefore no verdict — the
`samples` count is what says whether a row rests on anything.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |
| `threshold` | `integer` | no | The utilisation, in percent, a card must have stayed at or under for every sample in the window. Defaults to 5. |
| `window` | `string` | no | How far back to look, as a duration such as `30m`, `2h` or `1d`. Defaults to `1h`. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `idle_threshold_pct` | `integer` | The utilisation at or under which a card counts as idle. |
| `results` | `array of object` | One row per host asked about. |
| `schema` | `string` | The contract version. |
| `skipped_lines` | `integer` | Ring lines nothing could parse, which every verdict above rests on fewer samples for. |
| `window_s` | `integer` | The window judged, in seconds. |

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

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `records` | `array of object` | The records, newest first. |
| `schema` | `string` | The contract version. |
| `skipped_lines` | `integer` | Audit lines nothing could parse. A damaged trail is not an empty one, and the reader is told how much of it the records above do not cover. |

| Field | Type | What it holds |
|-------|------|---------------|
| `note` | `string` | Why it is empty, which is not the same as "nothing has been run". |
| `records` | `array of object` | Always empty. |
| `schema` | `string` | The contract version. |

### `job_cancel`

Stop a job, killing its whole process group.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `gang_id` | `string` | no | Every rank of one gang. Ranks are co-scheduled, so they stop together. |
| `grace_secs` | `integer` | no | Seconds between `SIGTERM` and `SIGKILL`. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job to stop. Give exactly one of this, `manifest_id` or `gang_id`. |
| `manifest_id` | `string` | no | Every job of one manifest. A sweep is stopped as a unit. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without signalling jobs. |
| `plan_token` | `string` | no | A token from a previous call's plan. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `cancelled` | `array of object` | One row per job, including the ones whose cancel failed. |
| `ok` | `boolean` | Whether every named job definitely stopped and every host was polled. A cancel that matched nothing is refused rather than reported as a success over an empty set, so false means partial: a row with `stopped: false` (counted in `summary.not_stopped`) or an `unreachable` host. The same verdict as the command line's exit code. |
| `schema` | `string` | The contract version. |
| `summary` | `object` | The counts. |
| `unreachable` | `array of object` | Hosts that could not be polled, sorted by name. Absent when every host answered. |

### `job_logs`

A slice of one job's log, with the offset to ask for next.
The offset is the whole point: an agent following a two-hour run pays
for new bytes only. A slice that would end inside a multi-byte character
holds the partial sequence back rather than returning a broken one.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | yes | The job. |
| `max_bytes` | `integer` | no | Most log bytes to read. Defaults to 65536; larger requests are capped at 262144. Pass back `next_offset` for subsequent slices. |
| `offset` | `integer` | no | Byte offset to read from. Pass back `next_offset` to pay only for new output. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |
| `stderr` | `boolean` | no | Read the error stream instead of the output stream. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `generation` | `integer` | Which generation of the file this is, so a truncation is visible. |
| `host` | `string` | The host holding it. |
| `job_id` | `string` | The job. |
| `next_offset` | `integer` | The offset to ask for next, which is the point of the tool. |
| `schema` | `string` | The contract version. |
| `size` | `integer` | How large the log is now. |
| `text` | `string` | The slice itself. |

### `job_status`

Lifecycle state, placement, timing and `result_line` for jobs.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `gang_id` | `string` | no | Every rank of one gang, with its supervision state. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job. Omit to list what is active. |
| `manifest_id` | `string` | no | Every job from one manifest. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `gang_id` | `string` | The gang asked about. |
| `ranks` | `array of object` | Every rank found, by rank. A row may carry `liveness_error` when the target preserved its state but could not establish process liveness. |
| `schema` | `string` | The contract version. |
| `supervision` | `string` | Always `unsupervised` from this face: supervision is a property of a live client, and a conversation ends. |
| `unreachable` | `integer` | How many hosts could not be polled, so `ranks` may be missing some. Always present, as on the manifest and active answers: a gang of four with two ranks listed beside a nonzero count is "could not look", not a gang that lost two ranks. |
| `unreachable_hosts` | `array of string` | The hosts behind `unreachable`, sorted by name. Absent when every host was polled. |

| Field | Type | What it holds |
|-------|------|---------------|
| `jobs` | `array of object` | Every job of it that any host still knows about. A row may carry `liveness_error` when the target preserved its state but could not establish process liveness. |
| `manifest_id` | `string` | The manifest asked about. |
| `schema` | `string` | The contract version. |
| `unreachable` | `integer` | How many hosts could not be read completely, so `jobs` may be missing some. A count, as `GET /api/v1/jobs` carries: an empty `jobs` beside a nonzero count is "could not look", not "none". |
| `unreachable_hosts` | `array of string` | The hosts behind `unreachable`, sorted by name. Absent when every host was read. |
| `unreadable` | `integer` | How many retained records on hosts that answered could not be read: a job directory whose `meta.json` is missing, does not parse, or carries another schema, and whose poll line does not name another manifest. Each may be a job of this manifest, so `jobs` may be missing it even with `unreachable` at zero. Always present, as `unreachable` is. |
| `unreadable_records` | `array of object` | The records behind `unreadable`, sorted by host and job id, with the directory an operator would look at. Absent when every record was read. |

| Field | Type | What it holds |
|-------|------|---------------|
| `ended_at` | `string` | When it ended, as the supervisor wrote it. |
| `events` | `array of object` | The job's lifecycle journal, in file order. A diagnostic trail, never an authority: `status`, `result_line` and the exit code stay the truth, and an event never overrides them. Absent when the target wrote none. |
| `events_skipped` | `integer` | Journal lines nothing could read: not JSON, not an event, or written for another job. Absent when zero. |
| `host` | `string` | The host holding it. |
| `job_id` | `string` | The job asked about. |
| `liveness_error` | `string` | Why the target could not establish liveness for this job, when known. The diagnostic is observational. Terminal records and valid boot boundaries remain authoritative. |
| `meta` | `object` | What the target recorded about it at launch. |
| `result_line` | `string` | The last non-empty line of its stdout, by the ecosystem's convention. |
| `schema` | `string` | The contract version. |
| `started_at` | `string` | When it started, as the supervisor wrote it. |
| `status` | `string` | Its lifecycle state. |
| `stderr_tail` | `string` | At most 20 logical lines and 4 KiB from the job's stderr. Absent when unavailable; an empty string is a readable empty log. |
| `stderr_tail_truncated` | `boolean` | Whether source bytes or complete lines were omitted from the tail. |
| `telemetry_context` | `object` | Historical observations from this server's ring, not job resource attribution. |

| Field | Type | What it holds |
|-------|------|---------------|
| `active` | `array of object` | Every job every reachable host is running. A row may carry `liveness_error` when the target preserved its state but could not establish process liveness. |
| `code` | `string` | `unreachable` when the listing reached no host; absent otherwise. With it the tool result is `isError`, and the listing fields stay beside it. |
| `error` | `string` | Why the listing is not an answer, when `code` is set. |
| `ok` | `boolean` | False when the listing reached no host at all. |
| `prune_failed` | `array of string` | Hosts whose retention sweep failed, as `GET /api/v1/jobs` names them. |
| `schema` | `string` | The contract version. |
| `unreachable` | `integer` | How many hosts could not be polled. The same count `GET /api/v1/jobs` carries in its summary: without it, a fleet with its only busy host down answered an empty list that looked complete. |
| `unreachable_hosts` | `array of string` | The hosts behind `unreachable`, sorted by name. Absent when every host was polled. |

### `ledger`

Who ran what, where, and for how long, over the last few days.
The totals `spacedeck ledger` prints, from the same file: the ledger is
written by whichever client watched a job to its end, so it is
a record of observed work rather than of every job ever placed.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `by` | `string` | no | What to total by: `manifest`, `actor` or `host`. Defaults to `manifest`. |
| `days` | `integer` | no | How many days back to total. Defaults to 30. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `by` | `string` | What the rows are grouped by: `manifest`, `actor` or `host`. |
| `days` | `integer` | How many days back the totals cover. |
| `jobs` | `integer` | How many observed jobs the totals rest on. |
| `schema` | `string` | The contract version. |
| `skipped_lines` | `integer` | Ledger lines nothing could parse. |
| `totals` | `array of object` | The totals, largest first. |

### `list_sessions`

Terminal sessions per host: who is working where, and on what.
Sessions are a person's interactive presence, not spacedeck jobs. This
is how an agent answers "is somebody already on that machine" before
asking for its GPUs.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `include_exited` | `boolean` | no | Include sessions that have already exited. Defaults to false.  zellij keeps an exited session listed so it can be resurrected, and they accumulate: on the reference fleet 151 of 154 were dead. An agent asking "is somebody working here" is answered wrongly by those, and pays for them in context. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `code` | `string` | `unreachable` when the listing reached no host; absent otherwise. With it the tool result is `isError`, and the listing fields stay beside it. |
| `error` | `string` | Why the listing is not an answer, when `code` is set. |
| `ok` | `boolean` | False when the listing reached no host at all: an empty `sessions` then means "could not look", not "nobody is working". One host answering with nothing is an answer, and is `true`. |
| `schema` | `string` | The contract version. |
| `sessions` | `array of object` | Every session found, host by host. |
| `summary` | `object` | What was seen and what was not. |
| `unreachable` | `array of object` | Hosts that could not be asked, sorted by name. Absent when every host answered. |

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
| `backend` | `string` | no | Which multiplexer, `tmux` or `zellij`, when one name exists in both. Usually unnecessary. |
| `host` | `string` | yes | The host the session is on. |
| `lines` | `integer` | no | How many lines of the pane to return. Defaults to 200. |
| `session` | `string` | yes | The session name, as `list_sessions` reported it. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `backend` | `string` | Which multiplexer answered. |
| `host` | `string` | The host the session is on. |
| `schema` | `string` | The contract version. |
| `session` | `string` | The session's name. |
| `text` | `string` | What the focused pane is showing. |

### `ping`

A fresh round trip to every host of a set, and whether to try again.
Cheap: one literal `true` per host over the fleet's contact
concurrency, nothing cached, no telemetry, no job supervisor. The
answer an agent wants after a launch fails or a host goes quiet,
without paying for a full `fleet_status`. Each row carries `host`,
`ok`, `ran` and `elapsed_ms`; a row that did not answer carries
`kind`, `error` and `retryable`, which is the transport's own
classification — `true` means the host was never reached, or gave no
answer within the contact `connect_timeout`, and asking again could
plausibly succeed; `false` means a repeat would say the same thing (a
refused authentication, a probe that ran and failed). `ran` is whether
the literal probe executed at all: false for every transport failure,
true for a probe that ran and returned a failure, which is how the CLI
tells `unreachable` from `failed`. `elapsed_ms` on a row that did not
answer is how long it took to find out. `hosts` defaults to `@all`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`. Defaults to every inventory host that is not tagged `no-exec`. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One row per host, in the order the host set expanded to. |
| `schema` | `string` | The answer contract version. |

### `plans_list`

The plan tokens this fleet has minted and not yet consumed.
An agent that issued a plan and changed its mind had no way to see it,
let alone withdraw it — so the token sat until it expired, still able to
authorise the call.

Takes no arguments.

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `plans` | `array of object` | Every token minted and not yet used, revoked or expired. |
| `schema` | `string` | The contract version. |

### `plans_revoke`

Withdraw a plan token before it is used or expires.
Not destructive in the sense the annotation means: revoking a token
removes an *authorisation*, so the failure mode is that something does
not happen. That is the safe direction, and it is why this needs no gate
of its own.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `plan_token` | `string` | yes | The token to revoke. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `note` | `string` | Which of the two happened, in a sentence. |
| `ok` | `boolean` | Always true: the caller has the outcome it wanted either way. |
| `revoked` | `boolean` | Whether a token was actually removed. |
| `schema` | `string` | The contract version. |

### `replay`

Run an earlier record again, exactly as it ran.
The record is the plan: its host set, its command or script path, its
working directory and its environment. Only `run` and `submit` records
replay, and a `run` whose script arrived as a body over a face that
does not keep bodies is refused by name rather than replayed as
something else.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to run it on instead of the one the record names. |
| `idempotency_token` | `string` | no | Required when the record is a `submit`: submitting twice with the same token submits once, and the token is the caller's to choose. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without replaying the record. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `record_id` | `string` | yes | The record's id, or enough of its start to name one record. |
| `run_id` | `string` | no | Run ID returned by a pending replayed-submit plan. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

### `resume`

Re-adopt a coordinated run and place what is left. An explicit
`run_id` selects exactly that run; it is required only when the
manifest name matches more than one, since omission succeeds only for
one catalog match. Legacy state is readable but cannot authorize
placement. A partial gang restart remains refused because its original
admission and peer world must remain fixed.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression narrowing a matrix resume: the rest is placed only on hosts in both this set and each job's own `on`, never outside it. Unanswered excluded hosts are reported in `unread_excluded`, but that does not free uncertain permits or authorize replacements. Missing records for submitted permits can still refuse resume. |
| `manifest_id` | `string` | yes | The manifest's name, as its `[manifest] name` gives it. |
| `plan` | `boolean` | no | Report what is left and place nothing. |
| `plan_token` | `string` | no | A token from a previous `resume` answer, to confirm it. |
| `run_id` | `string` | no | The coordinated run to re-adopt: when given, it selects exactly that run. Required only when the manifest name matches more than one run; omit it only when the authority catalog contains exactly one. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

### `run`

Run one command across a host set and fold identical answers together.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `command` | `array of string` | no | The command, as an argv array. Element zero is the program. Omit it when `script` carries the payload. |
| `cwd` | `string` | no | Working directory on the target. A leading `~` is not expanded. |
| `env` | `object` | no | Explicit secret environment values delivered on stdin. The server does not look up these names in its own environment. |
| `hosts` | `string` | yes | Host-set expression. |
| `max_concurrent` | `integer` | no | Hosts to operate on at once. May lower the configured cap, never raise. |
| `min_disk_avail` | `string` | no | With `pick`, the free disk space a host needs where the command runs (`cwd`, else the home directory), as `200G` or `512M`. |
| `pick` | `boolean` | no | Run on one host chosen from the set instead of on all of them, as `spacedeck run --pick` does. A weekday reservation and `window` come first, then a pinned identity, then `min_disk_avail` and `unattended`, then a free slot; among the hosts left the one with the fewest free slots wins, `prefer` breaking a tie and then the host name. The answer names the choice and every excluded host in `placement`; with no host admitted nothing runs, and the refusal is `no_eligible_host` with the exclusions as `excluded`. A run holds no slot lease, so two picks at once can choose the same host. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without running anything. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `prefer` | `string` | no | With `pick`, which of equally free hosts to take: `most-disk`, `least-loaded`, `coolest` or `fewest-jobs`. |
| `script` | `string` | no | A shell script to run instead of a command: the body itself, not a path. It runs under `sh` with `set -e`, so the first failing line ends it and is the host's exit status. At most 65536 bytes. One of `command` and `script`, never both. |
| `timeout_secs` | `integer` | no | Seconds before a host is given up on. Zero means no limit. |
| `unattended` | `object` | no | With `pick`, exclude a host where another account's interactive session has been idle for less than `idle_hours`; `0` excludes a host with any such session. |
| `window` | `object` | no | With `pick`, a local-time window the pick must fall in, as a manifest writes it: `{"tz": "Europe/Paris", "open": "22:00", "close": "06:00"}`. Optional `"all_day": ["sat", "sun"]` also opens those entire local weekdays; the daily hours and whole days form a union. Outside it every host is excluded and none is contacted. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `folded` | `array of object` | The answers, folded. |
| `ok` | `boolean` | Whether every host ran it and none failed. |
| `placement` | `object` | With `pick`, the chosen host and every excluded one; absent without a pick. |
| `reserved` | `array of object` | The hosts a weekday reservation kept out of the set; absent when there were none. |
| `schema` | `string` | The contract version. |
| `summary` | `object` | The counts. |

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
| `plan` | `boolean` | no | Preview and mint a confirmation token without storing or launching the manifest. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `run_id` | `string` | no | Run ID returned by a pending submit plan, required when confirming it. A caller cannot choose the identity on an initial submit. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

### `sync`

Execute a named sync profile.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `on` | `string` | no | Optional host set narrowed from the profile's endpoint. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without running rsync. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `profile` | `string` | yes | Profile name, as declared under `[sync.<name>]`. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `hosts` | `array of string` | The resolved selected hosts used by this transfer. |
| `ok` | `boolean` | Whether every host's transfer succeeded, apart from a source missing on some hosts but not all. |
| `profile` | `string` | The profile. |
| `results` | `array of object` | One row per host. |
| `schema` | `string` | The contract version. |
| `summary` | `object` | The counts. |

### `sync_plan`

What a sync profile would transfer, without transferring it.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Optional host set narrowed from the profile's endpoint. |
| `on` | `string` | no | The same as `hosts`, as the command line spells it. Give one or the other. |
| `profile` | `string` | yes | Profile name, as declared under `[sync.<name>]`. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `hosts` | `array of string` | The resolved selected hosts, after an optional narrowing. |
| `mkpath` | `boolean` | Whether the profile opts into creating missing remote destination parents. Pull profiles retain their historical local-parent behavior. |
| `profile` | `string` | The profile. |
| `schema` | `string` | The contract version. |
| `transfers` | `array of object` | One planned transfer per host. |

### `wake`

Wake hosts that are off, by wake-on-LAN.
Every target needs a `mac` in the inventory, and a set containing one
without is refused whole rather than half done. The packet is UDP to
the broadcast address and is harmless where it cannot reach, so the
local send is attempted whenever the wake goes ahead; `via` names peers
to send it from as well, for a fleet this machine has no broadcast
route to. Each relay is checked first, within the connect timeout, and
the first unusable one refuses the wake with nothing sent.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | yes | Host-set expression naming what to wake. Every host in it needs a `mac` in the inventory. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without sending packets. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `via` | `string` | no | A host set to send the packet from as well, for targets this machine has no broadcast route to — a tailnet carries none. Each relay needs `python3`. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `ok` | `boolean` | Whether the packets went out. A packet sent is not a host awake. |
| `relayed` | `array of object` | What each relay peer answered, where `via` named any. |
| `schema` | `string` | The contract version. |
| `sent` | `array of object` | What this machine sent, and to whom. |
| `summary` | `object` | The relays' counts. |

### `watch_heartbeat`

Renew an attached watch lease.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `control_id` | `string` | yes | Caller-private identity. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `operation_id` | `string` | yes | Public operation identity. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `attached` | `boolean` | Whether this call still has an attached lease. |
| `error` | `string` | Terminal error, if one occurred. Never contains the control identity. |
| `events` | `array of object` | Events after the requested sequence, bounded by the ring. |
| `events_truncated` | `boolean` | Whether event history was dropped or visibly truncated. |
| `heartbeat_after_secs` | `integer` | Whole seconds until another heartbeat may renew, when applicable. |
| `kind` | `string` | Kind of operation. |
| `lease_remaining_secs` | `integer` | Whole seconds until the lease expires, when attached. |
| `ok` | `boolean` | Success marker. |
| `operation_id` | `string` | Public operation identity. |
| `schema` | `string` | Answer schema. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe operation summary. |

### `watch_start`

Start an owned, bounded sync or gang watch.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `control_id` | `string` | yes | Private caller identity. Reuse it when retrying the same start. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `gang_id` | `string` | no | Existing gang identity for a gang watch. |
| `grace_secs` | `integer` | no | Gang cancellation grace, captured before approval. |
| `hosts` | `string` | no | Optional host narrowing. |
| `interval_secs` | `integer` | no | Gang polling interval. Values below one second are normalised. |
| `kind` | `string` | yes | Operation kind. |
| `on_worker_exit` | `string` | no | Gang worker-exit policy, captured before approval. |
| `plan` | `boolean` | no | Explicit plan-only request. |
| `plan_token` | `string` | no | One-shot approval token. |
| `profile` | `string` | no | Configured push profile for a sync watch. |
| `run_id` | `string` | no | Optional coordinated run selector for a gang watch. Omitted resolves a unique coordinated run, or uses legacy v1-only discovery when none exist. |
| `snapshot` | `object` | no | Client supplied only on a confirmation round after the server's plan. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `control_id` | `string` | Private identity to retain for heartbeat/status/stop and retries. |
| `idempotent` | `boolean` | Whether this was an idempotent retry of an existing operation. |
| `kind` | `string` | Kind of operation. |
| `lease_secs` | `integer` | Seconds in the client lease. |
| `ok` | `boolean` | Success marker. |
| `operation_id` | `string` | Public operation identity. |
| `schema` | `string` | Answer schema. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe human-readable summary. |

### `watch_status`

Read an owned watch's lifecycle and bounded event history.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `after` | `integer` | no | Return events after this sequence number. |
| `control_id` | `string` | yes | Caller-private identity. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `operation_id` | `string` | yes | Public operation identity. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `attached` | `boolean` | Whether this call still has an attached lease. |
| `error` | `string` | Terminal error, if one occurred. Never contains the control identity. |
| `events` | `array of object` | Events after the requested sequence, bounded by the ring. |
| `events_truncated` | `boolean` | Whether event history was dropped or visibly truncated. |
| `heartbeat_after_secs` | `integer` | Whole seconds until another heartbeat may renew, when applicable. |
| `kind` | `string` | Kind of operation. |
| `lease_remaining_secs` | `integer` | Whole seconds until the lease expires, when attached. |
| `ok` | `boolean` | Success marker. |
| `operation_id` | `string` | Public operation identity. |
| `schema` | `string` | Answer schema. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe operation summary. |

### `watch_stop`

Stop an owned watch, detaching gang supervision when applicable.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `control_id` | `string` | yes | Caller-private identity. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `operation_id` | `string` | yes | Public operation identity. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `attached` | `boolean` | Whether this call still has an attached lease. |
| `error` | `string` | Terminal error, if one occurred. Never contains the control identity. |
| `events` | `array of object` | Events after the requested sequence, bounded by the ring. |
| `events_truncated` | `boolean` | Whether event history was dropped or visibly truncated. |
| `heartbeat_after_secs` | `integer` | Whole seconds until another heartbeat may renew, when applicable. |
| `kind` | `string` | Kind of operation. |
| `lease_remaining_secs` | `integer` | Whole seconds until the lease expires, when attached. |
| `ok` | `boolean` | Success marker. |
| `operation_id` | `string` | Public operation identity. |
| `schema` | `string` | Answer schema. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe operation summary. |

### `workflow_control`

Acquire, renew, fence or release one target-owned workflow lease.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `acquire` | `object` | no | Private acquisition inputs. Required only for `acquire`; its `token_digest` is never copied into a public answer or summary. |
| `action` | `string` | yes | Lifecycle operation to perform. |
| `context` | `object` | no | Public ownership context. Required for renew, fence and release. |
| `host` | `string` | yes | Exact inventory host name. Groups and rangesets are refused. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without contacting the target. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `ttl_seconds` | `integer` | no | New idle lease duration for `renew`. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | Lifecycle operation performed. |
| `response` | `object` | Structured target response. |
| `schema` | `string` | The workflow wire schema and capability version. |

### `workflow_copy`

Push one prepared source through a configured, non-deleting workflow
sync profile and a guarded rsync server.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `context` | `object` | yes | Exact target-owned context returned by a successful acquisition. |
| `destination` | `string` | yes | Explicit destination. It must equal the configured profile destination. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without starting rsync. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `profile` | `string` | yes | Existing configured push profile. Its host set and destination remain authoritative for this call. |
| `source` | `string` | yes | Prepared source below one of the profile's configured source roots. Workflow metadata cannot authorize a caller-chosen directory; use a dedicated snapshot profile/root when the ordinary profile roots do not contain the prepared source. |
| `stage` | `string` | yes | Stable target stage identity for the guarded rsync server. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `context` | `object` | Public workflow context attribution. |
| `destination` | `string` | Configured destination path. |
| `exit` | `integer` | Rsync exit status. |
| `files` | `integer` | Files transferred, when rsync emitted its stats line. |
| `host` | `string` | Exact inventory host used for the transfer. |
| `ok` | `boolean` | Whether rsync completed successfully. |
| `schema` | `string` | The workflow wire schema and capability version. |
| `stage` | `string` | Stable stage identity. |
| `truncated` | `boolean` | Whether the bounded `rsync` output was shortened. |

### `workflow_query`

Query one exact host's target-owned workflow capability and lease.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `host` | `string` | yes | Exact inventory host name. Groups and rangesets are refused. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `boot_id` | `string` | Current target boot identity. |
| `capabilities` | `array of string` | Target workflow guarantees available to guarded stages. |
| `host` | `string` | Exact inventory identity queried. |
| `lease` | `object` | Current target ownership, when one exists. |
| `machine_id` | `string` | Current target machine identity. |
| `schema` | `string` | The workflow wire schema and capability version. |

### `workflow_submit`

Launch one zero-slot detached job under a target-owned workflow guard.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `argv` | `array of string` | yes | Payload argv. It is wrapped by the core workflow guard before launch. |
| `context` | `object` | yes | Exact target-owned context returned by a successful acquisition. |
| `env` | `object` | no | Explicit values delivered through the existing private stdin protocol. |
| `external_work` | `boolean` | no | Mark this stage as external work. The target proves completion only after a normal exit 0 and descendant-tree quiescence; failure, interruption, controller loss, or reboot stays indeterminate until a daemon-specific terminal proof exists. |
| `job_id` | `string` | no | Optional preassigned job identity for lost-response reconciliation. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without launching a job. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `stage` | `string` | yes | Stable target stage identity. |

Answers one of these shapes:

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | The verb this plan is for. |
| `confirmation_required` | `boolean` | Always true: it is what distinguishes this from the answer. |
| `expires_at` | `integer` | Unix seconds after which the token is refused. |
| `hosts` | `array of string` | Every host the call would reach. |
| `jobs` | `array of object` | Safe command-only previews for submit and remaining resume work. Empty for operations without a manifest command projection. The core projection excludes environment values, working directories and raw manifest text. |
| `liveness_errors` | `array of object` | Liveness diagnostics found while preparing a resume plan. Absent for ordinary plans and when every retained job had definite liveness. |
| `next_step` | `string` | What to do with the token. |
| `placement` | `object` | A picked run's choice and exclusions; absent for every other plan. |
| `plan_token` | `string` | The one-shot token that authorises the same call again. |
| `run_id` | `string` | Coordinated run identity to echo when confirming a submit plan. |
| `summary` | `string` | Safe human-readable operation preview; sync includes per-host transfer lines. |

| Field | Type | What it holds |
|-------|------|---------------|
| `context` | `object` | Public workflow context attribution. |
| `host` | `string` | Exact inventory host used for the submission. |
| `job_id` | `string` | Actual detached job identity returned by the target launch path. |
| `schema` | `string` | The workflow wire schema and capability version. |
| `stage` | `string` | Stable stage identity. |

## The prompts

Read with `prompts/get`; listed by `prompts/list` from the same table. Each is a paragraph of instructions naming tools and rails — a client that turns prompts into commands shows these as the fleet's own verbs.

| Prompt | Arguments | What it asks for |
|--------|-----------|------------------|
| `triage` | — | Look over the fleet and say what needs attention: what is unreachable, what is idle, and what is running. |
| `drift` | `hosts?`, `command?` | Run one command across a host set and report only how the hosts differ from one another. |
| `drain-report` | `manifest_id` | Say how one manifest's sweep went, job by job, and what it cost. |

## The resources

Read with `resources/read`; listed by `resources/list` from the same table.

| URI | Type | What it holds |
|-----|------|---------------|
| `spacedeck://schema` | `application/json` | Every verb of the `spacedeck` binary with its arguments, flags and defaults; which of the two machine-readable shapes each prints and the JSON Schema of those shapes; the exit codes; one example per verb. The same document `spacedeck schema` prints and `GET /api/v1/schema` serves. |
| `spacedeck://fleet/status` | `application/json` | Per-host reachability, measured job support, load, memory, disk and GPU snapshot of every host not tagged `no-exec` — what `fleet_status` answers. Subscribed, it updates when a host's reachability changes. |
| `spacedeck://jobs` | `application/json` | Every job in the active index of every host, with its status — what `job_status` answers with no arguments. Subscribed, it updates when a job reaches a terminal state or its liveness diagnostic changes. |

Templates, read by filling the placeholder:

| URI template | Type | What it holds |
|--------------|------|---------------|
| `spacedeck://jobs/{id}/log` | `text/plain` | The first 64 KiB of the job's standard output, using `job_logs` defaults. Use `job_logs` with `next_offset` for later slices. Subscribed, it updates when the log grows and when the job ends. |

Subscribe to `spacedeck://jobs`, `spacedeck://fleet/status` or a job's log — `subscriptions/listen` under 2026-07-28, `resources/subscribe` before it — and `notifications/resources/updated` arrives when a job reaches a terminal state, a host changes reachability, or the log grows. The watching is done by this connection, on a fixed cadence, and ends with it.

<!-- End auto-generated mcp -->
