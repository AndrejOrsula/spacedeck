# MCP reference

Every MCP tool and accepted argument.

**Generated source:** the server renders this page from the tool router used by `tools/list`. Missing tool or argument documentation stops generation.

## Reaching it

Use `spacedeck mcp --stdio` locally or `/mcp` on `spacedeck serve`. Both expose the same tools with a full grant; a read-only HTTP grant exposes only read-only tools.

## Shared controls

### Plan then confirm

Mutation tools accept an explicit plan request that previews without execution, even below `limits.autoconfirm_max_hosts`. When confirmation is required, repeat the same effective request with its one-shot `plan_token`; it binds the action, options and target identities. Existing watch heartbeat and stop calls use the operation identity and control credential instead.

### Inventory allowlist

Hosts must be in `config.toml`. MCP has no equivalent of CLI `--unsafe-any-host`.

### Client declarations in the audit trail

MCP audit records put the client's declared name, version, negotiated protocol, sorted extensions and sorted capabilities (`elicitation`, `elicitation.form`, `elicitation.url`, `roots`, `sampling`) under `client`; other faces omit it, and empty extensions and capabilities are omitted. These are declarations, not enabled task or elicitation support. HTTP rebuilds the peer from each request's `_meta`, which omits client identity, so HTTP records name the SDK. Reading the schema resource is not audited. A declared `elicitation.form` lets clients present plan approval as a dialog.

### Resources and subscriptions

`spacedeck://fleet/status`, `spacedeck://jobs` and `spacedeck://jobs/<id>/log` mirror `fleet_status`, `job_status` and `job_logs`. Subscriptions report terminal jobs, reachability changes and log growth; polling is bounded, and subscriptions end with the connection. Use `subscriptions/listen` from 2026-07-28, or `resources/subscribe` in earlier protocol versions.

### Watches

`watch_start` attaches a bounded sync watch or gang supervisor. Renew with `watch_heartbeat`, read with `watch_status`, and detach with `watch_stop`. Gang policy applies while the supervisor is attached. Detaching or lease expiry stops supervision; it does not cancel the gang.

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
| [`config_check`](#config_check) | read-only | Check whether hosts support detached jobs and required transfer tools. |
| [`copy`](#copy) | mutating | Send files from the server machine to a host set, without a profile. |
| [`doctor`](#doctor) | read-only | Diagnose this machine's state, SSH agent and local stores. |
| [`fetch`](#fetch) | mutating | Fetch a path from each host without a profile. |
| [`fleet_status`](#fleet_status) | read-only | Per-host reachability, load, memory, disk, GPU and job-support snapshot. |
| [`free_slots`](#free_slots) | read-only | Placement candidates and their free capacity slots, using current host occupancy. |
| [`gpus_idle`](#gpus_idle) | read-only | GPUs whose every telemetry sample stayed at or below the threshold for the window. |
| [`history`](#history) | read-only | Read the audit history, newest first. |
| [`job_cancel`](#job_cancel) | mutating | Stop a job, killing its whole process group. |
| [`job_logs`](#job_logs) | read-only | Read a log slice. |
| [`job_status`](#job_status) | read-only | Lifecycle state, placement, timing and `result_line` for jobs. |
| [`ledger`](#ledger) | read-only | Observed work totals by manifest, actor or host. |
| [`list_sessions`](#list_sessions) | read-only | Interactive terminal sessions per host. |
| [`peek_session`](#peek_session) | read-only | The text a session is currently showing, without attaching to it. |
| [`ping`](#ping) | read-only | Probe each selected host once and report reachability. |
| [`plans_list`](#plans_list) | read-only | List this fleet's unconsumed plan tokens. |
| [`plans_revoke`](#plans_revoke) | mutating | Withdraw a plan token before it is used or expires. |
| [`replay`](#replay) | mutating | Replay a `run` or `submit` record with its recorded host set, command, working directory and environment. |
| [`resume`](#resume) | mutating | Re-adopt a coordinated run and place remaining work. |
| [`run`](#run) | mutating | Run one command across a host set and fold identical answers together. |
| [`submit`](#submit) | mutating | Queue a manifest's jobs. |
| [`sync`](#sync) | mutating | Execute a named sync profile. |
| [`sync_plan`](#sync_plan) | read-only | Preview a sync profile's transfers without transferring files. |
| [`wake`](#wake) | mutating | Send wake-on-LAN packets to hosts with inventory MAC addresses. |
| [`watch_heartbeat`](#watch_heartbeat) | mutating | Renew an attached watch lease. |
| [`watch_start`](#watch_start) | mutating | Start an owned, bounded sync or gang watch. |
| [`watch_status`](#watch_status) | read-only | Read an owned watch's lifecycle and bounded event history. |
| [`watch_stop`](#watch_stop) | mutating | Stop an owned watch, detaching gang supervision when applicable. |
| [`workflow_control`](#workflow_control) | mutating | Acquire, renew, fence or release one target-owned workflow lease. |
| [`workflow_copy`](#workflow_copy) | mutating | Push one prepared source through a configured, non-deleting workflow sync profile and a guarded rsync server. |
| [`workflow_query`](#workflow_query) | read-only | Query one exact host's target-owned workflow capability and lease. |
| [`workflow_submit`](#workflow_submit) | mutating | Launch one zero-slot detached job under a target-owned workflow guard. |

### `config_check`

Check whether hosts support detached jobs and required transfer tools.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One report per host. |
| `schema` | `string` | The contract version. |

### `copy`

Send files from the server machine to a host set, without a profile.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `destination` | `string` | yes | The destination directory on each host. |
| `exclude` | `array of string` | no | `rsync` exclude patterns. |
| `hosts` | `string` | yes | Host-set expression: where the files go. |
| `mkpath` | `boolean` | no | Create missing remote destination parents before a push. Defaults to false and is included in approval binding. |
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

Diagnose this machine's state, SSH agent and local stores. Unless
`probe` is false, also probe every host.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `probe` | `boolean` | no | Probe every host as well. Defaults to true; false reports this machine only. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `checks` | `array of object` | Every check, in the order they ran. |
| `ok` | `boolean` | Whether every check passed. |
| `schema` | `string` | The contract version. |
| `summary` | `object` | The verdicts, counted. |
| `worst` | `string` | The worst verdict any check reached. |

### `fetch`

Fetch a path from each host without a profile. For multiple hosts,
include `{host}` in `into` to keep destinations separate.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `exclude` | `array of string` | no | `rsync` exclude patterns. |
| `hosts` | `string` | yes | Host-set expression: where the files come from. |
| `into` | `string` | yes | Local destination. Include `{host}` for multiple hosts; otherwise the request is refused. |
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

Per-host reachability, load, memory, disk, GPU and job-support snapshot.
GPU memory is `supported`, `unsupported` or `unknown`; job support is
`supported`, `degraded` or `unsupported`, with probe failures in
`job_support_error` and telemetry retained.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression, such as `@queues` or `queue[1-10]`. Defaults to inventory hosts not tagged `no-exec`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One sample per host, in inventory order. Each GPU may carry an optional `memory` marker (`supported`, `unsupported` or `unknown`) beside its unchanged numeric memory fields; `unknown` preserves an unreadable or malformed sample without turning it into zero. A sample may also carry the fresh GPU-recovery capacity policy, including its effective slots and any warning. |
| `schema` | `string` | The contract version. |
| `trends` | `object` | The last few activity points per host, as the cockpit draws them. |

### `free_slots`

Placement candidates and their free capacity slots, using current host
occupancy. Recovery policy and any uncertainty appear on reachable
rows; a failed recovery probe does not make a host unreachable.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `min_free_mem_mb` | `integer` | no | Minimum available memory for each candidate, in MiB. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
| `require` | `array of string` | no | Tags every candidate must carry, as bare names. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `candidates` | `array of object` | Every host that passed the filters, whether or not it answered. |
| `schema` | `string` | The contract version. |

### `gpus_idle`

GPUs whose every telemetry sample stayed at or below the threshold for
the window. `samples` shows how many readings support each result;
unreachable hosts have no samples or verdict.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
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

Read the audit history, newest first. Secret values are not recorded.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `action` | `string` | no | Only this verb. |
| `all_actors` | `boolean` | no | Include every actor, not just this server's actor. Defaults to false. |
| `host` | `string` | no | Only records for actions that reached this host. |
| `limit` | `integer` | no | Maximum records to return. Defaults to 20; capped at 200. |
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
| `gang_id` | `string` | no | Stop every co-scheduled rank of this gang. |
| `grace_secs` | `integer` | no | Seconds between `SIGTERM` and `SIGKILL`. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job to stop. Provide exactly one of `job_id`, `manifest_id` or `gang_id`. |
| `manifest_id` | `string` | no | Stop every job of this manifest as a unit. |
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

Read a log slice. Pass back `next_offset` to read only new bytes; slices
do not split multi-byte characters.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | yes | The job. |
| `max_bytes` | `integer` | no | Maximum log bytes. Defaults to 65536; capped at 262144. Use `next_offset` for the next slice. |
| `offset` | `integer` | no | Byte offset. Pass back `next_offset` to read only new output. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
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
| `manifest_id` | `string` | no | Every job belonging to this manifest. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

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

Observed work totals by manifest, actor or host. The ledger records jobs
watched to completion, not every job placed.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `by` | `string` | no | Group totals by `manifest`, `actor` or `host`. Defaults to `manifest`. |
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

Interactive terminal sessions per host. These are separate from
spacedeck jobs.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `include_exited` | `boolean` | no | Include sessions that have already exited. Defaults to false.  zellij keeps an exited session listed so it can be resurrected, and they accumulate: on the reference fleet 151 of 154 were dead. An agent asking "is somebody working here" is answered wrongly by those, and pays for them in context. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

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
Returns the focused pane, not the full layout. It does not change the
session or send keys.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `backend` | `string` | no | Which multiplexer, `tmux` or `zellij`, when one name exists in both. Usually unnecessary. |
| `host` | `string` | yes | The host the session is on. |
| `lines` | `integer` | no | Pane lines to return. Defaults to 200. |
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

Probe each selected host once and report reachability. `retryable` is
the transport's classification: true means retry may succeed; false
means it will not (for example, refused authentication or a failed
probe). `ran` distinguishes a transport failure from a probe that ran
and failed. `hosts` defaults to `@all`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression, such as `@queues` or `queue[1-10]`. Defaults to inventory hosts not tagged `no-exec`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

Answers:

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One row per host, in the order the host set expanded to. |
| `schema` | `string` | The answer contract version. |

### `plans_list`

List this fleet's unconsumed plan tokens.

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

Replay a `run` or `submit` record with its recorded host set, command,
working directory and environment. A run with an unrecorded script
body is refused.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to run it on instead of the one the record names. |
| `idempotency_token` | `string` | no | Required for a replayed `submit`; repeated requests with this token return the original submission. |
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

Re-adopt a coordinated run and place remaining work. When supplied,
`run_id` selects exactly that run; it is required only when the
manifest name matches multiple runs. Legacy state cannot authorize
placement; partial gang restarts are refused.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Narrow a matrix resume to hosts also allowed by each job's `on` field. Unanswered excluded hosts appear in `unread_excluded`; uncertain permits remain held and missing submitted records may still refuse resume. |
| `manifest_id` | `string` | yes | The manifest's name, as its `[manifest] name` gives it. |
| `plan` | `boolean` | no | Report what is left and place nothing. |
| `plan_token` | `string` | no | A token from a previous `resume` answer, to confirm it. |
| `run_id` | `string` | no | Select this coordinated run. Required when the manifest name matches multiple runs; may be omitted when exactly one matches. |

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
| `env` | `object` | no | Secret environment values delivered over stdin; values are not read from the server's environment. |
| `hosts` | `string` | yes | Host-set expression. |
| `max_concurrent` | `integer` | no | Maximum concurrent hosts. May lower, but not raise, the configured cap. |
| `min_disk_avail` | `string` | no | With `pick`, minimum free disk space at `cwd` (or home), such as `200G` or `512M`. |
| `pick` | `boolean` | no | Select one eligible host instead of running on all hosts. The answer reports the choice and exclusions in `placement`; if none qualify, nothing runs and `no_eligible_host` includes the exclusions. A pick does not reserve a slot, so concurrent picks may choose the same host. |
| `plan` | `boolean` | no | Preview and mint a confirmation token without running anything. |
| `plan_token` | `string` | no | A token from a previous call's plan. |
| `prefer` | `string` | no | With `pick`, tie-break equally free hosts by `most-disk`, `least-loaded`, `coolest` or `fewest-jobs`. |
| `script` | `string` | no | A shell script to run instead of a command: the body itself, not a path. It runs under `sh` with `set -e`, so the first failing line ends it and is the host's exit status. At most 65536 bytes. One of `command` and `script`, never both. |
| `timeout_secs` | `integer` | no | Host timeout in seconds. Zero means no limit. |
| `unattended` | `object` | no | With `pick`, exclude hosts with another account's interactive session idle for less than `idle_hours`; zero excludes any such session. |
| `window` | `object` | no | With `pick`, require this local-time window, using the manifest shape: `{"tz": "Europe/Paris", "open": "22:00", "close": "06:00"}`. Optional `all_day` weekdays are added to the window. Outside it, hosts are excluded without contact. |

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

Queue a manifest's jobs. `idempotency_token` is required so retrying a
timed-out request does not submit duplicate work.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `drain` | `boolean` | no | Drain the queue to completion instead of returning after placement. |
| `hosts` | `string` | no | Host-set expression, overriding the manifest's own. |
| `idempotency_token` | `string` | yes | Required idempotency key. Repeating it returns the original submission. |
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
| `on` | `string` | no | Optional host set narrowing the profile's endpoint. |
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

Preview a sync profile's transfers without transferring files.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Optional host set narrowing the profile's endpoint. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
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

Send wake-on-LAN packets to hosts with inventory MAC addresses. A host
without one refuses the request. Use `via` for relays; unusable relays
refuse the request before packets are sent.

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

Start an owned, bounded sync or gang watch. Confirmation uses the
workload plan rail; the returned control identity owns the watch.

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
