# MCP reference

## Reaching it

Run `spacedeck mcp --stdio` locally or connect to `/mcp` on `spacedeck serve`.
Both offer full access. Read-only HTTP tokens expose read tools only.

## Shared controls

### Plan then confirm

Where supported, `plan: true` previews below
`limits.autoconfirm_max_hosts`. Repeat with the one-use `plan_token` to confirm.
`watch_heartbeat` and `watch_stop` need the operation ID and control
credential. `plans_revoke` takes the token.

### Inventory allowlist

MCP hosts must be in `config.toml`. It has no `--unsafe-any-host` option.

### Client declarations in the audit trail

Audit records store the client's declared name, version, negotiated protocol,
and sorted extensions and capabilities under `client`. Empty lists are
omitted. Capabilities include `elicitation`, `elicitation.form`,
`elicitation.url`, `roots`, and `sampling`.

`elicitation.form` supports approval dialogs, but declarations do not enable
tasks or elicitation. HTTP records identify the SDK because request `_meta`
omits client identity. Schema reads are not audited.

### Resources and subscriptions

Subscribe to [fleet status, jobs, or logs](#the-resources). Updates stop
when the connection closes.

### Watches

`watch_start` starts a bounded sync watch or gang supervisor.
`watch_heartbeat` renews it, `watch_status` inspects it, and `watch_stop`
detaches. Detaching or expiry ends supervision. The gang keeps running.

<!-- Begin auto-generated mcp -->

## Refusals

Every refusal has a code from `errors.md`. Invalid arguments (missing, misspelled or wrong-type fields) return a tool result with `isError: true`, text beginning `invalid_arguments: ` and no `structuredContent`, since an invalid call cannot produce a valid result under the tool's `outputSchema`. Other refusals are JSON-RPC errors; `data.code` names the cause. Host failures include `host` and `retryable`. If `job_status` or `list_sessions` reaches no host, its `isError` result carries the listing with `ok: false` and `code: "unreachable"`. Partial listings have `ok: false` without a code and are not errors.

## Large answers

A result over 15 MiB of serialized JSON keeps its `structuredContent` and replaces the duplicate text with `{"notice":"text_omitted","read":"structuredContent","result_bytes":N,"limit_bytes":15728640}`. If the message still exceeds the SDK's 16 MiB limit, narrow the host set or submit a job and read its log by offset. Text-only results keep their text.

## Browser origins over HTTP

The `/mcp` mount checks `Origin` before the token. Requests without `Origin` are admitted. A browser page is admitted when its origin matches the request address (`Origin: https://deck.example` with `Host: deck.example`); behind a proxy that rewrites `Host`, declare the page's origin with `serve --mcp-origin <ORIGIN>`. Other origins, including `null`, get 403 `refused` with the origin in the message. Every request still needs the bearer token.

## The tools

| Tool | Access |
|------|--------|
| [`config_check`](#config_check) | read-only |
| [`copy`](#copy) | mutating |
| [`doctor`](#doctor) | read-only |
| [`fetch`](#fetch) | mutating |
| [`fleet_status`](#fleet_status) | read-only |
| [`free_slots`](#free_slots) | read-only |
| [`gpus_idle`](#gpus_idle) | read-only |
| [`history`](#history) | read-only |
| [`job_cancel`](#job_cancel) | mutating |
| [`job_logs`](#job_logs) | read-only |
| [`job_status`](#job_status) | read-only |
| [`ledger`](#ledger) | read-only |
| [`list_sessions`](#list_sessions) | read-only |
| [`peek_session`](#peek_session) | read-only |
| [`ping`](#ping) | read-only |
| [`plans_list`](#plans_list) | read-only |
| [`plans_revoke`](#plans_revoke) | mutating |
| [`replay`](#replay) | mutating |
| [`resume`](#resume) | mutating |
| [`run`](#run) | mutating |
| [`submit`](#submit) | mutating |
| [`sync`](#sync) | mutating |
| [`sync_plan`](#sync_plan) | read-only |
| [`wake`](#wake) | mutating |
| [`watch_heartbeat`](#watch_heartbeat) | mutating |
| [`watch_start`](#watch_start) | mutating |
| [`watch_status`](#watch_status) | read-only |
| [`watch_stop`](#watch_stop) | mutating |
| [`workflow_control`](#workflow_control) | mutating |
| [`workflow_copy`](#workflow_copy) | mutating |
| [`workflow_query`](#workflow_query) | read-only |
| [`workflow_submit`](#workflow_submit) | mutating |

### `config_check`

Check selected hosts for detached-job and transfer-tool support.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to inventory hosts not tagged `no-exec`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One report per host. |
| `schema` | `string` | Contract version. |

### `copy`

Send server-machine files to selected hosts, without a profile.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `destination` | `string` | yes | The destination directory on each host. |
| `exclude` | `array of string` | no | `rsync` exclude patterns. |
| `hosts` | `string` | yes | Host-set expression: where the files go. |
| `mkpath` | `boolean` | no | Create missing remote destination parents before a push. Defaults to false and is included in approval binding. |
| `plan` | `boolean` | no | Set true to preview. Does not transfer files. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `sources` | `array of string` | yes | Local paths to send. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `ok` | `boolean` | Whether every host's transfer succeeded, apart from a source missing on some hosts but not all. |
| `schema` | `string` | Contract version. |
| `transfers` | `array of object` | One row per host. |

### `doctor`

Diagnose this machine, its SSH agent and local stores. Probe selected
hosts (default: inventory hosts not tagged `no-exec`) unless `probe` is
false.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to probe when `probe` is not false. Defaults to inventory hosts not tagged `no-exec`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
| `probe` | `boolean` | no | Probe selected hosts as well. Defaults to true; false reports this machine only. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `checks` | `array of object` | Every check, in the order they ran. |
| `ok` | `boolean` | Whether every check passed. |
| `schema` | `string` | Contract version. |
| `summary` | `object` | The verdicts, counted. |
| `worst` | `string` | The worst verdict any check reached. |

### `fetch`

Fetch a path from selected hosts without a profile. For multiple hosts,
use `{host}` in `into` to keep destinations separate.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `exclude` | `array of string` | no | `rsync` exclude patterns. |
| `hosts` | `string` | yes | Host-set expression: where the files come from. |
| `into` | `string` | yes | Local destination. Include `{host}` for multiple hosts; otherwise the request is refused. |
| `plan` | `boolean` | no | Set true to preview. Does not transfer files. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `remote` | `string` | yes | The path on each host. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `ok` | `boolean` | Whether every host's transfer succeeded, apart from a source missing on some hosts but not all. |
| `schema` | `string` | Contract version. |
| `transfers` | `array of object` | One row per host. |

### `fleet_status`

Read per-host reachability, load, memory, disk, GPU and job support.
GPU memory is `supported`, `unsupported` or `unknown`; job support is
`supported`, `degraded` or `unsupported`; probe failures appear in
`job_support_error`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression, such as `@lab` or `lab[1-3]`. Defaults to inventory hosts not tagged `no-exec`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One sample per host, in inventory order. Each GPU may carry an optional `memory` marker (`supported`, `unsupported` or `unknown`) beside its unchanged numeric memory fields; `unknown` preserves an unreadable or malformed sample without turning it into zero. A sample may also carry the fresh GPU-recovery capacity policy, including its effective slots and any warning. |
| `schema` | `string` | Contract version. |
| `trends` | `object` | The last few activity points per host, as the cockpit draws them. |

### `free_slots`

Read placement candidates and free slots using current occupancy. Reachable
rows include recovery policy and uncertainty; failed recovery probes do not
make hosts unreachable.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `min_free_mem_mb` | `integer` | no | Minimum available memory for each candidate, in MiB. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
| `require` | `array of string` | no | Tags every candidate must carry, as bare names. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `candidates` | `array of object` | Every host that passed the filters, whether or not it answered. |
| `schema` | `string` | Contract version. |

### `gpus_idle`

List GPUs at or below the threshold in every sample of the requested
window. `samples` gives each result's reading count; unreachable hosts
have no samples or verdict.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression. Defaults to `@all`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
| `threshold` | `integer` | no | Maximum GPU usage (%) in every sample of the window. Defaults to 5. |
| `window` | `string` | no | How far back to look, as a duration such as `30m`, `2h` or `1d`. Defaults to `1h`. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `idle_threshold_pct` | `integer` | The utilisation at or under which a card counts as idle. |
| `results` | `array of object` | One row per host asked about. |
| `schema` | `string` | Contract version. |
| `skipped_lines` | `integer` | Ring lines nothing could parse, which every verdict above rests on fewer samples for. |
| `window_s` | `integer` | The window judged, in seconds. |

### `history`

Read audit history, newest first. Secret values are not recorded.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `action` | `string` | no | Only this verb. |
| `all_actors` | `boolean` | no | Include every actor, not just this server's actor. Defaults to false. |
| `host` | `string` | no | Only records for actions that reached this host. |
| `limit` | `integer` | no | Maximum records to return. Defaults to 20; capped at 200. |
| `plans` | `boolean` | no | Include actions that were only planned. Off by default. |

**Possible responses**

| Field | Type | What it holds |
|-------|------|---------------|
| `records` | `array of object` | The records, newest first. |
| `schema` | `string` | Contract version. |
| `skipped_lines` | `integer` | Audit lines nothing could parse. A damaged trail is not an empty one, and the reader is told how much of it the records above do not cover. |

| Field | Type | What it holds |
|-------|------|---------------|
| `note` | `string` | Why it is empty, which is not the same as "nothing has been run". |
| `records` | `array of object` | Always empty. |
| `schema` | `string` | Contract version. |

### `job_cancel`

Stop a job and kill its whole process group.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `gang_id` | `string` | no | Stop every co-scheduled rank of this gang. |
| `grace_secs` | `integer` | no | Seconds between `SIGTERM` and `SIGKILL`. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job to stop. Provide exactly one of `job_id`, `manifest_id` or `gang_id`. |
| `manifest_id` | `string` | no | Stop every job of this manifest as a unit. |
| `plan` | `boolean` | no | Set true to preview. Does not signal jobs. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `cancelled` | `array of object` | One row per job, including the ones whose cancel failed. |
| `ok` | `boolean` | Whether every named job definitely stopped and every host was polled. A cancel that matched nothing is refused rather than reported as a success over an empty set, so false means partial: a row with `stopped: false` (counted in `summary.not_stopped`) or an `unreachable` host. The same verdict as the command line's exit code. |
| `schema` | `string` | Contract version. |
| `summary` | `object` | The counts. |
| `unreachable` | `array of object` | Hosts that could not be polled, sorted by name. Absent when every host answered. |

### `job_logs`

Read a job log slice. Pass back `next_offset` to continue; slices end on
character boundaries.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | yes | The job. |
| `max_bytes` | `integer` | no | Log bytes per read. Defaults to 65536, up to 262144. |
| `offset` | `integer` | no | Byte offset. Pass back `next_offset` to read only new output. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
| `stderr` | `boolean` | no | Read standard error instead of standard output. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `generation` | `integer` | Which generation of the file this is, so a truncation is visible. |
| `host` | `string` | The host holding it. |
| `job_id` | `string` | The job. |
| `next_offset` | `integer` | The offset to ask for next, which is the point of the tool. |
| `schema` | `string` | Contract version. |
| `size` | `integer` | How large the log is now. |
| `text` | `string` | The slice itself. |

### `job_status`

Read job lifecycle, placement, timing and `result_line`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `gang_id` | `string` | no | Every rank of one gang, with its supervision state. |
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `job_id` | `string` | no | One job. Omit to list what is active. |
| `manifest_id` | `string` | no | Every job belonging to this manifest. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

**Possible responses**

| Field | Type | What it holds |
|-------|------|---------------|
| `gang_id` | `string` | The gang asked about. |
| `ranks` | `array of object` | Every rank found, by rank. A row may carry `liveness_error` when the target preserved its state but could not establish process liveness. |
| `schema` | `string` | Contract version. |
| `supervision` | `string` | Always `unsupervised` from this face: supervision is a property of a live client, and a conversation ends. |
| `unreachable` | `integer` | How many hosts could not be polled, so `ranks` may be missing some. Always present, as on the manifest and active answers: a gang of four with two ranks listed beside a nonzero count is "could not look", not a gang that lost two ranks. |
| `unreachable_hosts` | `array of string` | The hosts behind `unreachable`, sorted by name. Absent when every host was polled. |

| Field | Type | What it holds |
|-------|------|---------------|
| `jobs` | `array of object` | Every job of it that any host still knows about. A row may carry `liveness_error` when the target preserved its state but could not establish process liveness. |
| `manifest_id` | `string` | The manifest asked about. |
| `schema` | `string` | Contract version. |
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
| `schema` | `string` | Contract version. |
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
| `schema` | `string` | Contract version. |
| `unreachable` | `integer` | How many hosts could not be polled. The same count `GET /api/v1/jobs` carries in its summary: without it, a fleet with its only busy host down answered an empty list that looked complete. |
| `unreachable_hosts` | `array of string` | The hosts behind `unreachable`, sorted by name. Absent when every host was polled. |

### `ledger`

Read observed work totals by manifest, actor or host. Only jobs watched
to completion are recorded.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `by` | `string` | no | Group totals by `manifest`, `actor` or `host`. Defaults to `manifest`. |
| `days` | `integer` | no | How many days back to total. Defaults to 30. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `by` | `string` | What the rows are grouped by: `manifest`, `actor` or `host`. |
| `days` | `integer` | How many days back the totals cover. |
| `jobs` | `integer` | How many observed jobs the totals rest on. |
| `schema` | `string` | Contract version. |
| `skipped_lines` | `integer` | Ledger lines nothing could parse. |
| `totals` | `array of object` | The totals, largest first. |

### `list_sessions`

List interactive terminal sessions per host, separate from spacedeck jobs.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to search. Defaults to `@all`. |
| `include_exited` | `boolean` | no | Include exited sessions. Defaults to false; zellij retains them for resurrection, so use this when inspecting old sessions. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `code` | `string` | `unreachable` when the listing reached no host; absent otherwise. With it the tool result is `isError`, and the listing fields stay beside it. |
| `error` | `string` | Why the listing is not an answer, when `code` is set. |
| `ok` | `boolean` | False when the listing reached no host at all: an empty `sessions` then means "could not look", not "nobody is working". One host answering with nothing is an answer, and is `true`. |
| `schema` | `string` | Contract version. |
| `sessions` | `array of object` | Every session found, host by host. |
| `summary` | `object` | What was seen and what was not. |
| `unreachable` | `array of object` | Hosts that could not be asked, sorted by name. Absent when every host answered. |

### `peek_session`

Read a session's focused pane without changing the session or sending keys.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `backend` | `string` | no | Which multiplexer, `tmux` or `zellij`, when one name exists in both. Usually unnecessary. |
| `host` | `string` | yes | The host the session is on. |
| `lines` | `integer` | no | Pane lines to return. Defaults to 200. |
| `session` | `string` | yes | The session name, as `list_sessions` reported it. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `backend` | `string` | Which multiplexer answered. |
| `host` | `string` | The host the session is on. |
| `schema` | `string` | Contract version. |
| `session` | `string` | The session's name. |
| `text` | `string` | What the focused pane is showing. |

### `ping`

Probe each selected host once. `retryable` says whether retry may succeed;
`ran` distinguishes transport failure from a failed probe. `hosts` defaults to `@all`.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression, such as `@lab` or `lab[1-3]`. Defaults to inventory hosts not tagged `no-exec`. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `hosts` | `array of object` | One row per host, in the order the host set expanded to. |
| `schema` | `string` | Contract version. |

### `plans_list`

List unconsumed plan tokens for this fleet.

Takes no arguments.

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `plans` | `array of object` | Every confirmation token that has not been used, revoked or expired. |
| `schema` | `string` | Contract version. |

### `plans_revoke`

Revoke a plan token before use or expiry.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `plan_token` | `string` | yes | The token to revoke. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `note` | `string` | Which of the two happened, in a sentence. |
| `ok` | `boolean` | Always true: the caller has the outcome it wanted either way. |
| `revoked` | `boolean` | Whether a token was actually removed. |
| `schema` | `string` | Contract version. |

### `replay`

Replay a `run` or `submit` with its recorded hosts, command, working
directory and environment. Refuse runs with an unrecorded script body.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Host-set expression to run it on instead of the one the record names. |
| `idempotency_token` | `string` | no | Required for a replayed `submit`; repeated requests with this token return the original submission. |
| `plan` | `boolean` | no | Set true to preview. Does not replay the record. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `record_id` | `string` | yes | Record ID or a unique prefix. |
| `run_id` | `string` | no | Run ID returned by a pending replayed-submit plan. |

**Response**

[Confirmation preview](#confirmation-preview)

### `resume`

Resume remaining work. A supplied `run_id` selects exactly that run.
Supply it when several runs share a manifest name. Legacy state cannot
authorize placement. A gang must restart as a whole.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Narrow a matrix resume to hosts also allowed by each job's `on` field. Unanswered excluded hosts appear in `unread_excluded`; uncertain permits remain held and missing submitted records may still refuse resume. |
| `manifest_id` | `string` | yes | Manifest name from `[manifest] name`. |
| `plan` | `boolean` | no | Report what is left and place nothing. |
| `plan_token` | `string` | no | A token from a previous `resume` answer, to confirm it. |
| `run_id` | `string` | no | Select this run. Required when several runs share the manifest name. Optional when exactly one matches. |

**Response**

[Confirmation preview](#confirmation-preview)

### `run`

Run one command across selected hosts and combine identical results.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `command` | `array of string` | no | Program and arguments. Omit when using `script`. |
| `cwd` | `string` | no | Working directory on the target. A leading `~` is not expanded. |
| `env` | `object` | no | Supply secret values explicitly. They travel over stdin. |
| `hosts` | `string` | yes | Host-set expression. |
| `max_concurrent` | `integer` | no | Maximum concurrent hosts. May lower, but not raise, the configured cap. |
| `min_disk_avail` | `string` | no | With `pick`, minimum free disk space at `cwd` (or home), such as `200G` or `512M`. |
| `pick` | `boolean` | no | Choose one eligible host. `placement` lists the choice and exclusions. If none qualify, `no_eligible_host` lists the exclusions and nothing runs. No slot is reserved. Concurrent picks can choose the same host. |
| `plan` | `boolean` | no | Set true to preview. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `prefer` | `string` | no | With `pick`, tie-break equally free hosts by `most-disk`, `least-loaded`, `coolest` or `fewest-jobs`. |
| `script` | `string` | no | Script text, up to 65536 bytes. Runs under `sh` with `set -e` and returns its exit status. Supply exactly one of `command` and `script`. |
| `timeout_secs` | `integer` | no | Host timeout in seconds. Zero means no limit. |
| `unattended` | `object` | no | With `pick`, exclude hosts with another account's interactive session idle for less than `idle_hours`; zero excludes any such session. |
| `window` | `object` | no | With `pick`, require this local-time window, using the manifest shape: `{"tz": "Europe/Paris", "open": "22:00", "close": "06:00"}`. Optional `all_day` weekdays are added to the window. Outside it, hosts are excluded without contact. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `folded` | `array of object` | The answers, folded. |
| `ok` | `boolean` | Whether every host ran it and none failed. |
| `placement` | `object` | With `pick`, the chosen host and every excluded one; absent without a pick. |
| `reserved` | `array of object` | The hosts a weekday reservation kept out of the set; absent when there were none. |
| `schema` | `string` | Contract version. |
| `summary` | `object` | The counts. |

### `submit`

Queue a manifest's jobs. `idempotency_token` prevents duplicate work
when retrying a timed-out request.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `drain` | `boolean` | no | Drain the queue to completion instead of returning after placement. |
| `hosts` | `string` | no | Host-set expression, overriding the manifest's own. |
| `idempotency_token` | `string` | yes | Retry with the same key and inputs to reuse the original submission. |
| `manifest` | `string` | yes | The manifest, as inline TOML. |
| `plan` | `boolean` | no | Set true to preview. Does not save the manifest or launch jobs. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `run_id` | `string` | no | Omit for a new submission. To confirm a plan, supply the run ID it returned. |

**Response**

[Confirmation preview](#confirmation-preview)

### `sync`

Execute a named sync profile on its configured hosts.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `on` | `string` | no | Optional host set narrowing the profile's endpoint. |
| `plan` | `boolean` | no | Set true to preview. Does not sync files. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `profile` | `string` | yes | Profile name, as declared under `[sync.<name>]`. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `hosts` | `array of string` | The resolved selected hosts used by this transfer. |
| `ok` | `boolean` | Whether every host's transfer succeeded, apart from a source missing on some hosts but not all. |
| `profile` | `string` | The profile. |
| `results` | `array of object` | One row per host. |
| `schema` | `string` | Contract version. |
| `summary` | `object` | The counts. |

### `sync_plan`

Preview a sync profile's transfers without copying files.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | no | Optional host set narrowing the profile's endpoint. |
| `on` | `string` | no | Alias for `hosts`; provide only one. |
| `profile` | `string` | yes | Profile name, as declared under `[sync.<name>]`. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `direction` | `string` | `push` or `pull`. |
| `hosts` | `array of string` | The resolved selected hosts, after an optional narrowing. |
| `mkpath` | `boolean` | Whether the profile opts into creating missing remote destination parents. Pull profiles retain their historical local-parent behavior. |
| `profile` | `string` | The profile. |
| `schema` | `string` | Contract version. |
| `transfers` | `array of object` | One planned transfer per host. |

### `wake`

Send wake-on-LAN packets to hosts with inventory MAC addresses. Missing
addresses or unusable `via` relays are refused before sending.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `hosts` | `string` | yes | Hosts to wake. Each needs a `mac` in the inventory. |
| `plan` | `boolean` | no | Set true to preview. Does not send wake packets. Returns a token. |
| `plan_token` | `string` | no | One-use token returned by the preview. |
| `via` | `string` | no | A host set to send the packet from as well, for targets this machine has no broadcast route to — a tailnet carries none. Each relay needs `python3`. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `ok` | `boolean` | Whether the packets went out. A packet sent is not a host awake. |
| `relayed` | `array of object` | What each relay peer answered, where `via` named any. |
| `schema` | `string` | Contract version. |
| `sent` | `array of object` | What this machine sent, and to whom. |
| `summary` | `object` | The relays' counts. |

### `watch_heartbeat`

Renew an attached watch lease.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `control_id` | `string` | yes | Caller-private identity. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `operation_id` | `string` | yes | Public operation identity. |

**Response**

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
| `schema` | `string` | Contract version. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe operation summary. |

### `watch_start`

Start an owned sync or gang watch. Use its returned control identity to
renew, inspect or stop it; confirm with the plan token when required.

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

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `control_id` | `string` | Private identity to retain for heartbeat/status/stop and retries. |
| `idempotent` | `boolean` | Whether this was an idempotent retry of an existing operation. |
| `kind` | `string` | Kind of operation. |
| `lease_secs` | `integer` | Seconds in the client lease. |
| `ok` | `boolean` | Success marker. |
| `operation_id` | `string` | Public operation identity. |
| `schema` | `string` | Contract version. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe human-readable summary. |

### `watch_status`

Read an owned watch's state and recent events.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `after` | `integer` | no | Return events after this sequence number. |
| `control_id` | `string` | yes | Caller-private identity. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `operation_id` | `string` | yes | Public operation identity. |

**Response**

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
| `schema` | `string` | Contract version. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe operation summary. |

### `watch_stop`

Stop an owned watch; gang jobs continue without supervision.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `control_id` | `string` | yes | Caller-private identity. 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random source. |
| `operation_id` | `string` | yes | Public operation identity. |

**Response**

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
| `schema` | `string` | Contract version. |
| `snapshot` | `object` | Immutable gang facts, when this is a gang watch. |
| `state` | `string` | Current lifecycle state. |
| `summary` | `string` | Safe operation summary. |

### `workflow_control`

Acquire, renew, fence or release a host's workflow lock.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `acquire` | `object` | no | Private acquisition inputs. Required only for `acquire`; its `token_digest` is never copied into a public answer or summary. |
| `action` | `string` | yes | Lifecycle operation to perform. |
| `context` | `object` | no | Public ownership context. Required for renew, fence and release. |
| `host` | `string` | yes | Exact inventory host name. Groups and rangesets are refused. |
| `plan` | `boolean` | no | Preview without contacting the target. Returns a token. |
| `plan_token` | `string` | no | One-use token from this request's preview. |
| `ttl_seconds` | `integer` | no | New idle lease duration for `renew`. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | Lock operation performed: `acquire`, `renew`, `fence` or `release`. |
| `response` | `object` | Structured target response. |
| `schema` | `string` | The workflow wire schema and capability version. |

### `workflow_copy`

Push a prepared source with a non-deleting workflow profile and guarded rsync server.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `context` | `object` | yes | Exact target-owned context returned by a successful acquisition. |
| `destination` | `string` | yes | Explicit destination. It must equal the configured profile destination. |
| `plan` | `boolean` | no | Preview without syncing files. Returns a token. |
| `plan_token` | `string` | no | One-use token from this request's preview. |
| `profile` | `string` | yes | Existing configured push profile. Its host set and destination remain authoritative for this call. |
| `source` | `string` | yes | Prepared source below one of the profile's configured source roots. Workflow metadata cannot authorize a caller-chosen directory; use a dedicated snapshot profile/root when the ordinary profile roots do not contain the prepared source. |
| `stage` | `string` | yes | Stable target stage identity for the guarded rsync server. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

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

Read a host's machine and boot IDs, workflow guarantees and known lock owner.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `host` | `string` | yes | Exact inventory host name. Groups and rangesets are refused. |

**Response**

| Field | Type | What it holds |
|-------|------|---------------|
| `boot_id` | `string` | Current target boot identity. |
| `capabilities` | `array of string` | Workflow guarantees supported by the target. |
| `host` | `string` | Exact inventory identity queried. |
| `lease` | `object` | Current lock owner and lease details, when known. |
| `machine_id` | `string` | Current target machine identity. |
| `schema` | `string` | The workflow wire schema and capability version. |

### `workflow_submit`

Launch a zero-slot detached job under a target-owned workflow guard.

| Argument | Type | Required | What it does |
|----------|------|----------|--------------|
| `argv` | `array of string` | yes | Payload argv. It is wrapped by the core workflow guard before launch. |
| `context` | `object` | yes | Exact target-owned context returned by a successful acquisition. |
| `env` | `object` | no | Explicit values delivered through the existing private stdin protocol. |
| `external_work` | `boolean` | no | Mark this stage as external work. The target proves completion only after a normal exit 0 and descendant-tree quiescence; failure, interruption, controller loss, or reboot stays indeterminate until a daemon-specific terminal proof exists. |
| `job_id` | `string` | no | Optional preassigned job identity for lost-response reconciliation. |
| `plan` | `boolean` | no | Preview without launching the job. Returns a token. |
| `plan_token` | `string` | no | One-use token from this request's preview. |
| `stage` | `string` | yes | Stable target stage identity. |

**Possible responses**

[Confirmation preview](#confirmation-preview)

| Field | Type | What it holds |
|-------|------|---------------|
| `context` | `object` | Public workflow context attribution. |
| `host` | `string` | Exact inventory host used for the submission. |
| `job_id` | `string` | Actual detached job identity returned by the target launch path. |
| `schema` | `string` | The workflow wire schema and capability version. |
| `stage` | `string` | Stable stage identity. |

## Confirmation preview

Confirm by resending the same request with its `plan_token`.

| Field | Type | What it holds |
|-------|------|---------------|
| `action` | `string` | Command being previewed. |
| `confirmation_required` | `boolean` | Always `true` for a preview. |
| `expires_at` | `integer` | Token expiry in Unix seconds. |
| `hosts` | `array of string` | Target hosts. |
| `jobs` | `array of object` | Commands to submit or resume. Omits environment values, working directories and raw manifest text. Absent when there are no commands to preview. |
| `liveness_errors` | `array of object` | Present only when a retained job's running status is uncertain on resume. |
| `next_step` | `string` | How to confirm. |
| `placement` | `object` | Chosen and excluded hosts for a picked run only. |
| `plan_token` | `string` | One-use token for confirming this request. |
| `run_id` | `string` | Send this ID when confirming a coordinated submission. |
| `summary` | `string` | Preview, including transfers per host for sync. |

## The prompts

List prompts with `prompts/list`. Read their instructions with `prompts/get`.

| Prompt | Arguments | What it asks for |
|--------|-----------|------------------|
| `triage` | — | Report unreachable hosts, idle GPUs and running jobs. |
| `drift` | `hosts?`, `command?` | Compare one read-only command across a host set. |
| `drain-report` | `manifest_id` | Report one manifest's jobs, failures and slot-hours. |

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
