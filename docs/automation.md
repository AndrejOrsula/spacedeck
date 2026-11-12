# Automate spacedeck

Read `spacedeck schema` once for arguments and output shapes; use `--json` for
machine results. Complete [CLI](reference/cli.md), [MCP](reference/mcp.md),
[HTTP](reference/http.md), [configuration](reference/configuration.md) and
[error](reference/errors.md) catalogs are generated from source.

## Commands and hosts

```console
$ spacedeck --json config check
$ spacedeck --json run @work -- uptime
$ spacedeck --json run @work --cwd /tmp -- sh -c 'printf "%s\n" "$PWD"'
$ spacedeck --json submit sweep.toml --plan
$ spacedeck --json submit sweep.toml --token my-unique-token
$ spacedeck --json jobs
$ spacedeck --json job <id>
$ spacedeck --json logs <id> --offset 0
$ spacedeck run --script - --on @queues
$ spacedeck run --env TOKEN --on @queues -- sh -c 'exec ./train --mode fast'
```

`run` takes argv, not one quoted shell command. Use explicit `sh -c` for pipes,
globs or substitutions. Put spacedeck flags before the command and `--` before
remote argv; flags after the command belong to the remote program. Base64 script
delivery handles the login shell; do not add another encoding layer.
`--script -` reads the script from stdin.
Use `--cwd DIR` to select a target working directory. `--env NAME` forwards a
set local variable as private channel data; the value stays out of argv and
public plans. Do not put secrets in command arguments or script text.

Host selectors: one alias, `queue[1-10]`, `@group`, `%tag`, comma union,
`@group!host` exclusion. Inventory is the allowlist, for excluded names too;
`@all` excludes `no-exec`.
An inventory host `window` keeps spacedeck off that host outside its local
hours, even when the host is named exactly: `run` sets it aside under
`reserved`, placement waits, and a request left with nothing refuses with
`no_eligible_host` and a reason beginning `host window closed`, which names
the next opening. `copy`, push `sync` profiles, `wake`, `shell` and `attach`
refuse the same way. Wait for it; work already running is unaffected and
stays readable through status, jobs, logs, peek and `fetch`, and
cancellable.

Manifest and inventory windows accept `all_day` weekdays in addition to daily
hours. For example, fieldnode's weekend CI window is:

```toml
window = { tz = "Europe/Paris", open = "18:00", close = "10:00", all_day = ["sat", "sun"] }
```

This closes only Monday–Friday 10:00–18:00 local time; Friday 18:00 through
Monday 10:00 stays open, including DST weekends. Weekdays are `mon` through
`sun`, without duplicates. Omitting `all_day` or using `[]` keeps daily hours.
MCP/HTTP structured windows accept the same field; the CLI's
`--window TZ,HH:MM,HH:MM` flag still specifies daily hours only.

Manifest `require` uses bare tags. MCP/HTTP offer no `--unsafe-any-host` override.
Caps cannot be raised by a call. A missing prerequisite is a refusal, not a
reason to bypass the safety rail.

## Results and failures

Terminating operations return an envelope; streams return typed NDJSON ending
in `summary`. `run --stream` and `status --watch` select NDJSON directly;
other streaming verbs use `--json`. Submit/resume can return either shape:
inspect `type` on the first object. A verb that fails after its stream began
closes it with one `summary` carrying `ok:false`, the sentence as `error`, and
`code`, `host` and `retryable` when known, as its error envelope would. Each
host's outcome in `run --stream` is on its `host_done` (`status`, `error`,
`retryable`), which the summary counts.

`schema` returns its raw schema; utility/session-attachment commands have
command-specific output. Parser failures can print usage even with `--json`.
Use the command's schema, not a universal assumed results array.

Exit codes classify the client operation, never the payload: 0 is success, 1
partial failure or warning, 2 invalid input/configuration or confirmed missing
object, 3 total execution/query failure or unreachable fleet, and 4 client
cancellation. Payload exit status remains data. `config check` and `doctor` use
0/1/3 for clean/warn/fail. Inspect `ok`, per-host status/exit/error,
`code`, `retryable` and incomplete/unreadable counts. Branch on codes, not prose.
No host answering is `unreachable`; confirmed absence is `not_found`.
`spacedeck --json jobs` names each host it could not poll in an `unreachable`
array of `host`, `error` and `retryable` rows, the shape `cancel --plan` uses;
`summary.unreachable` is their count. `GET /api/v1/jobs` sends the same array,
and the MCP `job_status` answers name the hosts in `unreachable_hosts` beside
their `unreachable` count. A query
can succeed while the job it describes failed. `run` folds equivalent outcomes;
`--no-fold` exposes individual rows and `--diff` compares against the majority.
For example, `run --diff @work -- cat /etc/os-release` compares fleet OS versions.
`run --pick @queues -- ./trial` runs on one host chosen under the placement
flags instead of on all of them: read `placement.chosen` and
`placement.excluded`, or, on a `no_eligible_host` refusal, `excluded`. The MCP
`run` tool and `POST /api/v1/run` take `pick: true` with `window`,
`min_disk_avail`, `unattended` and `prefer` in their manifest spelling and
answer the same way; `run --stream --pick` writes a `placement` object first.
`spacedeck --json submit --plan sweep.toml` previews a matrix placement without
launching: `excluded` names each host the manifest's policy (reservation,
window, `min_disk_avail`, `unattended`) refuses, with `reason`; each
`ranked_candidates` entry gives a job's `index`, its admitted `hosts` in
placement order, and `no_room`, the admitted hosts that job cannot take now,
each with `host` and `reason` (`lacks required tag "gpu"` or `0 free slot(s),
the job needs 1`).

MCP argument validation returns `isError:true` text beginning with its code;
other refusals use JSON-RPC `data.code`. Job/session listings with no responding
host are error results. REST refusals use JSON envelopes; unknown GET keys and
any POST query string are refused. Read the schema for accepted aliases.

## Mutations and retries

Use `--plan` before a CLI mutation. MCP/HTTP use the shared plan gate according
to configured policy: inspect the plan, then repeat the same arguments with its
one-shot `plan_token`. Changed effective inputs invalidate approval. Plan tokens
expire and can be revoked; they are distinct from submission idempotency tokens.

For sync, `spacedeck sync PROFILE --plan` prints the rsync invocations
without running them, and `spacedeck sync PROFILE --preview` runs that dry run
on the hosts and lists every path the sync would delete there (`deletions` per
host under `--json`; a host with `exact: false` has no usable list). Read the
preview before any profile that deletes. Sync
resolves the named profile and runs the transfer directly; scheduler-manifest
window, unattended and disk-floor admission does not apply automatically.
Separately satisfy the required host and workload preflight before running it.

Matrix and gang submissions, and any resume that can place work, require a
configured `[token_authority]`. Configure an explicit absolute effective
`state_root` on the authority host; a per-host value is effective when present,
otherwise `[defaults].state_root` applies. Pin the host's measured machine
identity and keep the namespace, authority host and state root stable across
clients. For example, replace the example host and identity with values from
the checked inventory and authority host:

```toml
[hosts.controller]
addr = "controller.example"
state_root = "/var/lib/spacedeck"

[token_authority]
locator = "controller"
machine_id = "PINNED-MEASURED-MACHINE-ID"
namespace = "my-fleet"
```

The effective root must be absolute and explicitly configured. Missing or
changed authority identity, unsupported locking or durable writes, or an
authority outage refuses manifest placement. Existing jobs continue. Do not
change the authority namespace or root to get past a refusal. A stable
`--token` makes a retry of the same submission share its run; keep that token
unchanged while reconciling an uncertain result. An untokened submission gets
a fresh run ID each time, even for identical manifest content, so repeat it
only when a separate run is intended.

Coordinated submit and resume results expose a run ID; legacy inspection-only
resume plans do not. Resume with
`spacedeck resume MANIFEST --run-id ID` to select one exact run. Name-only
resume works only when that manifest name has exactly one coordinated run;
multiple matches require choosing a listed ID, and an unknown ID never falls
back to name lookup. Legacy job metadata remains readable for inspection but
cannot authorize new placement, even when it is the only visible match.
Legacy migration requires a complete scan and fencing old writers; see
[rollback rules].

Ordinary foreground `run` and standalone detached-job operations keep their
existing behavior. Jobs survive client loss; their records live on targets.
Narrowing may restrict placement, never widen it; incomplete reads must remain
visible. An uncertain gang admission needs reconciliation, not a fresh
submission.

Cancellation is confirmed only by terminated, killed or already-gone results.
Indeterminate, unkillable, stale-boot, failed or unreachable outcomes are not
proof of termination. Inspect every row even when the client exits 4. Leases
remain held where work may survive.

Ordinary job listings may prune expired job records. Use `jobs --no-prune` for
read-only target inspection, especially in workflow preflight.

## Logs, telemetry and replay

Single-job detail adds `telemetry_context`, `stderr_tail` and
`stderr_tail_truncated`. Context comes from the answering application's ring:
check its sample counts, provenance, window bounds and error before drawing
conclusions. Target job timestamps and sampler clocks may differ; no skew
correction or job ownership of observed GPU processes is inferred. Missing
history is not zero utilization. The tail is at most 20 lines and 4 KiB;
use the log API for more. Older responses may omit these diagnostic fields.


Use full job IDs from listings; CLI-only prefixes require a fleet search and
refuse ambiguity. Pass returned `next_offset`, never a character count; reset
on a changed `generation`. Stdout and stderr are separate: use `logs --stderr`.
`result_line` is the last nonempty stdout line. Lifecycle `events` are diagnostic;
terminal job status remains authoritative and unreadable lines are counted.

GPU samples carry optional `memory` availability: `supported`, `unsupported`
or `unknown`. Only a pair of driver `[N/A]` memory cells means unsupported;
mixed or malformed readings are unknown. Existing numeric fields remain
optional. Older responses without the marker prove supported memory only when
both numbers exist; otherwise treat them as unknown, never zero use or free
capacity. Human output shows `n/a` versus `unknown`. This marker does not change
scheduling or host-RAM requirements. Inspect capabilities and warnings before
placement. Optional `capacity_policy` carries configured/effective capacity and
fresh GPU recovery observations. Any confirmed unhealthy card suppresses all
GPU-derived slots; explicit slot overrides retain capacity with a warning.
Unknown or unsupported recovery preserves normal capacity. Existing leases
remain held; zero-slot jobs and ordinary run/ping/wake are still available.
No recovery observation authorizes resetting hardware.

`history --json` reads the audit trail; replay uses recorded argv/context and
refuses changed manifest content or unavailable script bodies. Replay is a new
operation, not a way around confirmation. Ring/ledger data reflects the process
that observed it, not an always-on global telemetry service.

## Credentials and remote control

Never inline secrets in argv or script text: both can reach process listings
and audit history. Use configured environment passthrough or supported private
request fields. Managed values travel on stdin; application output can still
expose them. Environment values and credentials must not enter public plans.

Use `mcp --stdio` locally or `/mcp` on `serve` remotely. HTTP requires a bearer
token; choose a read-only grant for observation. A flag and environment token
must agree. Remote clients send explicit environment values; they cannot ask
for arbitrary server environment lookup.

Watch start/status/heartbeat/stop use caller-owned control identity. Maintain
heartbeats while attached; expiry or stopping a gang watch detaches supervision
and leaves ranks running. Submission alone does not enforce on_worker_exit.

Sessions are interactive tmux/zellij presence, not jobs. List/peek are read-only;
peek reads the focused pane without moving focus. `attach` prints an SSH argv
unless `--exec` is requested. Preserve its final remote-command argument as one
word; do not split or re-quote it. Never disturb an operator's active session.

## Workflow

Manifest templates use `{{` and `}}` for literal braces; `{{{{` emits `{{`.
Preview a manifest with `spacedeck submit ppo-sweep.toml --plan` and inspect its
rendered commands before submission.

Check configuration and capacity, plan the matrix or gang, present the resolved
plan for approval when required, then submit with a stable token. Poll status,
read only new log bytes, and report per-host failures and result lines. After a
disconnect, resume with the stored identity and reconcile uncertainty before a
retry. Keep a gang watch alive only while claiming supervision. This workflow
needs no raw SSH and works on GPU-less fleets.

For remote MCP or HTTP mutations, read the safety capabilities first and treat
an absent `features.coordinated_runs` as `false`; do not submit a matrix or gang
or resume placement unless it is explicitly `true`. A remote submit preview
returns the minted run ID. Echo that same ID with its one-shot `plan_token` to
confirm; approval is bound to the run identity. Resume previews likewise bind
the selected run ID, so a changed or missing selection needs a fresh preview.
