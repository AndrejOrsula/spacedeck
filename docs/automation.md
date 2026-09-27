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
```

`run` takes argv, not one quoted shell command. Use explicit `sh -c` for pipes,
globs or substitutions. Put spacedeck flags before the command and `--` before
remote argv; flags after the command belong to the remote program. Base64 script
delivery handles the login shell; do not add another encoding layer.
`--script -` reads the script from stdin.

Host selectors: one alias, `queue[1-10]`, `@group`, `%tag`, comma union,
`@group!host` exclusion. Inventory is the allowlist; `@all` excludes `no-exec`.
Manifest `require` uses bare tags. MCP/HTTP offer no `--unsafe-any-host` override.
Caps cannot be raised by a call. A missing prerequisite is a refusal, not a
reason to bypass the safety rail.

## Results and failures

Terminating operations return an envelope; streams return typed NDJSON ending
in `summary`. `run --stream` and `status --watch` select NDJSON directly;
other streaming verbs use `--json`. Submit/resume can return either shape:
inspect `type` on the first object. A failed stream's final summary carries
`ok:false` and the available error classification.

`schema` returns its raw schema; utility/session-attachment commands have
command-specific output. Parser failures can print usage even with `--json`.
Use the command's schema, not a universal assumed results array.

[Exit codes] classify the
client operation, never the payload. Inspect `ok`, per-host status/exit/error,
`code`, `retryable` and incomplete/unreadable counts. Branch on codes, not prose.
No host answering is `unreachable`; confirmed absence is `not_found`. A query
can succeed while the job it describes failed. `run` folds equivalent outcomes;
`--no-fold` exposes individual rows and `--diff` compares against the majority.
For example, `run --diff @work -- cat /etc/os-release` compares fleet OS versions.

MCP argument validation returns `isError:true` text beginning with its code;
other refusals use JSON-RPC `data.code`. Job/session listings with no responding
host are error results. REST refusals use JSON envelopes; unknown GET keys and
any POST query string are refused. Read the schema for accepted aliases.

## Mutations and retries

Use `--plan` before a CLI mutation. MCP/HTTP use the shared plan gate according
to configured policy: inspect the plan, then repeat the same arguments with its
one-shot `plan_token`. Changed effective inputs invalidate approval. Plan tokens
expire and can be revoked; they are distinct from submission idempotency tokens.

Use a stable `--token` for a submission retry. It requires configured
`[token_authority]` with a pinned machine identity and namespace shared by
clients. Never invent a new token or namespace to bypass an uncertain result.
An authority outage refuses new claims; existing jobs continue. Legacy migration
requires a complete scan and fencing old writers; see
[rollback rules].

Jobs survive client loss; their records live on targets. Resume recovers the
stored manifest. Narrowing may restrict placement, never widen it; incomplete
reads must remain visible. An uncertain gang admission needs reconciliation,
not a fresh submission. 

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
