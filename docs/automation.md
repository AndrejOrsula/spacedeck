# Automate spacedeck

Use `--json` for machine results. Read `spacedeck schema` for exact arguments
and output shapes. The generated [CLI](reference/cli.md),
[MCP](reference/mcp.md), [HTTP](reference/http.md),
[configuration](reference/configuration.md) and [error](reference/errors.md)
references cover the full contracts.

## First command

Check configuration without contacting hosts, list aliases, then replace `lab`
with one of them:

```console
$ spacedeck --json config check --no-probe
$ spacedeck --json config hosts
$ spacedeck --json run lab -- uptime
```

Read the run's `status`, `exit` and `stdout`. `run` takes argv. Put spacedeck
flags before the remote command and use `--` before its argv; use `sh -c` for
pipes, globs or substitutions. `--cwd` selects the target directory. To send
a script on stdin, enter it after this command, then send EOF:

```console
$ spacedeck run --script - --on @queues
```

Host selectors include aliases, `queue[1-10]`, `@group`, `%tag`,
comma unions and `!` exclusions. The inventory is the allowlist; `@all` skips
`no-exec` hosts. Inventory host windows apply even to exact names and can
refuse new work; existing work remains readable and cancellable. They also
govern `copy`, push `sync`, `wake`, `shell` and `attach`. Manifest and inventory
windows accept daily hours and `all_day` weekdays; CLI `--window` accepts daily
hours only. A window or manifest refusal is not permission to bypass it.

## Results and failures

Terminating operations return command-specific JSON. Streams are typed NDJSON
ending in `summary`; `run --stream` and `status --watch` select it directly.
Submit and resume may return either shape: inspect the first object's `type`.
If a stream fails after starting, its final summary has `ok:false`, `error` and
known `code`, `host` and `retryable` fields. In `run --stream`, each
`host_done` gives that host's `status`, `error` and `retryable` result.

Exit codes describe the client operation, not a remote command's payload exit:
0 success, 1 partial failure or warning, 2 invalid input/configuration or
confirmed absence, 3 total execution/query failure or unreachable fleet, 4
client cancellation. `config check` and `doctor` use 0/1/3 for clean/warn/fail.
Inspect `ok`, per-host status and exit, `code`, `retryable`, and incomplete or
unreadable counts. No host answering is `unreachable`; confirmed absence is
`not_found`. A successful query can describe a failed job. `jobs` reports
unreachable hosts individually with `host`, `error` and `retryable`; its
`summary.unreachable` is a count. Use the schema for utility commands and
protocol-specific refusal shapes. Parser errors may print usage even with
`--json`.

`run` folds equivalent outcomes; `--no-fold` shows each row. The diff example
compares fleet OS versions: `run --diff @work -- cat /etc/os-release`.
`run --pick @queues -- ./trial` runs on one eligible host; inspect
`placement.chosen` and `placement.excluded`, or `excluded` on refusal. A matrix
plan reports excluded hosts and ranked candidates without launching jobs.

## Plan and retry

Preview CLI mutations with `--plan` and inspect the effective plan before
acting. For MCP/HTTP, follow the configured plan gate: repeat the approved
arguments with the one-shot `plan_token`. A changed effective input needs a
new plan; plan tokens expire and can be revoked. They are not submission
idempotency tokens. A coordinated remote preview binds approval to its run ID;
confirm with that same ID and plan token.

```console
$ spacedeck --json submit sweep.toml --plan
$ spacedeck --json submit sweep.toml --token my-unique-token
```

For a coordinated matrix or gang, keep the same `--token` and inputs when
reconciling an uncertain submission: they identify the same run. Without a
token, each submit creates a fresh run, even for identical manifest content.
Coordinated results include a run ID. Resume a specific run with
`spacedeck resume MANIFEST --run-id ID`; name-only resume works only when there
is exactly one coordinated run. An unknown ID never falls back to name lookup.
Matrix/gang submit and placement-capable resume require a configured stable
`[token_authority]` with an explicitly configured absolute effective
`state_root` and pinned machine identity. Authority failures refuse placement;
do not change its identity or root to bypass a refusal.

For destructive sync profiles, inspect `sync PROFILE --preview` and each
host's `deletions`; `exact:false` means the list is unusable. Satisfy the
required host and workload preflight separately. Cancellation is confirmed
only by `terminated`, `killed` or `already_gone`; inspect every row even when
the client exits 4. Unreachable or indeterminate work may still be running.

## Jobs and bounded observation

Use `--no-prune` for read-only job inspection. Use full job IDs, then follow
the returned `next_offset`; reset the offset when `generation` changes. Stdout
and stderr are separate (`logs --stderr`), and `result_line` is the last
nonempty stdout line.

```console
$ spacedeck --json jobs --no-prune
$ spacedeck --json job <id>
$ spacedeck --json logs <id> --offset 0
```

Job detail may include a `stderr_tail` capped at 20 lines and 4 KiB; use logs
for more. Treat `telemetry_context` as the answering application's bounded
ring: check sample counts, provenance, time window and errors. Missing samples
are not zero utilization. GPU memory can be `supported`, `unsupported` or
`unknown`; unknown is not zero capacity. These observations do not authorize
hardware resets.

## Credentials and workflow

Command arguments and script text can appear in process listings and audit
history. Pass a set local variable by name with `--env NAME`, or use the
client's private request fields. Managed values travel on stdin and stay out
of public plans; application output can still expose them.

```console
$ spacedeck run --env TOKEN --on @queues -- sh -c 'exec ./train --mode fast'
```

For a matrix or gang, preview with `spacedeck submit ppo-sweep.toml --plan`,
inspect rendered commands and placement, then submit with a stable token.
Poll status, read only new log bytes, and report per-host failures and result
lines. After disconnect, resume by stored run identity and reconcile before
retrying. For remote MCP/HTTP placement, require
`features.coordinated_runs: true`; absent means unsupported. Choose a read-only
bearer grant for observation. See the generated references for MCP/HTTP
capabilities, field names and refusal details.
