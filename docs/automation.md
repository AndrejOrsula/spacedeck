# Automate spacedeck

Use `--json` for machine output. `spacedeck schema` lists arguments and results.
[CLI](reference/cli.md) · [MCP](reference/mcp.md) · [HTTP](reference/http.md) ·
[Configuration](reference/configuration.md) · [Errors](reference/errors.md)

## First command

List hosts offline. Replace `lab` with an alias from the list. Set up new hosts
with [first-host setup](../README.md#first-host).

```console
$ spacedeck --json config check --no-probe
$ spacedeck --json config hosts
$ spacedeck --json run lab -- uptime
```

Read each host's `status`, `exit` and `stdout`. Put spacedeck options before
`--`, command after it. Use `sh -c` for shell syntax, `--cwd` for the working
directory, and stdin for scripts (then close it).

```console
$ spacedeck run --script - --on lab
```

Select aliases, ranges (`lab[1-3]`), `@groups` or `%tags`. Combine them with
commas and exclude with `!`. Execution on `@all` skips `no-exec` hosts.

Closed inventory windows hold or refuse new work, even on named hosts (copy,
push sync, wake, shell and attach). Reads and cancellation remain available.
Inventory and manifest windows accept `all_day` weekdays. CLI `--window` takes
daily hours only.

## Results and failures

`run --stream` and `status --watch` emit NDJSON. Submit and resume can return
JSON or NDJSON. Check the first object's `type`. Streams end in `summary`.
Failures include `ok:false`, `error`, and any known `code`, `host` and `retryable`.

| Client exit | Meaning |
|---|---|
| 0 | Success, even when the queried job failed. |
| 1 | Partial failure or warning. |
| 2 | Invalid input or configuration, or confirmed absence (`not_found`). |
| 3 | Total failure, including no hosts answering (`unreachable`). |
| 4 | Client cancelled. Check each host. |

`jobs` and `sessions` exit 0 if any host answers. Check `summary.unreachable`
for missing hosts. `config check` and `doctor` use 0/1/3 for clean/warn/fail.
Invalid arguments can print usage with `--json`.

```console
$ spacedeck run --diff @work -- cat /etc/os-release
$ spacedeck run --pick @work -- ./trial
```

`--no-fold` shows each result. Picks report `placement.chosen` and
`placement.excluded`. Refusals report `excluded`.

## Plan and retry

Preview with `--plan`. Retry a matrix or gang submission with the same token
and inputs. Omitting the token starts a new run.

```console
$ spacedeck --json submit sweep.toml --plan
$ spacedeck --json submit sweep.toml --token my-unique-token
```

Use `spacedeck resume MANIFEST --run-id ID` when a name matches multiple runs.
MCP and HTTP confirmations need the same request, its one-use `plan_token` and
any coordinated run ID. Changes, expiry or revocation require a new plan.

Placement needs stable `[token_authority]`, absolute `state_root` and pinned
machine identity. Operators resolve authority refusals.

Before sync deletes files, check host/workload requirements and each host's
`deletions`. Stop on `exact:false`.

```console
$ spacedeck sync pull-logs --preview
```

Only `terminated`, `killed` and `already_gone` confirm cancellation. Unreachable
or indeterminate jobs may still run.

<a id="jobs-and-bounded-observation"></a>

## Jobs, logs and GPU readings

`jobs --no-prune` skips retention cleanup for that query. Use full job IDs.

```console
$ spacedeck --json jobs --no-prune
$ spacedeck --json logs <id> --offset 0
```

Continue at `next_offset`. Restart if `generation` changes. Use `--stderr` for
stderr. Details include up to 20 stderr lines (4 KiB). `result_line` is the
last nonempty stdout line.

Check GPU reading source and time: job and sampler clocks can differ. Missing
readings do not mean zero usage. Readings cannot identify process owners or
authorize resets. Two `[N/A]` memory readings mean unsupported. Older responses
need two numeric readings to show support. Under `capacity_policy`, confirmed
unhealthy GPUs lose GPU-derived slots. Explicit slots retain capacity with a
warning. Unknown recovery keeps capacity and leases.

## Credentials and workflow

Arguments and scripts can appear in audit logs and process lists. Pass secrets
with `--env NAME` or private request fields. Remote clients provide values.
spacedeck forwards them on stdin, but programs can print them. `local = true`
uses the client or server account, filtered environment and local paths.

Use a read-only token for monitoring. Flag and environment tokens must match.
Remote placement requires `features.coordinated_runs: true`.

`history --json` reads the audit trail. CLI replay executes unless passed
`--plan`. MCP and HTTP preview with `plan:true` and confirm with `plan_token`.
Replay refuses changed manifests and missing scripts. Gang watches need control
credentials and heartbeats. Detaching leaves ranks running.

List or peek at tmux/zellij sessions without moving focus. `attach` prints the
SSH command. Keep its arguments intact. `--exec` runs it.
