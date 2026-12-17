# CLI reference

<!-- Begin auto-generated cli -->

## `spacedeck`

Run jobs, transfer files and monitor SSH hosts

Global options listed here apply to every command.

```console
$ spacedeck [OPTIONS] [COMMAND]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Include hosts outside the inventory, bypassing its allowlist<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |
| `-V, --version` | Print version |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck status`](#spacedeck-status) | Show fleet reachability, load and capacity |
| [`spacedeck gpus`](#spacedeck-gpus) | Show GPU load and capacity. Omit hosts without GPUs. Keep unreachable hosts listed. They affect the exit code |
| [`spacedeck run`](#spacedeck-run) | Run a command on a set of hosts |
| [`spacedeck ping`](#spacedeck-ping) | Check SSH reachability only |
| [`spacedeck submit`](#spacedeck-submit) | Queue a manifest's jobs onto the fleet |
| [`spacedeck jobs`](#spacedeck-jobs) | List fleet jobs |
| [`spacedeck job`](#spacedeck-job) | Show one job |
| [`spacedeck logs`](#spacedeck-logs) | Print a job's log |
| [`spacedeck tail`](#spacedeck-tail) | Follow a job's log |
| [`spacedeck cancel`](#spacedeck-cancel) | Stop a job |
| [`spacedeck sync`](#spacedeck-sync) | Run a named sync profile |
| [`spacedeck copy`](#spacedeck-copy) | Send local files to hosts without a profile |
| [`spacedeck fetch`](#spacedeck-fetch) | Fetch a path from each host without a profile |
| [`spacedeck resume`](#spacedeck-resume) | Resume a manifest whose queue stopped partway through |
| [`spacedeck mcp`](#spacedeck-mcp) | Serve MCP tools over stdio |
| [`spacedeck tui`](#spacedeck-tui) | Open the terminal cockpit |
| [`spacedeck serve`](#spacedeck-serve) | Serve the HTTP API and the web cockpit |
| [`spacedeck watch`](#spacedeck-watch) | Supervise jobs running together as a gang |
| [`spacedeck workflow`](#spacedeck-workflow) | Manage workflow leases on target hosts |
| [`spacedeck sessions`](#spacedeck-sessions) | List terminal sessions by host |
| [`spacedeck peek`](#spacedeck-peek) | Read a session pane without attaching |
| [`spacedeck watch-session`](#spacedeck-watch-session) | Print a session pane when it changes |
| [`spacedeck attach`](#spacedeck-attach) | Print the session attach command |
| [`spacedeck shell`](#spacedeck-shell) | Open an SSH shell on one host |
| [`spacedeck history`](#spacedeck-history) | Fleet actions, newest first |
| [`spacedeck usage`](#spacedeck-usage) | Recent verb counts, when enabled |
| [`spacedeck ledger`](#spacedeck-ledger) | Observed slot-hours by manifest, actor or host |
| [`spacedeck doctor`](#spacedeck-doctor) | Show this machine's configuration, state, agent, activity and hosts |
| [`spacedeck wake`](#spacedeck-wake) | Send the wake-on-LAN packet to hosts that have a `mac` |
| [`spacedeck schema`](#spacedeck-schema) | Print CLI arguments, defaults, output schemas, exit codes and examples as JSON |
| [`spacedeck config`](#spacedeck-config) | Inspect and validate the configuration |
| [`spacedeck plans`](#spacedeck-plans) | List or revoke the plan tokens waiting to be confirmed |
| [`spacedeck completions`](#spacedeck-completions) | Print a shell's tab-completion script |

### `spacedeck status`

Show fleet reachability, load and capacity

```console
$ spacedeck status [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`, such as `@work` |
| `--free` | Show only hosts that look like placement candidates<br><br>Default: `false` |
| `--watch` | Keep sampling, emitting NDJSON until interrupted.<br><br>Shorter intervals may use cached samples; each NDJSON object reports sample age.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--last` | `status` only. Print last sweep's `▲UP ▼DOWN ●BUSY` summary; omit it when older than ten minutes<br><br>Default: `false` |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck status @work --json
```

[Global options](#spacedeck).

### `spacedeck gpus`

Show GPU load and capacity. Omit hosts without GPUs. Keep unreachable hosts listed. They affect the exit code

```console
$ spacedeck gpus [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`, such as `@work` |
| `--free` | Show only hosts that look like placement candidates<br><br>Default: `false` |
| `--watch` | Keep sampling, emitting NDJSON until interrupted.<br><br>Shorter intervals may use cached samples; each NDJSON object reports sample age.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--idle <DURATION>` | `gpus` only. Show cards whose recorded samples stayed at or below `--idle-threshold` for this window, e.g. `24h`. Reads local telemetry; no hosts are contacted. Results depend on how often sweeps ran |
| `--procs` | Name each GPU process, including ones spacedeck did not start: pid, user, command and memory.<br><br>`gpus` only. Uses the existing sweep; hosts without GPUs print nothing.<br><br>Default: `false` |
| `--idle-threshold <PCT>` | Utilisation at or under this percentage counts as idle<br><br>Default: `5` |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck gpus --free --json
```

[Global options](#spacedeck).

### `spacedeck run`

Run a command on a set of hosts

```console
$ spacedeck run [OPTIONS] [ARGV]...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression, such as `@work`, `queue[1-10]` or `%gpu!edge`.<br><br>A flag, or the first word: `spacedeck run @work uptime` and `spacedeck run --on @work -- uptime` are the same command. |
| `--stream` | Emit one NDJSON object per line as output arrives, rather than folding at the end<br><br>Default: `false` |
| `--collect` | Collect output (default). Human output groups identical results unless you use `--no-fold`<br><br>Default: `false` |
| `--no-fold` | Show each host's output separately, even when identical<br><br>Default: `false` |
| `--diff` | Diff each answer against the largest identical-output group; ties favor exit code 0. Prints differing hosts; JSON includes `reference` and `diffs`<br><br>Default: `false` |
| `--timeout <DURATION>` | Give up on a host after this long, e.g. `30s` |
| `--retries <RETRIES>` | Retry unreachable hosts this many times<br><br>Default: `0` |
| `--max-concurrent <N>` | Most hosts to operate on at once |
| `--plan` | Show what would run, and exit.<br><br>Prints argv verbatim. Credentials in argv are visible in the plan and process list. Use `--env NAME` to send values over stdin and record only their names.<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this host set and command with an MCP or HTTP plan token. The token is consumed even if confirmation fails. Unlike `submit --token`, it is not an idempotency key |
| `--pick` | Choose one admitted host and run there; no eligible host means nothing runs. Reports the choice and exclusions on stderr and in JSON `placement`. Applies reservation/window, identity, disk/idle and slot filters in that order; fewest free slots wins, with `--prefer` and host name breaking ties. Picks hold no slot lease, so concurrent runs may choose the same host; use matrix `submit` when slots must be exclusive<br><br>Default: `false` |
| `--window <TZ,OPEN,CLOSE>` | With `--pick`, daily local-time window `TZ,OPEN,CLOSE`; outside it no host is contacted |
| `--min-disk-avail <SIZE>` | With `--pick`, minimum free space at `--cwd` or the home directory, e.g. `200G` or `512M` |
| `--unattended-idle-hours <N>` | With `--pick`, exclude hosts with another account's interactive session idle under N hours; `0` excludes any |
| `--prefer <PREFER>` | With `--pick`, which of equally free hosts to take<br><br>One of: `most-disk`, `least-loaded`, `coolest`, `fewest-jobs` |
| `--cwd <DIR>` | Directory on the target before the command. `~` is not expanded; use an absolute path or `$HOME/...` in the payload |
| `--script <FILE>` | Run a local script on each host instead of a command; `-` reads stdin. The body may appear in process arguments, so pass secrets with `--env`. Runs under `set -e`; maximum size 64 KiB. Files are not copied: use `sync` before `run`. With `--script`, provide only the host set |
| `--env <NAME>` | Send and export a local environment variable by name over stdin, keeping its value out of argv. Repeatable; unset names are refused. Payload stdin is consumed, so do not use with stdin-reading commands |
| `<ARGV>...` | Host set then command, or command alone with `--on`. Run flags may precede the set or follow it before `--`; put a command beginning with `-` after `--`. Command argv is preserved |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck run @work uptime
```

[Global options](#spacedeck).

### `spacedeck ping`

Check SSH reachability only

```console
$ spacedeck ping [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck ping @queues` |
| `--accept-new` | Accept and record the key of a host that has none yet.<br><br>A host whose key *changed* is still refused.<br><br>Default: `false` |
| `--wait <DURATION>` | Retry until all hosts answer or the duration expires, e.g. `90s`. Rounds are five seconds apart; the final round's exit code is returned |

Output: [JSON envelope](#output-kinds).

```console
$ spacedeck ping @all --accept-new
```

[Global options](#spacedeck).

### `spacedeck submit`

Queue a manifest's jobs onto the fleet

```console
$ spacedeck submit [OPTIONS] <MANIFEST>
```

| Option | Description |
|--------|-------------|
| `<MANIFEST>` | Path to the manifest, or `-` to read it from standard input<br><br>Required. |
| `--set <AXIS=VALUES>` | Narrow or replace one matrix axis: `--set seed=3`, `--set algo=ppo,sac`.<br><br>Only existing axes can be changed; placement remains `--on` and other manifest settings stay intact. Unknown axes are refused to avoid silently widening a sweep. |
| `--drain` | Keep placing jobs until the queue completes.<br><br>Runs here: launched jobs survive process exit, but queued work pauses. Use a persistent session and `resume` to continue later.<br><br>Default: `false` |
| `--plan` | Print the placement plan and exit without launching anything.<br><br>Disk/session policies and gangs contact hosts for current capacity and telemetry. Other matrix plans use inventory only. Gang admission is all-or-nothing, so declared capacity cannot predict whether it fits.<br><br>Default: `false` |
| `--allow-degraded` | Place onto hosts probed `degraded`, accepting a weaker cancel guarantee<br><br>Default: `false` |
| `--max-parallel <N>` | Maximum jobs this coordinated run may hold at once; callers share this cap |
| `--on <SET>` | Host-set expression, overriding the manifest's `on` |
| `--token <TOKEN>` | Idempotency token: submitting twice with the same one submits once.<br><br>Stored on a target to recover if the client dies after launch. Repeats recover the same run and may place remaining work within its shared cap; completed jobs and hooks are not replayed. |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck submit sweep.toml --token my-unique-token
```

[Global options](#spacedeck).

### `spacedeck jobs`

List fleet jobs

```console
$ spacedeck jobs [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck jobs @work` |
| `--all` | Include finished jobs<br><br>Default: `false` |
| `--no-prune` | Skip the retention cleanup that `jobs` normally runs<br><br>Default: `false` |
| `--all-users` | Include jobs from other UNIX users. Per-user leases can let accounts reserve the same GPU slots; use `strict_gpu` for machine-readable output<br><br>Default: `false` |
| `--watch` | Repeat at `--interval` until interrupted<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck jobs --json
```

[Global options](#spacedeck).

### `spacedeck job`

Show one job

```console
$ spacedeck job [OPTIONS] <ID>
```

| Option | Description |
|--------|-------------|
| `<ID>` | Job ID or unique prefix, case-insensitive. The `sd-` prefix is optional. Only prefixes search retained jobs on selected hosts<br><br>Required. |
| `--on <SET>` | Host-set expression to search<br><br>Default: `@all` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck job <id> --json
```

[Global options](#spacedeck).

### `spacedeck logs`

Print a job's log

```console
$ spacedeck logs [OPTIONS] <ID>
```

| Option | Description |
|--------|-------------|
| `<ID>` | Job ID or unique prefix, case-insensitive. The `sd-` prefix is optional. Only prefixes search retained jobs on selected hosts<br><br>Required. |
| `--on <SET>` | Host-set expression to search<br><br>Default: `@all` |
| `--stderr` | Read the error stream instead of the output stream<br><br>Default: `false` |
| `--offset <BYTES>` | Start at this byte offset<br><br>Default: `0` |
| `--follow` | Keep reading until the job ends. `tail` follows by default<br><br>Default: `false` |

Output: [NDJSON stream](#output-kinds).

```console
$ spacedeck logs <id> --offset 0 --json
```

[Global options](#spacedeck).

### `spacedeck tail`

Follow a job's log

```console
$ spacedeck tail [OPTIONS] <ID>
```

| Option | Description |
|--------|-------------|
| `<ID>` | Job ID or unique prefix, case-insensitive. The `sd-` prefix is optional. Only prefixes search retained jobs on selected hosts<br><br>Required. |
| `--on <SET>` | Host-set expression to search<br><br>Default: `@all` |
| `--stderr` | Read the error stream instead of the output stream<br><br>Default: `false` |
| `--offset <BYTES>` | Start at this byte offset<br><br>Default: `0` |
| `--follow` | Keep reading until the job ends. `tail` follows by default<br><br>Default: `false` |

Output: [NDJSON stream](#output-kinds).

```console
$ spacedeck tail <id>
```

[Global options](#spacedeck).

### `spacedeck cancel`

Stop a job

```console
$ spacedeck cancel [OPTIONS] <ID|--manifest <MANIFEST_ID>|--gang <GANG_ID>|--all-mine>
```

| Option | Description |
|--------|-------------|
| `<ID>` | Job ID or unique prefix, case-insensitive. The `sd-` prefix is optional. Only prefixes search retained jobs on selected hosts |
| `--manifest <MANIFEST_ID>` | Every job of one manifest |
| `--gang <GANG_ID>` | Every rank of one gang |
| `--all-mine` | Every job of yours that is still running.<br><br>Normally jobs live under your own `$HOME`. A configured `state_root` can be shared by accounts, so this warns before sweeping hosts that use that shared path.<br><br>Default: `false` |
| `--on <SET>` | Host-set expression to search<br><br>Default: `@all` |
| `--grace <DURATION>` | How long to wait after `SIGTERM` before escalating to `SIGKILL`: a duration such as `10s`, or bare seconds<br><br>Default: `10` |
| `--plan` | List what would be stopped, and stop nothing<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck cancel <id>
```

[Global options](#spacedeck).

### `spacedeck sync`

Run a named sync profile

```console
$ spacedeck sync [OPTIONS] <PROFILE>
```

| Option | Description |
|--------|-------------|
| `<PROFILE>` | Profile name, as declared under `[sync.<name>]`<br><br>Required. |
| `--on <SET>` | Host-set expression, overriding the profile's own endpoint |
| `--plan` | Show `rsync --dry-run` commands without transferring files<br><br>Default: `false` |
| `--preview` | List what the sync would delete on each host, without moving anything.<br><br>Runs the dry run that `--plan` prints and reports the paths rsync would remove. No hook or verify command runs. A host whose list may be incomplete fails rather than showing a short one.<br><br>Default: `false` |
| `--watch` | Re-sync whenever a watched source changes. Push profiles only<br><br>Default: `false` |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck sync checkpoints --plan
```

[Global options](#spacedeck).

### `spacedeck copy`

Send local files to hosts without a profile

```console
$ spacedeck copy [OPTIONS] <[SET] SRC...> <DEST>...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression: where the files go. Or the first word, as in `spacedeck copy @work ./model.bin ~/models` |
| `<[SET] SRC...> <DEST>...` | The host set unless `--on` named it, then one or more local sources, then the remote destination directory.<br><br>The final path is the destination. The optional host set shares the positional list with sources so `--on` cannot consume the first source.<br><br>Required. |
| `--exclude <PATTERN>` | Patterns to skip, as `rsync` spells them |
| `--plan` | Show `rsync --dry-run` commands without transferring files. Missing local sources are reported because the real run would fail<br><br>Default: `false` |
| `--mkpath` | Create missing parents of a remote push destination<br><br>Default: `false` |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck copy @queues ~/models/policy.safetensors ~/models
```

[Global options](#spacedeck).

### `spacedeck fetch`

Fetch a path from each host without a profile

```console
$ spacedeck fetch [OPTIONS] <[SET] REMOTE> <INTO>...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression: where the files come from. Or the first word, as in `spacedeck fetch @work ~/runs/log.txt ./logs/{host}` |
| `<[SET] REMOTE> <INTO>...` | The host set unless `--on` named it, the remote path, and the local destination. Use `{host}` to keep results from hosts separate<br><br>Required. |
| `--exclude <PATTERN>` | Patterns to skip, as `rsync` spells them |
| `--plan` | Show `rsync --dry-run` commands without transferring files<br><br>Default: `false` |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck fetch @work ~/runs ~/fleet/runs/{host}
```

[Global options](#spacedeck).

### `spacedeck resume`

Resume a manifest whose queue stopped partway through

```console
$ spacedeck resume [OPTIONS] <MANIFEST-ID>
```

| Option | Description |
|--------|-------------|
| `<MANIFEST-ID>` | The manifest's name, as its `[manifest] name` gives it<br><br>Required. |
| `--run-id <RUN-ID>` | Select this exact coordinated run, even when it is the only match; unknown explicit IDs never fall back to name lookup. Omit for a unique coordinated match. Legacy state remains `--plan` only |
| `--on <SET>` | Narrow matrix placement to SET intersected with each original host constraint; never widen. Gang supervision keeps the selected run's full membership. Uncertain held permits remain counted when SET omits their pinned host.<br><br>Coordinated runs use their immutable snapshot. Legacy state supports `resume --plan` only and cannot authorize placement. |
| `--plan` | Show what would be re-queued, and exit<br><br>Default: `false` |
| `--allow-degraded` | Place onto hosts probed `degraded`<br><br>Default: `false` |
| `--max-parallel <N>` | Per-caller ceiling for new placements. May lower, never raise, the run's persisted shared cap; a lower value does not change other callers' cap |

Output: [JSON or NDJSON](#output-kinds).

```console
$ spacedeck resume <manifest-id>
```

[Global options](#spacedeck).

### `spacedeck mcp`

Serve MCP tools over stdio

```console
$ spacedeck mcp [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--stdio` | Use the stdin/stdout transport<br><br>Default: `false` |

Output: [no CLI JSON output](#output-kinds).

Human streams: stdout = `protocol`; stderr = `narration`.

```console
$ spacedeck mcp --stdio
```

[Global options](#spacedeck).

### `spacedeck tui`

Open the terminal cockpit

```console
$ spacedeck tui [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--remote <URL>` | Remote `serve` URL; use when this machine has the token but not SSH access |
| `--token <TOKEN>` | Bearer token for `--remote`. Prefer `SPACEDECK_SERVE_TOKEN`; conflicting values are refused |

Output: [no CLI JSON output](#output-kinds).

Human streams: stdout = `terminal`; stderr = `terminal`. This command hands the terminal to its interactive client.

```console
$ spacedeck tui
```

[Global options](#spacedeck).

### `spacedeck serve`

Serve the HTTP API and the web cockpit

```console
$ spacedeck serve [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--addr <ADDR>` | Listen address. Defaults to loopback; use a tailnet address for remote access<br><br>Default: `127.0.0.1:7878` |
| `--token <TOKEN>` | Required bearer token. Prefer `SPACEDECK_SERVE_TOKEN`; command-line values are visible in process lists. Conflicts are refused |
| `--readonly-token <TOKEN>` | Read-only bearer token: GET routes, `resources/read` and read-only tools; mutations are refused. Prefer `SPACEDECK_SERVE_READONLY_TOKEN` to avoid process-list exposure |
| `--cockpit <DIR>` | Browser cockpit bundle directory (build with `cargo dev build-cockpit`) |
| `--mcp-origin <ORIGIN>` | Allow a browser origin at `/mcp` (repeatable), e.g. `https://deck.example` behind a proxy. Other origins are refused; clients without `Origin` need no entry |
| `--allow-public-bind` | Allow public binding. This listener can reach every inventory host<br><br>Default: `false` |

Output: [no CLI JSON output](#output-kinds).

Human streams: stdout = `none`; stderr = `narration`.

```console
$ spacedeck serve --addr 127.0.0.1:7878
```

[Global options](#spacedeck).

### `spacedeck watch`

Supervise jobs running together as a gang

```console
$ spacedeck watch [OPTIONS] <GANG-ID>
```

| Option | Description |
|--------|-------------|
| `<GANG-ID>` | Gang ID from `submit`<br><br>Required. |
| `--run-id <RUN_ID>` | Select this run. Required when several runs share a manifest name |
| `--on <SET>` | Host-set expression to search<br><br>Default: `@all` |
| `--interval <DURATION>` | Time between polls: a duration such as `2s`, or bare seconds<br><br>Default: `2` |

Output: [NDJSON stream](#output-kinds).

```console
$ spacedeck watch <gang-id>
```

[Global options](#spacedeck).

### `spacedeck workflow`

Manage workflow leases on target hosts

```console
$ spacedeck workflow [OPTIONS] <COMMAND>
```

| Subcommand | Description |
|------------|-------------|
| [`spacedeck workflow query`](#spacedeck-workflow-query) | Read target identity and ownership. Change no state |
| [`spacedeck workflow acquire`](#spacedeck-workflow-acquire) | Acquire ownership from a private request file |
| [`spacedeck workflow renew`](#spacedeck-workflow-renew) | Extend the matching ownership lease |
| [`spacedeck workflow fence`](#spacedeck-workflow-fence) | Revoke ownership. Wait for guarded writers to stop |
| [`spacedeck workflow release`](#spacedeck-workflow-release) | Release ownership after guarded stages finish |
| [`spacedeck workflow submit`](#spacedeck-workflow-submit) | Submit a detached, zero-slot job under a lease |
| [`spacedeck workflow copy`](#spacedeck-workflow-copy) | Push an immutable source directory under a lease |

[Global options](#spacedeck).

#### `spacedeck workflow query`

Read target identity and ownership. Change no state

```console
$ spacedeck workflow query [OPTIONS] --on <HOST>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow query --on <host>
```

[Global options](#spacedeck).

#### `spacedeck workflow acquire`

Acquire ownership from a private request file

```console
$ spacedeck workflow acquire [OPTIONS] --on <HOST> --request <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |
| `--request <FILE>` | Private JSON acquisition request, capped at 64 KiB<br><br>Required. |
| `--plan` | Create a plan token without changing target state<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this request with the plan token |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow acquire --on <host> --request request.json --plan
```

[Global options](#spacedeck).

#### `spacedeck workflow renew`

Extend the matching ownership lease

```console
$ spacedeck workflow renew [OPTIONS] --on <HOST> --lease <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context` file, max 64 KiB<br><br>Required. |
| `--ttl-seconds <SECONDS>` | New idle lease duration in seconds<br><br>Default: `300` |
| `--plan` | Create a plan token without changing target state<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this request with the plan token |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow renew --on <host> --lease lease.json --plan
```

[Global options](#spacedeck).

#### `spacedeck workflow fence`

Revoke ownership. Wait for guarded writers to stop

```console
$ spacedeck workflow fence [OPTIONS] --on <HOST> --lease <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context` file, max 64 KiB<br><br>Required. |
| `--plan` | Create a plan token without changing target state<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this request with the plan token |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow fence --on <host> --lease lease.json --plan
```

[Global options](#spacedeck).

#### `spacedeck workflow release`

Release ownership after guarded stages finish

```console
$ spacedeck workflow release [OPTIONS] --on <HOST> --lease <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context` file, max 64 KiB<br><br>Required. |
| `--plan` | Create a plan token without changing target state<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this request with the plan token |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow release --on <host> --lease lease.json --plan
```

[Global options](#spacedeck).

#### `spacedeck workflow submit`

Submit a detached, zero-slot job under a lease

```console
$ spacedeck workflow submit [OPTIONS] --on <HOST> --lease <FILE> --stage <ID> <ARGV>...
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context` file, max 64 KiB<br><br>Required. |
| `--stage <ID>` | Stable stage ID for target supervision and job attribution<br><br>Required. |
| `--job-id <JOB_ID>` | Optional job ID for lost-response reconciliation |
| `--external-work` | Mark external work. Completion requires exit 0 and a quiet descendant tree. Failures, interruption, controller loss or reboot stay indeterminate without daemon-specific proof<br><br>Default: `false` |
| `<ARGV>...` | Command argv. Put `--` before a command whose first word starts `-`<br><br>Required. |
| `--plan` | Create a plan token without changing target state<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this request with the plan token |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow submit --on <host> --lease lease.json --stage verify --plan -- true
```

[Global options](#spacedeck).

#### `spacedeck workflow copy`

Push an immutable source directory under a lease

```console
$ spacedeck workflow copy [OPTIONS] --on <HOST> --lease <FILE> --stage <ID> --source <DIR> --destination <PATH>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host. Refuse host sets and external names<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context` file, max 64 KiB<br><br>Required. |
| `--stage <ID>` | Stable stage ID for target supervision<br><br>Required. |
| `--source <DIR>` | Immutable local source directory<br><br>Required. |
| `--destination <PATH>` | Target destination directory<br><br>Required. |
| `--plan` | Create a plan token without changing target state<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Confirm this request with the plan token |

Output: [JSON object](#output-kinds).

```console
$ spacedeck workflow copy --on <host> --lease lease.json --stage source --source ./source --destination /tmp/workflow-source --plan
```

[Global options](#spacedeck).

### `spacedeck sessions`

List terminal sessions by host

```console
$ spacedeck sessions [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck sessions @work` |
| `--all` | Include exited sessions. Zellij keeps them, so they can accumulate<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck sessions @work --json
```

[Global options](#spacedeck).

### `spacedeck peek`

Read a session pane without attaching

```console
$ spacedeck peek [OPTIONS] <HOST/SESSION>
```

| Option | Description |
|--------|-------------|
| `<HOST/SESSION>` | The session, as `<host>/<session>`<br><br>Required. |
| `--lines <N>` | How many lines of the pane to return<br><br>Default: `200` |
| `--backend <NAME>` | Choose a multiplexer when both backends have this session name |

Output: [NDJSON stream](#output-kinds).

```console
$ spacedeck peek <host>/<session> --json
```

[Global options](#spacedeck).

### `spacedeck watch-session`

Print a session pane when it changes

```console
$ spacedeck watch-session [OPTIONS] <HOST/SESSION>
```

| Option | Description |
|--------|-------------|
| `<HOST/SESSION>` | The session, as `<host>/<session>`<br><br>Required. |
| `--lines <N>` | How many lines of the pane to return<br><br>Default: `200` |
| `--backend <NAME>` | Choose a multiplexer when both backends have this session name |

Output: [NDJSON stream](#output-kinds).

```console
$ spacedeck watch-session <host>/<session>
```

[Global options](#spacedeck).

### `spacedeck attach`

Print the session attach command

```console
$ spacedeck attach [OPTIONS] <HOST[/SESSION]>
```

| Option | Description |
|--------|-------------|
| `<HOST[/SESSION]>` | The session, as `<host>` or `<host>/<session>`<br><br>Required. |
| `--exec` | Run the printed command instead of printing it<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

Human streams: stdout = `answer`; stderr = `narration`. On successful `--exec`, this command replaces itself with its interactive client, which owns stdout and stderr; if replacement fails under `--json`, the CLI emits one normal error envelope.

```console
$ spacedeck attach <host> --json
```

[Global options](#spacedeck).

### `spacedeck shell`

Open an SSH shell on one host.

`--json` prints the `ssh` argv without running it. Without `--json`, this process becomes `ssh` and returns its exit code (255 on connection failure).

```console
$ spacedeck shell [OPTIONS] <HOST>
```

| Option | Description |
|--------|-------------|
| `<HOST>` | The host, by its inventory name<br><br>Required. |

Output: [JSON object](#output-kinds).

Human streams: stdout = `terminal`; stderr = `terminal`. This command hands the terminal to its interactive client.

```console
$ spacedeck shell edge --json
```

[Global options](#spacedeck).

### `spacedeck history`

Fleet actions, newest first

```console
$ spacedeck history [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--limit <N>` | How many records to show<br><br>Default: `20` |
| `--host <HOST>` | Only records naming this host.<br><br>Match hosts actually reached, not the typed set expression. |
| `--action <VERB>` | Only this verb |
| `--plans` | Include planned actions (omitted by default)<br><br>Default: `false` |
| `--all-actors` | Every actor, not only this one<br><br>Default: `false` |
| `--replay <ID>` | Replay by ID or unique prefix. `run` keeps its command, cwd, env names and host set unless `--on` replaces it. `submit` rereads its manifest and refuses changes. Inline scripts cannot be replayed. Records name their source |
| `--on <SET>` | Host-set expression for the replay, in place of the record's |
| `--plan` | Show what the replay would run, and exit<br><br>Default: `false` |
| `--prune` | Prune old history, ledger and usage records. Shows the plan; deletes only with `--yes`<br><br>Default: `false` |
| `--older-than <SPAN>` | How far back to keep, as a duration such as `90d`, `12h` or `30m`<br><br>Default: `90d` |
| `--yes` | Perform the deletion<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck history --limit 10 --json
```

[Global options](#spacedeck).

### `spacedeck usage`

Recent verb counts, when enabled

```console
$ spacedeck usage [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--days <N>` | How many days back to count, today included<br><br>Default: `30` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck usage --days 30 --json
```

[Global options](#spacedeck).

### `spacedeck ledger`

Observed slot-hours by manifest, actor or host

```console
$ spacedeck ledger [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--days <N>` | How many days back to total, today included<br><br>Default: `30` |
| `--by <BY>` | What to total by<br><br>One of: `manifest`, `actor`, `host`<br><br>Default: `manifest` |
| `--jobs` | List every line instead of totalling them<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck ledger --by host --json
```

[Global options](#spacedeck).

### `spacedeck doctor`

Show this machine's configuration, state, agent, activity and hosts

```console
$ spacedeck doctor [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--no-probe` | Skip host probes and check this machine only<br><br>Default: `false` |
| `--on <SET>` | Host-set expression to probe (defaults to every eligible host) |
| `<SET>` | Host set as the first word instead of `--on` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck doctor --no-probe
```

[Global options](#spacedeck).

### `spacedeck wake`

Send the wake-on-LAN packet to hosts that have a `mac`

```console
$ spacedeck wake [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `<SET>` | Host set to wake; each host needs a `mac` |
| `--on <SET>` | Host set as a flag |
| `--via <SET>` | Relay set when this machine is not on the targets' LAN. Relays need `python3`. Spacedeck checks them in order and stops before sending packets if one is unavailable |

Output: [JSON object](#output-kinds).

```console
$ spacedeck wake relay01 --via edge
```

[Global options](#spacedeck).

### `spacedeck schema`

Print CLI arguments, defaults, output schemas, exit codes and examples as JSON.

Also available as MCP resource `spacedeck://schema` and `GET /api/v1/schema` on `serve`.

```console
$ spacedeck schema [OPTIONS]
```

Output: [JSON object](#output-kinds).

```console
$ spacedeck schema
```

[Global options](#spacedeck).

### `spacedeck config`

Inspect and validate the configuration

```console
$ spacedeck config [OPTIONS] <COMMAND>
```

| Subcommand | Description |
|------------|-------------|
| [`spacedeck config check`](#spacedeck-config-check) | Validate the configuration and report what it describes |
| [`spacedeck config sets`](#spacedeck-config-sets) | List accepted host names, `@groups` and `%tags`, one per line |
| [`spacedeck config profiles`](#spacedeck-config-profiles) | List the sync profile names |
| [`spacedeck config hosts`](#spacedeck-config-hosts) | List the inventory hosts |
| [`spacedeck config print`](#spacedeck-config-print) | Print the configuration as spacedeck understands it |
| [`spacedeck config init`](#spacedeck-config-init) | Propose an inventory from `~/.ssh/config` |
| [`spacedeck config token-migration-plan`](#spacedeck-config-token-migration-plan) | Scan legacy token authorities and print a read-only migration plan |

[Global options](#spacedeck).

#### `spacedeck config check`

Validate the configuration and report what it describes

```console
$ spacedeck config check [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--no-probe` | Check the file only; skip host capability probes<br><br>Default: `false` |
| `--on <SET>` | Host-set expression to probe (defaults to every eligible host) |
| `<SET>` | Host set as the first word instead of `--on` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck config check --no-probe
```

[Global options](#spacedeck).

#### `spacedeck config sets`

List accepted host names, `@groups` and `%tags`, one per line

```console
$ spacedeck config sets [OPTIONS]
```

Output: [JSON object](#output-kinds).

```console
$ spacedeck config sets --json
```

[Global options](#spacedeck).

#### `spacedeck config profiles`

List the sync profile names

```console
$ spacedeck config profiles [OPTIONS]
```

Output: [JSON object](#output-kinds).

```console
$ spacedeck config profiles --json
```

[Global options](#spacedeck).

#### `spacedeck config hosts`

List the inventory hosts

```console
$ spacedeck config hosts [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression to filter by<br><br>Default: `@all` |
| `<SET>` | Host set as the first word instead of `--on` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck config hosts @work --json
```

[Global options](#spacedeck).

#### `spacedeck config print`

Print the configuration as spacedeck understands it

```console
$ spacedeck config print [OPTIONS]
```

Output: [JSON object](#output-kinds).

```console
$ spacedeck config print --json
```

[Global options](#spacedeck).

#### `spacedeck config init`

Propose an inventory from `~/.ssh/config`

```console
$ spacedeck config init [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--ssh-config <PATH>` | Where to read SSH configuration from |
| `--write` | Write to the config path; refuse to overwrite an existing file<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck config init --write
```

[Global options](#spacedeck).

#### `spacedeck config token-migration-plan`

Scan legacy token authorities and print a read-only migration plan

```console
$ spacedeck config token-migration-plan [OPTIONS] --legacy-authority <HOST> --namespace <NAMESPACE>
```

| Option | Description |
|--------|-------------|
| `--legacy-authority <HOST>` | Exact inventory name of a legacy authority; repeat for every authority<br><br>Required. |
| `--namespace <NAMESPACE>` | Legacy claim namespace; must match the configured destination<br><br>Required. |
| `--writers-fenced` | Attest that every legacy writer has already been fenced by the operator.<br><br>This command does not fence writers or perform cutover. Omission refuses the request before contacting an authority.<br><br>Default: `false` |

Output: [JSON object](#output-kinds).

```console
$ spacedeck config token-migration-plan --legacy-authority old-a --legacy-authority old-b --namespace fleet --writers-fenced --json
```

[Global options](#spacedeck).

### `spacedeck plans`

List or revoke the plan tokens waiting to be confirmed

```console
$ spacedeck plans [OPTIONS] <COMMAND>
```

| Subcommand | Description |
|------------|-------------|
| [`spacedeck plans list`](#spacedeck-plans-list) | List tokens that can still be confirmed |
| [`spacedeck plans revoke`](#spacedeck-plans-revoke) | Revoke a token |

[Global options](#spacedeck).

#### `spacedeck plans list`

List tokens that can still be confirmed

```console
$ spacedeck plans list [OPTIONS]
```

Output: [JSON object](#output-kinds).

```console
$ spacedeck plans list --json
```

[Global options](#spacedeck).

#### `spacedeck plans revoke`

Revoke a token

```console
$ spacedeck plans revoke [OPTIONS] <TOKEN>
```

| Option | Description |
|--------|-------------|
| `<TOKEN>` | Token ID from the plan<br><br>Required. |

Output: [JSON object](#output-kinds).

```console
$ spacedeck plans revoke <token>
```

[Global options](#spacedeck).

### `spacedeck completions`

Print a shell's tab-completion script

```console
$ spacedeck completions [OPTIONS] <SHELL>
```

| Option | Description |
|--------|-------------|
| `<SHELL>` | Shell to generate completions for<br><br>One of: `bash`, `elvish`, `fish`, `powershell`, `zsh`<br><br>Required. |

Output: [plain text](#output-kinds).

```console
$ spacedeck completions fish
```

[Global options](#spacedeck).

## Output kinds

`spacedeck schema` assigns one output kind to each verb. `output.shape` names a key in `shapes`. A `null` value means no JSON Schema is published.

In human-readable output, stdout carries the `answer` and stderr carries `narration`. Commands list any exceptions.

| Kind | Meaning |
|------|---------|
| `either` | A JSON result under `--json` whose verb-specific fields are not published as JSON Schema, or NDJSON `stream_event` objects when streaming; `run --stream` selects NDJSON without requiring `--json`. |
| `envelope` | One result envelope under `--json`, matching the verb's `output.shape`; human-oriented output otherwise. |
| `json` | A JSON object under `--json` carrying `schema`, `ok`, `command` and verb-specific fields, which are not published as JSON Schema. |
| `ndjson` | One JSON object per line under `--json`, each matching the verb's `output.shape`; human-oriented output otherwise. |
| `none` | No CLI JSON result mode; the command owns a terminal, protocol or listener. |
| `text` | Text for a person or a shell; `--json` does not apply. |

## Submit and resume drain events

With `--json`, `submit` and `resume` print these progress objects as NDJSON, one per line. Every object has `schema` (`spacedeck/v1`) and `type`; `run_id` is present when the drain has coordinated lineage.

| `type` | Other fields |
|--------|--------------|
| `held` | `reason` |
| `waiting` | `index`, `reason` |
| `job_placed` | `job_id`, `host`, `tag` (nullable) |
| `job_finished` | `job_id`, `host`, `tag` (nullable), `status` |

<!-- End auto-generated cli -->

## Exit codes

Per-host command statuses are separate from spacedeck's exit status; see [Errors and exit codes](errors.md).
