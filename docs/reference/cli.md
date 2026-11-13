# CLI reference

Every command, flag and default of the `spacedeck` binary.

**This page is generated.** The region below is written by
`cargo dev generate-all --mode write` from the document `spacedeck schema`
prints, which is itself `spacedeck_cli::Cli` walked through
`clap::CommandFactory` — the same type the binary parses with. A flag appears
here because clap knows about it, not because anyone remembered; what a verb
prints and its example come from the same document. CI runs `--mode check`, so
a page that has drifted from the code is a red build.

Two things are deliberately absent: the `help` subcommand clap synthesises, which
is not one of spacedeck's, and anything marked `hide`, which `--help` does not
show either.

Editing anything between the pragmas is pointless — the next generation
overwrites it. Everything outside them is prose, and survives.

<!-- Begin auto-generated cli -->

## `spacedeck`

Command deck for a personal compute fleet: run, queue, sync and watch over SSH, with nothing installed on the hosts

```console
$ spacedeck [OPTIONS] [COMMAND]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |
| `-V, --version` | Print version |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck status`](#spacedeck-status) | Fleet snapshot: reachability, load, capacity |
| [`spacedeck gpus`](#spacedeck-gpus) | GPU-focused view of the same data. GPU-less hosts are simply absent |
| [`spacedeck run`](#spacedeck-run) | Run a command on a set of hosts |
| [`spacedeck ping`](#spacedeck-ping) | Check transport-level reachability, and nothing else |
| [`spacedeck submit`](#spacedeck-submit) | Queue a manifest's jobs onto the fleet |
| [`spacedeck jobs`](#spacedeck-jobs) | List jobs across the fleet |
| [`spacedeck job`](#spacedeck-job) | Show one job |
| [`spacedeck logs`](#spacedeck-logs) | Print a job's log |
| [`spacedeck tail`](#spacedeck-tail) | Follow a job's log |
| [`spacedeck cancel`](#spacedeck-cancel) | Stop a job |
| [`spacedeck sync`](#spacedeck-sync) | Run a named sync profile |
| [`spacedeck copy`](#spacedeck-copy) | Send local files to a host set, without a profile |
| [`spacedeck fetch`](#spacedeck-fetch) | Bring a path back from each host, without a profile |
| [`spacedeck resume`](#spacedeck-resume) | Re-adopt a half-drained manifest |
| [`spacedeck mcp`](#spacedeck-mcp) | Serve the MCP tool interface to callers |
| [`spacedeck tui`](#spacedeck-tui) | Open the terminal cockpit |
| [`spacedeck serve`](#spacedeck-serve) | Serve the HTTP API and the web cockpit |
| [`spacedeck watch`](#spacedeck-watch) | Attach supervision to a running gang |
| [`spacedeck workflow`](#spacedeck-workflow) | Acquire and use target-owned host workflow leases |
| [`spacedeck sessions`](#spacedeck-sessions) | List the terminal sessions on each host |
| [`spacedeck peek`](#spacedeck-peek) | Read a session's visible pane without attaching to it |
| [`spacedeck watch-session`](#spacedeck-watch-session) | Follow a session's pane, printing it when it changes |
| [`spacedeck attach`](#spacedeck-attach) | Print the command that attaches a terminal to a session |
| [`spacedeck shell`](#spacedeck-shell) | Open an interactive shell on one host, or print its `ssh` argv with `--json` |
| [`spacedeck history`](#spacedeck-history) | What was run against the fleet, newest first |
| [`spacedeck usage`](#spacedeck-usage) | Which verbs have been used lately, if counting is enabled |
| [`spacedeck ledger`](#spacedeck-ledger) | Slot-hours per manifest, actor or host, as the drain client saw them |
| [`spacedeck doctor`](#spacedeck-doctor) | Explain this machine: configuration, state, agent, trail, hosts |
| [`spacedeck wake`](#spacedeck-wake) | Send the wake-on-LAN packet to hosts that have a `mac` |
| [`spacedeck schema`](#spacedeck-schema) | Describe this command line as one JSON document |
| [`spacedeck config`](#spacedeck-config) | Inspect and validate the configuration |
| [`spacedeck plans`](#spacedeck-plans) | List or revoke the plan tokens waiting to be confirmed |
| [`spacedeck completions`](#spacedeck-completions) | Print a shell's tab-completion script |

### `spacedeck status`

Fleet snapshot: reachability, load, capacity

```console
$ spacedeck status [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`, such as `@work` |
| `--free` | Show only hosts that look like placement candidates<br><br>Default: `false` |
| `--watch` | Keep sampling, emitting NDJSON until interrupted.<br><br>An interval shorter than `defaults.sampler_ttl` is served from the sampler cache rather than re-probing, and each object carries how old its measurement is.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--last` | Print the last sweep's one-line summary from the ring, without asking the fleet.<br><br>`status` only. For a prompt: `▲16 ▼2 ●3` — hosts up, hosts down, GPUs busy — and nothing at all when the last sweep is older than ten minutes, so a stale number is never shown as a current one.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck status @work --json
```

### `spacedeck gpus`

GPU-focused view of the same data. GPU-less hosts are simply absent.

A host that could not be reached is not one of them: the probe established nothing about it, so it is listed as unreachable and counted in the exit code rather than quietly dropped.

```console
$ spacedeck gpus [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`, such as `@work` |
| `--free` | Show only hosts that look like placement candidates<br><br>Default: `false` |
| `--watch` | Keep sampling, emitting NDJSON until interrupted.<br><br>An interval shorter than `defaults.sampler_ttl` is served from the sampler cache rather than re-probing, and each object carries how old its measurement is.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--idle <DURATION>` | List the GPUs that stayed idle through this window, e.g. `24h`.<br><br>`gpus` only. Read from the telemetry ring under the state directory, which every `status`, `gpus` and cockpit refresh appends to; no host is contacted. A card is idle when every sample that saw it in the window was at or under `--idle-threshold`, and each row says how many samples that was — there is no daemon, so the window is only as dense as the sweeps that were run. |
| `--procs` | Name the processes holding each GPU: pid, user, command and memory.<br><br>`gpus` only. Read from the same sweep as the table above — one `nvidia-smi --query-compute-apps` and one `ps` per host, in the probe that was already running — so it costs no extra round trip. Includes processes spacedeck did not start, which is the point: `strict_gpu` refuses a slot when a foreign process holds the card, and this is how to see whose it is. A host with no GPU prints nothing.<br><br>Default: `false` |
| `--idle-threshold <PCT>` | Utilisation at or under this percentage counts as idle<br><br>Default: `5` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck gpus --free --json
```

### `spacedeck run`

Run a command on a set of hosts

```console
$ spacedeck run [OPTIONS] [ARGV]...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression, such as `@work`, `queue[1-10]` or `%gpu!edge`.<br><br>A flag, or the first word: `spacedeck run @work uptime` and `spacedeck run --on @work -- uptime` are the same command. |
| `--stream` | Emit one NDJSON object per line as output arrives, rather than folding at the end<br><br>Default: `false` |
| `--collect` | Gather all output and fold identical answers together. The default<br><br>Default: `false` |
| `--no-fold` | Print every host's output separately instead of folding identical ones<br><br>Default: `false` |
| `--diff` | Show every answer as a diff against the fleet's majority answer.<br><br>The reference is the largest fold, ties going to the one that exited 0; every other fold is a unified diff against it under its rangeset. The drift verb: `run --diff @work -- cat /etc/os-release` prints the host that differs and nothing else. Under `--json` the envelope carries `reference` and `diffs`.<br><br>Default: `false` |
| `--timeout <DURATION>` | Give up on a host after this long, e.g. `30s` |
| `--retries <RETRIES>` | Retry a host that was unreachable this many times<br><br>Default: `0` |
| `--max-concurrent <N>` | Most hosts to operate on at once |
| `--plan` | Show what would run, and exit.<br><br>The plan prints the command's argv verbatim. Credentials included as command arguments are therefore visible in the plan and process list; carry them by name with `--env NAME` instead. That sends the value over stdin, keeps it out of argv, and records only the variable name.<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted by another face.<br><br>A plan is the confirmation rail the MCP and HTTP faces put in front of a wide call: the first call answers with a summary and a token, and the second executes it. The token names the hosts and the arguments it approved, so it authorises *that* call and no other, and it is spent whether or not it is accepted.<br><br>Not `--token`, which is taken: that is `submit`'s fleet-wide idempotency key, a different thing that must not be overloaded. |
| `--pick` | Run on one host chosen from the set instead of on all of them.<br><br>The choice is a matrix job's placement for one slot. A weekday reservation and `--window` come first, then a pinned identity, then `--min-disk-avail` and `--unattended-idle-hours`, then a free slot; among the hosts left, the one with the fewest free slots wins, `--prefer` breaking a tie and then the host name. The chosen host and every excluded one are named on stderr, and under `--json` in the envelope's `placement`. With no host admitted nothing runs, and the refusal is `no_eligible_host` with the exclusions. `run` holds no slot lease, so two picks at once can choose the same host; work that must not share one belongs in a matrix `submit`.<br><br>Default: `false` |
| `--window <TZ,OPEN,CLOSE>` | With `--pick`, a daily window the pick must fall in, as `TZ,HH:MM,HH:MM`: `Europe/Paris,22:00,06:00` opens at 22:00 and closes at 06:00 local time. Outside it every host is excluded and none is contacted |
| `--min-disk-avail <SIZE>` | With `--pick`, the free disk space a host needs where the command runs (`--cwd`, else the home directory), as `200G` or `512M` |
| `--unattended-idle-hours <N>` | With `--pick`, exclude a host where another account's interactive session has been idle for less than N hours; `0` excludes a host with any such session |
| `--prefer <PREFER>` | With `--pick`, which of equally free hosts to take<br><br>One of: `most-disk`, `least-loaded`, `coolest`, `fewest-jobs` |
| `--cwd <DIR>` | Directory to enter on the target before running the command.<br><br>Manifests have had this since the job engine landed; `run` did not, so the everyday case needed an `sh -c 'cd … && …'` wrapper — which is the shell-string form the design exists to make unnecessary, reintroduced by hand.<br><br>The path is quoted, so a `~` is not expanded: an unexpanded tilde fails loudly, whereas an unquoted path containing a space fails silently and strangely. Write `$HOME/...` inside a payload, or an absolute path here. |
| `--script <FILE>` | A local shell script to run on every host, in place of a command.<br><br>`-` reads it from standard input. The text is embedded in the rendered remote command, so the script body can appear in process arguments. Pass secrets with `--env` rather than embedding them in the script. The script runs under `set -e`, so its first failing line is its exit status. Nothing is copied to the target: a script that needs files there is a `sync` profile followed by a `run`. The same ceiling as a command applies, 64 KiB, because the wire carries the whole rendered script inside one argument.<br><br>With `--script` the line carries the host set and nothing after it. |
| `--env <NAME>` | Carry a variable from this environment to the job, by name.<br><br>`--env TOKEN` sends the value of `$TOKEN` as it is here. The value travels as channel data on standard input and is exported by a prologue on the target, so it appears in no argv on either machine — the remote command line is world-readable `/proc/<pid>/cmdline`, and this is the flag that stays out of it.<br><br>Repeatable. A name that is not set here is refused rather than sent empty: a job running with a silently absent credential is the failure this flag exists to avoid.<br><br>The payload's own stdin is consumed by the prologue, so a command that reads from stdin should not be combined with this. |
| `<ARGV>...` | The host set and then the command, or only the command when `--on` named the set. Argv is preserved exactly from the first command word on. `run`'s own flags may come before the set or between the set and the command (`run @work --diff -- cat /etc/os-release`); a command whose first word starts with a dash goes after `--`, as in `run @work -- --version` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck run @work uptime
```

### `spacedeck ping`

Check transport-level reachability, and nothing else

```console
$ spacedeck ping [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck ping @queues` |
| `--accept-new` | Accept and record the key of a host that has none yet.<br><br>A host whose key *changed* is still refused.<br><br>Default: `false` |
| `--wait <DURATION>` | Keep trying until every host answers or this long has passed, e.g. `90s`; for a host that was just woken or rebooted.<br><br>Rounds are five seconds apart. The exit code is the last round's, so a host still down when the time is up is still a failure. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: one result envelope under `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck ping @all --accept-new
```

### `spacedeck submit`

Queue a manifest's jobs onto the fleet

```console
$ spacedeck submit [OPTIONS] <MANIFEST>
```

| Option | Description |
|--------|-------------|
| `<MANIFEST>` | Path to the manifest, or `-` to read it from standard input.<br><br>An agent composing a manifest had to write a file first; `-` is the shape every other tool uses for the same thing.<br><br>Required. |
| `--set <AXIS=VALUES>` | Narrow or replace one matrix axis: `--set seed=3`, `--set algo=ppo,sac`.<br><br>"5 seeds × 3 algorithms", then "seed 3 again", without editing the file. Axes only: `--on` already moves placement, and everything else a manifest says is the manifest's. An axis the manifest does not have is refused by name — an override that silently added one would run the sweep you were narrowing away from. |
| `--drain` | Run the queue to completion instead of placing what fits and returning.<br><br>The drain runs in *this* process: jobs already launched survive its death, but the queue pauses. Run it inside a session on an always-on host, and use `resume` to pick it back up.<br><br>Default: `false` |
| `--plan` | Print the placement plan and exit without launching anything.<br><br>A matrix manifest with a disk/session placement policy contacts its hosts for current capacity and telemetry. Other matrix plans use only inventory. A **gang** does contact them, because admission is all-or-nothing up front and the answer depends on how many slots are actually free — a plan drawn from declared capacity would promise an admission that then fails.<br><br>Default: `false` |
| `--allow-degraded` | Place onto hosts probed `degraded`, accepting a weaker cancel guarantee<br><br>Default: `false` |
| `--max-parallel <N>` | Maximum jobs this coordinated run may hold at once; callers share this cap |
| `--on <SET>` | Host-set expression, overriding the manifest's `on` |
| `--token <TOKEN>` | Idempotency token: submitting twice with the same one submits once.<br><br>The token's record lives on a target, not here, because the case it exists for is a client that died between launching and recording. A repeat recovers the same run and its results, and may place remaining work within its shared cap. It does not replay completed members or completed hooks. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck submit sweep.toml --token my-unique-token
```

### `spacedeck jobs`

List jobs across the fleet

```console
$ spacedeck jobs [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck jobs @work` |
| `--all` | Include jobs that have already finished.<br><br>Off by default because finished jobs leave the active index, so listing them means reading job directories rather than one index per host.<br><br>Default: `false` |
| `--no-prune` | Do not prune old finished job directories while listing.<br><br>This is for read-only planning and inspection paths that must not mutate target retention. Ordinary `jobs` keeps the configured retention sweep.<br><br>Default: `false` |
| `--all-users` | Also list jobs belonging to other UNIX users on each host.<br><br>The slot lease is per user, so on a machine shared under separate accounts two people can hold a lease on the same GPU and both be right. This is the human answer to "who else is on this box"; the mechanical one is `strict_gpu`.<br><br>Default: `false` |
| `--watch` | Keep listing until interrupted.<br><br>`status` has had this since the sampler landed; `jobs` did not, so following a drain from a second terminal meant a `watch` loop around the verb — which re-resolves the inventory and reopens a connection every tick. Same flag, same interval, same NDJSON-per-tick shape under `--json`.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck jobs --json
```

### `spacedeck job`

Show one job

```console
$ spacedeck job [OPTIONS] <ID>
```

| Option | Description |
|--------|-------------|
| `<ID>` | The job id, or enough of its start to name one job.<br><br>A prefix is matched against the jobs the fleet holds, so `sd-01M1EG` works where the whole twenty-nine characters were the only accepted spelling. The `sd-` is optional and case does not matter. A prefix costs a walk of every retained job on every host in the set; a whole id costs nothing.<br><br>Required. |
| `--on <SET>` | Host-set expression to search. Defaults to `@all`<br><br>Default: `@all` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck job <id> --json
```

### `spacedeck logs`

Print a job's log

```console
$ spacedeck logs [OPTIONS] <ID>
```

| Option | Description |
|--------|-------------|
| `<ID>` | The job id, or enough of its start to name one job.<br><br>A prefix is matched against the jobs the fleet holds, so `sd-01M1EG` works where the whole twenty-nine characters were the only accepted spelling. The `sd-` is optional and case does not matter. A prefix costs a walk of every retained job on every host in the set; a whole id costs nothing.<br><br>Required. |
| `--on <SET>` | Host-set expression to search. Defaults to `@all`<br><br>Default: `@all` |
| `--stderr` | Read the error stream instead of the output stream<br><br>Default: `false` |
| `--offset <BYTES>` | Start at this byte offset<br><br>Default: `0` |
| `--follow` | Keep reading until the job ends<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: an NDJSON stream under `--json`; human-oriented output otherwise.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck logs <id> --offset 0 --json
```

### `spacedeck tail`

Follow a job's log

```console
$ spacedeck tail [OPTIONS] <ID>
```

| Option | Description |
|--------|-------------|
| `<ID>` | The job id, or enough of its start to name one job.<br><br>A prefix is matched against the jobs the fleet holds, so `sd-01M1EG` works where the whole twenty-nine characters were the only accepted spelling. The `sd-` is optional and case does not matter. A prefix costs a walk of every retained job on every host in the set; a whole id costs nothing.<br><br>Required. |
| `--on <SET>` | Host-set expression to search. Defaults to `@all`<br><br>Default: `@all` |
| `--stderr` | Read the error stream instead of the output stream<br><br>Default: `false` |
| `--offset <BYTES>` | Start at this byte offset<br><br>Default: `0` |
| `--follow` | Keep reading until the job ends<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: an NDJSON stream under `--json`; human-oriented output otherwise.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck tail <id>
```

### `spacedeck cancel`

Stop a job

```console
$ spacedeck cancel [OPTIONS] <ID|--manifest <MANIFEST_ID>|--gang <GANG_ID>|--all-mine>
```

| Option | Description |
|--------|-------------|
| `<ID>` | The job id, or enough of its start to name one job.<br><br>A prefix is matched against the jobs the fleet holds, so `sd-01M1EG` works where the whole twenty-nine characters were the only accepted spelling. The `sd-` is optional and case does not matter. A prefix costs a walk of every retained job on every host in the set; a whole id costs nothing. |
| `--manifest <MANIFEST_ID>` | Every job of one manifest |
| `--gang <GANG_ID>` | Every rank of one gang |
| `--all-mine` | Every job of yours that is still running.<br><br>"Yours" is not a filter but a fact about where the state lives: the job tree is under your own `$HOME` on each host, so another operator's jobs are not reachable from here at all. `jobs --all-users` is what sees theirs, and it cannot stop them either.<br><br>That reasoning holds for the default location and only for it. A configured `state_root` — the escape hatch, whose stated use is pointing the tree at local scratch on an NFS-home fleet — is one path two accounts can share, and then "everything under it is mine" stops being true. This warns when it is about to sweep such a host rather than repeating the claim.<br><br>Default: `false` |
| `--on <SET>` | Host-set expression to search. Defaults to `@all`<br><br>Default: `@all` |
| `--grace <DURATION>` | How long to wait after `SIGTERM` before escalating to `SIGKILL`: a duration such as `10s`, or bare seconds<br><br>Default: `10` |
| `--plan` | List what would be stopped, and stop nothing<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck cancel <id>
```

### `spacedeck sync`

Run a named sync profile

```console
$ spacedeck sync [OPTIONS] <PROFILE>
```

| Option | Description |
|--------|-------------|
| `<PROFILE>` | Profile name, as declared under `[sync.<name>]`<br><br>Required. |
| `--on <SET>` | Host-set expression, overriding the profile's own endpoint |
| `--plan` | Show the `rsync --dry-run` invocations, without moving anything.<br><br>A local source that does not exist is named, because the real run would fail on it.<br><br>Default: `false` |
| `--preview` | List what the sync would delete on each host, without moving anything.<br><br>Runs the dry run that `--plan` prints and reports the paths rsync would remove. No hook or verify command runs. A host whose list may be incomplete fails rather than showing a short one.<br><br>Default: `false` |
| `--watch` | Re-sync whenever a watched source changes. Push profiles only<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck sync checkpoints --plan
```

### `spacedeck copy`

Send local files to a host set, without a profile

```console
$ spacedeck copy [OPTIONS] <[SET] SRC...> <DEST>...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression: where the files go. Or the first word, as in `spacedeck copy @work ./model.bin ~/models` |
| `<[SET] SRC...> <DEST>...` | The host set unless `--on` named it, then one or more local sources, then the remote destination directory.<br><br>The last path is the destination, which is `cp` and `scp`'s order and `rsync`'s: a shape nobody has to look up. One positional list rather than a set and a list, because the set is optional here: two positionals would have handed the first source to the set whenever `--on` was given.<br><br>Required. |
| `--exclude <PATTERN>` | Patterns to skip, as `rsync` spells them |
| `--plan` | Show the `rsync --dry-run` invocations, without moving anything.<br><br>A local source that does not exist is named, because the real run would fail on it.<br><br>Default: `false` |
| `--mkpath` | Create missing parents of a remote push destination<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck copy @queues ~/models/policy.safetensors ~/models
```

### `spacedeck fetch`

Bring a path back from each host, without a profile

```console
$ spacedeck fetch [OPTIONS] <[SET] REMOTE> <INTO>...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression: where the files come from. Or the first word, as in `spacedeck fetch @work ~/runs/log.txt ./logs/{host}` |
| `<[SET] REMOTE> <INTO>...` | The host set unless `--on` named it, the path on each host, and the local destination. Put `{host}` in the destination to keep the hosts apart<br><br>Required. |
| `--exclude <PATTERN>` | Patterns to skip, as `rsync` spells them |
| `--plan` | Show the `rsync --dry-run` invocations, without moving anything.<br><br>A local source that does not exist is named, because the real run would fail on it.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck fetch @work ~/runs ~/fleet/runs/{host}
```

### `spacedeck resume`

Re-adopt a half-drained manifest

```console
$ spacedeck resume [OPTIONS] <MANIFEST-ID>
```

| Option | Description |
|--------|-------------|
| `<MANIFEST-ID>` | The manifest's name, as its `[manifest] name` gives it<br><br>Required. |
| `--run-id <RUN-ID>` | Select this exact coordinated run, even when it is the only match; unknown explicit IDs never fall back to name lookup. Omit for a unique coordinated match. Legacy state remains `--plan` only |
| `--on <SET>` | Narrow matrix placement to SET intersected with each original host constraint; never widen. Gang supervision keeps the selected run's full membership. Uncertain held permits remain counted when SET omits their pinned host.<br><br>Coordinated runs load their immutable snapshot from the configured authority. Legacy name-path state remains available to `resume --plan` within the selected host set, but cannot authorize placement. |
| `--plan` | Show what would be re-queued, and exit<br><br>Default: `false` |
| `--allow-degraded` | Place onto hosts probed `degraded`<br><br>Default: `false` |
| `--max-parallel <N>` | Per-caller ceiling for new placements. May lower, never raise, the run's persisted shared cap; a lower value does not change other callers' cap |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON result under `--json`, or NDJSON in machine-readable streaming mode; `run --stream` selects NDJSON without requiring `--json`.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck resume <manifest-id>
```

### `spacedeck mcp`

Serve the MCP tool interface to callers

```console
$ spacedeck mcp [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--stdio` | Speak MCP over stdin and stdout. Currently the only transport.<br><br>There is deliberately no `--http` here: one HTTP listener, and it lives in `serve`.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: no CLI JSON result mode; stream roles below describe terminal, protocol or listener ownership.

Human streams: stdout = `protocol`; stderr = `narration`.

```console
$ spacedeck mcp --stdio
```

### `spacedeck tui`

Open the terminal cockpit

```console
$ spacedeck tui [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--remote <URL>` | Drive a remote `spacedeck serve` over HTTP instead of connecting by SSH.<br><br>For a machine that has the token but not the keys — a laptop on the wrong network, a second operator, a phone. |
| `--token <TOKEN>` | Bearer token for `--remote`. Prefer `SPACEDECK_SERVE_TOKEN`.<br><br>Given both ways with different values, this is refused rather than guessed: the variable may hold a local server's token. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: no CLI JSON result mode; stream roles below describe terminal, protocol or listener ownership.

Human streams: stdout = `terminal`; stderr = `terminal`. This command hands the terminal to its interactive client.

```console
$ spacedeck tui
```

### `spacedeck serve`

Serve the HTTP API and the web cockpit

```console
$ spacedeck serve [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--addr <ADDR>` | Address to listen on. A tailnet address is the intended home<br><br>Default: `127.0.0.1:7878` |
| `--token <TOKEN>` | Bearer token every request must carry.<br><br>Prefer `SPACEDECK_SERVE_TOKEN`: an argument is visible in `/proc/<pid>/cmdline` to every other user on the machine. Both given with different values is refused, not resolved. |
| `--readonly-token <TOKEN>` | A second token that opens the reads and nothing else.<br><br>Prefer `SPACEDECK_SERVE_READONLY_TOKEN`, for the reason above. This is the token to give a phone: it authorises the `GET` routes, `resources/read` and the tools that declare themselves read-only, and every mutating route and tool refuses it with a reason. The audit trail names which token acted, so a record can be told from the operator's. |
| `--cockpit <DIR>` | Directory holding the browser cockpit bundle.<br><br>Build one with `cargo dev build-cockpit`. Without it the page says so and points at `tui --remote`, which is the same views over the same API. |
| `--mcp-origin <ORIGIN>` | A browser origin admitted to `/mcp` beside this server's own.<br><br>A request to `/mcp` that names an `Origin` is refused unless that origin is the address the request was sent to. Behind a proxy that rewrites `Host`, the page's origin is the proxy's public name: declare it here, as in `https://deck.example`. Repeat for more than one. A client that sends no `Origin`, as the MCP SDKs do, needs none. |
| `--allow-public-bind` | Bind to a public address anyway.<br><br>This listener reaches every host in the inventory, so binding it to the world is a decision that has to be made out loud.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: no CLI JSON result mode; stream roles below describe terminal, protocol or listener ownership.

Human streams: stdout = `none`; stderr = `narration`.

```console
$ spacedeck serve --addr 127.0.0.1:7878
```

### `spacedeck watch`

Attach supervision to a running gang

```console
$ spacedeck watch [OPTIONS] <GANG-ID>
```

| Option | Description |
|--------|-------------|
| `<GANG-ID>` | The stored gang identity returned by submission<br><br>Required. |
| `--run-id <RUN_ID>` | Select one coordinated run when a manifest name has several lineages |
| `--on <SET>` | Host-set expression to search. Defaults to `@all`<br><br>Default: `@all` |
| `--interval <DURATION>` | Time between polls: a duration such as `2s`, or bare seconds<br><br>Default: `2` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: an NDJSON stream under `--json`; human-oriented output otherwise.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck watch <gang-id>
```

### `spacedeck workflow`

Acquire and use target-owned host workflow leases

```console
$ spacedeck workflow [OPTIONS] <COMMAND>
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck workflow query`](#spacedeck-workflow-query) | Read target identity and current ownership without changing state |
| [`spacedeck workflow acquire`](#spacedeck-workflow-acquire) | Acquire ownership from a bounded private request file |
| [`spacedeck workflow renew`](#spacedeck-workflow-renew) | Extend the matching ownership lease |
| [`spacedeck workflow fence`](#spacedeck-workflow-fence) | Revoke the generation and wait for guarded writers to stop |
| [`spacedeck workflow release`](#spacedeck-workflow-release) | Release ownership after all guarded stages have finished |
| [`spacedeck workflow submit`](#spacedeck-workflow-submit) | Submit one zero-slot detached job under a workflow lease |
| [`spacedeck workflow copy`](#spacedeck-workflow-copy) | Push one immutable workflow source directory under a workflow lease |

#### `spacedeck workflow query`

Read target identity and current ownership without changing state

```console
$ spacedeck workflow query [OPTIONS] --on <HOST>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow query --on <host>
```

#### `spacedeck workflow acquire`

Acquire ownership from a bounded private request file

```console
$ spacedeck workflow acquire [OPTIONS] --on <HOST> --request <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--request <FILE>` | Private JSON acquisition request, capped at 64 KiB<br><br>Required. |
| `--plan` | Mint a plan token and perform no target mutation<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted for this exact request |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow acquire --on <host> --request request.json --plan
```

#### `spacedeck workflow renew`

Extend the matching ownership lease

```console
$ spacedeck workflow renew [OPTIONS] --on <HOST> --lease <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context`, capped at 64 KiB<br><br>Required. |
| `--ttl-seconds <SECONDS>` | New idle lease duration in seconds<br><br>Default: `300` |
| `--plan` | Mint a plan token and perform no target mutation<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted for this exact request |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow renew --on <host> --lease lease.json --plan
```

#### `spacedeck workflow fence`

Revoke the generation and wait for guarded writers to stop

```console
$ spacedeck workflow fence [OPTIONS] --on <HOST> --lease <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context`, capped at 64 KiB<br><br>Required. |
| `--plan` | Mint a plan token and perform no target mutation<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted for this exact request |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow fence --on <host> --lease lease.json --plan
```

#### `spacedeck workflow release`

Release ownership after all guarded stages have finished

```console
$ spacedeck workflow release [OPTIONS] --on <HOST> --lease <FILE>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context`, capped at 64 KiB<br><br>Required. |
| `--plan` | Mint a plan token and perform no target mutation<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted for this exact request |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow release --on <host> --lease lease.json --plan
```

#### `spacedeck workflow submit`

Submit one zero-slot detached job under a workflow lease

```console
$ spacedeck workflow submit [OPTIONS] --on <HOST> --lease <FILE> --stage <ID> <ARGV>...
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context`, capped at 64 KiB<br><br>Required. |
| `--stage <ID>` | Stable stage identity used by target supervision and job attribution<br><br>Required. |
| `--job-id <JOB_ID>` | Optional preassigned job id for lost-response reconciliation |
| `--external-work` | Mark this stage as external work. The target proves completion only after a normal exit 0 and descendant-tree quiescence; failure, interruption, controller loss, or reboot stays indeterminate until a daemon-specific terminal proof exists<br><br>Default: `false` |
| `<ARGV>...` | Command argv. Put `--` before a command whose first word starts `-`<br><br>Required. |
| `--plan` | Mint a plan token and perform no target mutation<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted for this exact request |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow submit --on <host> --lease lease.json --stage verify --plan -- true
```

#### `spacedeck workflow copy`

Push one immutable workflow source directory under a workflow lease

```console
$ spacedeck workflow copy [OPTIONS] --on <HOST> --lease <FILE> --stage <ID> --source <DIR> --destination <PATH>
```

| Option | Description |
|--------|-------------|
| `--on <HOST>` | Exact inventory host name. Host sets and external names are refused<br><br>Required. |
| `--lease <FILE>` | Public JSON `Context`, capped at 64 KiB<br><br>Required. |
| `--stage <ID>` | Stable stage identity used by target supervision<br><br>Required. |
| `--source <DIR>` | Immutable local workflow source directory<br><br>Required. |
| `--destination <PATH>` | Target destination directory<br><br>Required. |
| `--plan` | Mint a plan token and perform no target mutation<br><br>Default: `false` |
| `--plan-token <TOKEN>` | Spend a plan token minted for this exact request |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck workflow copy --on <host> --lease lease.json --stage source --source ./source --destination /tmp/workflow-source --plan
```

### `spacedeck sessions`

List the terminal sessions on each host

```console
$ spacedeck sessions [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck sessions @work` |
| `--all` | Include sessions that have already exited.<br><br>zellij keeps an exited session listed so it can be resurrected, and they accumulate: on the reference fleet 151 of 154 rows were dead ones, which buries the two a person is actually looking for. `jobs` already answers about the running fleet and names `--all` for the rest; this is the same bargain.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck sessions @work --json
```

### `spacedeck peek`

Read a session's visible pane without attaching to it

```console
$ spacedeck peek [OPTIONS] <HOST/SESSION>
```

| Option | Description |
|--------|-------------|
| `<HOST/SESSION>` | The session, as `<host>/<session>`<br><br>Required. |
| `--lines <N>` | How many lines of the pane to return<br><br>Default: `200` |
| `--backend <NAME>` | Which multiplexer, when a host has the same name in both.<br><br>Rarely needed: the session is found by listing, and a name that is unambiguous needs no help. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: an NDJSON stream under `--json`; human-oriented output otherwise.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck peek <host>/<session> --json
```

### `spacedeck watch-session`

Follow a session's pane, printing it when it changes

```console
$ spacedeck watch-session [OPTIONS] <HOST/SESSION>
```

| Option | Description |
|--------|-------------|
| `<HOST/SESSION>` | The session, as `<host>/<session>`<br><br>Required. |
| `--lines <N>` | How many lines of the pane to return<br><br>Default: `200` |
| `--backend <NAME>` | Which multiplexer, when a host has the same name in both |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: an NDJSON stream under `--json`; human-oriented output otherwise.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck watch-session <host>/<session>
```

### `spacedeck attach`

Print the command that attaches a terminal to a session

```console
$ spacedeck attach [OPTIONS] <HOST[/SESSION]>
```

| Option | Description |
|--------|-------------|
| `<HOST[/SESSION]>` | The session, as `<host>` or `<host>/<session>`<br><br>Required. |
| `--exec` | Run the printed command instead of printing it<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`. On successful `--exec`, this command replaces itself with its interactive client, which owns stdout and stderr; if replacement fails under `--json`, the CLI emits one normal error envelope.

```console
$ spacedeck attach <host> --json
```

### `spacedeck shell`

Open an interactive shell on one host, or print its `ssh` argv with `--json`.

Without `--json` this process becomes `ssh`, whether or not standard input is a terminal, so the exit code is `ssh`'s own — the remote shell's, or 255 when `ssh` could not connect — and not one of spacedeck's 0–4. Under `--json` nothing runs.

```console
$ spacedeck shell [OPTIONS] <HOST>
```

| Option | Description |
|--------|-------------|
| `<HOST>` | The host, by its inventory name<br><br>Required. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `terminal`; stderr = `terminal`. This command hands the terminal to its interactive client.

```console
$ spacedeck shell edge --json
```

### `spacedeck history`

What was run against the fleet, newest first

```console
$ spacedeck history [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--limit <N>` | How many records to show<br><br>Default: `20` |
| `--host <HOST>` | Only records naming this host.<br><br>Matches the hosts an action actually reached, not the expression that was typed: `--host fieldnode` finds a `run --on @work` that included it. |
| `--action <VERB>` | Only this verb |
| `--plans` | Include actions that were only planned.<br><br>Off by default: recall is for what ran. Knowing that somebody looked is part of the audit trail and is rarely part of the question "what did I run".<br><br>Default: `false` |
| `--all-actors` | Every actor, not only this one<br><br>Default: `false` |
| `--replay <ID>` | Re-run one record, by its id or a unique prefix of it.<br><br>A `run` record re-runs with the same command, working directory and environment names, against the same host set unless `--on` moves it; a `submit` record re-reads the manifest path it recorded and refuses when the file has changed since. A record whose script came in as a body (`--script inline`, the MCP and HTTP faces) is refused, because the body was never recorded and must not be. The replay is recorded with `replay_of` naming the original. |
| `--on <SET>` | Host-set expression for the replay, in place of the record's |
| `--plan` | Show what the replay would run, and exit<br><br>Default: `false` |
| `--prune` | Delete records older than the window, and the same for the ledger and the usage counter.<br><br>The trail is a record and not a control, so nothing prunes it unasked and there is no `[audit] retention_days` key: deleting the trail is a verb typed on purpose. Prints what it would remove and changes nothing until `--yes`.<br><br>Default: `false` |
| `--older-than <SPAN>` | How far back to keep, as a duration such as `90d`, `12h` or `30m`<br><br>Default: `90d` |
| `--yes` | Actually delete, rather than saying what would be deleted<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck history --limit 10 --json
```

### `spacedeck usage`

Which verbs have been used lately, if counting is enabled

```console
$ spacedeck usage [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--days <N>` | How many days back to count, today included<br><br>Default: `30` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck usage --days 30 --json
```

### `spacedeck ledger`

Slot-hours per manifest, actor or host, as the drain client saw them

```console
$ spacedeck ledger [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--days <N>` | How many days back to total, today included<br><br>Default: `30` |
| `--by <BY>` | What to total by<br><br>One of: `manifest`, `actor`, `host`<br><br>Default: `manifest` |
| `--jobs` | List every line instead of totalling them<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck ledger --by host --json
```

### `spacedeck doctor`

Explain this machine: configuration, state, agent, trail, hosts

```console
$ spacedeck doctor [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--no-probe` | Skip the per-host capability probe and report this machine only.<br><br>Probing needs the hosts; this is what to use offline.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck doctor --no-probe
```

### `spacedeck wake`

Send the wake-on-LAN packet to hosts that have a `mac`

```console
$ spacedeck wake [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `<SET>` | Host-set expression naming the hosts to wake. Each needs a `mac` |
| `--on <SET>` | The same host set as a flag, as every other set-taking verb takes it |
| `--via <SET>` | Hosts to relay the packet through, as a host-set expression, when this machine is not on the targets' LAN.<br><br>Each relay runs a `python3` one-liner that broadcasts the packet on its own network; a relay without `python3` is refused by name. Relays are checked in order, each within the connect timeout, before any packet is sent: the first unusable relay stops the wake with nothing sent. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck wake relay01 --via edge
```

### `spacedeck schema`

Describe this command line as one JSON document.

Every verb with its arguments, flags, defaults and possible values; which of the two machine-readable shapes each verb prints and the JSON Schema of those shapes; the exit codes; and one example per verb. Read it once instead of `--help` many times. The same document is the MCP resource `spacedeck://schema` and `GET /api/v1/schema` on `serve`.

```console
$ spacedeck schema [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck schema
```

### `spacedeck config`

Inspect and validate the configuration

```console
$ spacedeck config [OPTIONS] <COMMAND>
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck config check`](#spacedeck-config-check) | Validate the configuration and report what it describes |
| [`spacedeck config sets`](#spacedeck-config-sets) | List every host-set expression this configuration accepts |
| [`spacedeck config profiles`](#spacedeck-config-profiles) | List the sync profile names |
| [`spacedeck config hosts`](#spacedeck-config-hosts) | List the inventory hosts |
| [`spacedeck config print`](#spacedeck-config-print) | Print the configuration as spacedeck understands it |
| [`spacedeck config init`](#spacedeck-config-init) | Propose an inventory from `~/.ssh/config` |
| [`spacedeck config token-migration-plan`](#spacedeck-config-token-migration-plan) | Scan the complete legacy token authority set and print a read-only migration plan |

#### `spacedeck config check`

Validate the configuration and report what it describes

```console
$ spacedeck config check [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--no-probe` | Skip first-contact capability probing and only check the file.<br><br>Probing needs the hosts; this is what to use offline.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config check --no-probe
```

#### `spacedeck config sets`

List every host-set expression this configuration accepts.

Host names, `@groups` and `%tags`, one per line — what `--on` will take. Written for tab completion to read, and useful on its own for the question "what groups do I have again?".

```console
$ spacedeck config sets [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config sets --json
```

#### `spacedeck config profiles`

List the sync profile names

```console
$ spacedeck config profiles [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config profiles --json
```

#### `spacedeck config hosts`

List the inventory hosts

```console
$ spacedeck config hosts [OPTIONS] [SET]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression to filter by<br><br>Default: `@all` |
| `<SET>` | The host set as the first word instead of `--on`: `spacedeck config hosts @work` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config hosts @work --json
```

#### `spacedeck config print`

Print the configuration as spacedeck understands it

```console
$ spacedeck config print [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config print --json
```

#### `spacedeck config init`

Propose an inventory from `~/.ssh/config`

```console
$ spacedeck config init [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--ssh-config <PATH>` | Where to read SSH configuration from |
| `--write` | Write the proposal to the configuration path instead of printing it.<br><br>Refuses to overwrite an existing file. The design asks for onboarding that takes minutes, and "print this and work out where it goes yourself" is the step people get wrong; clobbering a curated inventory is the mistake that would make it worse.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config init --write
```

#### `spacedeck config token-migration-plan`

Scan the complete legacy token authority set and print a read-only migration plan

```console
$ spacedeck config token-migration-plan [OPTIONS] --legacy-authority <HOST> --namespace <NAMESPACE>
```

| Option | Description |
|--------|-------------|
| `--legacy-authority <HOST>` | Exact inventory name of an old authority; repeat for the complete old authority set<br><br>Required. |
| `--namespace <NAMESPACE>` | Existing namespace of the legacy claims; must match the configured destination<br><br>Required. |
| `--writers-fenced` | Attest that every legacy writer has already been fenced by the operator.<br><br>This command does not fence writers or perform cutover. Omission refuses the request before contacting an authority.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck config token-migration-plan --legacy-authority old-a --legacy-authority old-b --namespace fleet --writers-fenced --json
```

### `spacedeck plans`

List or revoke the plan tokens waiting to be confirmed

```console
$ spacedeck plans [OPTIONS] <COMMAND>
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck plans list`](#spacedeck-plans-list) | Show the tokens that could still be confirmed |
| [`spacedeck plans revoke`](#spacedeck-plans-revoke) | Refuse a token from here on |

#### `spacedeck plans list`

Show the tokens that could still be confirmed

```console
$ spacedeck plans list [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck plans list --json
```

#### `spacedeck plans revoke`

Refuse a token from here on

```console
$ spacedeck plans revoke [OPTIONS] <TOKEN>
```

| Option | Description |
|--------|-------------|
| `<TOKEN>` | The token, as the plan reported it<br><br>Required. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: a JSON object under `--json` carrying `schema`, `ok`, `command` and fields of its own.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck plans revoke <token>
```

### `spacedeck completions`

Print a shell's tab-completion script

```console
$ spacedeck completions [OPTIONS] <SHELL>
```

| Option | Description |
|--------|-------------|
| `<SHELL>` | The shell to generate for.<br><br>Install it where the shell looks. For fish that is `~/.config/fish/completions/spacedeck.fish`; for bash, source the output from `~/.bashrc`; for zsh, write it to a file named `_spacedeck` on `$fpath`.<br><br>One of: `bash`, `elvish`, `fish`, `powershell`, `zsh`<br><br>Required. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

Prints: text for a person or a shell; `--json` does not apply.

Human streams: stdout = `answer`; stderr = `narration`.

```console
$ spacedeck completions fish
```

## Output kinds

`spacedeck schema` gives every verb one of these output kinds. A verb's `output.shape` names the key of its JSON Schema in that document's `shapes`, and is null where none is published.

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

`spacedeck`'s exit code classifies the fan-out, never a remote command's own
status. See [`errors.md`](errors.md) for the table.
