# Configuration reference

Every key `config.toml` accepts, and what leaving it out means.

**This page is generated.** The key names, their types and their descriptions
are read out of the structs that parse the file; the default values are read out
of `Config::default()` itself, serialised rather than transcribed. A key that
gains a field without gaining a doc comment fails the generator, so this page
cannot fall behind the parser.

## Why this one is generated rather than written

`Config` and every struct beneath it carry `#[serde(deny_unknown_fields)]`. That
is deliberate — a typo in a key name should be an error and not a silently
ignored line — but it means the only two outcomes for a key are "documented
here" and "an operator meets it as a parse error". A hand-written list of keys
gets one addition behind and starts producing the second outcome.

## Where the file lives

`$XDG_CONFIG_HOME/spacedeck/config.toml`, or `~/.config/spacedeck/config.toml`
when `XDG_CONFIG_HOME` is unset. `SPACEDECK_CONFIG` overrides both, and
`--config` overrides that. `spacedeck config init` writes a first draft from
`~/.ssh/config`; `spacedeck config check` parses what is there and says what it
found.

<!-- Begin auto-generated configuration -->

## Every default, as spacedeck holds it

Serialised from `Config::default()`, so this is what an absent key means rather than a transcription of what it is supposed to mean.

```toml
[defaults]
max_concurrent = 16
connect_timeout = "15s"
handshake_timeout = "10s"
command_timeout = "0"
sampler_ttl = "5s"
ring_samples = 288
env_passthrough = []
job_retention_days = 7

[limits]
max_hosts_per_op = 64
max_jobs_per_manifest = 256
max_running_per_manifest = 8
max_tenants = 4
autoconfirm_max_hosts = 2

[hosts]

[groups]

[sync]

[hooks]
job_done = []

[tui]
refresh = "5s"
open_in = "auto"
manifest_dirs = ["~/.config/spacedeck/manifests"]
theme = "dark"

[usage]
enabled = false
```

`hosts`, `groups` and `sync` are empty above because a default configuration describes no fleet. Every key below is optional unless its description says otherwise.

## `[defaults]`

Client-wide defaults.

Parsed by `Defaults` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `user` | `String` | Login user, when neither the inventory nor `~/.ssh/config` says. |
| `max_concurrent` | `usize` | In-flight SSH operations per command. |
| `connect_timeout` | `Duration` | How long to wait for the TCP dial before calling a host unreachable.<br><br>The dial alone, which is what OpenSSH's `ConnectTimeout` bounds too. A host that does not answer it is off, so this can be short. |
| `handshake_timeout` | `Duration` | How long the SSH handshake may take after the dial succeeded.<br><br>Its own bound because a loaded machine accepts instantly and then takes its time over key exchange. Sharing `connect_timeout` made a busy host report as unreachable, and the memo then held that verdict for three times the timeout. |
| `command_timeout` | `Duration` | How long a remote command may run; zero means unlimited. |
| `sampler_ttl` | `Duration` | Telemetry cache lifetime. |
| `ring_samples` | `u32` | Samples kept per host in the telemetry ring under the state directory.<br><br>Every fresh probe — a `status` or `gpus` call, the cockpit's refresh, a placement preference's sample — appends one point per host, and the ring keeps the last this many. There is no daemon, so the window is as dense as those calls make it; `gpus --idle` says how many samples it judged from. The default holds a day of five-minute samples. Zero keeps nothing. |
| `env_passthrough` | `Vec<String>` | Environment variable names lifted from the client environment into job environments.<br><br>Values travel as channel data on stdin, never in argv. |
| `job_retention_days` | `u32` | Days a finished job's directory is kept on the target. Zero never prunes.<br><br>The architecture promises that "job dirs older than a retention window are garbage-collected on next contact", and for a long time there was no window and no collection: every target accumulated every job it had ever run, logs and all — and each directory holds the mode-0600 `env` file, so a forwarded secret sat at rest indefinitely on every machine.<br><br>Collection happens on `submit` and on `jobs`. Submit alone was not enough: a fleet nobody submits to any more is precisely the one where directories sit untouched, which is the case the window exists for. Not on the drain's own poll loop, which runs every few seconds and would pay for a sweep each time.<br><br>Whole days because the check is `find -mtime`, which is POSIX where `-mmin` is not. |
| `state_root` | `String` | Fleet-wide base directory for job state, overriding `~/.local/state`.<br><br>A per-host `state_root` wins over this. |

## `[limits]`

Blast-radius caps. A face may lower these, never raise them.

Parsed by `Limits` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `max_hosts_per_op` | `usize` | Most hosts one operation may touch.<br><br>Must exceed the fleet size, or `@all` fails by default. |
| `max_jobs_per_manifest` | `usize` | Most jobs a manifest may expand to. |
| `max_running_per_manifest` | `usize` | Most jobs from one manifest that may run at once. |
| `max_tenants` | `usize` | Cap on zero-slot coordinator jobs per host. |
| `autoconfirm_max_hosts` | `usize` | Host count at or below which the MCP face skips plan-then-confirm. |

## `[hosts.<name>]`

One `hosts.*` block, as written.

Parsed by `HostSpec` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `addr` | `String` | How *this client* reaches the host: a name, a tailscale name, an IP, or an `~/.ssh/config` Host alias. May itself be a rangeset. |
| `peer_addr` | `String` | How *other targets* reach the host, for gang rendezvous.<br><br>This is a genuinely different question from `addr`: the client may reach the Queues over a tailnet while the workers must use `192.0.2.0/24`. |
| `tags` | `Vec<String>` | Free-form labels, selectable as `%tag` and constrainable as `require`. |
| `gpus` | `u32` | Number of GPUs, used to derive the default slot count. |
| `slots` | `u32` | Schedulable capacity. Defaults to the GPU count where GPUs exist, else 1. |
| `strict_gpu` | `bool` | Refuse a slot when a foreign GPU process is present, rather than warning. |
| `path` | `String` | PATH for payloads, which run under `sh` and so source no rc file. |
| `mac` | `String` | The MAC address `wake` sends the magic packet to, when the host can be woken over the LAN.<br><br>Six hex pairs, `02:aa:bb:12:34:56`. One NIC per host, so a pattern naming several hosts cannot carry one; give each host its own block. Enabling wake-on-LAN on the NIC (`ethtool -s <if> wol g`) needs `sudo` on the target and is the operator's, not spacedeck's. |
| `state_root` | `String` | Base directory for this host's job state, overriding `~/.local/state`.<br><br>The machine ID keeps each host's state separate, even when home directories are shared. The machine ID is appended to this path. |

## `[sync.<name>]`

One `sync.<name>` block.

Parsed by `SyncProfile` (`crates/spacedeck_core/src/sync.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `direction` | `Direction` | Push or pull. |
| `sources` | `Vec<String>` | Local paths to send. Push only. |
| `to` | `String` | Destination, as `<host-set>:<remote path>`. Push only. |
| `from` | `String` | Source, as `<host-set>:<remote path>`. Pull only. |
| `into` | `String` | Local destination, with `{host}` to keep hosts separate. Pull only. |
| `include` | `Vec<String>` | Patterns to transfer, to the exclusion of everything else. |
| `exclude` | `Vec<String>` | Patterns to skip. |
| `prune_empty_dirs` | `bool` | Drop directories that end up empty after filtering. |
| `delete` | `bool` | Remove destination files the source no longer has.<br><br>Off by default, and deliberately so: `rsync --delete` is the one flag in this file that destroys data on the far side, and a profile whose `exclude` list has a typo would take the excluded files with it. A profile that opts in is saying the destination is a mirror of the source rather than a place things accumulate.<br><br>Without it, deletion never reaches a target at all. That is a rollback weakness — a file removed from the dotfiles source stays on every host — and, more sharply, a forward hazard: renaming a `run_once_` provisioning wrapper leaves the old one on every machine, still inside the source directory, still hashed, so a later version bump re-runs a script that no longer exists upstream.<br><br>`--plan` shows what would go. Read it: this is the flag to have read the dry run for. |
| `verify` | `Vec<String>` | Integrity check to run in the destination after each transfer.<br><br>An argv array like every other command. The `sha256sum` versus `shasum -a 256` spelling is a capability the probe settles, not something to assume — macOS has the second and not the first.<br><br>**Pull profiles only.** The hook is a local process run in the destination directory, so a push has nowhere to run it — see SyncError::VerifyOnPush, which refuses the profile rather than letting it report a verification that never happened. |
| `rsync_args` | `Vec<String>` | Extra flags handed to `rsync` verbatim.<br><br>An escape hatch, deliberately last in the argument list so it can override what the profile generated. |

## `[hooks]`

Local commands run when something happens on the fleet.

The generic answer to "notify me". A job's terminal transition is observed by whichever client is watching — the drain client, `tail --follow`, `watch`, or the cockpit's refresh — and that client runs the argv *locally*. That serves `notify-send`, `ntfy`, a `zellij pipe` into a plugin, a phone push through `termux-notification`, or a bell, and spacedeck learns none of them.

Deliberately not a daemon. If no client is watching, nothing fires, and the job record on the target is still the truth — the honesty about supervision, applied to notifications. A hook is a convenience for a person sitting there, never a delivery guarantee.

Parsed by `Hooks` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `job_done` | `Vec<String>` | Run when a job reaches a terminal state.<br><br>An argv array, never a shell string. `{job_id}`, `{host}`, `{tag}`, `{manifest}` and `{status}` are substituted inside each element:<br><br>```toml hooks job_done = "notify-send", "spacedeck", "{job_id} on {host}: {status}" ```<br><br>A hook that fails, or that names a program this machine does not have, is reported once and does not fail the drain: the jobs ran, and a missing `notify-send` is not a reason to report otherwise. |

## `[tui]`

Cockpit preferences.

Every key has a default, so the whole table may be absent — which it is on every configuration written before it existed.

Parsed by `Tui` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `refresh` | `Duration` | How often the Fleet and Jobs views re-read.<br><br>The same default `status --watch` uses. Refresh pauses while a sweep is in flight and while a text field has focus, so this is a floor on how often the cockpit asks, not a promise about how often it redraws. |
| `open_in` | `OpenIn` | Where the cockpit opens a shell, an editor or an attach. |
| `manifest_dirs` | `Vec<String>` | Directories the submit picker offers manifests from. |
| `theme` | `Theme` | Colour scheme. |

## `[usage]`

The `usage` table of `config.toml`.

Every key has a default, so the whole table may be absent — which it is on every configuration written before it existed.

Parsed by `Usage` (`crates/spacedeck_core/src/usage.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `enabled` | `bool` | Count which verbs are used, locally, so `spacedeck usage` can answer.<br><br>Off by default. When on, every CLI verb, MCP tool call and cockpit view change appends one line — the date, the face and the verb, nothing else — to `~/.local/state/spacedeck/usage.tsv`. Nothing reads the file but `spacedeck usage`, and deleting it loses nothing but the counts.<br><br>```toml usage enabled = true ``` |

## `(the file itself)`

A parsed `config.toml`, before host patterns are expanded.

Parsed by `Config` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | What it does |
|-----|------|--------------|
| `defaults` | `Defaults` | Client-wide defaults. |
| `limits` | `Limits` | Blast-radius caps. |
| `hosts` | `BTreeMap<String, HostSpec>` | Host specifications, keyed by name or rangeset pattern. |
| `groups` | `BTreeMap<String, Vec<String>>` | Named groups, each a list of host names or rangeset patterns. |
| `sync` | `BTreeMap<String, SyncProfile>` | Named sync profiles, keyed by profile name.<br><br>These live beside the inventory because a profile names a host set, and a host set only means something against this file's hosts. |
| `hooks` | `Hooks` | Local commands run by whichever client observed an event. |
| `tui` | `Tui` | Cockpit preferences. |
| `usage` | `Usage` | The read-path counter, off unless enabled. |

<!-- End auto-generated configuration -->

## A notification, without a transport

`[hooks] job_done` runs an argv on the client that observed a job reach a
terminal state — once per job, spawned and not waited for, so a slow or absent
program never holds up the next job. That argv already reaches a phone: ntfy's
apps deliver a `POST`, and a self-hosted server keeps it on the tailnet.

```toml
[hooks]
job_done = ["curl", "-fsS", "-H", "Title: {job_id} on {host}", "-d", "{status}", "https://ntfy.example/fleet"]
```

The placeholders are `{job_id}`, `{host}`, `{tag}` and `{status}`, expanded in
one pass, so a value that happens to contain a placeholder is data and not
template. A server that needs a token gets it from a wrapper script that reads
an environment variable — never from a value in this file, which is committed
to a dotfiles repository more often than not:

```sh
#!/bin/sh
# ~/.local/bin/fleet-notify: the token stays in the environment.
exec curl -fsS -H "Authorization: Bearer $NTFY_TOKEN" -H "Title: $1" -d "$2" https://ntfy.example/fleet
```

```toml
[hooks]
job_done = ["fleet-notify", "{job_id} on {host}", "{status}"]
```

A failing hook is reported once per drain and fails nothing; the jobs have run.
