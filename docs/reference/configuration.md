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
telemetry_timeout = "60s"
ring_samples = 288
env_passthrough = []
job_retention_days = 7

[limits]
max_hosts_per_op = 64
max_jobs_per_manifest = 256
max_running_per_manifest = 8
max_tenants = 4
autoconfirm_max_hosts = 2
max_event_connections = 64
max_watch_operations = 16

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

`hosts`, `groups` and `sync` are empty above because a default configuration describes no fleet. The Required column applies when the containing table is present.

## `[defaults]`

Client-wide defaults.

Parsed by `Defaults` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `user` | `String` | no | Login user, when neither the inventory nor `~/.ssh/config` says. |
| `max_concurrent` | `usize` | no | In-flight SSH operations per command. |
| `connect_timeout` | `Duration` | no | How long to wait for the TCP dial before calling a host unreachable.<br><br>The dial alone, which is what OpenSSH's `ConnectTimeout` bounds too. A host that does not answer it is off, so this can be short. |
| `handshake_timeout` | `Duration` | no | How long the SSH handshake may take after the dial succeeded.<br><br>Its own bound because a loaded machine accepts instantly and then takes its time over key exchange. Sharing `connect_timeout` made a busy host report as unreachable, and the memo then held that verdict for three times the timeout. |
| `command_timeout` | `Duration` | no | How long a remote command may run; zero means unlimited. |
| `sampler_ttl` | `Duration` | no | Telemetry cache lifetime. |
| `telemetry_timeout` | `Duration` | no | How long one host's telemetry probe may take before that host is reported unreachable with the reason; zero means unlimited.<br><br>Every face that samples the fleet — `status`, `gpus`, the served fleet and event stream, `fleet_status`, placement preferences — waits on its slowest host, and a GPU whose driver has faulted hangs `nvidia-smi` with no end: without a bound the sweep, and every caller queued behind the same host, hung with it. This client-side deadline is what keeps those faces responsive. On the target the GPU tool is also sent TERM at the same bound, and KILL after a grace where `timeout -k` is understood, when the target's `timeout` runs the plain `timeout N` spelling, so a slow tool does not collect one process per sweep. A driver fault that leaves the tool in uninterruptible kernel sleep survives both signals, so that bound cannot promise that no stuck process accumulates.<br><br>The bound covers the whole exec, and on a host with no pooled session that includes the connection. `config check` measures the deadline against one formula: `connect_timeout` plus `handshake_timeout` — the dial and the key exchange, 25 s by default — doubled when a host's SSH configuration names a `ProxyJump`, because a cold path through a bastion dials and exchanges keys twice (50 s by default). It warns when the deadline is below that, so the 60 s default never warns, and it leaves the probe itself, well under a second on a healthy machine, the rest. Authentication is not in the formula: it is normally quick and has its own `handshake_timeout` bound, so a host that is slow to authenticate on top of a slow dial and key exchange can still exceed the deadline without a warning. Such a host reads as unreachable until its session is pooled, after which a sweep pays none of the connection; raise this with those bounds, or set zero for no bound. The verdict is cached for `sampler_ttl` like any other unreachable sample, so repeated refreshes do not each pay the whole wait again. The same bound applies to each host's session listing and pane read (`sessions`, `peek`, `watch-session`, `attach`), so a host whose multiplexer never answers reads as unreachable rather than holding the face. |
| `ring_samples` | `u32` | no | Samples kept per host in the telemetry ring under the state directory.<br><br>Every fresh probe — a `status` or `gpus` call, the cockpit's refresh, a placement preference's sample — appends one point per host, and the ring keeps the last this many. There is no daemon, so the window is as dense as those calls make it; `gpus --idle` says how many samples it judged from. The default of 288 spans a day only at one probe per host every five minutes; frequent probing, such as an open cockpit, spans far less. Zero keeps nothing. |
| `env_passthrough` | `Vec<String>` | no | Environment variable names lifted from the client environment into job environments.<br><br>Values travel as channel data on stdin, never in argv. |
| `job_retention_days` | `u32` | no | Days a finished job's directory is kept on the target. Zero never prunes.<br><br>The architecture promises that "job dirs older than a retention window are garbage-collected on next contact", and for a long time there was no window and no collection: every target accumulated every job it had ever run, logs and all — and each directory holds the mode-0600 `env` file, so a forwarded secret sat at rest indefinitely on every machine.<br><br>Collection happens on `submit` and on `jobs`. Submit alone was not enough: a fleet nobody submits to any more is precisely the one where directories sit untouched, which is the case the window exists for. Not on the drain's own poll loop, which runs every few seconds and would pay for a sweep each time.<br><br>Whole days because the check is `find -mtime`, which is POSIX where `-mmin` is not. |
| `state_root` | `String` | no | Fleet-wide base directory for job state, overriding `~/.local/state`.<br><br>A per-host `state_root` wins over this. |


## `[limits]`

Blast-radius caps. A face may lower these, never raise them.

Parsed by `Limits` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `max_hosts_per_op` | `usize` | no | Most hosts one operation may touch.<br><br>Must exceed the fleet size, or `@all` fails by default. |
| `max_jobs_per_manifest` | `usize` | no | Most jobs a manifest may expand to. |
| `max_running_per_manifest` | `usize` | no | Most jobs from one manifest that may run at once. |
| `max_tenants` | `usize` | no | Cap on zero-slot coordinator jobs per host. |
| `autoconfirm_max_hosts` | `usize` | no | Host count at or below which the MCP face skips plan-then-confirm. |
| `max_event_connections` | `usize` | no | Most authenticated event sockets this server accepts; zero disables them. |
| `max_watch_operations` | `usize` | no | Most active interactive watches; zero disables them, with a hard ceiling of 32. |


## `[hosts.<name>]`

One `[hosts.*]` block, as written.

Parsed by `HostSpec` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `addr` | `String` | no | How *this client* reaches the host: a name, a tailscale name, an IP, or an `~/.ssh/config` Host alias. May itself be a rangeset.<br><br>An IPv6 literal may be written bare or bracketed and may carry a `%zone` (`2001:db8::1`, `[2001:db8::1]`, `fe80::1%eth0`); it is taken as one address, never as a rangeset. A value that begins with `[` is read as an IPv6 literal; write a rangeset with a prefix (`n[1-3].lab`, not `[1-3].lab`). |
| `local` | `bool` | no | Execute on this client account instead of opening SSH.<br><br>A local host keeps its inventory name as the address-shaped projection used by older SSH records and by shared contracts. That value is a placeholder for local routing, never an SSH endpoint. |
| `peer_addr` | `String` | no | How other targets reach the host for gang rendezvous.<br><br>The target address can differ from the client's address. IPv6 literals follow the same rule as `addr`: bare or bracketed, optional `%zone`, never a rangeset. |
| `tags` | `Vec<String>` | no | Free-form labels, selectable as `%tag` and constrainable as `require`.<br><br>A tag cannot be empty, begin or end with whitespace, contain `,` or `!` outside brackets, or leave a bracket open: the host-set grammar splits or trims there, so `tags = ["gpu,arm"]` could never be selected as one tag and `%gpu,arm` would quietly mean two. |
| `gpus` | `u32` | no | Number of GPUs, used to derive the default slot count. |
| `slots` | `u32` | no | Schedulable capacity. Defaults to the GPU count where GPUs exist, else 1. |
| `strict_gpu` | `bool` | no | Refuse a slot when a foreign GPU process is present, rather than warning, and while the GPU probe cannot tell. |
| `strict_runner` | `bool` | no | Refuse a slot while a GitHub Actions job runs on the host, and while the runner probe cannot tell. |
| `path` | `String` | no | PATH for payloads, which run under `sh` and so source no rc file. |
| `mac` | `String` | no | The MAC address `wake` sends the magic packet to, when the host can be woken over the LAN.<br><br>Six hex pairs, `02:aa:bb:12:34:56`. One NIC per host, so a pattern naming several hosts cannot carry one; give each host its own block. Enabling wake-on-LAN on the NIC (`ethtool -s <if> wol g`) needs `sudo` on the target and is the operator's, not spacedeck's. |
| `state_root` | `String` | no | Base directory for this host's job state, overriding `~/.local/state`.<br><br>The machine ID keeps each host's state separate, even when home directories are shared. The machine ID is appended to this path. |
| `reserve` | `Reservation` | no | The weekdays on which a broad request may place work here.<br><br>`reserve = { tz = "Europe/Paris", days = ["sat", "sun"] }` keeps the host out of `@group`, `%tag`, range and `@all` selections on every other local weekday in `tz`, judged on this client's clock at each placement. A host-set term that is exactly this host's name still places work here on any day. Status, listings, logs and syncs ignore it, and work already launched keeps running past midnight. |
| `window` | `Window` | no | The local hours in which spacedeck may start anything here.<br><br>`window = { tz = "Europe/Paris", open = "22:00", close = "06:00" }` accepts optional `all_day = ["sat", "sun"]` to open those entire local weekdays in addition to the daily hours. It is a manifest `window` for every request: outside it, placement, `run` and workflow stages skip or refuse the host, judged on this client's clock in `tz` at each placement. Unlike `reserve`, naming the host exactly does not override it. Work already launched keeps running past the closing time. Observations, listings, logs, pulls and cancels ignore it; pushes, wake (including relays), shell and attach refuse a closed host. |
| `machine_id` | `String` | no | The machine id this host must report before anything executes on it.<br><br>Compared, ignoring case and surrounding whitespace, with the `/etc/machine-id` value of a fresh capability probe, the same value that keys the host's state root. A mismatch, or a probe that reports none, refuses with `identity_mismatch`, so an address that now reaches another machine runs nothing there. One machine has one identity: a pattern naming several hosts cannot carry it. |
| `hostname` | `String` | no | The kernel hostname (`uname -n`) this host must report before anything executes on it.<br><br>Compared exactly, after trimming surrounding whitespace, with the fresh capability probe; refused like `machine_id`. Useful where evidence is keyed by hostname; `machine_id` is the stronger check. |


## `[hosts.<name>].reserve`

A weekday reservation on an inventory host.

Parsed by `Reservation` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `tz` | `String` | yes | IANA timezone whose local weekday decides, independent of target clocks. |
| `days` | `Vec<Weekday>` | yes | The weekdays on which a broad request may place work on the host: `mon` to `sun`, at least one, none twice. |


## `[hosts.<name>].window`

Local-time placement window: daily hours plus optional whole weekdays. Opening is inclusive, closing exclusive.

Parsed by `Window` (`crates/spacedeck_core/src/manifest.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `tz` | `String` | yes | IANA timezone name, independent of target clocks. |
| `open` | `String` | yes | Opening wall-clock time, strictly HH:MM. |
| `close` | `String` | yes | Closing wall-clock time, strictly HH:MM; an earlier time wraps midnight. |
| `all_day` | `Vec<Weekday>` | no | Whole local weekdays to open in addition to the daily hours: `mon` to `sun`, none twice. Each runs from local start of day to the next local start of day, including DST changes. Absent or empty keeps daily hours. |


## `[sync.<name>]`

One `[sync.<name>]` block.

Parsed by `SyncProfile` (`crates/spacedeck_core/src/sync/profile.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `direction` | `Direction` | yes | Push or pull. |
| `compress` | `bool` | no | Override compression. When absent, inventory hosts tagged `lan` disable compression; other hosts and by-name endpoints retain `--compress`. |
| `sources` | `Vec<String>` | no | Local paths to send. Push only. |
| `to` | `String` | no | Destination, as `<host-set>:<remote path>`. Push only. |
| `from` | `String` | no | Source, as `<host-set>:<remote path>`. Pull only. |
| `into` | `String` | no | Local destination, with `{host}` to keep hosts separate. Pull only. |
| `include` | `Vec<String>` | no | Patterns to transfer, to the exclusion of everything else. |
| `exclude` | `Vec<String>` | no | Patterns to skip. |
| `prune_empty_dirs` | `bool` | no | Drop directories that end up empty after filtering. |
| `mkpath` | `bool` | no | Create missing parents of a push destination.<br><br>For SSH pushes, the parent is created by a quoted `--rsync-path` wrapper in the same rsync/ssh connection. For local pushes, spacedeck prepares only the local parent before starting rsync. The final destination component remains owned by rsync, so its file-versus-directory and trailing-slash rules do not change. Pull destinations already receive the historical local parent preparation regardless of this flag. |
| `delete` | `bool` | no | Remove destination files the source no longer has.<br><br>Off by default, and deliberately so: `rsync --delete` is the one flag in this file that destroys data on the far side, and a profile whose `exclude` list has a typo would take the excluded files with it. A profile that opts in is saying the destination is a mirror of the source rather than a place things accumulate.<br><br>Without it, deletion never reaches a target at all. That is a rollback weakness — a file removed from the dotfiles source stays on every host — and, more sharply, a forward hazard: renaming a `run_once_` provisioning wrapper leaves the old one on every machine, still inside the source directory, still hashed, so a later version bump re-runs a script that no longer exists upstream.<br><br>`--plan` prints the `rsync --dry-run` invocation without running it, so it does not list what would go. Run that printed line and read its `*deleting` lines before opting in: this is the flag to have read the dry run for. |
| `verify` | `Vec<String>` | no | Integrity check to run in the destination after each transfer.<br><br>An argv array like every other command. The `sha256sum` versus `shasum -a 256` spelling is a capability the probe settles, not something to assume — macOS has the second and not the first.<br><br>**Pull profiles only.** The hook is a local process run in the destination directory, so a push has nowhere to run it — see SyncError::VerifyOnPush, which refuses the profile rather than letting it report a verification that never happened. |
| `rsync_args` | `Vec<String>` | no | Extra flags handed to `rsync` verbatim.<br><br>Appended after the profile's ordinary flags so they can override those settings, but before generated safety guards and the owned path operands. A standalone `--` is refused because spacedeck owns the option separator. |


## `[hooks]`

Local commands run when something happens on the fleet.

The generic answer to "notify me". A job's terminal transition is observed by whichever client is watching — the drain client, `tail --follow`, `watch`, or the cockpit's refresh — and that client runs the argv *locally*. That serves `notify-send`, `ntfy`, a `zellij pipe` into a plugin, a phone push through `termux-notification`, or a bell, and spacedeck learns none of them.

Deliberately not a daemon. If no client is watching, nothing fires, and the job record on the target is still the truth — the honesty about supervision, applied to notifications. A hook is a convenience for a person sitting there, never a delivery guarantee.

Parsed by `Hooks` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `job_done` | `Vec<String>` | no | Run when a job reaches a terminal state.<br><br>An argv array, never a shell string. `{job_id}`, `{host}`, `{tag}`, `{manifest}` and `{status}` are substituted inside each element:<br><br>A hook that fails, or that names a program this machine does not have, is reported once and does not fail the drain: the jobs ran, and a missing `notify-send` is not a reason to report otherwise.<br><br>See the example below. |

### `job_done` example

```toml
[hooks]
job_done = ["notify-send", "spacedeck", "{job_id} on {host}: {status}"]
```


## `[tui]`

Cockpit preferences.

Every key has a default, so the whole table may be absent — which it is on every configuration written before it existed.

Parsed by `Tui` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `refresh` | `Duration` | no | How often the Fleet and Jobs views re-read.<br><br>The same default `status --watch` uses. Refresh pauses while a sweep is in flight and while a text field has focus, so this is a floor on how often the cockpit asks, not a promise about how often it redraws. |
| `open_in` | `OpenIn` | no | Where the cockpit opens a shell, an editor or an attach. |
| `manifest_dirs` | `Vec<String>` | no | Directories the submit picker offers manifests from. |
| `theme` | `Theme` | no | Colour scheme. |


## `[usage]`

The `[usage]` table of `config.toml`.

Every key has a default, so the whole table may be absent — which it is on every configuration written before it existed.

Parsed by `Usage` (`crates/spacedeck_core/src/usage.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `enabled` | `bool` | no | Count which verbs are used, locally, so `spacedeck usage` can answer.<br><br>Off by default. When on, every CLI verb, MCP tool call and cockpit view change appends one line — the date, the face and the verb, nothing else — to `~/.local/state/spacedeck/usage.tsv`. Nothing reads the file but `spacedeck usage`, and deleting it loses nothing but the counts.<br><br>See the example below. |

### `enabled` example

```toml
[usage]
enabled = true
```


## `[token_authority]`

An authority configuration that is stable across inventory and placement changes.

`locator` is an inventory host name, `machine_id` is the identity expected from that host's capability probe, and `namespace` is the fleet-wide token namespace. The namespace is deliberately explicit: an empty or generated namespace is not a safe way to recover from an authority outage because it forgets claims made under the old one.

Parsed by `TokenAuthority` (`crates/spacedeck_core/src/token.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `locator` | `String` | yes | The inventory host that stores token metadata. Required when the `[token_authority]` table is present. |
| `machine_id` | `String` | yes | The immutable machine identity pinned by configuration. Required when the `[token_authority]` table is present. |
| `namespace` | `String` | yes | The stable namespace shared by every client of this fleet. Required when the `[token_authority]` table is present. |


## `(the file itself)`

A parsed `config.toml`, before host patterns are expanded.

Parsed by `Config` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `defaults` | `Defaults` | no | Client-wide defaults. |
| `limits` | `Limits` | no | Blast-radius caps. |
| `hosts` | `BTreeMap<String, HostSpec>` | no | Host specifications, keyed by name or rangeset pattern. |
| `groups` | `BTreeMap<String, Vec<String>>` | no | Named groups, each a list of host names or rangeset patterns.<br><br>`all` is reserved: `@all` always means every host in the inventory. A name must be selectable as `@name`: it cannot be empty, begin or end with whitespace, contain `,` or `!` outside brackets, or leave a bracket open. |
| `sync` | `BTreeMap<String, SyncProfile>` | no | Named sync profiles, keyed by profile name.<br><br>These live beside the inventory because a profile names a host set, and a host set only means something against this file's hosts. |
| `hooks` | `Hooks` | no | Local commands run by whichever client observed an event. |
| `tui` | `Tui` | no | Cockpit preferences. |
| `usage` | `Usage` | no | The read-path counter, off unless enabled. |
| `token_authority` | `TokenAuthority` | no | Stable target authority for idempotency tokens, shared by every client.<br><br>No implicit authority is selected from placement candidates. Omitting this block disables new token claims without affecting untokened work. |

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
