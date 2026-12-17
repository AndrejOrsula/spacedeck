# Configuration reference

`config.toml` rejects unknown keys.

## Where the file lives

`--config` overrides `$SPACEDECK_CONFIG`, which overrides
`$XDG_CONFIG_HOME/spacedeck/config.toml` (default
`~/.config/spacedeck/config.toml`). `spacedeck config init` previews
`~/.ssh/config`. Add `--write` to save it, then run `spacedeck config check`.

<!-- Begin auto-generated configuration -->

<a id="every-default-as-spacedeck-holds-it"></a>

## Default configuration

Serialized from `Config::default()`. Absent keys use these values.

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

[ssh]
proxy_commands = []

[tui]
refresh = "5s"
open_in = "auto"
manifest_dirs = ["~/.config/spacedeck/manifests"]
theme = "dark"

[usage]
enabled = false
```

The default has no hosts, groups or sync profiles. “Required” applies only when the table exists.

## `[defaults]`

Client-wide defaults.

Parsed by `Defaults` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `user` | `String` | no | Login user, when neither the inventory nor `~/.ssh/config` says. |
| `max_concurrent` | `usize` | no | In-flight SSH operations per command. |
| `connect_timeout` | `Duration` | no | How long to wait for the TCP dial before calling a host unreachable.<br><br>The dial alone, which is what OpenSSH's `ConnectTimeout` bounds too. A host that does not answer it is off, so this can be short. |
| `handshake_timeout` | `Duration` | no | How long the SSH handshake may take after the dial succeeded.<br><br>Separate from the TCP dial timeout: a busy host can accept the connection before key exchange finishes. |
| `command_timeout` | `Duration` | no | How long a remote command may run; zero means unlimited. |
| `sampler_ttl` | `Duration` | no | Telemetry cache lifetime. |
| `telemetry_timeout` | `Duration` | no | Per-host telemetry, session-list and pane-read deadline; zero is unlimited.<br><br>A cold SSH connect also needs `connect_timeout` + `handshake_timeout`, doubled through `ProxyJump`; `config check` warns if this is shorter. Authentication may add time. The target receives TERM, then KILL after a grace period when `timeout -k` is supported; uninterruptible sleep may survive. Unreachable results stay cached for `sampler_ttl`. |
| `ring_samples` | `u32` | no | Samples kept per host in the telemetry ring under the state directory.<br><br>Fresh probes append samples; `gpus --idle` reports how many it used. With no daemon, the time window depends on probe frequency. The default 288 spans one day at five-minute intervals; zero disables retention. |
| `env_passthrough` | `Vec<String>` | no | Environment variable names lifted from the client environment into job environments.<br><br>Values travel as channel data on stdin, never in argv. |
| `job_retention_days` | `u32` | no | Days a finished job's directory is kept on the target. Zero never prunes.<br><br>Pruning runs on `submit` and `jobs`, not on every drain poll. Job directories include the mode-0600 `env` file; choose a retention period that limits how long forwarded secrets remain at rest. Whole days match portable `find -mtime` behavior. |
| `state_root` | `String` | no | Fleet-wide base directory for job state, overriding `~/.local/state`.<br><br>A per-host `state_root` wins over this. |


## `[limits]`

Operation caps. Faces may lower these limits, never raise them.

Parsed by `Limits` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `max_hosts_per_op` | `usize` | no | Most hosts one operation may touch.<br><br>If below the fleet size, `@all` exceeds this cap. |
| `max_jobs_per_manifest` | `usize` | no | Most jobs a manifest may expand to. |
| `max_running_per_manifest` | `usize` | no | Most jobs from one manifest that may run at once. |
| `max_tenants` | `usize` | no | Cap on zero-slot coordinator jobs per host. |
| `autoconfirm_max_hosts` | `usize` | no | Host count at or below which MCP skips plan confirmation. |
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
| `state_root` | `String` | no | Base directory for this host's job state, overriding `~/.local/state`. Use local scratch when home directories are shared over NFS. Machine-id scoping keeps roots distinct but does not isolate shared storage. |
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
| `mkpath` | `bool` | no | Create missing parents of a push destination.<br><br>SSH pushes create the parent with a quoted `--rsync-path` wrapper in the same connection; local pushes prepare the local parent before rsync. Rsync still handles the final destination component and its file-versus-directory and trailing-slash rules. Pulls already prepare local parents, regardless of this flag. |
| `delete` | `bool` | no | Remove destination files the source no longer has.<br><br>Off by default. Use deletion only to mirror the source. A typo in `exclude` can leave a destination file unprotected. Delete options in `rsync_args` can also enable deletion. With neither option, old files stay on the destination, including obsolete `run_once_` scripts.<br><br>`--preview` lists deletions per host. `--plan` prints an `rsync --dry-run` command whose `*deleting` lines name the files. |
| `verify` | `Vec<String>` | no | Integrity check to run in the destination after each transfer.<br><br>An argv array. The capability probe selects `sha256sum` or `shasum -a 256`; macOS may have only the latter.<br><br>**Pull only.** The hook runs locally in the destination directory, so push profiles are refused (SyncError::VerifyOnPush). |
| `rsync_args` | `Vec<String>` | no | Extra flags handed to `rsync` verbatim.<br><br>Appended after profile flags (so they can override them) and before generated safety guards and path operands. A standalone `--` is refused; spacedeck owns the option separator. |


## `[hooks]`

Local commands run when something happens on the fleet.

The generic answer to "notify me". A job's terminal transition is observed by whichever client is watching — the drain client, `tail --follow`, `watch`, or the cockpit's refresh — and that client runs the argv *locally*. That serves `notify-send`, `ntfy`, a `zellij pipe` into a plugin, a phone push through `termux-notification`, or a bell, and spacedeck learns none of them.

Deliberately not a daemon. If no client is watching, nothing fires, and the job record on the target is still the truth — the honesty about supervision, applied to notifications. A hook is a convenience for a person sitting there, never a delivery guarantee.

Parsed by `Hooks` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `job_done` | `Vec<String>` | no | Run when a job reaches a terminal state.<br><br>An argv array, never a shell string. Each element may contain `{job_id}`, `{host}`, `{tag}`, `{manifest}`, or `{status}`.<br><br>A hook that fails, or that names a program this machine does not have, is reported once and does not fail the drain: the jobs ran, and a missing `notify-send` is not a reason to report otherwise.<br><br>See the example below. |

### `job_done` example

```toml
[hooks]
job_done = ["notify-send", "spacedeck", "{job_id} on {host}: {status}"]
```


## `[ssh]`

What spacedeck's own SSH client may start on this machine.

The inventory grants reaching a host. It does not grant running a program here, and an `~/.ssh/config` `ProxyCommand` is one: a host whose configuration names a `ProxyCommand` — directly or on its `ProxyJump` bastion — is refused unless this table lists the command's program. `sync`, `copy`, `fetch` and `shell` are not affected. They run the system `ssh`, which follows `~/.ssh/config` itself.

The same client reads three more `~/.ssh/config` keywords, with or without a `ProxyCommand`. `CertificateFile` logs in with an OpenSSH certificate and the `IdentityFile` that holds its key, before the agent is asked. `HostKeyAlias` names the host to look up in `known_hosts` and match against a host certificate's principals instead of `HostName` and `Port`. A server that proves itself with a host certificate is accepted only when a `@cert-authority` line for the host names the authority that signed it, in the host's `UserKnownHostsFile` or else in `~/.ssh/known_hosts`. The certificate must list the `HostKeyAlias` (or `HostName` when none is set) as a principal. `--accept-new` never records an authority.

Every key has a default, so the whole table may be absent.

Parsed by `Ssh` (`crates/spacedeck_core/src/inventory.rs`).

| Key | Type | Required | What it does |
|-----|------|----------|--------------|
| `proxy_commands` | `Vec<String>` | no | Absolute paths of the programs a `ProxyCommand` may start.<br><br>Empty by default, which refuses every `ProxyCommand` host. A command is allowed when its first word is one of these paths, compared as written: no `PATH` search, no symlink resolution. spacedeck starts the program directly with the command's words as its arguments, and the SSH session runs over its standard input and output.<br><br>No shell is involved, so a command that needs one is refused: quotes and backslashes group words, while variables, substitutions, pipes, redirections, globs and `~` are not interpreted. `%h`, `%p`, `%r`, `%n` and `%%` are expanded once; a host, user or alias that begins with `-` is never passed on. Nothing is started for a host tagged `no-exec`, or while a `CertificateFile` of the host is missing or expired.<br><br>See the example below. |

### `proxy_commands` example

```toml
[ssh]
proxy_commands = ["/usr/local/bin/tsh"]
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
| `locator` | `String` | yes | Inventory host that stores token metadata. |
| `machine_id` | `String` | yes | Immutable machine identity pinned by configuration. |
| `namespace` | `String` | yes | Stable namespace shared by every client of this fleet. |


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
| `ssh` | `Ssh` | no | What spacedeck's own SSH client may start on this machine. |
| `tui` | `Tui` | no | Cockpit preferences. |
| `usage` | `Usage` | no | The read-path counter, off unless enabled. |
| `token_authority` | `TokenAuthority` | no | Stable target authority for idempotency tokens, shared by every client.<br><br>No implicit authority is selected from placement candidates. Omitting this block disables new token claims without affecting untokened work. |

<!-- End auto-generated configuration -->

## A notification, without a transport

`job_done` runs on the client after each job. This ntfy notification does not
block job processing.

```toml
[hooks]
job_done = ["curl", "-fsS", "-H", "Title: {job_id} on {host}", "-d", "{status}", "https://ntfy.example/fleet"]
```

[Hook placeholders](#hooks), including `{manifest}`, expand once, never
recursively. The wrapper reads its token from the environment.

```sh
#!/bin/sh
# ~/.local/bin/fleet-notify: the token stays in the environment.
exec curl -fsS -H "Authorization: Bearer $NTFY_TOKEN" -H "Title: $1" -d "$2" https://ntfy.example/fleet
```

```toml
[hooks]
job_done = ["fleet-notify", "{job_id} on {host}", "{status}"]
```

Hook failures are reported once per drain and do not fail completed jobs.
