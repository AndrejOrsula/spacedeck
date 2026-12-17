# Changelog

See [CLI](docs/reference/cli.md), [configuration](docs/reference/configuration.md), [HTTP](docs/reference/http.md), [MCP](docs/reference/mcp.md), [environment](docs/reference/environment.md) and [errors](docs/reference/errors.md).

## [Unreleased]

### Security

- Updated serde_json to 1.0.157 for a stack overflow on deeply nested input, unvalidated
  `RawValue` map entries and a non-UTF-8 error message (RUSTSEC-2026-0650,
  RUSTSEC-2026-0649 and RUSTSEC-2026-0659), and p521 to 0.14.1 for a possible private-key
  leak through its digest and prehash signing APIs (RUSTSEC-2026-0662). Replaced the
  yanked ecdsa, pin-project-lite and serde releases.

### Added

- Hosts behind an `~/.ssh/config` `ProxyCommand`, such as Teleport nodes reached through
  `tsh proxy ssh`, can be operated on, including as a `ProxyJump` bastion for hosts behind
  them. Refusal stays the default: a command is started
  only when its program is an absolute path listed in the new `[ssh] proxy_commands`
  key. It is started directly, never through a shell, so a command that needs one is
  refused. `%h`, `%p`, `%r`, `%n` and `%%` are expanded once, and a host, user or alias
  that begins with `-` is not passed on. Nothing is started for a `no-exec` host. The
  command is killed and reaped when its session ends or its handshake times out, and
  a failure quotes a bounded part of what it printed. Approvals bind the command.
- `HostKeyAlias` is honored for `known_hosts` lookups and host-certificate principal checks.
- `CertificateFile` logs in with an OpenSSH certificate and the `IdentityFile` that
  holds its key, before agent identities. A missing or expired certificate stops a
  `ProxyCommand` connection before anything is started and says to log in again.
- A server that presents a host certificate is accepted when a `@cert-authority` line
  for it names the signing authority, in the host's `UserKnownHostsFile` or else
  `~/.ssh/known_hosts`. Wildcard patterns match, and a host on another port is also
  looked up without the port, as OpenSSH does. The certificate must be a valid host
  certificate that lists the `HostKeyAlias` (or `HostName` when none is set). `@revoked`
  entries are rejected, unreadable/corrupt/oversized `known_hosts` files fail closed,
  and `--accept-new` never records an authority or downgrades a CA-covered host to an
  unrecognized plain host key.
- `IdentityFile none` disables default `~/.ssh/id_*` key discovery without opening a
  literal `none` file.
- Per-host OpenSSH `ConnectTimeout` directives tighten (never extend) the transport's
  connect timeout for direct dials, `ProxyJump` channel opens, and `ProxyCommand`
  handshakes, and bind into approval identities.
- `spacedeck config check`, `spacedeck doctor`, MCP `doctor`/`config_check`, and HTTP
  `GET /api/v1/doctor` / `GET /api/v1/config/check` accept host-set filtering
  (`--on <SET>` / `[SET]` on CLI, `hosts` / `on` on MCP and HTTP) and default to
  exec-eligible hosts (skipping `no-exec` hosts) when no host set is named.
- `doctor` and `config check` verify `[ssh] proxy_commands` entries exist and are executable,
  and report expired or missing `CertificateFile` entries on `ProxyCommand` routes (and
  unresolved SSH targets under `config check --no-probe`) without starting any subprocess.
- `spacedeck config init` proposes referenced absolute `ProxyCommand` binaries (including
  via `ProxyJump` bastions and conditional `Include` files) commented out under `# [ssh]`
  for deliberate review, and classifies hosts using effective resolved `HostName` and
  `ProxyJump` values.

### Fixed

- Coalesce concurrent cold connects to the same direct/`ProxyCommand` SSH endpoint
  (singleflight) with cancellation-safe leader handoff so parallel fan-out against a
  shared bastion spawns one `ProxyCommand` and one handshake instead of racing duplicates.
- A dead pooled `ProxyJump` bastion is evicted and reconnected once before failing a
  target channel open.
- `--accept-new` host-key learning coordinates across processes with Unix `flock`,
  rechecks under the lock, and guards against atomic file replacement.
- `doctor` treats a reachable `ssh-agent` holding no identities as `ok` when an
  unencrypted default key (`~/.ssh/id_ed25519`, `id_ecdsa` or `id_rsa`) is usable.
- `sync`, `copy` and `fetch` classify `Network is unreachable`, temporary DNS failures,
  and `ProxyJump`/`ProxyCommand` transport drops as unreachable without masking
  authentication or host-key failures.
- Keep `SIGPIPE` ignored process-wide and handle broken stdout/stderr pipes cleanly so
  a closing `ProxyCommand` pipe or disconnected client can never kill CLI commands,
  `mcp --stdio`, or `serve` with exit 141.
- Share pooled direct/`ProxyCommand` SSH sessions and timeout memos between direct
  inventory targets and `ProxyJump` bastions resolving to the same endpoint so sweeps
  across both open one bastion connection instead of two.
- Gracefully stop and reap `ProxyCommand` process groups and permanently close the SSH
  transport on CLI `SIGINT`/`SIGTERM`, `mcp --stdio` shutdown (including stalled stdout
  pipes or EOF drain expiry), and `serve` shutdown so interrupted calls cannot leak
  background proxy processes.
- `mcp --stdio` accepts JSON-RPC lines up to the documented 64 MiB limit instead of
  silently discarding messages above 16 MiB.

## [0.2.0] — 2026-11-29

### Security

- Updated curve25519-dalek to 5.1.0 for an AVX-512 scalar multiplication bug
  (RUSTSEC-2026-0620).
- Updated `url` to 2.5.9 for a nested-`blob:` stack overflow (RUSTSEC-2026-0592) and
  `rsa` to 0.10.0 for a timing flaw (RUSTSEC-2023-0071). RSA authentication remains
  available.
- Updated rustls to 0.23.46 (RUSTSEC-2026-0346 through RUSTSEC-2026-0349), rustls-webpki
  to 0.103.16 and webpki-root-certs to 1.0.10 (RUSTSEC-2026-0382, RUSTSEC-2026-0383 and
  CVE-2026-111943). Distrusted emSign paths are rejected and emSign ECC Root CA - G3 is
  removed.
- Updated rmcp, russh and rustix for RUSTSEC-2026-0457, RUSTSEC-2026-0461,
  RUSTSEC-2026-0462, RUSTSEC-2026-0495 and RUSTSEC-2026-0486. Fixes cover MCP address
  filtering and bounded buffers, russh agent-server handling and rustix xattr reads.
- `/mcp` rejects mismatched `Origin` with 403 `refused` before token reads. Missing
  `Origin` is allowed. Proxies rewriting `Host` must set `serve --mcp-origin <ORIGIN>`.
  MCP-over-HTTP allows 64 legacy sessions. Further `initialize` requests get 503
  `refused`. Stdio ends sessions on lines over 64 MiB.
- Logs and diagnostics exclude secret environment values, stdin payloads, bearer tokens
  and private environment data. Truncated private stdin and invalid/conflicting tokens
  are refused. Approvals bind effective inputs, capabilities, target identity and runner
  policy. Wake approvals also bind inventory MAC. The server rechecks mutations. Changed
  inputs need fresh approval. Read-only clients cannot change hosts, obtain control
  credentials or read pending tokens.
- Cancellation targets only the launch's process group. Uncertain outcomes keep host
  leases, and stable owner records prevent duplicate retries across inventory changes.
  Token migration requires proof for every claim and all old writers fenced. No
  automatic failover or namespace reset.
- Without an absolute `HOME`, Spacedeck skips the default user SSH config. `config init`
  points to `--ssh-config`. Public `spacedeck::ssh::user_config_path` now returns
  `Option<PathBuf>`. Equal control and read-only tokens make `check_servable` return
  `ServeError::ReadOnlyTokenIsFull`. Remote rsync paths and decoder fragments are
  validated before shell use. `--accept-new` rejects changed keys and keys it cannot
  save. Authentication precedes body reads, resource use is bounded, and retries never
  replay a possibly started command.

### Added

- `install.sh` installs the latest release for Linux or macOS on x86_64 or arm64, or
  `SPACEDECK_VERSION`, after checking its SHA-256 checksum. It puts the binary in
  `~/.local/bin` and the browser cockpit in `~/.local/share/spacedeck/cockpit`.
- Releases ship static musl archives for Linux and archives for macOS 11 or later,
  each for x86_64 and arm64. macOS binaries load only system libraries. Archives
  include `THIRD-PARTY-NOTICES.txt` and the Rust and certificate notices; Linux
  archives add musl's. Releases require archives and checksums for every target and
  the tagged version. A version tag publishes the GitHub release, then the crates.
  Archives omit builder account names. Cockpit checks reject checkout, cache and
  compiler sysroot paths.
- Inventory adds local-time `window` hours, weekday `reserve` days, strict-runner
  probes, machine identity, disk/idle thresholds and placement preferences. Windows
  block starts even on named hosts, while launched work continues. Naming a host
  overrides reservations. Blocked commands return `no_eligible_host`, while status, logs
  and cancellation remain available. Client-side `submit --drain` needs no daemon or
  cron. Old binaries reject these keys.
- `run --pick` reports the chosen host and exclusions. `--plan` previews and `reserved`
  lists skipped hosts. It reserves no slot, so concurrent picks may choose the same
  host. Invalid policy and identity mismatches fail before execution. Streams announce
  placement first. Refusals emit a typed failed summary and exit 2. REST/MCP accept
  policies, and approvals bind the choice.
- `sync --preview` reports verified per-host deletions, respects protected paths and
  effective rsync options, and fails on unverifiable counts. A sync profile with
  `mkpath = true` or a `copy --mkpath` transfer creates missing destination parents. Dry
  runs leave them alone. Approvals bind options. Allowlisted `local = true` hosts run
  under the client or server account with a filtered environment. Plans and auditing
  apply.
- CLI, HTTP, MCP and cockpits add placement, configuration, replay, usage, telemetry,
  GPU, job and manifest controls. Jobs expose unreachable hosts. HTTP/MCP add schemas
  and resources. The browser cockpit adds token management, QR links and support for
  installing it as a web app. Browser Run accepts private `NAME=value`. Native clients
  retain environment passthrough. Notifications remain hook recipes.
- Linux workflow ownership adds guarded copies and commands, lease renewal and
  descendant tracking. Unconfirmed external work keeps its lease until target evidence
  proves exit. Reboot or an empty process list is insufficient.

### Changed and fixed

- MCP answers retain structure. Stateless HTTP answers use JSON. Subscriptions and
  interim notices remain SSE. Text-only clients must read `structuredContent` above 15
  MiB. HTTP/MCP log reads cap at 256 KiB. Stdout defaults to 64 KiB slices. The terminal
  keeps up to 8 MiB when following logs. CLI reports typed refusals, retryability and
  partial hosts. Answers go to stdout and progress to stderr. Streams preserve UTF-8
  across frames.
- Placement, drain and gang retries preserve reservations, rank progress, host pins,
  ownership and permits. Uncertain remote state requires reconciliation. Failed probes
  cannot grant capacity or freeze the fleet. GPU recovery hides derived capacity when a
  card is unhealthy unless slots override it. Telemetry distinguishes unsupported,
  unknown and malformed readings without changing numeric fields or scheduling.
- Sync approvals disclose paths, direction and delete/verification modes. Extra rsync
  options remain private and flagged when behavior-changing. State writes are locked and
  atomic. Invalid records cannot replace complete state. SSH import supports Includes,
  skips bastion-only and negated hosts, preserves unrelated config and refuses
  unsupported proxies or ambiguous names.
- Listings, logs, probes and drain have deadlines. Liveness failures cannot hide healthy
  jobs or release leases without proof. Cockpits retain errors and pending choices
  through hangup, stale selections, refresh/token failures and narrow screens. MCP
  rejects undeclared prompt arguments. Replay and workflow errors retain typed and
  target-side classifications.
- A poll reports each job once, so `watch` and `resume` of a gang no longer fail with
  conflicting membership when a rank finishes mid-poll.

## [0.1.0] — 2026-09-01

- SSH fleet execution with inventory allowlists, host-set selection, pooled connections,
  bounded fan-out, streaming output, telemetry and capability probing.
- Detached matrix jobs with target leases, resumable placement, cancellation, gang
  coordination and explicit unknown outcomes.
- Rsync transfers, tmux/zellij session management, CLI JSON and NDJSON, MCP,
  REST/WebSocket server, terminal and browser cockpits, and generated interfaces.
- Strict host keys, private environment delivery, approval plans, capability limits,
  idempotency and audit trail. MIT/Apache-2.0 licensing.
