# Environment reference

<a id="what-is-deliberately-not-here"></a>

## Passing variables to jobs

`env_passthrough` sends job variables over stdin, not argv, logs, JSON, or
audit records.

<!-- Begin auto-generated environment -->

## Read by spacedeck

| Variable | Description |
|----------|-------------|
| `EDITOR` | Fallback editor for cockpit logs, config and manifests; `$VISUAL` wins, otherwise `vi`. In zellij it replaces the cockpit pane. Inputs are revalidated on exit. |
| `HOME` | Expands `~` in config, SSH config, sync-local paths and XDG fallbacks. Unset disables paths needing HOME; empty or relative also disables XDG fallbacks and `~/.ssh/config`. Explicit local hosts need absolute HOME; sanitized children start there. |
| `LANG` | Locale for sanitized local-host children; defaults to `C`. |
| `LOGNAME` | Fallback audit actor and own-actor history when `$USER` is empty or unset; if both lack values, actor is `unknown`. |
| `NO_COLOR` | Non-empty forces cockpit `mono` over `tui.theme`; empty is ignored. Status stays textual (`unreachable`, `exited`), per <https://no-color.org>. |
| `PATH` | Baseline path for sanitized local children; a configured host path replaces it. Private approvals bind the effective path. Fixtures prepend fake tools and retain system tools. |
| `SPACEDECK_CONFIG` | `--config` overrides `$SPACEDECK_CONFIG`, then `$XDG_CONFIG_HOME/spacedeck/config.toml`. Empty `$SPACEDECK_CONFIG` means unset. |
| `SPACEDECK_SERVE_READONLY_TOKEN` | Second `serve` token for GET routes, `resources/read` and read-only tools. HTTP mutations return 403; MCP refuses mutating tools by name. Audit records the token used. A different `--readonly-token` makes `serve` exit 2. |
| `SPACEDECK_SERVE_TOKEN` | Bearer token for `serve` and `tui --remote`, kept out of process argv. A different `--token` makes either command exit 2 before binding or sending. |
| `SSH_AUTH_SOCK` | `doctor` checks agent availability before fan-out; transport uses `russh` agent auth. If unset, `doctor` warns hosts need key files or prompts, which MCP cannot answer. |
| `TERM` | Terminal type for foreground local attachment. Spacedeck validates it and omits it from local payloads and discovery. |
| `TMPDIR` | Caller-owned absolute temp dir for local children. Spacedeck defaults to the platform temp dir and leaves it in place at teardown. Fixtures keep private temp roots separate from client XDG state. |
| `USER` | Fallback SSH login when a host omits its user; also used by audit and `attach` login checks. Sanitized local children inherit it. Local approvals use kernel UID and hostname. |
| `VISUAL` | Preferred editor for cockpit bindings; `$EDITOR` is the fallback. Use for full-screen editors. |
| `XDG_CONFIG_HOME` | Config dir when `$SPACEDECK_CONFIG` is unset. Defaults to `$HOME/.config`; empty or relative means unset. |
| `XDG_STATE_HOME` | State root for `spacedeck/audit.jsonl`, plans, `spacedeck/usage.tsv`, `spacedeck/telemetry/` and `spacedeck/ledger.jsonl`. Defaults to `$HOME/.local/state`; empty or relative means unset. |
| `ZELLIJ` | Detects zellij for shell, attach or editor placement. `tui.open_in = "auto"` opens a pane when set; otherwise the cockpit suspends. Pane-specific placement also suspends outside zellij. |

## Set by spacedeck

| Variable | Description | Declared in |
|----------|-------------|-------------|
| `SPACEDECK_HOSTFILE` | Gang rank 0 only: path to its job-directory mpirun hostfile. Admission supplies rendezvous variables from `gang.rs`. | `crates/spacedeck_core/src/gang.rs` |
| `SPACEDECK_SCRIPT_B64` | Base64 `sh` script for remote exec; spacedeck does not read it locally. Pass secrets on stdin, never argv. | `crates/spacedeck_core/src/render.rs` |

## Developer knobs

Used by tests and project checks.

| Variable | Description | Read in |
|----------|-------------|---------|
| `LC_ALL` | Optional locale override in the live gang fixture’s otherwise cleared CLI child environment. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `LLVM_PROFILE_FILE` | Coverage profile path from `cargo llvm-cov`; tests clearing the environment forward it via `coverage_profile` so child profiles stay beside the parent. | `crates/spacedeck_test_support/src/lib.rs` |
| `SPACEDECK_APPROVAL_STORE` | Private temp plan-store path for approval subprocesses; not an operator setting. | `crates/spacedeck_core/tests/approval_contract.rs` |
| `SPACEDECK_APPROVAL_TOKEN` | Synthetic subprocess approval token; never use an operator token. | `crates/spacedeck_core/tests/approval_contract.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_DONE` | Completion marker from the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_GO` | Releases the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_PATH` | Atomic-publication fault worker state path. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_READY` | Readiness marker for the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_RELEASE` | Release marker after the atomic-publication fault tracer detaches. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_AUDIT_APPEND_COUNT` | Synthetic audit subprocess record count. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_AUDIT_APPEND_PATH` | Audit path for concurrent append/prune children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_BOUNDED_CHILD_PID` | Path where the bounded subprocess fixture records its child PID for timeout-cleanup checks. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_BOUNDED_CHILD_SLEEP` | Test delay for subprocess deadline cleanup; no external work. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_LEDGER_APPEND_COUNT` | Synthetic ledger subprocess record count. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LEDGER_APPEND_PATH` | Ledger path for concurrent append/prune children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LIVE_GANG` | Hosts for an explicitly enabled live gang test (`--on` syntax). Blank or unset fails prerequisites. Needs reachable real hosts, explicit `SPACEDECK_CONFIG` and private local state; copied inventory isolates target state. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_LIVE_HOST` | SSH alias for explicitly selected ignored live tests; blank or unset fails prerequisites. Use authorized scope and private HOME, XDG roots and TMPDIR. TUI fixtures need one owned mode-0700 ancestor; check each test’s other prerequisites. | `crates/spacedeck_core/src/ssh/tests.rs`, `crates/spacedeck_tui/tests/live.rs`, `crates/spacedeck_tui/tests/remote.rs` |
| `SPACEDECK_LOCAL_REMOTE_CHILD` | Isolated remote-TUI success child with private HOME, XDG, TMPDIR and scrubbed inherited environment. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOCAL_REMOTE_MARKER` | Isolated remote-TUI success marker: pass or fixture-capability skip. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOCAL_SUCCESS_CHILD` | Isolated REST/MCP success child with private HOME, XDG, TMPDIR and scrubbed inherited environment. | `crates/spacedeck_server/tests/local_success.rs` |
| `SPACEDECK_LOCAL_SUCCESS_MARKER` | Isolated server local-success result marker: pass or fixture-capability skip. | `crates/spacedeck_server/tests/local_success.rs` |
| `SPACEDECK_LOCAL_SUCCESS_UPDATE` | Rewrites shared success recording after a real isolated LocalTransport job via HTTP/HttpOps; normal tests compare facts. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOG_PRIVACY_WORKER` | Log-permission regression child; parent sets umask 022. | `crates/spacedeck_server/tests/log_fixture_privacy.rs` |
| `SPACEDECK_NOCLOBBER_CONTENT` | Synthetic competing content for private no-clobber publication. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_NOCLOBBER_PATH` | Destination for private no-clobber publication children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_PACKAGED_MCP_ARCHIVE` | Release archive checked by SHA-256 in archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_BINARY` | Executable for official-SDK packaged MCP acceptance; unset uses Cargo’s test binary for local calibration. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EVIDENCE` | Directory for durable MCP acceptance JSON and transcripts; unset writes under the private fixture root, removed during cleanup. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EXPECTED_ARCHIVE_SHA256` | Expected SHA-256 for the downloaded archive in archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EXPECTED_BINARY_SHA256` | Expected SHA-256 of the unpacked spacedeck executable in archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EXPECTED_SOURCE_SHA256` | Expected source-archive SHA-256; local calibration may report it when supplied. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_MODE` | `local-calibration` (default) or `archive`; archive mode needs verifier evidence and matching archive, source-archive and binary SHA-256 values. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_SOURCE_ARCHIVE` | Source archive checked against expected SHA-256; repository/revision labels and external build provenance are separate evidence. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_VERIFICATION_RECORD` | Verifier JSON for the archive and extracted CLI binary in archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PRINT_FRAMES` | Prints deterministic native TestBackend recovery and confirmation frames with `--nocapture`. | `crates/spacedeck_tui/src/view/tests.rs`, `crates/spacedeck_tui/tests/gpu_recovery.rs`, `crates/spacedeck_tui/tests/job_diagnostics.rs`, `crates/spacedeck_tui/tests/plan_confirmation.rs` |
| `SPACEDECK_RECORDER_CHILD_MARKER` | Private marker proving recorder subprocess assertions ran. | `crates/spacedeck_core/tests/recorder.rs` |
| `SPACEDECK_RECORDER_REGRESSION_CHILD` | Recorder regression child; its real drain must leave private XDG state empty without an injected ledger. | `crates/spacedeck_core/tests/recorder.rs` |
| `SPACEDECK_RELATIVE_PUBLICATION` | Runs the child test for relative private-file publication in an owned temp dir. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_BASE` | Synthetic timestamp base for telemetry appends. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_COUNT` | Synthetic telemetry append record count. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_DIR` | Telemetry dir for concurrent append/compact children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_HOST` | Synthetic host name for concurrent telemetry appends. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_SCRATCH_CLEANUP_CHILD` | Scratch cleanup child under private TMPDIR. | `crates/spacedeck_test_support/src/lib.rs` |
| `SPACEDECK_SCRATCH_LABEL_CHILD` | Scratch path-label child under its private temp root. | `crates/spacedeck_test_support/src/lib.rs` |
| `SPACEDECK_SSH_TEST_CHILD` | Loopback SSH child (local-bastion streaming, rejected agent or file key) with private HOME and fixture agent socket. | `crates/spacedeck_core/src/ssh/tests/certificate_loopback.rs`, `crates/spacedeck_core/src/ssh/tests/loopback.rs` |
| `SPACEDECK_STATE_LOCK_HOLDER` | Interprocess-lock child data path. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_TUI_EDITOR_CHILD` | Editor-choice test child; value must match the editor selected from `VISUAL` and `EDITOR`. | `crates/spacedeck_tui/src/tests.rs` |
| `SPACEDECK_TUI_NATIVE_LOCAL_CHILD` | Native local-success child with private HOME, XDG and TMPDIR. | `crates/spacedeck_tui/tests/local_success.rs` |
| `SPACEDECK_TUI_NATIVE_LOCAL_MARKER` | Marker proving isolated native TUI local-success assertions ran. | `crates/spacedeck_tui/tests/local_success.rs` |
| `SPACEDECK_TUI_PTY_CHILD` | Runs the terminal-lifecycle binary as a child on a private PTY: `setup-error`, `panic` or `panic-unguarded`. | `crates/spacedeck_tui/src/tests.rs` |
| `SPACEDECK_TUI_RESTORE_MARKER` | Marker for terminal restore after hangup, when the closed PTY cannot report it. | `crates/spacedeck_tui/src/tests.rs` |
| `SPACEDECK_TUI_WATCH_LEASE_CHILD` | TUI watch-lease child with private HOME, XDG and TMPDIR. | `crates/spacedeck_tui/tests/watch_lease.rs` |
| `SPACEDECK_UPDATE_RUN_ENVELOPE_V1` | Rewrites checked-in lossless and truncated run-envelope fixtures from serialized types; normal tests compare generated bytes. | `crates/spacedeck_core/tests/run_envelope_fixture.rs` |
| `SPACEDECK_Z5_CHILD` | Server submission regression child with private HOME, XDG and TMPDIR, without an injected ledger. | `crates/spacedeck_server/tests/submission_parity.rs` |
| `SPACEDECK_Z5_CHILD_MARKER` | Private marker proving server submission parity assertions ran. | `crates/spacedeck_server/tests/submission_parity.rs` |
| `XDG_CACHE_HOME` | Live fixtures require a private cache dir below their owned mode-0700 root. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_CONFIG_DIRS` | Live fixtures require one private config dir below the owned mode-0700 root; directory lists are rejected. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_DATA_DIRS` | Live fixtures require one private data-search dir below the owned mode-0700 root; directory lists are rejected. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_DATA_HOME` | Live fixtures require a private data dir below their owned mode-0700 root. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_RUNTIME_DIR` | Live fixtures require a private runtime dir below their owned mode-0700 root. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |

<!-- End auto-generated environment -->
