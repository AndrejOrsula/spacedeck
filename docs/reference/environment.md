# Environment reference

Environment variables spacedeck reads or sets.

**Generated source:** code identifies variables; `crates/spacedeck_dev/environment.toml` documents them. Generation fails if the two lists differ.

## What is deliberately not here

This page names variables, never values. `env_passthrough` sends values from the client to a job over stdin, keeping them out of command lines, logs, JSON output and audit records.

<!-- Begin auto-generated environment -->

## Read by spacedeck

| Variable | Description | Read in |
|----------|-------------|---------|
| `EDITOR` | Fallback editor for cockpit log, config and manifest actions. `$VISUAL` takes precedence; if neither is set, uses `vi`. In zellij it replaces the cockpit pane and blocks until return, then inputs are revalidated. | `crates/spacedeck_tui/src/runtime.rs` |
| `HOME` | Expands `~` in config, SSH config, sync-local paths and XDG fallbacks. Unset disables paths that need HOME; empty or relative HOME disables XDG fallbacks and `~/.ssh/config`. Explicit local hosts require absolute HOME and start sanitized children there. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/src/paths.rs`, `crates/spacedeck_core/src/ssh.rs`, `crates/spacedeck_core/src/ssh/tests/loopback.rs`, `crates/spacedeck_core/src/sync/tests.rs`, `crates/spacedeck_core/src/transport/tests.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_core/tests/sync_local.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_test_support/src/lib.rs`, `crates/spacedeck_tui/tests/common/mod.rs`, `crates/spacedeck_tui/tests/local_success.rs` |
| `LANG` | Locale for sanitized local-host children; defaults to `C`. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/tests/local_transport.rs` |
| `LOGNAME` | Audit actor and own-actor history fallback when `$USER` is unset or empty; `unknown` if both are. | `crates/spacedeck_core/src/audit.rs` |
| `NO_COLOR` | A non-empty value forces the cockpit `mono` theme over `tui.theme`; empty is ignored. Status remains textual (`unreachable`, `exited`), following <https://no-color.org>. | `crates/spacedeck_tui/src/theme.rs` |
| `PATH` | Baseline executable path for sanitized local children, replaced by a configured host path. Private approvals bind the effective path; fixtures prepend fake tools while retaining system tools. | `crates/spacedeck_cli/tests/cli.rs`, `crates/spacedeck_cli/tests/completions.rs`, `crates/spacedeck_cli/tests/documented_examples.rs`, `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_cli/tests/manifests.rs`, `crates/spacedeck_core/src/jobs/tests/meta.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/src/test_exec.rs`, `crates/spacedeck_core/src/transport/tests.rs`, `crates/spacedeck_core/tests/job_lifecycle.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_core/tests/submission_cas.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_CONFIG` | Configuration file path. Checked before `$XDG_CONFIG_HOME/spacedeck/config.toml`; `--config` overrides it. Empty means unset. | `crates/spacedeck_cli/src/config_file.rs`, `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_SERVE_READONLY_TOKEN` | Second `serve` token for GET routes, `resources/read` and read-only tools. Mutations return 403 or refuse by name. Audit records which token acted. A different `--readonly-token` value makes `serve` exit 2. | `crates/spacedeck_cli/src/dispatch.rs` |
| `SPACEDECK_SERVE_TOKEN` | Bearer token required by `serve` and sent by `tui --remote`. Preferred to `--token` to keep it out of process argv. Different values supplied both ways make both commands exit 2 before binding or sending. | `crates/spacedeck_cli/src/dispatch.rs`, `crates/spacedeck_core/src/doctor.rs` |
| `SSH_AUTH_SOCK` | `doctor` checks this before fan-out to report agent availability; transport uses `russh` agent auth. When unset, `doctor` warns that hosts need key files or prompts, which MCP cannot answer. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/doctor.rs` |
| `TERM` | Validated terminal type for foreground local attachment only; excluded from local payloads and discovery. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/tests/local_transport.rs` |
| `TMPDIR` | Caller-owned absolute temp root for production local children; defaults to the platform temp directory and is never removed by transport teardown. Fixtures use separate private roots from client XDG state. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_core/tests/recorder.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/tests/common/mod.rs`, `crates/spacedeck_tui/tests/local_success.rs`, `crates/spacedeck_tui/tests/watch_lease.rs` |
| `USER` | SSH login fallback when host config has no user; audit actor and `attach` login comparison. Copied to sanitized local children. Local approval identity uses kernel UID and hostname. | `crates/spacedeck_cli/src/dispatch.rs`, `crates/spacedeck_cli/src/session_cmds/attach.rs`, `crates/spacedeck_cli/tests/documented_examples.rs`, `crates/spacedeck_cli/tests/local_success.rs`, `crates/spacedeck_cli/tests/workflow_submit_errors.rs`, `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/jobs/submit.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/src/ssh/tests.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/src/ops/native.rs`, `crates/spacedeck_tui/tests/live.rs`, `crates/spacedeck_tui/tests/local_remote.rs`, `crates/spacedeck_tui/tests/local_success.rs`, `crates/spacedeck_tui/tests/remote.rs` |
| `VISUAL` | Preferred editor for cockpit bindings; `$EDITOR` is the fallback. Use this for a full-screen editor. | `crates/spacedeck_tui/src/runtime.rs` |
| `XDG_CONFIG_HOME` | Config directory used when `$SPACEDECK_CONFIG` is unset. Defaults to `$HOME/.config`; empty or relative values mean unset. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/paths.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_STATE_HOME` | State root for `spacedeck/audit.jsonl`, the plan store, `spacedeck/usage.tsv`, `spacedeck/telemetry/` and `spacedeck/ledger.jsonl`. Defaults to `$HOME/.local/state`; empty or relative values mean unset. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_core/src/paths.rs`, `crates/spacedeck_server/tests/submission_parity.rs`, `crates/spacedeck_test_support/src/lib.rs`, `crates/spacedeck_tui/src/tests.rs`, `crates/spacedeck_tui/tests/common/mod.rs`, `crates/spacedeck_tui/tests/local_success.rs` |
| `ZELLIJ` | Detected inside zellij to choose shell, attach or editor placement. `tui.open_in = "auto"` opens a pane when set and suspends the cockpit otherwise. Pane-specific placement also suspends outside zellij. | `crates/spacedeck_tui/src/placement.rs` |

## Set by spacedeck

These are put into another process's environment rather than read from spacedeck's own.

| Variable | Description | Declared in |
|----------|-------------|-------------|
| `SPACEDECK_HOSTFILE` | Set only on gang rank 0 to its mpirun hostfile inside that rank’s job directory. Rendezvous variables are generated from admission; their schema is owned by `gang.rs`. | `crates/spacedeck_core/src/gang.rs` |
| `SPACEDECK_SCRIPT_B64` | Remote exec variable carrying the base64 `sh` script; spacedeck does not read it from its own environment. Pass secrets on stdin, never argv. | `crates/spacedeck_core/src/render.rs` |

## Developer knobs

Not part of the tool's surface: these gate tests when working on spacedeck itself.

| Variable | Description | Read in |
|----------|-------------|---------|
| `LC_ALL` | Optional locale override kept in the live gang fixture’s otherwise cleared CLI child environment. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `LLVM_PROFILE_FILE` | Coverage profile path set by `cargo llvm-cov`; cleared-environment tests forward it via `coverage_profile` so child profiles stay beside the parent. | `crates/spacedeck_test_support/src/lib.rs` |
| `SPACEDECK_APPROVAL_STORE` | Private temporary plan-store path for approval subprocess tests; not an operator setting. | `crates/spacedeck_core/tests/approval_contract.rs` |
| `SPACEDECK_APPROVAL_TOKEN` | Synthetic approval token for subprocess tests; never use an operator token. | `crates/spacedeck_core/tests/approval_contract.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_DONE` | Completion marker written by the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_GO` | Start marker that releases the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_PATH` | Temporary state path for the atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_READY` | Readiness marker for the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_RELEASE` | Release marker written after the atomic-publication fault tracer detaches. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_AUDIT_APPEND_COUNT` | Synthetic record count for the audit subprocess test. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_AUDIT_APPEND_PATH` | Temporary audit path for concurrent append/prune test children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_BOUNDED_CHILD_PID` | Test-only path where the bounded subprocess fixture records its child PID for timeout cleanup checks. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_BOUNDED_CHILD_SLEEP` | Test-only delay for exercising subprocess deadline cleanup without external work. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_LEDGER_APPEND_COUNT` | Synthetic record count for the ledger subprocess test. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LEDGER_APPEND_PATH` | Temporary ledger path for concurrent append/prune test children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LIVE_GANG` | Selects hosts for an explicitly enabled live gang test (`--on` syntax). Blank or unset fails prerequisites. Requires reachable real hosts, explicit `SPACEDECK_CONFIG` and private local state; copied inventory isolates target state. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_LIVE_HOST` | SSH alias for explicitly selected ignored live tests; blank or unset fails prerequisites. Use authorized scope and private HOME, XDG roots and TMPDIR. TUI fixtures require one owned mode-0700 ancestor; check each test’s remaining prerequisites. | `crates/spacedeck_core/src/ssh/tests.rs`, `crates/spacedeck_tui/tests/live.rs`, `crates/spacedeck_tui/tests/remote.rs` |
| `SPACEDECK_LOCAL_REMOTE_CHILD` | Selects the isolated remote-TUI success-test child with private HOME, XDG, TMPDIR and scrubbed inherited environment. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOCAL_REMOTE_MARKER` | Result marker for the isolated remote-TUI success test; records pass or fixture-capability skip. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOCAL_SUCCESS_CHILD` | Selects the isolated REST/MCP success-test child with private HOME, XDG, TMPDIR and scrubbed inherited environment. | `crates/spacedeck_server/tests/local_success.rs` |
| `SPACEDECK_LOCAL_SUCCESS_MARKER` | Result marker for isolated server local-success tests; records pass or fixture-capability skip. | `crates/spacedeck_server/tests/local_success.rs` |
| `SPACEDECK_LOCAL_SUCCESS_UPDATE` | Rewrites the shared success recording after a real isolated LocalTransport job through HTTP/HttpOps; normal tests compare recorded facts. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOG_PRIVACY_WORKER` | Selects the child process for the log-permission regression; parent sets umask 022. | `crates/spacedeck_server/tests/log_fixture_privacy.rs` |
| `SPACEDECK_NOCLOBBER_CONTENT` | Synthetic competing content for a private no-clobber publication worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_NOCLOBBER_PATH` | Temporary destination for private no-clobber publication test children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_PACKAGED_MCP_ARCHIVE` | Downloaded release archive whose SHA-256 is checked by archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_BINARY` | Selects the executable for official-SDK packaged MCP acceptance; unset uses Cargo’s test binary for local calibration. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EVIDENCE` | Directory for durable MCP acceptance JSON and transcripts; unset writes under the private fixture root, removed during cleanup. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EXPECTED_ARCHIVE_SHA256` | Expected SHA-256 of the downloaded release archive for archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EXPECTED_BINARY_SHA256` | Expected SHA-256 of the selected unpacked spacedeck executable for archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_EXPECTED_SOURCE_SHA256` | Expected SHA-256 of the source archive; local calibration may report it when supplied. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_MODE` | Chooses `local-calibration` (default) or `archive`; archive mode requires verifier evidence and matching archive, source-archive and binary SHA-256 values. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_SOURCE_ARCHIVE` | Source archive checked against expected SHA-256; repository/revision labels and external build provenance remain separate evidence. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PACKAGED_MCP_VERIFICATION_RECORD` | Verifier JSON for the release archive and extracted CLI binary used by archive-mode MCP acceptance. | `crates/spacedeck_cli/tests/packaged_mcp.rs` |
| `SPACEDECK_PRINT_FRAMES` | Prints deterministic native TestBackend recovery and confirmation frames under `--nocapture`. | `crates/spacedeck_tui/src/view/tests.rs`, `crates/spacedeck_tui/tests/gpu_recovery.rs`, `crates/spacedeck_tui/tests/job_diagnostics.rs`, `crates/spacedeck_tui/tests/plan_confirmation.rs` |
| `SPACEDECK_RECORDER_CHILD_MARKER` | Private completion-marker path proving recorder subprocess assertions ran. | `crates/spacedeck_core/tests/recorder.rs` |
| `SPACEDECK_RECORDER_REGRESSION_CHILD` | Selects the recorder regression child; its real drain must leave private XDG state empty without an injected ledger. | `crates/spacedeck_core/tests/recorder.rs` |
| `SPACEDECK_RELATIVE_PUBLICATION` | Enables the child-process test for relative private-file publication under an owned temporary directory. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_BASE` | Synthetic timestamp base for a telemetry append worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_COUNT` | Synthetic record count for a telemetry append worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_DIR` | Temporary telemetry directory for concurrent append/compact test children. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_HOST` | Synthetic host name for the concurrent telemetry test. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_SCRATCH_CLEANUP_CHILD` | Selects the scratch cleanup test child under private TMPDIR. | `crates/spacedeck_test_support/src/lib.rs` |
| `SPACEDECK_SCRATCH_LABEL_CHILD` | Selects the scratch path-label test child under its private temporary root. | `crates/spacedeck_test_support/src/lib.rs` |
| `SPACEDECK_SSH_TEST_CHILD` | Selects a loopback SSH test child (local-bastion streaming, rejected agent or file key) with private HOME and fixture agent socket. | `crates/spacedeck_core/src/ssh/tests/loopback.rs` |
| `SPACEDECK_STATE_LOCK_HOLDER` | Temporary data path for the interprocess-lock test child. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_TUI_EDITOR_CHILD` | Selects the editor-choice test child; value must match the editor chosen from `VISUAL` and `EDITOR`. | `crates/spacedeck_tui/src/tests.rs` |
| `SPACEDECK_TUI_NATIVE_LOCAL_CHILD` | Selects the native local-success test child with private HOME, XDG and TMPDIR. | `crates/spacedeck_tui/tests/local_success.rs` |
| `SPACEDECK_TUI_NATIVE_LOCAL_MARKER` | Completion marker proving isolated native TUI local-success assertions ran. | `crates/spacedeck_tui/tests/local_success.rs` |
| `SPACEDECK_TUI_PTY_CHILD` | Makes the terminal-lifecycle test binary run as a child on a private PTY: `setup-error`, `panic` or `panic-unguarded`. | `crates/spacedeck_tui/src/tests.rs` |
| `SPACEDECK_TUI_RESTORE_MARKER` | Marker path where the terminal-lifecycle child records restore after hangup, when the closed PTY cannot report it. | `crates/spacedeck_tui/src/tests.rs` |
| `SPACEDECK_TUI_WATCH_LEASE_CHILD` | Selects the TUI watch-lease test child with private HOME, XDG and TMPDIR. | `crates/spacedeck_tui/tests/watch_lease.rs` |
| `SPACEDECK_UPDATE_RUN_ENVELOPE_V1` | Rewrites checked-in lossless and truncated run-envelope fixtures from serialized contract types; normal tests compare generated bytes. | `crates/spacedeck_core/tests/run_envelope_fixture.rs` |
| `SPACEDECK_Z5_CHILD` | Selects the server submission regression child with private HOME, XDG and TMPDIR, without an injected ledger. | `crates/spacedeck_server/tests/submission_parity.rs` |
| `SPACEDECK_Z5_CHILD_MARKER` | Private completion-marker path proving server submission parity assertions ran. | `crates/spacedeck_server/tests/submission_parity.rs` |
| `XDG_CACHE_HOME` | Required private cache directory for selected live fixtures, beneath their owned mode-0700 root. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_CONFIG_DIRS` | Required by selected live fixtures: one private config directory beneath the owned mode-0700 root; directory lists are rejected. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_DATA_DIRS` | Required by selected live fixtures: one private data search directory beneath the owned mode-0700 root; directory lists are rejected. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_DATA_HOME` | Required private data directory for selected live fixtures, beneath their owned mode-0700 root. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |
| `XDG_RUNTIME_DIR` | Required private runtime directory for selected live fixtures, beneath their owned mode-0700 root. | `crates/spacedeck_cli/tests/live_gang.rs`, `crates/spacedeck_tui/tests/common/mod.rs` |

<!-- End auto-generated environment -->
