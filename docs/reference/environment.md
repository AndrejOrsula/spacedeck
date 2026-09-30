# Environment reference

Every environment variable spacedeck reads, and the one it sets.

**This page is generated.** The set of variables comes from the code — the
`env::var` call sites are collected by walking the workspace's expressions — and
the prose comes from `crates/spacedeck_dev/environment.toml`. The generator
refuses to run when the two disagree in either direction, so a new variable
cannot reach `main` undocumented and a documented one cannot outlive the code
that read it.

## What is deliberately not here

Secret values. `env_passthrough` names variables the client lifts from its own
environment into a job's, and those values travel as channel data on stdin
 precisely so they appear in no command line, no log, no `--json` result
and no audit record. Naming them here would be the same mistake at one remove.

<!-- Begin auto-generated environment -->

## Read by spacedeck

| Variable | Description | Read in |
|----------|-------------|---------|
| `EDITOR` | The editor the cockpit opens for `E` on a log, `e` on the configuration, and `e` on a manifest in the submit modal. `$VISUAL` is preferred where both are set, which is the convention every other terminal tool follows; neither set falls back to `vi`. Inside zellij the editor replaces the cockpit's own pane and blocks, so that "on return, re-validate" means something. | `crates/spacedeck_tui/src/lib.rs` |
| `HOME` | Resolves `~` in the configuration, `~/.ssh/config` for host resolution, the local side of a sync profile's paths, and the XDG fallbacks above. Nothing is read from `$HOME` when it is unset; the paths that need it are simply unavailable. Explicit local hosts require an absolute HOME and start their sanitized child processes there. | `crates/spacedeck_cli/src/config_file.rs`, `crates/spacedeck_cli/src/job_cmds.rs`, `crates/spacedeck_cli/src/workflow_cmds.rs`, `crates/spacedeck_cli/tests/documented_examples.rs`, `crates/spacedeck_cli/tests/local_success.rs`, `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/doctor.rs`, `crates/spacedeck_core/src/ledger.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/src/ring.rs`, `crates/spacedeck_core/src/ssh.rs`, `crates/spacedeck_core/src/sync.rs`, `crates/spacedeck_core/src/transport.rs`, `crates/spacedeck_core/src/usage.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_core/tests/sync_local.rs`, `crates/spacedeck_server/src/watch.rs`, `crates/spacedeck_server/src/workflow.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/src/ops.rs`, `crates/spacedeck_tui/tests/local_success.rs` |
| `LANG` | Locale copied into sanitized local-host children; defaults to C when absent. | `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/tests/local_transport.rs` |
| `LOGNAME` | The audit log's actor, when `$USER` is unset. | `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/ledger.rs` |
| `NO_COLOR` | Set and non-empty, this forces the cockpit's `mono` theme whatever `tui.theme` says — the cross-program convention at <https://no-color.org>. It costs nothing here because colour is never the only carrier of state: a job's status is a word, an unreachable host says "unreachable", an exited session says "exited". An *empty* value is deliberately not honoured, per the convention, so a bare `export NO_COLOR=` in a shell profile does not silently drop every colour. | `crates/spacedeck_tui/src/lib.rs` |
| `PATH` | Baseline executable search path for sanitized local-host children. A configured host path replaces it. Private local approvals bind the effective value. Also read by fixtures to prepend fake tools while retaining required system tools. | `crates/spacedeck_cli/tests/cli.rs`, `crates/spacedeck_cli/tests/completions.rs`, `crates/spacedeck_cli/tests/documented_examples.rs`, `crates/spacedeck_cli/tests/manifests.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/src/transport.rs`, `crates/spacedeck_core/tests/job_lifecycle.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_CONFIG` | Path to the configuration file. Checked before `$XDG_CONFIG_HOME/spacedeck/config.toml`, and overridden by `--config`. | `crates/spacedeck_cli/src/config_file.rs` |
| `SPACEDECK_SERVE_READONLY_TOKEN` | A second bearer token for `spacedeck serve` that opens the reads and nothing else: the `GET` routes, `resources/read` and the tools that declare themselves read-only. Every mutating route answers it 403 with the reason, and every mutating tool refuses it by name. This is the token to give a phone — the listener reaches every host in the inventory, and a device that installed the cockpit from a QR code should not be able to `run` on twenty machines. The audit trail records which of the two tokens acted, so the phone can be told from the operator. Set with a different value from `--readonly-token`, `serve` refuses with exit 2. | `crates/spacedeck_cli/src/lib.rs` |
| `SPACEDECK_SERVE_TOKEN` | The bearer token every `spacedeck serve` request must carry, and the one `spacedeck tui --remote` sends. Preferred over `--token`: an argument is visible in `/proc/<pid>/cmdline` to every other user on the machine, which is the same reason to keep job secrets out of argv. Set both ways with different values, `serve` and `tui --remote` refuse with exit 2 before anything is bound or sent, rather than letting either one win silently . | `crates/spacedeck_cli/src/lib.rs`, `crates/spacedeck_core/src/doctor.rs` |
| `SSH_AUTH_SOCK` | Read by `doctor` only, to say whether an agent is reachable before the first fan-out; the transport itself asks `russh` for the agent the way `ssh` would. Unset, `doctor` warns that every host will need a key file or a prompt, which the MCP face cannot answer. | `crates/spacedeck_core/src/doctor.rs` |
| `TERM` | Terminal type retained only for foreground local attachment after length and character validation. Local payloads and discovery do not inherit it. | `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/tests/local_transport.rs` |
| `TMPDIR` | Caller-owned absolute temporary root for production local-host children; falls back to the platform temporary directory. Transport teardown never removes it. Fixtures set private roots separately from client XDG state. | `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_core/tests/recorder.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/tests/local_success.rs` |
| `USER` | The SSH login name, when neither `defaults.user` nor the host's `ssh_config` entry supplies one. Also the actor recorded in the audit log, and what `attach` compares against to decide whether its printed `ssh` line has to state a login name of its own. Also copied into the minimal local-host environment; kernel UID and hostname, rather than USER, establish local approval identity. | `crates/spacedeck_cli/src/lib.rs`, `crates/spacedeck_cli/src/session_cmds.rs`, `crates/spacedeck_cli/tests/documented_examples.rs`, `crates/spacedeck_cli/tests/local_success.rs`, `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/jobs.rs`, `crates/spacedeck_core/src/ledger.rs`, `crates/spacedeck_core/src/local.rs`, `crates/spacedeck_core/src/ssh.rs`, `crates/spacedeck_core/tests/local_transport.rs`, `crates/spacedeck_server/src/operations.rs`, `crates/spacedeck_server/tests/local_success.rs`, `crates/spacedeck_tui/src/ops.rs`, `crates/spacedeck_tui/tests/live.rs`, `crates/spacedeck_tui/tests/local_remote.rs`, `crates/spacedeck_tui/tests/local_success.rs`, `crates/spacedeck_tui/tests/remote.rs` |
| `VISUAL` | Preferred over `$EDITOR` for the cockpit's editor bindings, per the usual convention: `$VISUAL` names a full-screen editor and `$EDITOR` may name a line editor. | `crates/spacedeck_tui/src/lib.rs` |
| `XDG_CONFIG_HOME` | Where the configuration lives, when `$SPACEDECK_CONFIG` is unset. Falls back to `$HOME/.config`. | `crates/spacedeck_cli/src/config_file.rs` |
| `XDG_STATE_HOME` | Where the audit log (`spacedeck/audit.jsonl`), the plan store, the read-path counter (`spacedeck/usage.tsv`), the telemetry ring (`spacedeck/telemetry/`) and the ledger (`spacedeck/ledger.jsonl`) live. Falls back to `$HOME/.local/state`. | `crates/spacedeck_cli/tests/documented_examples.rs`, `crates/spacedeck_cli/tests/local_success.rs`, `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/ledger.rs`, `crates/spacedeck_core/src/ring.rs`, `crates/spacedeck_core/src/usage.rs`, `crates/spacedeck_server/tests/submission_parity.rs`, `crates/spacedeck_tui/tests/local_success.rs` |
| `ZELLIJ` | Set by zellij inside a session, and read to decide where the cockpit opens a shell, an attach or an editor. With it set, `tui.open_in = "auto"` means a pane beside the cockpit; without it, the cockpit suspends and hands the terminal over. A placement naming a pane falls back to suspending outside zellij rather than failing, because the operator asked to open a shell and where it lands is the smaller half of that. | `crates/spacedeck_tui/src/lib.rs` |

## Set by spacedeck

These are put into another process's environment rather than read from spacedeck's own.

| Variable | Description | Declared in |
|----------|-------------|-------------|
| `SPACEDECK_HOSTFILE` | Set on rank 0 of a gang and on no other rank: the path of the mpirun hostfile inside that rank's own job directory. Only rank 0 gets it, because handing every worker a path that one of them has invites a confusing failure, and it lives inside the job directory so two gangs launched together cannot overwrite each other's. The rendezvous set beside it — `SPACEDECK_RANK`, `SPACEDECK_WORLD_SIZE`, `SPACEDECK_COORD_ADDR`, `SPACEDECK_COORD_PORT`, `SPACEDECK_ROLE`, `SPACEDECK_PEERS` and the rest — is generated from the admission rather than named in the code, so it is documented with the gang schema in the design documents rather than here. | `crates/spacedeck_core/src/gang.rs` |
| `SPACEDECK_SCRIPT_B64` | The wire protocol carries the base64-encoded `sh` script to the remote host in the exec environment, because SSH exec is `$SHELL -c` and a login shell parses the command string before `sh` ever sees it. Set on the remote process, never read from spacedeck's own environment. Secret values never travel here — argv is world-readable through `/proc/<pid>/cmdline`, so they go on stdin. | `crates/spacedeck_core/src/render.rs` |

## Developer knobs

Not part of the tool's surface: these gate tests when working on spacedeck itself.

| Variable | Description | Read in |
|----------|-------------|---------|
| `SPACEDECK_APPROVAL_STORE` | Private temporary plan-store path passed only to approval subprocess tests; not an operator configuration setting. | `crates/spacedeck_core/tests/approval_contract.rs` |
| `SPACEDECK_APPROVAL_TOKEN` | Synthetic approval token passed only to approval subprocess tests; never use an operator token. | `crates/spacedeck_core/tests/approval_contract.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_DONE` | Temporary completion marker written by the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_GO` | Temporary start marker used to release the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_PATH` | Temporary state path passed to the atomic-publication fault-injection worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_READY` | Temporary readiness marker used by the paused atomic-publication fault worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_ATOMIC_REPLACE_FAULT_RELEASE` | Temporary release marker used after the atomic-publication fault tracer detaches. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_AUDIT_APPEND_COUNT` | Synthetic record count for the audit subprocess regression. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_AUDIT_APPEND_PATH` | Temporary audit path passed to the child process in concurrent append/prune tests. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LEDGER_APPEND_COUNT` | Synthetic record count for the ledger subprocess regression. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LEDGER_APPEND_PATH` | Temporary ledger path passed to the child process in concurrent append/prune tests. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_LIVE_GANG` | A host-set expression to launch the live gang test against, in the shape `--on` takes. Unset, that test skips — a gang needs several real hosts that can reach each other, which is the one thing a loopback cannot stand in for. | `crates/spacedeck_cli/tests/live_gang.rs` |
| `SPACEDECK_LIVE_HOST` | An SSH alias to run the `#[ignore]`d live tests against: `SPACEDECK_LIVE_HOST=<alias> cargo test --features system -- --ignored`. Unset, those tests skip. | `crates/spacedeck_core/src/ssh.rs`, `crates/spacedeck_tui/tests/live.rs`, `crates/spacedeck_tui/tests/remote.rs` |
| `SPACEDECK_LOCAL_REMOTE_CHILD` | Selects the isolated remote-TUI successful-operation test child with private HOME/XDG/TMPDIR and a scrubbed inherited environment. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_LOCAL_SUCCESS_CHILD` | Selects the isolated REST/MCP successful-operation test child with private HOME/XDG/TMPDIR and a scrubbed inherited environment. | `crates/spacedeck_server/tests/local_success.rs` |
| `SPACEDECK_LOCAL_SUCCESS_UPDATE` | Explicitly regenerates the shared success recording after a real isolated LocalTransport job succeeds through HTTP/HttpOps; ordinary tests only compare the recorded facts. | `crates/spacedeck_tui/tests/local_remote.rs` |
| `SPACEDECK_NOCLOBBER_CONTENT` | Synthetic competing contents passed to a private no-clobber publication worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_NOCLOBBER_PATH` | Temporary destination passed to child processes in the private no-clobber publication regression. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_PRINT_FRAMES` | Prints deterministic native recovery and command-confirmation TestBackend frames when running their tests with --nocapture. | `crates/spacedeck_tui/src/view.rs`, `crates/spacedeck_tui/tests/gpu_recovery.rs`, `crates/spacedeck_tui/tests/job_diagnostics.rs`, `crates/spacedeck_tui/tests/plan_confirmation.rs` |
| `SPACEDECK_RECORDER_REGRESSION_CHILD` | Selects the isolated child of the recorder regression; its real drain must leave private XDG state empty without an injected ledger. | `crates/spacedeck_core/tests/recorder.rs` |
| `SPACEDECK_RELATIVE_PUBLICATION` | Enables the child-process test of relative private-file publication in an owned temporary directory. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_BASE` | Synthetic timestamp base passed to a telemetry append worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_COUNT` | Synthetic record count passed to a telemetry append worker. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_DIR` | Temporary telemetry directory passed to child processes in concurrent append/compact tests. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_RING_APPEND_HOST` | Synthetic host name passed to child processes in the concurrent telemetry regression. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_STATE_LOCK_HOLDER` | Temporary data path passed to the child process in the interprocess lock regression. | `crates/spacedeck_core/tests/state_integrity.rs` |
| `SPACEDECK_TUI_NATIVE_LOCAL_CHILD` | Selects the native local-success test child under its private HOME/XDG/TMPDIR environment. | `crates/spacedeck_tui/tests/local_success.rs` |
| `SPACEDECK_Z5_CHILD` | Selects the isolated server submission regression child with private HOME/XDG/TMPDIR and no injected ledger. | `crates/spacedeck_server/tests/submission_parity.rs` |

<!-- End auto-generated environment -->
