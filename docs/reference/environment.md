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
| `HOME` | Resolves `~` in the configuration, `~/.ssh/config` for host resolution, the local side of a sync profile's paths, and the XDG fallbacks above. Nothing is read from `$HOME` when it is unset; the paths that need it are simply unavailable. | `crates/spacedeck_cli/src/config_file.rs`, `crates/spacedeck_cli/src/job_cmds.rs`, `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/ssh.rs`, `crates/spacedeck_core/src/sync.rs` |
| `LOGNAME` | The audit log's actor, when `$USER` is unset. | `crates/spacedeck_core/src/audit.rs` |
| `SPACEDECK_CONFIG` | Path to the configuration file. Checked before `$XDG_CONFIG_HOME/spacedeck/config.toml`, and overridden by `--config`. | `crates/spacedeck_cli/src/config_file.rs` |
| `SPACEDECK_SERVE_TOKEN` | The bearer token every `spacedeck serve` request must carry. Preferred over `--token`, and read first: an argument is visible in `/proc/<pid>/cmdline` to every other user on the machine, which is the same reason to keep job secrets out of argv. | `crates/spacedeck_cli/src/lib.rs` |
| `USER` | The SSH login name, when neither `defaults.user` nor the host's `ssh_config` entry supplies one. Also the actor recorded in the audit log, and what `attach` compares against to decide whether its printed `ssh` line has to state a login name of its own. | `crates/spacedeck_cli/src/lib.rs`, `crates/spacedeck_cli/src/session_cmds.rs`, `crates/spacedeck_core/src/audit.rs`, `crates/spacedeck_core/src/jobs.rs`, `crates/spacedeck_core/src/ssh.rs` |
| `XDG_CONFIG_HOME` | Where the configuration lives, when `$SPACEDECK_CONFIG` is unset. Falls back to `$HOME/.config`. | `crates/spacedeck_cli/src/config_file.rs` |
| `XDG_STATE_HOME` | Where the audit log lives (`spacedeck/audit.jsonl`). Falls back to `$HOME/.local/state`. | `crates/spacedeck_core/src/audit.rs` |

## Set by spacedeck

These are put into another process's environment rather than read from spacedeck's own.

| Variable | Description | Declared in |
|----------|-------------|-------------|
| `SPACEDECK_SCRIPT_B64` | The wire protocol carries the base64-encoded `sh` script to the remote host in the exec environment, because SSH exec is `$SHELL -c` and a login shell parses the command string before `sh` ever sees it. Set on the remote process, never read from spacedeck's own environment. Secret values never travel here — argv is world-readable through `/proc/<pid>/cmdline`, so they go on stdin. | `crates/spacedeck_core/src/render.rs` |

## Developer knobs

Not part of the tool's surface: these gate tests when working on spacedeck itself.

| Variable | Description | Read in |
|----------|-------------|---------|
| `SPACEDECK_LIVE_HOST` | An SSH alias to run the `#[ignore]`d live tests against: `SPACEDECK_LIVE_HOST=<alias> cargo test --features system -- --ignored`. Unset, those tests skip. | `crates/spacedeck_core/src/ssh.rs` |

<!-- End auto-generated environment -->
