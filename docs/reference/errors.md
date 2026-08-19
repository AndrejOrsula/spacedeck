# Errors and exit codes

What `spacedeck` returns to a script, and what each error variant says.

**This page is generated** from the enums themselves — their `thiserror`
messages and their doc comments — by `cargo dev generate-all --mode write`. It is
a source parse rather than reflection because a `#[error("…")]` message is a
compile-time template: at run time only its rendered form exists, and a catalog
has to print `{host}`, not the one host somebody happened to construct it with.

## How to read the message column

The messages are templates. `{host}` and `{pattern:?}` are filled in at the point
of failure; `{0}` is the wrapped error. A variant marked *(the wrapped error's
own message)* is `#[error(transparent)]` and adds no text of its own.

## Partial failure is normal

A fleet operation reports per-host results and folds the identical ones. The
process exit code classifies the whole fan-out — see the first table — while each
host's own exit code stays in the results, where a script can read it per host.
A job's exit status is data too, never the CLI's exit code: `job`, `jobs` and
`tail` exit 0 whenever the *query* succeeded, whatever the job did.

<!-- Begin auto-generated errors -->

## Exit codes

The exit code classifies the *fan-out*, never a remote command's own status: a remote exit code is per-host data in the results. A query that succeeded exits 0 whatever it found.

| Code | Name | Meaning |
|------|------|---------|
| `0` | `Success` | Success on all targets. |
| `1` | `PartialFailure` | Some hosts or jobs failed. |
| `2` | `Usage` | Usage or configuration error; nothing was executed. |
| `3` | `TotalFailure` | All targets failed or were unreachable. |
| `4` | `Cancelled` | Cancelled by the user or a signal. |

## `InventoryError`

Errors produced while building an inventory.

Declared in `spacedeck_core::inventory` (`crates/spacedeck_core/src/inventory.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `PatternArityMismatch { pattern, field, hosts, addrs }` | `host pattern {pattern:?} expands to {hosts} hosts but its {field} pattern expands to {addrs}; the two must match one to one` | A host pattern and its `addr` pattern expand to different counts.<br><br>`[hosts."queue[1-10]"]` with `addr = "queue[1-3]…"` is a typo, and guessing which address belongs to which host would be worse than refusing. |
| `DuplicateHost { name, first, second }` | `host {name:?} is defined more than once (from patterns {first:?} and {second:?})` | Two `[hosts.*]` blocks expand to the same host name. |
| `GroupNamesUnknownHost { group, host }` | `group {group:?} names host {host:?}, which is not defined in [hosts.*]` | A group names a host that no `[hosts.*]` block defines.<br><br>The inventory is the allowlist, so this fails `config check` rather than silently refusing the host at run time. |
| `Pattern(…)` | `in host pattern: {0}` | A pattern in the inventory could not be expanded. |
| `Parse { message }` | `could not parse configuration: {message}` | The configuration file could not be parsed. |

## `HostSetError`

Errors produced while resolving a host-set expression.

Declared in `spacedeck_core::hostset` (`crates/spacedeck_core/src/hostset.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Empty` | `empty host-set expression` | The expression was empty or contained an empty term.<br><br>Usually a stray comma. Nothing was executed. |
| `UnclosedBracket { pattern }` | `unclosed '[' in host-set pattern {pattern:?}` | A rangeset bracket was never closed. |
| `InvalidRange { range, pattern }` | `invalid range {range:?} in host-set pattern {pattern:?}` | A range bound was not a number, or the range ran backwards. |
| `TooLarge { pattern, cap }` | `host-set pattern {pattern:?} expands to more than {cap} hosts` | The expression expands to more hosts than the cap allows.<br><br>Almost always a typo such as `node[1-100000]`. Nothing was executed. |
| `UnknownGroup { name }` | `unknown group {name:?}` | A group referenced by the expression is not defined in the inventory. |
| `UnknownHost { host }` | `host {host:?} is not in the inventory; pass --unsafe-any-host to override` | A host resolved by the expression is not in the inventory allowlist. |

## `RenderError`

Errors produced while rendering a script.

Declared in `spacedeck_core::render` (`crates/spacedeck_core/src/render.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyArgv` | `cannot render a script with an empty argv array` | The argv array was empty, so there is no command to run.<br><br>The caller passed no command. Nothing was sent to any host. |
| `InvalidEnvName { name }` | `environment variable name {name:?} is not a portable POSIX name` | An environment variable name is not a portable POSIX name.<br><br>Fix the manifest or the `--env` flag; the name cannot be escaped into something `export` accepts. |

## `ExecError`

Errors that stop a fan-out before it starts.

Anything that happens *per host* is a `HostResult`, not an error — that asymmetry is deliberate, and it is what makes partial failure first class.

Declared in `spacedeck_core::exec` (`crates/spacedeck_core/src/exec.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Render(…)` | *(the wrapped error's own message)* | The command could not be rendered. |
| `NoHosts` | `no hosts matched` | The host set resolved to no hosts.<br><br>Nothing was executed; this is a usage error rather than a quiet success. |
| `TooManyHosts { count, cap }` | `{count} hosts exceeds the configured limit of {cap}; lower the host set or raise limits.max_hosts_per_op` | The host set is larger than the configured blast-radius cap. |

## `TransportError`

Why a host could not be operated on.

These are transport-level failures, distinct from a command that ran and failed. The distinction is the whole reason `crate::contract::HostStatus` has an `Unreachable` variant.

Declared in `spacedeck_core::transport` (`crates/spacedeck_core/src/transport.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Unreachable { host, message }` | `could not reach {host}: {message}` | The host did not answer within the connect timeout.<br><br>Retryable. The host is classified `unreachable`, and the rest of the fan-out continues. |
| `AuthFailed { host, message }` | `authentication failed for {host}: {message}` | The host answered but refused the credentials.<br><br>Not retryable: retrying an authentication failure just locks accounts. |
| `ExecFailed { host, message }` | `could not execute on {host}: {message}` | The session was established but the command could not be started. |
| `TimedOut { host, timeout_ms }` | `command on {host} exceeded its {timeout_ms} ms timeout` | The command exceeded its timeout and was abandoned. |

<!-- End auto-generated errors -->
