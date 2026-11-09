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

The exit code classifies the *fan-out*, never a remote command's own status: a remote exit code is per-host data in the results. A query that succeeded exits 0 whatever it found. `jobs` and `sessions` listings succeed when at least one host answered; unreachable hosts remain counted in the summary. They exit 3 only when no host answered.

| Code | Name | Meaning |
|------|------|---------|
| `0` | `Success` | Success on all targets. |
| `1` | `PartialFailure` | Some hosts or jobs failed. |
| `2` | `Usage` | Usage or configuration error; nothing was executed. |
| `3` | `TotalFailure` | All targets failed or were unreachable. |
| `4` | `Cancelled` | Cancelled by the user or a signal. |

## Refusal codes

A machine-readable classification of a refusal.<br><br>The exit code classifies the fan-out and nothing else, so an agent deciding what to do about a refusal had only the English sentence to go on — and a sentence is not an interface: "host \"sprak1\" is not in the inventory (did you mean \"queue1\"?)" and "the host set matched no hosts" call for different actions and differ only in prose. The MCP face sends one in an error's `data`, the HTTP face as `code` in the failure envelope, and the command line's `--json` error envelope as `code` whenever the failing operation named one; a failure written only for a person carries the sentence alone rather than a guessed classification.<br><br>The wire form is the variant name in `snake_case`, which a test pins.

| Code | Meaning |
|------|---------|
| `unknown_host` | A host named by the expression is not in the inventory. |
| `unknown_group` | A group named by the expression is not defined. |
| `matched_nothing` | The expression parsed but named nothing. |
| `too_many_hosts` | The expression named more hosts than `limits.max_hosts_per_op`. |
| `no_exec` | A host in the set is tagged `no-exec` and the verb runs something. |
| `no_eligible_host` | Nothing in the resolved set may take the work now: every host was kept out by a weekday reservation, a closed inventory window, or by placement, and nothing ran. |
| `identity_mismatch` | A host is not the machine its inventory entry describes: the probe contradicted its `machine_id` or `hostname` expectation, and nothing ran there. |
| `invalid_host_set` | The host-set expression does not parse, or names a host outside the inventory that a job path cannot hold as one component. |
| `invalid_manifest` | The manifest does not parse, or does not expand. |
| `invalid_arguments` | The arguments are wrong: missing, contradictory, or unparseable. |
| `plan_required` | The call needs a plan token it did not carry. |
| `plan_refused` | The plan token was unknown, spent, expired, or minted for another call. |
| `not_found` | What was asked for is not there: a job, a manifest, a profile, a session. The caller's error on every face — MCP `invalid_params`, HTTP 404, command-line exit 2 — because nothing ran on its behalf. |
| `unreachable` | A host could not be reached, or the command could not be run on it. Retryable when the transport says so — MCP `internal_error` with `retryable` in `data`, or an `isError` result for a listing no host answered; HTTP 503, beside the row for a ping; command-line exit 3 when no host answered (or 1 for a partial failure in other fan-outs). `jobs` and `sessions` listings exit 0 when any host answers; remaining unreachable hosts stay in `summary.unreachable`. `jobs` also names each host it could not poll in an `unreachable` array of `host`, `error` and `retryable` rows. |
| `internal` | Something went wrong that is not the caller's fault, including a host that answered with malformed pane data. |

## `AuditLookupError`

Why an audit record prefix could not be resolved for replay.

Declared in `spacedeck_core::audit` (`crates/spacedeck_core/src/audit.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `NotFound { id, path }` | `no record with id {id} in {path}` | No record matched the requested id prefix. |
| `Ambiguous { id, count, ids }` | `{id} names {count} records; give more of the id: {ids}` | More than one record matched the requested id prefix. |
| `Read { path, source }` | `could not read {path}: {source}` | The audit log could not be read. |

## `WatchModelError`

Errors in the shared watch request model.

Declared in `spacedeck_core::ops` (`crates/spacedeck_core/src/ops.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `InvalidControlId { reason }` | `invalid watch control identity: {reason}` | A caller identity was absent, oversized, or unsafe as wire data. |
| `EmptyOperationId` | `watch operation id is empty` | A control operation did not name an operation. |

## `GangWatchError`

Errors while attaching a gang watch to target-side state.

Declared in `spacedeck_core::ops` (`crates/spacedeck_core/src/ops.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `NotFound { gang_id }` | `no stored gang manifest {gang_id:?} on the requested hosts` | No manifest matched the requested identity and host set. |
| `NoCoordinatedRun { gang_id }` | `no coordinated run exists for gang {gang_id:?}` | No coordinated run exists, so a caller may consider legacy discovery. |
| `AmbiguousRuns { gang_id, run_ids }` | `gang {gang_id:?} has multiple coordinated runs; select one: {run_ids:?}` | More than one coordinated run exists and no selector was supplied. |
| `Manifest(…)` | `cannot read gang manifest: {0}` | The stored manifest could not be decoded. |
| `Gang(…)` | `cannot build gang watch plan: {0}` | The stored manifest is not a valid gang plan. |
| `Polling(…)` | `gang watch polling failed: {0}` | A target query failed before it returned a member list. |
| `EmptyMembership { gang_id }` | `gang {gang_id:?} has no retained member records` | A manifest was found but no retained member record was visible. |
| `MembershipUncertain { gang_id, reason }` | `gang {gang_id:?} membership is uncertain: {reason}` | The target data did not prove the complete admitted world and rank map.<br><br>A watch must fail closed here. Treating a pruned retained record, malformed legacy metadata or a member whose identity changed as an absent rank can turn a partial gang into a false successful completion. A host that could not be read at all is not evidence about the gang: that is a `Self::Polling` failure, an unavailable host. |
| `Observer(…)` | `gang watch progress callback failed: {0}` | The operation's progress sink rejected an event. |

## `WatchError`

Errors from admission and lifecycle controls.

Declared in `spacedeck_server::watch` (`crates/spacedeck_server/src/watch.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `InvalidControl` | `invalid watch control identity: use 16-128 ASCII letters, digits, '.', '_' or '-'` | The configured or requested control identity is not usable.<br><br>The message is the rule, not a guess at which part of it was broken: it said "empty, too long or contains control whitespace", which a two-character identity is none of, and the rule itself was nowhere an agent could read it. It never echoes the identity, which is a credential. |
| `Capacity { limit }` | `active watch limit reached ({limit})` | The active watch cap is full. |
| `ControlConflict` | `watch control identity already owns a different operation` | A control identity already owns another effective operation. |
| `NotFound` | `watch operation was not found` | The operation does not exist in active or retained terminal state. |
| `NotOwner` | `watch operation is owned by another caller` | The control identity did not own the operation. |
| `Unavailable` | `watch state is unavailable` | A watch mutex was poisoned and its contents are unavailable. |
| `TooSoon { retry_after_ms }` | `heartbeat arrived too soon; retry in {retry_after_ms} ms` | Heartbeat arrived before the minimum interval. |

## `SecretEnvironmentError`

A refusal of explicit environment input; messages never contain values.

Declared in `spacedeck_core::env` (`crates/spacedeck_core/src/env.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `InvalidName` | `an environment name is invalid or uses the reserved __sd_ prefix` | A name is not portable or uses the reserved shell-protocol prefix. |
| `InvalidValue { name }` | `environment value for {name} contains NUL` | A value contains NUL, which an operating-system environment cannot carry. |
| `DuplicateName { name }` | `environment name {name} occurs more than once` | One request assigns the same name more than once. |
| `TooLarge` | `explicit environment exceeds 256 entries or 1048576 bytes` | The entry count or combined name/value byte budget was exceeded. |

## `SshConfigDiagnostic`

A diagnostic found while reading an SSH configuration.

Declared in `spacedeck_core::ssh` (`crates/spacedeck_core/src/ssh.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `UnsupportedMatch { path, line, condition, reason }` | `unsupported Match condition at {path}:{line}: {condition} ({reason})` | A `Match` condition spacedeck cannot evaluate safely. |
| `Malformed { path, line, message }` | `malformed SSH config at {path}:{line}: {message}` | A malformed directive was skipped. |
| `Include(…)` | *(the wrapped error's own message)* | A checked load failed while expanding an include. |

## `SshConfigError`

An error that prevents a checked SSH configuration load from being trusted.

Declared in `spacedeck_core::ssh` (`crates/spacedeck_core/src/ssh.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Io { path, message }` | `could not read SSH config {path}: {message}` | The root file or an include could not be read. |
| `IncludeNotFound { path, including }` | `SSH config include {path} from {including} does not exist` | An explicit include named no file. |
| `IncludeNoMatch { pattern, including }` | `SSH config include pattern {pattern} from {including} matched no files` | A wildcard include matched no files. |
| `IncludeCycle { chain }` | `SSH config include cycle: {chain}` | An include would recurse into a file already being read. |
| `IncludeDepthExceeded { path, limit }` | `SSH config include depth at {path} exceeds the limit of {limit}` | Include nesting exceeded the bound. |
| `IncludeFileLimit { path, limit }` | `SSH config include count at {path} exceeds the limit of {limit}` | Include file count exceeded the bound. |
| `IncludeSizeLimit { path, limit, total }` | `SSH config include bytes at {path} exceed the limit of {limit} (would read {total})` | Include byte count exceeded the bound. |
| `Unresolved { alias, reasons }` | `SSH config for {alias} is unresolved: {reasons}` | A resolved alias depends on an unsupported or malformed setting. |

## `AuthorityError`

Errors from authority, owner, and token identity validation.

Declared in `spacedeck_core::token` (`crates/spacedeck_core/src/token.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyComponent { field }` | `token authority {field} is empty` | A required component was empty. |
| `InvalidComponent { field, reason }` | `token authority {field} is invalid: {reason}` | A component violates its bounded path/configuration grammar. |
| `UnknownLocator { locator }` | `token authority locator {locator:?} is not present in the inventory` | The configured locator does not exist in the complete inventory. |
| `DuplicateLocator { locator }` | `token authority locator {locator:?} appears more than once in the inventory` | An invalid inventory contains the locator more than once. |
| `UnsupportedProtocol { found, expected }` | `token protocol {found:?} is unsupported; expected {expected:?}` | The protocol version is not understood. |
| `UnsupportedDigest { found, expected }` | `token digest {found:?} is unsupported; expected {expected:?}` | The digest version is not understood. |
| `InvalidDigest { digest }` | `token digest {digest:?} is not a 64-character hexadecimal value` | A token digest is malformed. |
| `InvalidToken` | `idempotency token is empty, oversized, or contains control characters` | A token is outside the bounded request grammar. |
| `InvalidOwner { reason }` | `token owner is invalid: {reason}` | An owner identity cannot be framed or decoded safely. |
| `InvalidFingerprint` | `token owner fingerprint is not a 64-character hexadecimal value` | A stored owner fingerprint is malformed. |
| `InvalidCreatedAt` | `token owner creation time is outside the 48-bit ULID range` | A persisted creation time cannot fit in the ULID timestamp prefix. |
| `MachineIdMismatch { expected, actual }` | `token authority machine identity mismatch: expected {expected:?}, got {actual:?}` | The authority locator answered with a different machine identity. |
| `InvalidSubmissionRecord { reason }` | `submission record is invalid: {reason}` | A durable submission record is malformed or violates its phase invariants. |
| `InvalidSubmissionField { field }` | `submission record field {field} is invalid` | A submission record field is outside its bounded path-safe grammar. |

## `MigrationError`

Errors from planning a legacy authority migration.

Declared in `spacedeck_core::token` (`crates/spacedeck_core/src/token.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `WritersNotFenced` | `legacy token authorities must be fenced before migration` | A writer could still publish to a legacy authority. |
| `IncompleteScan { expected, observed }` | `legacy token migration needs a complete scan of {expected} declared authority set(s); only {observed} were scanned` | The declared authority set was not scanned completely. |
| `ScanSetMismatch { expected, observed }` | `legacy token migration scan covered {observed} authority set(s), but {expected} were declared` | The scanner's visited-authority evidence does not match the declared set. Claims are never merged from a partial or over-broad scan. |
| `NoDeclaredAuthorities` | `legacy token migration needs at least one declared authority` | No legacy authority was declared. |
| `NamespaceReset { old, new }` | `token migration cannot reset namespace from {old:?} to {new:?}; retain the old namespace or perform an explicit fenced migration` | A new namespace would forget old claims. |
| `UndeclaredAuthority { authority }` | `legacy token claim names undeclared authority {authority:?}` | A claim came from an authority outside the declared scan set. |
| `MalformedDigest { digest }` | `legacy token claim has malformed digest {digest:?}` | A digest/path component was malformed. |
| `DuplicateAuthority { authority }` | `legacy migration declares authority {authority:?} more than once` | The same authority was listed twice. |
| `MalformedOwner { digest }` | `legacy token claim for digest {digest:?} has malformed owner metadata` | A legacy owner record could not be decoded or safely framed. |
| `InvalidAuthority { message }` | `legacy migration proposed an invalid authority: {message}` | The proposed authority configuration is invalid. |

## `LegacyScanError`

A legacy scan failed before it could produce complete evidence.

Declared in `spacedeck_core::token_migration` (`crates/spacedeck_core/src/token_migration.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `NoAuthorities` | `legacy token migration needs at least one declared authority` | No complete authority inventory was supplied. |
| `InvalidNamespace { namespace }` | `legacy token migration namespace {namespace:?} is invalid` | The namespace supplied for legacy claims is unsafe or absent. |
| `DuplicateAuthority { authority }` | `legacy token migration declares authority {authority:?} more than once` | The explicit authority inventory names one locator more than once. |
| `AuthorityLimit { limit }` | `legacy token migration declares more than {limit} authorities` | The declared authority inventory exceeds the client-side bound. |
| `InvalidAuthority { authority }` | `legacy token migration authority {authority:?} is an invalid path component` | An authority locator cannot safely identify a target. |
| `AuthorityUnavailable { authority, message }` | `legacy token authority {authority:?} is unavailable: {message}` | Capability probing or the read-only scan could not reach an authority. |
| `ReadFailed { authority, exit, message }` | `legacy token authority {authority:?} scan failed with exit {exit:?}: {message}` | The remote scan command returned a non-zero status. |
| `OutputTruncated { authority }` | `legacy token authority {authority:?} scan response was truncated` | The transport cut the scan response at its output ceiling. |
| `MissingTokenRoot { authority }` | `legacy token authority {authority:?} has no readable token root` | The legacy token root does not exist, so absence cannot be proven. |
| `MalformedResponse { authority, line, reason }` | `legacy token authority {authority:?} returned malformed scan data at line {line}: {reason}` | The target returned a response outside the versioned scan protocol. |
| `MissingOwner { authority, digest }` | `legacy token authority {authority:?} has no owner for digest {digest:?}` | A legacy token directory has no owner entry and may still be publishing. |
| `AmbiguousClaim { authority, digest, owners }` | `legacy token authority {authority:?} has ambiguous owners for digest {digest:?}: {owners:?}` | One digest has more than one legacy owner entry on one authority. |
| `MixedVersion { authority, digest, marker }` | `legacy token authority {authority:?} has mixed token protocol evidence for digest {digest:?}: {marker:?}` | A token directory contains the v3 owner file instead of only legacy owner directories. |
| `PathAnomaly { authority, kind, name }` | `legacy token authority {authority:?} has a path anomaly ({kind}) at {name:?}` | A target entry cannot safely be interpreted as a legacy path component. |
| `DuplicateClaim { authority, digest }` | `legacy token authority {authority:?} returned duplicate evidence for digest {digest:?}` | The same digest was emitted twice by one authority scan. |
| `EntryLimit { authority, limit }` | `legacy token authority {authority:?} exceeded the scan entry limit of {limit}` | The target exceeded the bounded scan entry budget. |
| `EvidenceLimit { authority, limit }` | `legacy token migration evidence at authority {authority:?} exceeds the aggregate limit of {limit} authorities and claims` | The authority names and decoded claims exceed the aggregate evidence bound. |

## `InventoryError`

Errors produced while building an inventory.

Declared in `spacedeck_core::inventory` (`crates/spacedeck_core/src/inventory.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `PatternArityMismatch { pattern, field, hosts, addrs }` | `host pattern {pattern:?} expands to {hosts} hosts but its {field} pattern expands to {addrs}; the two must match one to one` | A host pattern and its `addr` pattern expand to different counts.<br><br>`[hosts."queue[1-10]"]` with `addr = "queue[1-3]…"` is a typo, and guessing which address belongs to which host would be worse than refusing. |
| `DuplicateHost { name, first, second }` | `host {name:?} is defined more than once (from patterns {first:?} and {second:?})` | Two `[hosts.*]` blocks expand to the same host name. |
| `GroupNamesUnknownHost { group, host }` | `group {group:?} names host {host:?}, which is not defined in [hosts.*]` | A group names a host that no `[hosts.*]` block defines.<br><br>The inventory is the allowlist, so this fails `config check` rather than silently refusing the host at run time. |
| `ReservedGroupName { name }` | `group {name:?} uses a reserved name; @{name} always means every inventory host eligible for it, so rename the group` | A `[groups]` entry uses a name the host-set grammar reserves.<br><br>`@all` always means every inventory host eligible for it (every host not marked `no-exec`) and is resolved before configured groups are consulted, so a group spelled `all` could never narrow a set. Accepting it would let `all = ["queue1"]` read as a one-host group while `@all` still touches the whole fleet. |
| `MacOnPattern { pattern, count }` | `[hosts.{pattern:?}] names {count} hosts and one mac; a MAC address is one NIC's, so give each host its own block` | A host pattern naming several hosts carries a `mac`, which is one NIC's address and cannot belong to all of them. |
| `UnselectableName { kind, name }` | `{kind} {name:?} cannot be selected in a host set: a {kind} cannot be empty, begin or end with whitespace, contain ',' or '!' outside brackets, or leave a bracket open` | A tag or group name the host-set grammar cannot select as one term. |
| `UnselectableHost { pattern, name }` | `[hosts.{pattern:?}] names host {name:?}, which a host set cannot select: a host name cannot be empty, begin or end with whitespace, begin with '@' or '%', or contain ',' or '!'` | A host name the host-set grammar cannot select as itself. |
| `PathUnsafeHost { pattern, name }` | `[hosts.{pattern:?}] names host {name:?}, which a job path cannot hold as one component: a host name cannot contain '/' or be '.' or '..'` | A host name a job path cannot hold as one component.<br><br>`{host}` renders into a job's `cwd`, and placement measures disk on the directory above it: a host named `..` would move every job past the directory measured. |
| `OptionLikeAddress { pattern, field, value }` | `[hosts.{pattern:?}] {field} {value:?} begins with '-', which an SSH client reads as an option rather than as a host; an address that starts with a dash cannot be distinguished from `-oProxyCommand=…` and is refused` | An `addr` or `peer_addr` that an SSH client would read as an option.<br><br>`addr = "-oProxyCommand=…"` is a host that runs a command on the *operator's* machine the first time anything reaches for it. The inventory is the allowlist and adding a host to it is already a grant of access, but a grant of access to a remote machine is not a grant to execute locally, and the two must not be spelled the same way. |
| `LocalWithAddress { pattern }` | `[hosts.{pattern:?}] local = true cannot be combined with an explicit addr; omit addr for local hosts` | A local host cannot also configure an explicit SSH address. |
| `NotAnIpv6Literal { pattern, field, value }` | `[hosts.{pattern:?}] {field} {value:?} is bracketed but is not an IPv6 literal; brackets around an address are only for IPv6 literals such as "[2001:db8::1]" or "[fe80::1%eth0]", with no port, while a numeric rangeset is written inside a name such as "node[1-4]"` | An `addr` or `peer_addr` written in brackets that is not an IPv6 literal.<br><br>Brackets around an address mean exactly one thing: an IPv6 literal, optionally with a `%zone`, as in `[2001:db8::1]` or `[fe80::1%eth0]`. A value that is bracketed but does not parse as one is neither an address nor a rangeset, and guessing which was meant would be worse than saying what the brackets mean. |
| `BadMac { pattern, reason }` | `[hosts.{pattern:?}] mac: {reason}` | A `mac` that is not a MAC address. |
| `BadReserve { pattern, reason }` | `[hosts.{pattern:?}] reserve: {reason}` | A `reserve` with no day, a day named twice, or a timezone that is empty or unknown to this system. |
| `BadWindow { pattern, reason }` | `[hosts.{pattern:?}] {reason}` | A `window` without a timezone, with a time that is not strictly HH:MM, with equal open and close times, or with a timezone unknown to this system. |
| `IdentityOnPattern { pattern, field, count }` | `[hosts.{pattern:?}] names {count} hosts and one {field}; one machine has one identity, so give each host its own block` | A host pattern naming several hosts carries a `machine_id` or `hostname`, which belongs to one machine. |
| `EmptyIdentity { pattern, field }` | `[hosts.{pattern:?}] {field} cannot be empty` | An empty `machine_id` or `hostname` expectation. |
| `InvalidTokenAuthority { message }` | `invalid token authority: {message}` | The configured token authority is malformed, absent, or non-executable. |
| `Pattern(…)` | `in host pattern: {0}` | A pattern in the inventory could not be expanded. |
| `Parse { message }` | `could not parse configuration: {message}` | The configuration file could not be parsed. |

## `AliasRootError`

A read-only alias-root consistency failure.

Declared in `spacedeck_core::alias_root` (`crates/spacedeck_core/src/alias_root.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `MissingMachineId { host }` | `host {host:?} has no measured machine id; its state root cannot be compared` | A successful capability answer did not contain a stable machine id. |
| `ConflictingRoots { machine_id, hosts, roots }` | `machine {machine_id:?} has aliases {hosts:?} with differing derived state roots {roots:?}` | Aliases measured the same machine but derived different roots. |

## `HostSetError`

Errors produced while resolving a host-set expression.

Declared in `spacedeck_core::hostset` (`crates/spacedeck_core/src/hostset.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Empty` | `empty host-set expression` | The expression was empty or contained an empty term.<br><br>Usually a stray comma. Nothing was executed. |
| `UnclosedBracket { pattern }` | `unclosed '[' in host-set pattern {pattern:?}` | A rangeset bracket was never closed. |
| `InvalidRange { range, pattern }` | `invalid range {range:?} in host-set pattern {pattern:?}` | A range bound was not a number, or the range ran backwards. |
| `TooLarge { pattern, cap }` | `host-set pattern {pattern:?} expands to more than {cap} hosts` | The expression expands to more hosts than the cap allows.<br><br>Almost always a typo such as `node[1-100000]`. Nothing was executed. |
| `TooManyGroups { pattern, max }` | `host-set pattern {pattern:?} has more than {max} bracket groups` | The pattern has more bracket groups than `MAX_BRACKET_GROUPS`.<br><br>Each group is one level of expansion, so a long run of groups would recurse as deep as the pattern is long. Nothing was executed. |
| `UnknownGroup { name, hint, known }` | `unknown group {name:?}{hint}{known}` | A group referenced by the expression is not defined in the inventory.<br><br>The known names come with it, and the closest of them when one is close. A mistyped `@group` is the same mistake as a mistyped sync profile, and that one has always answered with the list — leaving the reader to go and find `config sets` themselves was the inconsistency. |
| `UnknownHost { host, hint }` | `host {host:?} is not in the inventory{hint}` | A host resolved by the expression is not in the inventory allowlist.<br><br>Two different mistakes end here: a typo, which the hint answers, and a host that is deliberately outside the inventory. Only the command line has an answer to the second — `--unsafe-any-host` — so the message does not name it: the MCP and HTTP faces have no override, and an agent told to pass a flag its face does not have retries in a loop or asks a person to relaunch with a flag that changes nothing. The command line appends `UNKNOWN_HOST_OVERRIDE_HINT` itself. |
| `PathUnsafeHost { host }` | `host {host:?} cannot be used outside the inventory: a job path cannot hold it as one component, because a host name cannot contain '/' or be '.' or '..'` | A host outside the inventory, named under `--unsafe-any-host`, that a job path cannot hold as one component, as the inventory refuses for its own entries. |
| `OptionLikeHost { host }` | `host {host:?} cannot be used outside the inventory: it begins with '-', which ssh and rsync would read as an option` | A host outside the inventory, named under `--unsafe-any-host`, that begins with a dash. Its name becomes its address, and an address reaches `ssh` and `rsync` argv, where a leading dash is an option, so the inventory refuses such an address for its own entries. |
| `MatchedNothing { expression }` | `{expression} matched no hosts in the inventory` | The expression parsed but named nothing.<br><br>A group with no members, a tag nothing carries, or a difference that removed everything it unioned. Nothing was executed. |
| `TooManyHosts { count, cap }` | `{count} hosts exceeds the configured limit of {cap}; lower the host set or raise limits.max_hosts_per_op` | The expression resolved to more hosts than `limits.max_hosts_per_op`.<br><br>The message is `crate::exec::ExecError::TooManyHosts`'s word for word, so the blast-radius refusal reads the same whichever layer produced it. It is written out rather than formatted from that variant because the errors page is generated from these literals; a test compares the two strings, so the copy cannot drift silently. |
| `NoExec { refusal }` | `{refusal}` | A host in the set is tagged `no-exec` and the verb runs something. |

## `ManifestError`

Errors produced while parsing, validating or expanding a manifest.

Declared in `spacedeck_core::manifest` (`crates/spacedeck_core/src/manifest.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Parse { message }` | `manifest is not valid: {message}` | The document is not valid TOML, or does not match the schema.<br><br>The message is the parser's own, which names the line. |
| `NoCommand { name }` | `manifest {name:?} declares no command` | A manifest with no `command` anywhere. |
| `NoSuchAxis { name, axis, known }` | `manifest {name:?} has no axis {axis:?}; its axes are {known}` | An axis override naming an axis the manifest does not have.<br><br>Refused rather than added. `--set seeds=3` on a manifest whose axis is `seed` would otherwise plan the whole five-seed sweep *and* a new one-point axis nobody asked for — the sweep runs, the results look plausible, and the narrowing the operator typed did not happen. |
| `UnimplementedKey { name, key, instead }` | `manifest {name:?} sets {key}, which is accepted by the schema and not yet acted on: {instead}` | A key the schema accepts and nothing acts on.<br><br>Refused rather than ignored. A manifest key that parses and does nothing is the worst kind of no-op: the run succeeds, the results look fine, and the thing the key was there to guarantee never happened. `sync_before` spent its whole life like this — accepted, and pushing no code, so every sweep that relied on it ran against whatever source was already on the hosts. |
| `EmptyCommand { name }` | `manifest {name:?} has an empty command array` | An argv array with no elements. |
| `EmptyAxis { axis }` | `matrix axis {axis:?} has no values, so the manifest expands to zero jobs` | An axis with no values.<br><br>Refused rather than treated as "skip this axis": a manifest expanding to zero jobs is a typo every time, and the silent version of this bug looks like a scheduler that did nothing. |
| `ReservedAxis { axis }` | `matrix axis {axis:?} collides with the built-in template variable of the same name` | An axis name that collides with a variable spacedeck supplies. |
| `UnknownVariable { context, variable, available }` | `{context}: unknown template variable {{{variable}}}; available: {available}` | A template referred to a variable that does not exist. |
| `UnbalancedBrace { context, text }` | `{context}: unbalanced brace in template {text:?} (write {{{{ and }}}} for literals)` | A brace was opened and not closed, or closed without being opened. |
| `SelfReferentialTag { name }` | `manifest {name:?}: tag template refers to {{tag}}` | `tag` referred to itself. |
| `InvalidEnvName { name }` | `environment variable name {name:?} is not a portable POSIX name` | An environment variable name that cannot be exported. |
| `TooManyJobs { jobs, limit }` | `manifest expands to {jobs} jobs, over the limit of {limit}` | The expansion is larger than the configured cap. |
| `DiskPathsTooLarge { name, limit }` | `manifest {name:?}: the cwd directories its disk policy measures exceed {limit} bytes; render fewer path-valued axes into cwd` | The directories a disk policy would measure for `cwd` do not fit the placement read (`DISK_PATHS_BUDGET`). |
| `CwdClimbsPastBuiltin { name }` | `manifest {name:?}: cwd climbs out of its directory after a builtin variable, whose value is not known before launch, so its disk policy cannot measure where the job runs` | A disk policy cannot tell which filesystem a `cwd` lands on, because it climbs out after a builtin. |
| `GangNotSupported { name }` | `manifest {name:?} is a gang; gang manifests are not supported here` | A gang manifest reached the matrix expander. |
| `GangKeyInMatrix { name, key }` | `manifest {name:?} is kind = "matrix" but sets gang key {key:?}` | A matrix manifest carried gang-only keys. |

## `RenderError`

Errors produced while rendering a script.

Declared in `spacedeck_core::render` (`crates/spacedeck_core/src/render.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyArgv` | `cannot render a script with an empty argv array` | The argv array was empty, so there is no command to run.<br><br>The caller passed no command. Nothing was sent to any host. |
| `InvalidEnvName { name }` | `environment variable name {name:?} is not a portable POSIX name` | An environment variable name is not a portable POSIX name.<br><br>Fix the manifest or the `--env` flag; the name cannot be escaped into something `export` accepts. |
| `InvalidEnvValue { name }` | `environment variable {name:?} contains NUL and cannot be exported` | An environment value contains a NUL byte.<br><br>Process environments use NUL as the entry terminator, so there is no representation that preserves this value after decoding on the target. |
| `ContainsNul` | `the command contains a NUL byte, which the target shell would silently drop` | An argument, the script body or the working directory contains a NUL byte.<br><br>The target decodes the script in a command substitution, which drops NUL, so the command would run with different text than it was given. |
| `ScriptTooLarge { bytes, ceiling }` | `the rendered script encodes to {bytes} bytes and the most one command-line argument carries is {ceiling} — the wire carries the whole script inside one. Move it with a `sync` profile and `run` it from where it lands` | The rendered script does not fit in one command-line argument.<br><br>`body_refusal` measures the body, which is what a caller writes; this measures what is actually sent, which is the body plus the prologue, the working directory, the environment and the argv. A body just under the ceiling with a large `--env` beside it used to pass that check and then fail on the target as an opaque `E2BIG` from the operating system. |

## `LaunchError`

Errors produced while rendering the target-side scripts.

Declared in `spacedeck_core::launch` (`crates/spacedeck_core/src/launch.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyCommand` | `cannot launch an empty command` | The command was empty. |
| `ScriptTooLarge { bytes, ceiling }` | `the rendered launch script encodes to {bytes} bytes and the most one command-line argument carries is {ceiling}; move the payload with a `sync` profile and run it from where it lands` | The rendered script does not fit in one command-line argument. |
| `InvalidEnvName { name }` | `environment variable name {name:?} is not a portable POSIX name` | An environment variable name cannot be exported. |
| `InvalidEnvValue { name }` | `environment variable {name:?} contains NUL and cannot be exported` | An environment value cannot be represented by the target process. |
| `ContainsNul` | `the command contains a NUL byte, which the target shell would silently drop` | The command or its working directory contains a NUL byte.<br><br>The target decodes the launch script in a command substitution, which drops NUL, so the job would run different text than it was given. |
| `Metadata { message }` | `cannot serialise job metadata: {message}` | The job's own metadata could not be serialised. |
| `TerminatorCollision { terminator }` | `the command contains the generated here-document terminator {terminator:?}` | A generated script would have contained its own here-document terminator.<br><br>Only reachable from the shell command form, where the user supplies raw text. Refused rather than escaped: a here-document has no escaping, so the alternative is a script that silently ends early. |

## `GangError`

Errors from gang planning.

Declared in `spacedeck_core::gang` (`crates/spacedeck_core/src/gang.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `NotAGang { name }` | `manifest {name:?} is kind = "matrix"; gang planning needs kind = "gang"` | The manifest is not a gang. |
| `NoWorkers { name }` | `gang {name:?} declares no workers` | `workers` was absent or zero. |
| `QuorumTooLarge { name, min_workers, workers }` | `gang {name:?} wants a quorum of {min_workers} from only {workers} worker(s)` | `min_workers` exceeds `workers`. |
| `BadRankKey { name, key }` | `gang {name:?} has a rank block keyed {key:?}, which is not a rank, `N..`, or `N..M`` | A `[rank.*]` key is not a rank or a rank range. |
| `BadValue { name, key, value, accepted }` | `gang {name:?}: {key} = {value:?} is not one of {accepted}` | An enumerated value was not one of the accepted spellings. |

## `WakeError`

What a wake refused to do, before anything was sent.

Declared in `spacedeck_core::wake` (`crates/spacedeck_core/src/wake.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `LocalTarget { hosts }` | `cannot wake local host(s) as targets: {hosts}; local hosts have no separate LAN target` | A local inventory host was selected as a wake target. |
| `NoMac { hosts }` | `no mac for {hosts}: `wake` needs `mac = ".."` on the host in the inventory` | A host in the set has no `mac` in the inventory. |
| `BadMac { host, detail }` | `{host}: {detail}` | A host has a `mac` that is not one. |
| `Unreachable { host, detail }` | `{host}: {detail}` | A relay could not be reached to ask what it can run. |
| `NoSender { host }` | `{host} has no python3, which is the sender a relay needs; wake through another peer or install it there` | A relay has no sender for the packet. |
| `Relay(…)` | `{0}` | The relayed run itself failed. |
| `WindowClosed(…)` | `{0}` | A target or relay is outside its inventory `window`; every such host is named, and nothing was sent. |

## `AdmissionFailure`

Why admission could not place a gang.

Declared in `spacedeck_core::gang` (`crates/spacedeck_core/src/gang.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `BelowQuorum { admitted, needed }` | `only {admitted} of {needed} rank(s) could be placed; the gang waits rather than launching partially` | Fewer ranks could be placed than the quorum requires.<br><br>The gang waits whole rather than launching partially: a fragment sits forever on a `world_size` that will never arrive. |
| `NoPeerAddress { host, addr }` | `host {host} has no usable peer address (client addr {addr:?}); set peer_addr to an IP address or DNS hostname without a port` | An admitted host has no address other targets could use.<br><br>Refused rather than attempted, because the alternative is a gang that launches and hangs at rendezvous with no spacedeck-visible cause. |
| `RankUnplaceable { rank, constraint }` | `rank {rank} requires {constraint}, which no host with room satisfies; the gang waits rather than misplacing it` | A rank's hard placement constraint could not be met.<br><br>Hard on purpose: a `[rank.0] on = "edge"` that degrades to "anywhere" strands the coordinator on a Queue while the big GPU idles. |
| `NoCoordinator { reason }` | `rank 0 could not be placed ({reason}), and every other rank is told to rendezvous with it; the gang waits rather than launching without a coordinator` | Rank 0 could not be placed, so there is nothing for the others to rendezvous with.<br><br>Quorum counts ranks, and a coordinator is one rank among them — so a gang whose workers all fit and whose coordinator does not passed the quorum test and launched. Every survivor was then told to dial `{coord}`, which resolved to the lowest *admitted* rank: another worker, running worker code, listening on nothing. The rendezvous contract is written in terms of rank 0, so its absence is not a smaller gang but a broken one.<br><br>The way in is the ordinary shape rather than an exotic one: the coordinator usually holds the model, so it is the largest rank and the first to fail to find room. |
| `WorkerPortOutOfRange { base, ranks, host, port }` | `worker_port_base = {base} plus {ranks} rank(s) on {host} reaches port {port}, which is past 65535; lower worker_port_base or spread the gang` | A worker's listening port would fall outside the port range.<br><br>`worker_port_base + local_rank` is computed in `u32`, so it does not overflow — it silently produces a number no socket can bind and no peer can dial, and `pack` is the placement that makes it reachable by putting many ranks on one host. Refused at admission, where the number of ranks per host is finally known, rather than shipped into a peer list as `192.0.2.8:65600`. |
| `LimitExceeded { limit, requested, allowed }` | `gang requests {requested} rank(s), but {limit} permits at most {allowed}; lower workers or raise the configured limit` | A configured blast-radius or concurrency limit cannot carry the requested gang. |
| `SearchExhausted { explored, budget }` | `gang admission search exhausted after {explored} state(s) (budget {budget}); retry with a larger search budget` | The bounded placement search could not establish a result before its work budget ran out. |

## `PlanError`

Errors from the plan store.

Declared in `spacedeck_core::plan` (`crates/spacedeck_core/src/plan.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Unknown { token }` | `plan token is unknown, already used, or revoked` | No such token, or it has already been spent.<br><br>The two are deliberately one error: a token is one-shot, so "already used" and "never existed" are the same answer to the only question that matters — this call is not authorised. |
| `Expired { token }` | `plan token expired; make the plan again and re-read it` | The token was valid but is past its lifetime. |
| `WrongAction { token, minted_for, offered_for }` | `plan token was minted for {minted_for:?}, not {offered_for:?}` | The token was minted for a different verb. |
| `Unsupported { token, format }` | `plan token uses unsupported approval format {format:?}; make the plan again` | The stored record predates the private approval format or uses a format this release does not understand. |
| `BindingMismatch { token, approved, asked, difference }` | `plan token does not match the approved request: {difference}` | The stored record is valid, but the confirming request differs from the request that was approved. A confirming call spends this token. |
| `Io { path, message }` | `cannot use the plan store at {path}: {message}` | The store could not be read or written. |

## `GateError`

Errors the gate itself raises.

Declared in `spacedeck_core::plan` (`crates/spacedeck_core/src/plan.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Token(…)` | *(the wrapped error's own message)* | The token is unknown, spent, expired, or minted for another verb. |
| `WrongCall { token, action, approved, asked, difference }` | `plan token was minted for a different {action}: it approved {approved} host(s) and this call has {asked} host(s); {difference}. The token is now spent; call {action} again without one to get a plan for what you actually want to do` | The token was valid but was minted for a different call.<br><br>Spent either way: a token offered for the wrong call must not stay usable, or a caller can try variations until one is accepted, which is the opposite of what one-shot is for. |
| `PlanOnlyToken { token }` | `plan-only request cannot also consume a plan token` | A plan token was supplied to a preview request. Preview never spends a token and never executes; confirm by sending the token without this mode enabled. |

## `SyncError`

Errors from the sync layer.

Declared in `spacedeck_core::sync` (`crates/spacedeck_core/src/sync/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `NoSuchProfile { name, hint, known }` | `no sync profile named {name:?}{hint}; known profiles: {known}` | The named profile is not in the configuration. |
| `Incomplete { name, direction, missing }` | `sync profile {name:?} is a {direction} but has no {missing}` | A profile is missing a key its direction requires. |
| `MalformedEndpoint { name, field, value }` | `sync profile {name:?}: {field} = {value:?} is not <host-set>:<path>` | A remote endpoint is not `<host-set>:<path>`. |
| `UnknownVariable { name, value, variable }` | `sync profile {name:?}: into = {value:?} uses {{{variable}}}, which is not a variable here (only {{host}} is)` | A pull profile's `into` uses a variable that does not exist. |
| `VerifyOnPush { name }` | `sync profile {name:?} is a push and sets verify, which runs as a local process in the destination — and a push's destination is on another machine; run the check as a separate `submit`, or drop the key` | A push profile set `verify`, which only a pull can run.<br><br>The hook runs as a local process in the destination directory, and a push's destination is on another machine. Running it here would check the *source*; running it there would mean executing a command on the target, which is a different verb with a different blast radius and a different answer for a host tagged `no-exec`.<br><br>Refused rather than skipped. Silently ignoring the key gives an operator a profile that reports every transfer verified and verifies nothing, which is worse than the check being unavailable. |
| `DeleteIntoSharedPath { name, into }` | `sync profile {name:?} pulls into {into:?} with delete = true, and that path is the same for every host — each host would delete the files the previous one just fetched. Put {{host}} in `into`, or drop `delete`` | A pull sets `delete` into a directory every host shares.<br><br>`{host}` is what keeps a fleet-wide pull from having ten hosts overwrite each other. With `delete` on and without it, they do worse than overwrite: each host in turn removes everything the previous ones brought, and the profile ends having collected one host's files and destroyed the rest. Refused, because there is no reading of that configuration under which it is what someone meant. |
| `FetchIntoSharedPath { into, hosts }` | `fetching from {hosts} hosts into {into:?} would put them all in one directory, and files with the same name would overwrite each other; put {{host}} in the destination` | A one-off `fetch` would land several hosts in one directory.<br><br>A written profile may pull many hosts into one path: an operator who typed that block chose it, and there are trees where the files are disjoint and accumulating them is the point. A `fetch` is typed once, at a prompt, about a directory whose contents nobody has looked at yet — and the shape it is used for is `~/runs` from every host, where the file names are identical on every one of them. The last host would win and nothing would say so.<br><br>Refused rather than serialised, because "which host did this come from" is not a question the result can answer afterwards. |
| `UnsafeRemotePath { name, path, character }` | `sync profile {name:?}: the remote path {path:?} contains {character:?}, which the remote shell would read as syntax rather than as part of a path` | A remote path contains a character the remote shell would read as syntax.<br><br>`rsync` hands the remote path to a shell on the far side — that is how `~` expands — so a path containing `;`, `$(…)` or a backtick is a command on a machine the operator reached with an SSH key. |
| `MkpathNamedUserTilde { name, path }` | `sync profile {name:?}: mkpath cannot create named-user remote path {path:?}; use ~ or ~/...` | `mkpath` cannot safely prepare a named-user tilde path. |
| `MkpathRsyncPathOverride { name }` | `sync profile {name:?}: mkpath cannot be combined with an rsync-path override in rsync_args` | `rsync_args` attempted to replace the destination-parent guard. |
| `RsyncArgsOptionTerminator { name }` | `sync profile {name:?}: rsync_args cannot contain the standalone option terminator --` | `rsync_args` attempted to take ownership of the option terminator. |
| `MkpathInvalidDestination { name, path, reason }` | `sync profile {name:?}: cannot prepare mkpath destination {path:?}: {reason}` | The shared parent-wrapper renderer rejected a destination. |
| `LocalPathInvalid { name, path, reason }` | `sync profile {name:?}: local path {path:?} is invalid: {reason}` | A local transfer path is empty, unsafe, or cannot be resolved locally. |
| `LocalPathOverlap { name, source_path, destination }` | `sync profile {name:?}: local source {source_path:?} overlaps destination {destination:?} with delete = true` | A local transfer would let `delete` remove its source tree. |
| `LocalPathResolution { name, path, reason }` | `sync profile {name:?}: local path {path:?} could not be resolved: {reason}` | Existing local ancestors could not be resolved safely. |
| `NotRunnable { message }` | `could not run rsync: {message}` | `rsync` itself could not be started. |
| `DestinationCreate { path, message }` | `could not create local sync destination {path:?}: {message}; create the parent directory first or check its permissions` | The local destination for a pull could not be prepared.<br><br>This is reported before `rsync` starts. Otherwise an inaccessible parent is misreported as a generic transfer failure, which leaves the operator guessing whether the remote host, `rsync`, or the local filesystem was at fault. |
| `EmptyCommand { command }` | `could not run {command}: command argv is empty` | A process command was empty and therefore could not be started. |
| `Cancelled { remote_state_unknown }` | `sync cancelled (remote state unknown: {remote_state_unknown})` | A running local process was cancelled and reaped.<br><br>The local `rsync` process is owned by this operation and is killed and waited for before this error is returned. A remote `ssh`/`rsync` descendant may nevertheless have outlived it, so that fact remains explicit rather than being inferred from the local wait. |
| `CallbackFailed { message }` | `sync watch callback failed: {message}` | The watch callback failed.<br><br>A callback is part of the watch's operation, so swallowing its error and continuing to report a healthy watch would turn a failed transfer into a successful one. |
| `HostWindowClosed { name, host, reason }` | `{name}: {host} is outside its host window, so nothing was pushed ({reason})` | A push targets a host outside its inventory `window`, so nothing is written to it now; refused before `rsync` starts, plans included. |

## `JobError`

Errors from the job layer.

Declared in `spacedeck_core::job` (`crates/spacedeck_core/src/job.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `MalformedId { text }` | `{text:?} is not a job id (expected sd-<ULID>)` | A string was used as a job id but could not have been minted as one.<br><br>Job ids become path components on the target, so this is refused rather than passed through. |
| `UnknownStatus { text }` | `unrecognised job status {text:?}` | A status file held something no version of spacedeck writes. |
| `MalformedPoll { reason }` | `cannot parse poll output: {reason}` | A poll response line did not have the expected shape. |

## `RunError`

Typed failures from run identity, sidecar validation and permit transitions.

Declared in `spacedeck_core::run` (`crates/spacedeck_core/src/run.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Invalid { reason }` | `invalid coordinated run: {reason}` | Sidecar data or a method argument is malformed. |
| `CapIncrease { requested, persisted }` | `requested cap {requested} exceeds persisted run cap {persisted}` | A caller attempted to raise the persisted run concurrency ceiling. |
| `UnknownMember { member_id }` | `unknown coordinated run member {member_id:?}` | The stable member is absent from the run. |
| `IdentityConflict { member_id }` | `coordinated run member {member_id:?} has a conflicting job identity` | A member is already associated with another stable job identity. |
| `IllegalTransition { reason }` | `illegal coordinated run permit transition: {reason}` | A permit transition violates its monotonic lifecycle. |
| `RevisionExhausted` | `coordinated run revision counter is exhausted` | The revision counter cannot advance without wrapping. |
| `InvalidUpdate { reason }` | `invalid coordinated run update: {reason}` | A persisted update differs from its prior immutable identity or state. |
| `InvalidReleaseEvidence { reason }` | `invalid coordinated run release evidence: {reason}` | Release evidence is missing, uncertain, or does not match the permit. |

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
| `ChannelOpenFailed { host, message }` | `could not open a channel on {host}: {message}` | The session was established but no channel could be opened on it.<br><br>Distinct from `Self::ExecFailed` because of *when* it happens: no exec request has been written, so the remote command demonstrably has not started and one retry on a fresh session cannot run anything twice. `ExecFailed` used to cover this case too, and the retry that keyed on it could therefore re-send a job launch, a `kill` or an rsync whose request had already reached the wire. |
| `ExecFailed { host, message }` | `could not execute on {host}: {message}` | The session was established but the command could not be started.<br><br>This means the command was *not* started: the exec request could not be sent on the channel, the command could not be rendered (no supported decoder, an unusable SSH configuration or `ProxyJump`), or a local `spawn` failed. A launch path may treat it as proof of a non-launch and return capacity. Anything that goes wrong once the request has been handed to the session or the child exists is `Self::PostSpawnFailed`, never this. |
| `PostSpawnFailed { host, message }` | `{host}: command started but the transport failed afterwards: {message}` | The command was started, and the transport failed afterwards.<br><br>Pipe capture, a bounded read, `wait`, or an SSH channel write after the exec request was accepted. The child exists — it may be running right now — so no launch path may treat this as proof of a non-launch, and `run` reports it as `failed` without a replay. `ExecFailed` used to cover these too, and a post-spawn plumbing fault could therefore let a job launch be retried and start a second copy. |
| `TimedOut { host, timeout_ms }` | `command on {host} exceeded its {timeout_ms} ms timeout` | The command exceeded its timeout and was abandoned.<br><br>Not retryable: the command may still be running on the host. |
| `ReadTimedOut { host, timeout_ms }` | `read on {host} did not finish within its {timeout_ms} ms deadline` | An idempotent read was abandoned at its deadline by `within`.<br><br>Distinct from `Self::TimedOut` because of what was abandoned: a session listing, a pane dump or a cold host's capability probe in front of one, never a command with an effect. The read may still be running there too, but running it again changes nothing, so this one is retryable. Folding it into `TimedOut` made every face refuse a refresh of a listing as though it were a second `git pull`. |

## `JobClientError`

Errors from a client-side job operation.

Declared in `spacedeck_core::jobs` (`crates/spacedeck_core/src/jobs/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Transport(…)` | *(the wrapped error's own message)* | The host could not be reached, or the command failed to run. |
| `Launch(…)` | *(the wrapped error's own message)* | The scripts could not be rendered. |
| `Job(…)` | *(the wrapped error's own message)* | A response could not be parsed. |
| `Session(…)` | *(the wrapped error's own message)* | The session layer refused, or could not read what came back. |
| `AcknowledgedRunProgress { run_id, member_id, job_id, host, source }` | `target {host} acknowledged job {job_id} for run {run_id}, member {member_id}, but durable run progress failed: {source}; reconcile before retrying` | A target acknowledged a coordinated job, but durable run progress could not be recorded. Reconcile the run before retrying. |
| `PartialGangLaunch { submission_id, acknowledged, source }` | `gang launch for submission {submission_id} partially failed after acknowledging {} rank(s) [{}]: {source}` | A later gang rank failed after earlier ranks acknowledged their jobs. Reconcile every listed target before retrying the submission. |
| `WorkflowInvalid { host, reason }` | `workflow job on {host} is invalid: {reason}` | A workflow-attributed submission was invalid before any target transport or mutation was attempted. |
| `WorkflowFenceFailed { host, reason }` | `workflow fence on {host} did not prove quiescence: {reason}` | Target workflow fencing failed or returned uncertain evidence. The ordinary job controller must never be used after this error. |
| `Authority(…)` | *(the wrapped error's own message)* | A configured token authority or its pinned target identity is invalid. |
| `TokenAuthorityRequired` | `idempotency token claims need an explicit [token_authority] (locator, machine_id and namespace); no claim was attempted` | A token claim needs an explicit stable authority. |
| `RunAuthorityRequired` | `coordinated manifest operations need an explicit [token_authority] (locator, machine_id and namespace); no run sidecar was accessed` | Coordinated manifest operations need an explicit stable token authority. |
| `AuthorityIdentityMismatch { host, found, expected }` | `token authority host {host} reports machine id {found:?}, but configuration pins {expected:?}; refusing to claim` | The configured authority resolved to a host with a different identity. |
| `TokenProtocol { host, message }` | `token authority on {host} returned an invalid protocol answer: {message}` | The target did not provide a complete, versioned token answer. |
| `TokenAuthorityUnavailable { host, message }` | `token authority on {host} cannot durably publish a claim: {message}` | The target cannot currently provide a durable authority record. |
| `SubmissionRecordUnavailable { host, message }` | `submission record on {host} is unavailable: {message}` | The target could not publish or read the durable submission record. |
| `SubmissionRecordConflict { host, expected, actual }` | `submission record on {host} changed concurrently (expected {expected}, found {actual}); reread before retrying` | A concurrent writer advanced the durable submission record after this caller read its expected version. |
| `SubmissionRecordProtocol { host, message }` | `submission record helper on {host} returned an invalid answer: {message}` | A submission-record helper returned a malformed answer. |
| `ManifestReadProtocol { host, message }` | `manifest read on {host} returned an invalid answer: {message}` | A stored-manifest read answered neither "absent" nor a decodable copy. |
| `RunSidecarUnavailable { host, message }` | `coordinated run sidecar on {host} is unavailable: {message}` | A coordinated run sidecar could not be read or durably published. |
| `RunSidecarProtocol { host, message }` | `coordinated run sidecar on {host} returned an invalid answer: {message}` | A coordinated run sidecar returned malformed or inconsistent data. |
| `RunNotFound { manifest_id, run_id }` | `coordinated run {run_id} for manifest {manifest_id:?} was not found` | An explicit run ID has no committed sidecar under that manifest name. |
| `RunRecordConflict { host, expected_revision, expected_digest, actual_revision, actual_digest }` | `coordinated run sidecar on {host} changed concurrently (expected revision {expected_revision}/{expected_digest}, found {actual_revision}/{actual_digest}); reread before retrying` | A concurrent writer advanced the run record after this caller read it. |
| `RunCapacityFull { run_id, cap }` | `coordinated run {run_id} is at its max_parallel cap of {cap}; member remains queued` | The run-wide permit cap is currently full; the member remains queued. |
| `JobsDegraded { host, reason }` | `host {host} runs detached jobs with a weaker guarantee ({reason}); pass --allow-degraded to accept it` | The host carries jobs with a weaker guarantee, and the caller did not opt in.<br><br>`setsid` without `--wait`: the supervisor cannot be told when the payload has started, so it waits on the payload's own readiness signal instead. A host without `python3` cannot answer the process-group liveness probe while a job is running. `--allow-degraded` accepts either trade knowingly. |
| `NoMachineId { host }` | `host {host} reports no stable machine id (/etc/machine-id, the D-Bus copy and `uname -n` all came back empty), so its job state root cannot be scoped to it. Run, ping, status and sync still work here` | The host has no stable machine id, so its state root cannot be scoped to it.<br><br>Shared home directories can merge host state. The probe checks `/etc/machine-id`, the D-Bus copy, then `uname -n`; read-only verbs remain available. |
| `IdentityMismatch { host, field, expected, probed }` | `host {host} is not the machine the inventory describes: {field} expected {expected:?}, the host reports {probed:?}; nothing ran there` | The host is not the machine its inventory entry describes.<br><br>The entry pins a `machine_id` or `hostname` and the capability probe that precedes execution reported something else, or nothing. Job state is keyed by the machine id, so work placed on the wrong machine would read and write another machine's slots; it is refused before anything runs there. |
| `JobsUnsupported { host, reason }` | `host {host} cannot run detached jobs ({reason}). --allow-degraded does not cover this: without a second session a cancel would destroy the job's own status writer. ping, status and sync still work here` | The host cannot carry detached jobs at all.<br><br>Not something to try harder at, and not something a flag opens: without a second session the supervisor shares the payload's process group, so an escalated cancel destroys the status writer and the job is pinned `running` forever. Opting in would be opting into a confirmed defect, which is why `--allow-degraded` does not reach this case — it said it did for a while, and following that advice produced the identical refusal a second time.<br><br>The message does not promise `run`: when the missing piece is `setsid`, a supervised run is refused too, and the same text covers that host. |
| `MemoryLimitUnavailable { host }` | `host {host} cannot apply memory_max: no systemd user manager answers and prlimit is missing; nothing was started` | The manifest set `memory_max`, and the host has neither a systemd user manager that answers over this session nor `prlimit`.<br><br>The launch script refused before creating the job directory and the claimed slots were returned, so nothing was started. |
| `TooManyTenants { host, running, cap }` | `host {host} already runs {running} zero-slot job(s), which is limits.max_tenants = {cap}; those take no capacity lease, so this is the only thing counting them` | The host already carries as many zero-slot jobs as the caps allow.<br><br>A zero-slot job takes no lease, so the mutex that stops slots being double-booked never sees it — the CLI spec says as much, that `slots_per_job = 0` is otherwise unbounded. `limits.max_tenants` was the answer to that and was read by nothing, so the answer did not apply. |
| `NoCapacity { host, wanted }` | `host {host} has no free slot for a job needing {wanted}` | The host had no free slot for this job. |
| `TenantLeaseIndeterminate { host, cap }` | `host {host} could not establish its zero-slot tenant lease for max_tenants = {cap}; admission is indeterminate and no launch was attempted` | The target could not establish or complete a zero-slot lease safely. |
| `LaunchIndeterminate { id, host, reason }` | `launch of job {id} on {host} has an indeterminate outcome ({reason}); leases remain held until the target is reconciled` | The remote launch may have started, but its acknowledgement was lost.<br><br>Capacity remains leased until a target-side reconciliation proves what happened. Releasing here would let a retry double-launch the job. |
| `ManifestTooLarge { bytes, ceiling }` | `manifest is {bytes} bytes, above the target stdin frame ceiling of {ceiling} bytes` | A manifest is too large for the bounded target-side stdin frame. |
| `ManifestStoreIndeterminate { host, reason }` | `manifest publication on {host} has an indeterminate outcome: {reason}` | Manifest publication may have completed before its acknowledgement was lost. Callers must reconcile the target before retrying or changing the authority claim. |
| `IdempotencyConflict { id, host, reason }` | `job {id} on {host} already belongs to a different submission: {reason}` | A deterministic job id is already owned by different submission data. |
| `GangLaunchInvalid { submission_id, reason }` | `gang launch for submission {submission_id} is invalid: {reason}` | An admitted gang was inconsistent before any target-side mutation. |
| `GangHostClosed { rank, host, reason }` | `gang rank {rank} cannot start on {host}: {reason}; this attempt launched no rank, and any reservation it holds is kept for a retry with the same token` | An admitted gang rank's host is outside its window or reserved now, so the whole gang is refused before this attempt submits any rank.<br><br>The gang is all-or-nothing: no rank is skipped and none is re-placed. Run permits it already holds are kept, because a released permit is a no-relaunch tombstone; a retry with the same token once the host opens re-enters them under the same rank job IDs. |
| `GangCleanupUnresolved { submission_id, source, unresolved, first_job_id, reason }` | `gang launch for submission {submission_id} failed: {source}; cleanup unresolved for {unresolved} rank(s), first job {first_job_id}: {reason}` | A gang launch failed and rollback could not prove that every newly created survivor stopped. Reconcile the named submission on its targets before retrying; existing ranks were not cancelled. |
| `LogReadTooLarge { requested, ceiling }` | `log read requested {requested} bytes, above the bounded per-frame ceiling of {ceiling} bytes` | A log request exceeded the bounded slice protocol. |
| `LogFollowZeroBytes` | `log follow requires a positive per-frame byte limit` | A streaming log follow cannot make progress with an empty frame limit. |
| `RemoteFailed { operation, host, exit, stderr }` | `{operation} on {host} failed with exit {exit}: {stderr}` | A remote command exited non-zero. |
| `NoSuchJob { id, host, message }` | `cannot read job {id} on {host}: {message}` | A job's metadata could not be read back. |
| `SchemaMismatch { id, host, found, expected }` | `job {id} on {host} was written under contract {found}, and this client speaks          {expected}; upgrade the client that reads it, or leave the job to the one that          launched it` | A job was written by a client speaking a different contract version.<br><br>Refused rather than interpreted: `JobMeta` carries a `schema` field for exactly this, and reading a newer layout with an older reader is how a field that changed meaning becomes a wrong answer instead of an error. |
| `CorruptMetadata { id, host, message }` | `job {id} on {host} has a meta.json that could not be read as one ({message}); the job may well be running — check `spacedeck jobs --on {host}` before assuming it is gone` | The job's `meta.json` is there and is not readable as one, or cannot be read at all (permissions, an unsearchable directory, an I/O error).<br><br>Distinct from `JobClientError::NoSuchJob`, which is what a *missing* record is, and the distinction is the point: a partial read used to surface as "no such job", so a live job became invisible and the error told the operator something false about their fleet. The record is written through `.tmp` plus `mv` so this should not happen from a concurrent read at all — which is why, if it does, saying what was actually found matters more than guessing. |

## `CancelError`

Why a cancel could not be resolved.

Declared in `spacedeck_core::jobs` (`crates/spacedeck_core/src/jobs/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Selector` | `give exactly one of job_id, manifest_id, gang_id or --all-mine` | Not exactly one of job, manifest, gang or `--all-mine` was given. |
| `Job(…)` | *(the wrapped error's own message)* | A job id did not parse. |

## `PrepareError`

Errors from preparing a manifest for submission.

Three stages, kept apart because a face prefixes them differently: the CLI says which file failed to parse, and the MCP face is holding the text rather than a path.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Parse(…)` | `{0}` | The manifest text is not a manifest. |
| `Expand(…)` | `{0}` | The matrix could not be expanded — usually past `max_jobs_per_manifest`. |
| `Hosts(…)` | `{0}` | A host-set expression, the manifest's or a job's own, did not resolve. |

## `SubmitError`

Errors from a submit that has passed preparation.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Client(…)` | *(the wrapped error's own message)* | The transport or the job engine failed. |
| `RunCoordinationRequired` | `manifest submissions require the configured coordinated-run authority` | A manifest placement entrypoint without a run coordinator was used. |
| `RunSelection(…)` | *(the wrapped error's own message)* | Run-sidecar selection failed before manifest placement. |
| `RunIdNotSelectable` | `run IDs are selected only by token retry or resume; a new submission cannot choose one` | A caller attempted to choose a run ID for a new submission. |
| `RunCapIncrease { run_id, persisted, requested }` | `coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}` | The caller asked for a higher cap than the immutable run cap. |
| `RunProgressUnknown { run_id, detail }` | `coordinated run {run_id:?} has uncertain execution progress: {detail}` | Durable execution progress is uncertain and must not be replayed. |
| `TokenPending { token }` | `token {token} is being claimed by another client right now; retry in a moment` | Another client is between the two `mkdir`s of a token claim.<br><br>Retrying is right and guessing is not, because the answer arrives within a round trip. |
| `TokenConflict { token, owner }` | `token {token} already belongs to a different submission (owner {owner}); refusing to launch the changed content` | The token names a different effective submission. |
| `TokenExecutionUnknown { token, owner, detail }` | `token {token} has owner {owner}, but no execution proof was found; reconcile the authority before retrying ({detail})` | An existing authority claim has no durable stored manifest and no target job carrying the stable submission identity.<br><br>The claim is deliberately retained. It may belong to a client whose response was lost between claim, storage or launch; treating absence of evidence as `AlreadyDone` would hide work, while taking it over could launch a duplicate. |
| `GangAdmission(…)` | `gang admission failed: {0}` | A gang could not be admitted under the configured constraints. |
| `GangReservationRefused` | `gang admission failed: coordinated run capacity is full or a rank's winning host changed; retry after reconciliation` | The gang fitted, but its rank reservations lost to the run's other members: the run-wide cap filled, or a rank's winning host changed. Nothing the caller sent is wrong, and the same call can succeed once the run is reconciled. |
| `Fingerprint(…)` | `could not fingerprint effective submission: {0}` | The effective manifest could not be fingerprinted for token replay. |
| `ManifestStore { manifest_id, host, source }` | `manifest {manifest_id} could not be durably stored on {host}; no jobs were launched and any token claim remains in place: {source}` | The manifest could not be durably stored before placement.<br><br>The submit order claims a token before it stores the manifest. A definite store failure therefore leaves that claim in place; callers must report this error and must not launch a job that cannot be resumed from the target's copy. Any token claim remains in place for explicit reconciliation; this path has no safe rollback operation. |
| `ManifestStoreIndeterminate { manifest_id, host, source }` | `manifest {manifest_id} storage on {host} is indeterminate; no jobs were launched and any token claim remains in place until the target is reconciled: {source}` | The manifest store may have committed, but its acknowledgement was lost before the client could confirm it.<br><br>No placement is attempted. Any token claim remains in place so a retry cannot race an unknown first write into a duplicate submission; the caller must reconcile the authority or target manifest first. |
| `PreLaunchHook { detail }` | `pre-launch hook failed after the submission was claimed and stored; no gang ranks were launched and the claim remains in place until reconciliation: {detail}` | A caller-owned pre-launch side effect failed after claim and storage.<br><br>The claim remains owned and no rank launch is attempted. Retrying the side effect blindly could apply it twice, so callers must reconcile the side effect and the retained claim before trying again. |

## `ResumeError`

Errors from finding a manifest to resume.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `AmbiguousRuns { name, run_ids }` | `manifest {name:?} has multiple coordinated runs; select one with --run-id: {run_ids:?}` | Name lookup found more than one coordinated run. |
| `UnknownRun { name, run_id }` | `coordinated run {run_id:?} for manifest {name:?} does not exist` | An explicit run selector did not match the authority catalog. |
| `LegacyPlacementRefused { name }` | `manifest {name:?} has no coordinated run record; legacy state is inspection-only` | A legacy name-path manifest has no coordinated authority record and cannot authorize new placement. |
| `RunCapIncrease { run_id, persisted, requested }` | `coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}` | The caller tried to increase an immutable run cap. |
| `NotStored { name }` | `no stored manifest {name:?} on any host` | No host matching the expression holds this manifest. |
| `Stored { host, detail }` | `the manifest stored on {host} no longer works: {detail}` | The stored text no longer parses, or no longer expands. |
| `Hosts(…)` | `{0}` | A host-set expression did not resolve. |
| `NarrowedAway { name, on, narrowing }` | `cannot resume manifest {name:?}: narrowing {narrowing:?} leaves no host for the jobs on {on:?}; a resume narrowing only selects among the hosts the manifest already names` | The caller's narrowing leaves a job still to place with no host at all.<br><br>A narrowing intersects each remaining job's own host set (the stored manifest's `on`, or the job's `on`) and never replaces it: a narrowing that replaced it sent a plain `resume` of an `on = "@queues"` sweep to every exec host, and `hosts = "queue9"` placed entirely outside the stored set. An empty intersection is refused rather than widened. |
| `Client(…)` | *(the wrapped error's own message)* | The transport or the job engine failed. |
| `Unreachable { name, hosts, source, retryable }` | `cannot resume manifest {name:?}: hosts {hosts:?} could not be read: {source}` | Some host could not be read, so what is left to place is not known.<br><br>A legacy resume reads the retained jobs completely or refuses: a matrix point still running on a host that did not answer would otherwise be placed again beside itself, and a stored manifest not found while a host did not answer may well be on that host. Coordinated resumes load the immutable snapshot from authority, but an unreachable job host still leaves target state uncertain and its run permits held. Narrowing the host set to leave out a machine known to be gone is the operator's explicit choice, and the hosts it leaves out are named in `crate::schedule::Resumption::unread_excluded`; there is no flag that makes the omission silent.<br><br>Build it with `ResumeError::unreachable`, which works out `retryable` from every host's error rather than the first one's. |
| `UnreadableRecord { name, host, job_id, path, detail, records }` | `cannot resume manifest {name:?}: job {job_id} on {host} has no readable meta.json in {path} ({detail}), so whether it is a point of this manifest is not known; if a launch was in progress there, resume again once it has settled, and if nothing is running under that directory, remove it on {host} and resume again` | A host answered, but a retained job on it has no readable `meta.json`, so whether it is a point of this manifest is not known.<br><br>Not `ResumeError::Unreachable`: the host is up, and waiting will not repair a broken record, so calling it unreachable sent operators to look at a network that was fine. Still a refusal, for the same reason — the record may be a point that already ran. Only records whose poll line does not name another manifest can cause this. `spacedeck cancel` is not the advice: it refuses a directory whose metadata is unreadable, because it cannot tell an ordinary job from a workflow one. |

## `CoordinatedResumeError`

Errors after a coordinated run has been selected for placement.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Client(…)` | *(the wrapped error's own message)* | The authority sidecar operation or target drain failed. |
| `Identity { manifest_id, run_id, detail }` | `coordinated run {run_id:?} for manifest {manifest_id:?} cannot resume: {detail}` | The selected run's immutable snapshot or target identity no longer matches the current request. |
| `CapIncrease { run_id, persisted, requested }` | `coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}` | The caller requested a higher cap than the immutable run cap. |

## `SessionError`

Errors from the session layer.

Declared in `spacedeck_core::session` (`crates/spacedeck_core/src/session.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyName` | `session name must not be empty` | A session name was empty. |
| `MalformedTarget { text }` | `{text:?} is not <host>/<session>; peek and watch-session need both halves` | A `<host>/<session>` argument had no slash. |
| `MalformedName { name }` | `session name {name:?} contains a control character, which no multiplexer produces` | A session name could not be used.<br><br>Names reach this layer from agents and HTTP requests, and they become arguments to a command on a target. They are quoted rather than interpolated, so this refuses only what a multiplexer could not have produced in the first place. |
| `ZellijOptionLikeName { name }` | `zellij cannot attach session {name:?} by name: a name that begins with `-` is read as an option; rename the session from inside zellij to attach it` | A zellij session whose name begins with `-` was asked to attach.<br><br>`zellij attach` reads such a name as an option, and its `--` starts an initial command rather than ending options, so no spelling attaches it. Listing and peeking still work: they pass `--session=NAME`. |
| `NoSuchSession { name, host }` | `no session {name:?} on {host}; `spacedeck sessions --on {host}` lists what is there` | The named session is not on that host. |
| `NotLocal { host }` | `{host} is an SSH host; direct session attach requires `local = true`` | A direct multiplexer attach was requested for an SSH host. |
| `Transport { host, name, source }` | `could not resolve local session {name:?} on {host}: {source}` | A local tmux-name lookup could not be completed. |
| `MalformedPeek { host, reason }` | `cannot read the pane dump from {host}: {reason}` | The peek produced something that was not the expected shape. |

## `WorkflowError`

Why workflow ownership could not be established or used.

Declared in `spacedeck_core::workflow` (`crates/spacedeck_core/src/workflow/error.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Invalid(…)` | `invalid workflow request: {0}` | Invalid inputs are refused before network or target mutation. |
| `Refused { code, message }` | `workflow refused: {code}: {message}` | A target explicitly refused the operation. Faces report it as a refused request (`invalid_arguments`, MCP `invalid_params`) unless the code names the target's own state or platform, which is `internal`. |
| `Protocol(…)` | `incompatible workflow response: {0}` | Missing, malformed, truncated, or incompatible target evidence. |
| `Timeout` | `workflow control timed out; query ownership before retrying` | The target did not provide a response within the bounded control wait. |
| `Transport(…)` | *(the wrapped error's own message)* | A transport failure can leave an already-delivered operation uncertain. |

## `ServeError`

Errors that stop the listener before it starts.

Declared in `spacedeck_server::http` (`crates/spacedeck_server/src/http.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `PublicBind { addr }` | `{addr} is not a loopback or private address; this listener reaches every host in the inventory, so pass --allow-public-bind if that is really what you want` | The bind address is public and nobody said that was intended. |
| `NoToken` | `a bearer token is required: set SPACEDECK_SERVE_TOKEN or pass --token` | No token was supplied. |
| `TokenTooLong { which, length, max }` | `the {which} is {length} bytes; the browser cockpit sends it as one WebSocket frame of at most {max} bytes, so it could never subscribe to events` | A token is longer than the event stream's first frame may be.<br><br>A browser authenticates its event socket only with that frame, which is capped at `MAX_CLIENT_FRAME_BYTES`; a longer token would serve every route but leave the cockpit unable to subscribe. |
| `ReadOnlyTokenIsFull` | `the read-only token is the same string as the full one, so it would authorise everything; use a different value or drop it` | The read-only token is the same string as the full one, so every request bearing it would be answered with the full grant. |
| `Bind { addr, message }` | `cannot listen on {addr}: {message}` | The socket could not be opened. |

## `BoundedSessionError`

Why the `/mcp` mount's session table refused or failed an operation.

Not sent as written: `Full` reaches the client as the 503 `refused` body `guard_mcp` writes, and `Local` as rmcp's own answer for the request.

Declared in `spacedeck_server::mcp_sessions` (`crates/spacedeck_server/src/mcp_sessions.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Full(…)` | `{0} MCP sessions are open, the most this server holds` | An `initialize` would open one session more than the mount holds. |
| `Local(…)` | *(the wrapped error's own message)* | rmcp's session manager failed: an unknown session id, or a session whose worker has stopped. |

<!-- End auto-generated errors -->
