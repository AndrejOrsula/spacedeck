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

## Refusal codes

A machine-readable classification of a refusal.<br><br>The exit code classifies the fan-out and nothing else, so an agent deciding what to do about a refusal had only the English sentence to go on — and a sentence is not an interface: "host \"sprak1\" is not in the inventory (did you mean \"queue1\"?)" and "the host set matched no hosts" call for different actions and differ only in prose. The MCP face sends one in an error's `data`, and the HTTP face as `code` in the failure envelope; the command line's `--json` failures still carry the sentence alone, because most of them are written for a person and inventing a classification for each would be guessing.<br><br>The wire form is the variant name in `snake_case`, which a test pins.

| Code | Meaning |
|------|---------|
| `unknown_host` | A host named by the expression is not in the inventory. |
| `unknown_group` | A group named by the expression is not defined. |
| `matched_nothing` | The expression parsed but named nothing. |
| `too_many_hosts` | The expression named more hosts than `limits.max_hosts_per_op`. |
| `no_exec` | A host in the set is tagged `no-exec` and the verb runs something. |
| `invalid_host_set` | The host-set expression does not parse. |
| `invalid_manifest` | The manifest does not parse, or does not expand. |
| `invalid_arguments` | The arguments are wrong: missing, contradictory, or unparseable. |
| `plan_required` | The call needs a plan token it did not carry. |
| `plan_refused` | The plan token was unknown, spent, expired, or minted for another call. |
| `not_found` | What was asked for is not there: a job, a manifest, a profile. |
| `unreachable` | A host could not be reached, or the command could not be run on it. |
| `internal` | Something went wrong that is not the caller's fault. |

## `InventoryError`

Errors produced while building an inventory.

Declared in `spacedeck_core::inventory` (`crates/spacedeck_core/src/inventory.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `PatternArityMismatch { pattern, field, hosts, addrs }` | `host pattern {pattern:?} expands to {hosts} hosts but its {field} pattern expands to {addrs}; the two must match one to one` | A host pattern and its `addr` pattern expand to different counts.<br><br>`[hosts."queue[1-10]"]` with `addr = "queue[1-3]…"` is a typo, and guessing which address belongs to which host would be worse than refusing. |
| `DuplicateHost { name, first, second }` | `host {name:?} is defined more than once (from patterns {first:?} and {second:?})` | Two `[hosts.*]` blocks expand to the same host name. |
| `GroupNamesUnknownHost { group, host }` | `group {group:?} names host {host:?}, which is not defined in [hosts.*]` | A group names a host that no `[hosts.*]` block defines.<br><br>The inventory is the allowlist, so this fails `config check` rather than silently refusing the host at run time. |
| `MacOnPattern { pattern, count }` | `[hosts.{pattern:?}] names {count} hosts and one mac; a MAC address is one NIC's, so give each host its own block` | A host pattern naming several hosts carries a `mac`, which is one NIC's address and cannot belong to all of them. |
| `OptionLikeAddress { pattern, field, value }` | `[hosts.{pattern:?}] {field} {value:?} begins with '-', which an SSH client reads as an option rather than as a host; an address that starts with a dash cannot be distinguished from `-oProxyCommand=…` and is refused` | An `addr` or `peer_addr` that an SSH client would read as an option.<br><br>`addr = "-oProxyCommand=…"` is a host that runs a command on the *operator's* machine the first time anything reaches for it. The inventory is the allowlist and adding a host to it is already a grant of access, but a grant of access to a remote machine is not a grant to execute locally, and the two must not be spelled the same way. |
| `BadMac { pattern, reason }` | `[hosts.{pattern:?}] mac: {reason}` | A `mac` that is not a MAC address. |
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
| `UnknownGroup { name, hint, known }` | `unknown group {name:?}{hint}{known}` | A group referenced by the expression is not defined in the inventory.<br><br>The known names come with it, and the closest of them when one is close. A mistyped `@group` is the same mistake as a mistyped sync profile, and that one has always answered with the list — leaving the reader to go and find `config sets` themselves was the inconsistency. |
| `UnknownHost { host, hint }` | `host {host:?} is not in the inventory{hint}; pass --unsafe-any-host to override` | A host resolved by the expression is not in the inventory allowlist.<br><br>Two different mistakes end here and the message serves both: a typo, which the hint answers, and a host that is deliberately outside the inventory, which the override answers. |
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
| `GangNotSupported { name }` | `manifest {name:?} is a gang; gang manifests are not supported here` | A gang manifest reached the matrix expander. |
| `GangKeyInMatrix { name, key }` | `manifest {name:?} is kind = "matrix" but sets gang key {key:?}` | A matrix manifest carried gang-only keys. |

## `RenderError`

Errors produced while rendering a script.

Declared in `spacedeck_core::render` (`crates/spacedeck_core/src/render.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyArgv` | `cannot render a script with an empty argv array` | The argv array was empty, so there is no command to run.<br><br>The caller passed no command. Nothing was sent to any host. |
| `InvalidEnvName { name }` | `environment variable name {name:?} is not a portable POSIX name` | An environment variable name is not a portable POSIX name.<br><br>Fix the manifest or the `--env` flag; the name cannot be escaped into something `export` accepts. |
| `ScriptTooLarge { bytes, ceiling }` | `the rendered script encodes to {bytes} bytes and the most one command-line argument          carries is {ceiling} — the wire carries the whole script inside one. Move it with a          `sync` profile and `run` it from where it lands` | The rendered script does not fit in one command-line argument.<br><br>`body_refusal` measures the body, which is what a caller writes; this measures what is actually sent, which is the body plus the prologue, the working directory, the environment and the argv. A body just under the ceiling with a large `--env` beside it used to pass that check and then fail on the target as an opaque `E2BIG` from the operating system. |

## `LaunchError`

Errors produced while rendering the target-side scripts.

Declared in `spacedeck_core::launch` (`crates/spacedeck_core/src/launch.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `EmptyCommand` | `cannot launch an empty command` | The command was empty. |
| `ScriptTooLarge { bytes, ceiling }` | `the rendered launch script encodes to {bytes} bytes and the most one command-line          argument carries is {ceiling}; move the payload with a `sync` profile and run it from          where it lands` | The rendered script does not fit in one command-line argument. |
| `InvalidEnvName { name }` | `environment variable name {name:?} is not a portable POSIX name` | An environment variable name cannot be exported. |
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
| `NoMac { hosts }` | `no mac for {hosts}: `wake` needs `mac = ".."` on the host in the inventory` | A host in the set has no `mac` in the inventory. |
| `BadMac { host, detail }` | `{host}: {detail}` | A host has a `mac` that is not one. |
| `Unreachable { host, detail }` | `{host}: {detail}` | A relay could not be reached to ask what it can run. |
| `NoSender { host }` | `{host} has no python3, which is the sender a relay needs; wake through another peer or install it there` | A relay has no sender for the packet. |
| `Relay(…)` | `{0}` | The relayed run itself failed. |

## `AdmissionFailure`

Why admission could not place a gang.

Declared in `spacedeck_core::gang` (`crates/spacedeck_core/src/gang.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `BelowQuorum { admitted, needed }` | `only {admitted} of {needed} rank(s) could be placed; the gang waits rather than launching partially` | Fewer ranks could be placed than the quorum requires.<br><br>The gang waits whole rather than launching partially: a fragment sits forever on a `world_size` that will never arrive. |
| `NoPeerAddress { host, addr }` | `host {host} has no peer_addr, and its addr {addr:?} is a bare name that other targets may not resolve; set peer_addr in the inventory` | An admitted host has no address other targets could use.<br><br>Refused rather than attempted, because the alternative is a gang that launches and hangs at rendezvous with no spacedeck-visible cause. |
| `RankUnplaceable { rank, constraint }` | `rank {rank} requires {constraint}, which no host with room satisfies; the gang waits rather than misplacing it` | A rank's hard placement constraint could not be met.<br><br>Hard on purpose: a `[rank.0] on = "edge"` that degrades to "anywhere" strands the coordinator on a Queue while the big GPU idles. |
| `NoCoordinator { reason }` | `rank 0 could not be placed ({reason}), and every other rank is told to rendezvous with it; the gang waits rather than launching without a coordinator` | Rank 0 could not be placed, so there is nothing for the others to rendezvous with.<br><br>Quorum counts ranks, and a coordinator is one rank among them — so a gang whose workers all fit and whose coordinator does not passed the quorum test and launched. Every survivor was then told to dial `{coord}`, which resolved to the lowest *admitted* rank: another worker, running worker code, listening on nothing. The rendezvous contract is written in terms of rank 0, so its absence is not a smaller gang but a broken one.<br><br>The way in is the ordinary shape rather than an exotic one: the coordinator usually holds the model, so it is the largest rank and the first to fail to find room. |
| `WorkerPortOutOfRange { base, ranks, host, port }` | `worker_port_base = {base} plus {ranks} rank(s) on {host} reaches port {port}, which is past 65535; lower worker_port_base or spread the gang` | A worker's listening port would fall outside the port range.<br><br>`worker_port_base + local_rank` is computed in `u32`, so it does not overflow — it silently produces a number no socket can bind and no peer can dial, and `pack` is the placement that makes it reachable by putting many ranks on one host. Refused at admission, where the number of ranks per host is finally known, rather than shipped into a peer list as `192.0.2.8:65600`. |

## `PlanError`

Errors from the plan store.

Declared in `spacedeck_core::plan` (`crates/spacedeck_core/src/plan.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Unknown { token }` | `plan token {token:?} is unknown, already used, or revoked` | No such token, or it has already been spent.<br><br>The two are deliberately one error: a token is one-shot, so "already used" and "never existed" are the same answer to the only question that matters — this call is not authorised. |
| `Expired { token }` | `plan token {token:?} expired; make the plan again and re-read it` | The token was valid but is past its lifetime. |
| `WrongAction { token, minted_for, offered_for }` | `plan token {token:?} was minted for {minted_for:?}, not {offered_for:?}` | The token was minted for a different verb. |
| `Io { path, message }` | `cannot use the plan store at {path}: {message}` | The store could not be read or written. |

## `GateError`

Errors the gate itself raises.

Declared in `spacedeck_core::plan` (`crates/spacedeck_core/src/plan.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Token(…)` | *(the wrapped error's own message)* | The token is unknown, spent, expired, or minted for another verb. |
| `WrongCall { token, action, approved, asked }` | `plan token {token:?} was minted for a different {action}: it approved {approved} host(s) and other arguments, and this call has {asked} host(s). The token is now spent; call {action} again without one to get a plan for what you actually want to do` | The token was valid but was minted for a different call.<br><br>Spent either way: a token offered for the wrong call must not stay usable, or a caller can try variations until one is accepted, which is the opposite of what one-shot is for. |

## `SyncError`

Errors from the sync layer.

Declared in `spacedeck_core::sync` (`crates/spacedeck_core/src/sync.rs`).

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
| `NotRunnable { message }` | `could not run rsync: {message}` | `rsync` itself could not be started. |

## `JobError`

Errors from the job layer.

Declared in `spacedeck_core::job` (`crates/spacedeck_core/src/job.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `MalformedId { text }` | `{text:?} is not a job id (expected sd-<ULID>)` | A string was used as a job id but could not have been minted as one.<br><br>Job ids become path components on the target, so this is refused rather than passed through. |
| `UnknownStatus { text }` | `unrecognised job status {text:?}` | A status file held something no version of spacedeck writes. |
| `MalformedPoll { reason }` | `cannot parse poll output: {reason}` | A poll response line did not have the expected shape. |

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
| `ExecFailed { host, message }` | `could not execute on {host}: {message}` | The session was established but the command could not be started. |
| `TimedOut { host, timeout_ms }` | `command on {host} exceeded its {timeout_ms} ms timeout` | The command exceeded its timeout and was abandoned. |

## `JobClientError`

Errors from a client-side job operation.

Declared in `spacedeck_core::jobs` (`crates/spacedeck_core/src/jobs.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Transport(…)` | *(the wrapped error's own message)* | The host could not be reached, or the command failed to run. |
| `Launch(…)` | *(the wrapped error's own message)* | The scripts could not be rendered. |
| `Job(…)` | *(the wrapped error's own message)* | A response could not be parsed. |
| `Session(…)` | *(the wrapped error's own message)* | The session layer refused, or could not read what came back. |
| `JobsDegraded { host, reason }` | `host {host} runs detached jobs with a weaker guarantee ({reason}); pass --allow-degraded to accept it` | The host carries jobs with a weaker guarantee, and the caller did not opt in.<br><br>`setsid` without `--wait`: the supervisor cannot be told when the payload has started, so it waits on the payload's own readiness signal instead. `--allow-degraded` accepts that trade knowingly. |
| `NoMachineId { host }` | `host {host} reports no stable machine id (/etc/machine-id, the D-Bus copy and `uname -n` all came back empty), so its job state root cannot be scoped to it. Two hosts sharing a $HOME would then share one slot tree. Run, ping, status and sync still work here` | The host has no stable machine id, so its state root cannot be scoped to it.<br><br>Keys the job state root on the machine id precisely because the reference inventory contains hosts with a shared `$HOME`: without it, five machines collapse into one slot tree and every remote job is declared `lost`. Falling back to a constant — which is what `unwrap_or("unknown")` did — recreates that collision for exactly the hosts that cannot supply an id, silently, under a name that reads like a placeholder rather than like a shared root.<br><br>The probe tries `/etc/machine-id`, then D-Bus's copy, then `uname -n`, so reaching this means all three failed. Read-only verbs are unaffected: this refusal is only for the ones that keep state. |
| `JobsUnsupported { host, reason }` | `host {host} cannot run detached jobs ({reason}). --allow-degraded does not cover this: without a second session a cancel would destroy the job's own status writer. Run, ping, status and sync still work here` | The host cannot carry detached jobs at all.<br><br>Not something to try harder at, and not something a flag opens: without a second session the supervisor shares the payload's process group, so an escalated cancel destroys the status writer and the job is pinned `running` forever. Opting in would be opting into a confirmed defect, which is why `--allow-degraded` does not reach this case — it said it did for a while, and following that advice produced the identical refusal a second time. |
| `TooManyTenants { host, running, cap }` | `host {host} already runs {running} zero-slot job(s), which is limits.max_tenants = {cap}; those take no capacity lease, so this is the only thing counting them` | The host already carries as many zero-slot jobs as the caps allow.<br><br>A zero-slot job takes no lease, so the mutex that stops slots being double-booked never sees it — the CLI spec says as much, that `slots_per_job = 0` is otherwise unbounded. `limits.max_tenants` was the answer to that and was read by nothing, so the answer did not apply. |
| `NoCapacity { host, wanted }` | `host {host} has no free slot for a job needing {wanted}` | The host had no free slot for this job. |
| `RemoteFailed { operation, host, exit, stderr }` | `{operation} on {host} failed with exit {exit}: {stderr}` | A remote command exited non-zero. |
| `NoSuchJob { id, host, message }` | `cannot read job {id} on {host}: {message}` | A job's metadata could not be read back. |
| `SchemaMismatch { id, host, found, expected }` | `job {id} on {host} was written under contract {found}, and this client speaks          {expected}; upgrade the client that reads it, or leave the job to the one that          launched it` | A job was written by a client speaking a different contract version.<br><br>Refused rather than interpreted: `JobMeta` carries a `schema` field for exactly this, and reading a newer layout with an older reader is how a field that changed meaning becomes a wrong answer instead of an error. |
| `CorruptMetadata { id, host, message }` | `job {id} on {host} has a meta.json that could not be read as one ({message}); the job may well be running — check `spacedeck jobs --on {host}` before assuming it is gone` | The job's `meta.json` is there and is not readable as one.<br><br>Distinct from `JobClientError::NoSuchJob`, which is what a *missing* record is, and the distinction is the point: a partial read used to surface as "no such job", so a live job became invisible and the error told the operator something false about their fleet. The record is written through `.tmp` plus `mv` so this should not happen from a concurrent read at all — which is why, if it does, saying what was actually found matters more than guessing. |

## `CancelError`

Why a cancel could not be resolved.

Declared in `spacedeck_core::jobs` (`crates/spacedeck_core/src/jobs.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Selector` | `give exactly one of job_id, manifest_id, gang_id or --all-mine` | Not exactly one of job, manifest, gang or `--all-mine` was given. |
| `Job(…)` | *(the wrapped error's own message)* | A job id did not parse. |

## `PrepareError`

Errors from preparing a manifest for submission.

Three stages, kept apart because a face prefixes them differently: the CLI says which file failed to parse, and the MCP face is holding the text rather than a path.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Parse(…)` | `{0}` | The manifest text is not a manifest. |
| `Expand(…)` | `{0}` | The matrix could not be expanded — usually past `max_jobs_per_manifest`. |
| `Hosts(…)` | `{0}` | A host-set expression, the manifest's or a job's own, did not resolve. |

## `SubmitError`

Errors from a submit that has passed preparation.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `Client(…)` | *(the wrapped error's own message)* | The transport or the job engine failed. |
| `TokenPending { token }` | `token {token} is being claimed by another client right now; retry in a moment` | Another client is between the two `mkdir`s of a token claim.<br><br>Retrying is right and guessing is not, because the answer arrives within a round trip. |

## `ResumeError`

Errors from finding a manifest to resume.

Declared in `spacedeck_core::schedule` (`crates/spacedeck_core/src/schedule.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `NotStored { name }` | `no stored manifest {name:?} on any host` | No host matching the expression holds this manifest. |
| `Stored { host, detail }` | `the manifest stored on {host} no longer works: {detail}` | The stored text no longer parses, or no longer expands. |
| `Hosts(…)` | `{0}` | A host-set expression did not resolve. |
| `Client(…)` | *(the wrapped error's own message)* | The transport or the job engine failed. |

## `SessionError`

Errors from the session layer.

Declared in `spacedeck_core::session` (`crates/spacedeck_core/src/session.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `MalformedTarget { text }` | `{text:?} is not <host>/<session>; peek and watch-session need both halves` | A `<host>/<session>` argument had no slash. |
| `MalformedName { name }` | `session name {name:?} contains a control character, which no multiplexer produces` | A session name could not be used.<br><br>Names reach this layer from agents and HTTP requests, and they become arguments to a command on a target. They are quoted rather than interpolated, so this refuses only what a multiplexer could not have produced in the first place. |
| `NoSuchSession { name, host }` | `no session {name:?} on {host}; `spacedeck sessions --on {host}` lists what is there` | The named session is not on that host. |
| `MalformedPeek { host, reason }` | `cannot read the pane dump from {host}: {reason}` | The peek produced something that was not the expected shape. |

## `ServeError`

Errors that stop the listener before it starts.

Declared in `spacedeck_server::http` (`crates/spacedeck_server/src/http.rs`).

| Variant | Message | When it fires |
|---------|---------|---------------|
| `PublicBind { addr }` | `{addr} is not a loopback or private address; this listener reaches every host in the inventory, so pass --allow-public-bind if that is really what you want` | The bind address is public and nobody said that was intended. |
| `NoToken` | `a bearer token is required: set SPACEDECK_SERVE_TOKEN or pass --token` | No token was supplied. |
| `Bind { addr, message }` | `cannot listen on {addr}: {message}` | The socket could not be opened. |

<!-- End auto-generated errors -->
