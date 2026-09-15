# Automate spacedeck

You are probably reaching a fleet today by writing `ssh host "…"` strings into a
shell tool. That works and it is expensive: every call re-establishes context,
every answer arrives as prose you have to parse, and nothing stops a typo in a
host name from becoming a command on the wrong machine.

This page is the shortest path to using spacedeck instead. It assumes nothing
about MCP — everything here works from a shell.

## Result envelopes and streams

Use `--json` for machine-readable fleet results: result envelopes or NDJSON
streams. `run --stream` selects NDJSON directly, with or without `--json`.
Read the command's entry in `spacedeck schema` for its payload:
command-specific fields differ.
`schema` itself prints a raw schema document; session attachment and utility
commands can print their command-specific text. Argument-parser failures occur
before dispatch and can print ordinary usage text even when `--json` is present.

**Commands that finish under `--json`** return one JSON result; fleet execution
uses this envelope:

```json
{"schema":"spacedeck/v1","ok":true,"command":"run",
 "results":[{"host":"queue1","exit":0,"stdout":"…","duration_ms":412}],
 "summary":{"total":8,"ok":7,"failed":1,"unreachable":0}}
```

A results row that did not run (`status` of `unreachable`, or a command that
failed to start) carries `retryable`, the transport's own verdict on whether
asking that host again could succeed; a row that ran carries `exit` instead.

**Machine-readable streams** return NDJSON: use `run --stream` or
`status --watch` (NDJSON with or without `--json`), or add
`--json` to `tail --follow`, `sync --watch`, `watch-session`,
`watch`, and job-placing `submit`/`resume`. Each line is one object with a `type`,
closed by a final `summary`:

```json
{"schema":"spacedeck/v1","type":"line","host":"queue1","stream":"stdout","text":"epoch 3"}
{"schema":"spacedeck/v1","type":"host_done","host":"queue1","exit":0,"status":"ok","duration_ms":412}
{"schema":"spacedeck/v1","type":"summary","ok":true,"summary":{"total":8,"ok":8}}
```

A `host_done` for a host that did not run has `status` `unreachable` (or
`failed` for a command that could not start), no `exit`, and an `error` with
the reason, as the envelope row does.

A stream that fails after it has started still ends in a `summary` line, with
`ok: false`, `error`, and `code`, `host` and `retryable` when the failing
operation named them: the same class the error envelope carries, on the last
line rather than in place of the stream.

An envelope cannot express a stream without buffering it to completion, which
defeats the point of a stream; that is the whole reason there are two.

**A dispatch failure under `--json` uses an error envelope:**

```json
{"schema":"spacedeck/v1","ok":false,"command":"run",
 "error":"host \"stranger\" is not in the inventory; to allow it, add a [hosts.\"stranger\"] block to the inventory (`spacedeck config init` proposes them from ~/.ssh/config); or pass --unsafe-any-host to override",
 "code":"unknown_host","host":"stranger"}
```

`ok` and `command` identify an error envelope. The exit code says which class of failure it was; the
`error` string says the fix, and `docs/reference/errors.md` lists every one of
them. `code` is the machine-readable class of the refusal, the same
`ErrorCode` the MCP and HTTP faces send, and is omitted when the failing
operation named none. `host` names the one host the failure is about, when
there is exactly one. `retryable` says whether the same call could succeed
later, when the operation knows. Branch on `code` rather than on `error`: the
sentence is written for a person and may change. A per-host failure is *not*
this shape — that is a field inside a successful envelope, because the query
worked.

Which shape a verb uses follows from whether it has anything to report while it
works, so `submit` and `resume` are in both lists. Placing jobs takes as long as
the jobs take, and you want the placements as they happen — that is a stream.
`submit --plan`, and a `--token` whose submission already happened, do no work
and answer in one envelope. Test the first line: an object with a `type` is the
head of a stream, and one without it is the whole answer.

## Ask it to describe itself

```console
$ spacedeck schema
```

One JSON document: every verb with its arguments, flags, defaults and possible
values; which of the two shapes it prints and the JSON Schema of both; the
exit-code table below; one example per verb. It is walked out of the same
parser the binary uses, so it cannot say something `--help` does not, and it
needs no inventory. Over MCP the same document is the resource
`spacedeck://schema`; over `serve` it is `GET /api/v1/schema`. Read it once
instead of `--help` many times.

## The command is argv, not a shell line

`run` takes the argument vector and hands it to the target directly. It is not
a shell, so a whole command quoted into one word becomes one program name:

```console
$ spacedeck --json run queue7 -- 'nvidia-smi --query-gpu=name --format=csv'
{"…","exit":127,
 "stderr":"sh: 2: exec: nvidia-smi --query-gpu=name --format=csv: not found\n"}
```

Exit 127 with the entire command sitting inside the `not found` message is this
mistake every time, and it is a mistake an agent makes more often than a person
does, because a shell string is what the tool you came from wanted.

Drop the quotes to pass a vector. Ask for a shell explicitly when you actually
need one — pipes, `$(…)`, globs, `;` and `&&` are shell syntax and nothing else
will interpret them:

```console
$ spacedeck --json run queue7 -- nvidia-smi --query-gpu=name --format=csv
$ spacedeck --json run queue7 -- sh -c 'getent passwd $(id -un) | cut -d: -f7'
```

Two flags exist so that the common reasons for reaching for `sh -c` do not need
it: `--cwd` enters a directory, and `--env NAME` carries a variable by name.

## Quoting the remote shell is not your problem

Whatever you pass reaches the target base64-encoded, so the login shell
never parses it. That is worth knowing rather than merely relying on, because
the trap it removes is invisible from the client: SSH exec runs
`$SHELL -c '<string>'`, so the *login* shell is always the outer parser, and on
this fleet that shell is **fish**, which is not POSIX. Written into a raw
`ssh host "…"`, an ordinary loop dies before anything runs —

```
fish: Missing end to balance this for loop
```

— and a POSIX-escaped command has its `\\` silently halved, which is the worse
half of the pair, because it succeeds.

`run --script -` reads a script from the local command's standard input and
runs it under `set -e`, so the first failing line is its exit status. The script
body is then base64-encoded into the remote command argument; base64 is not
encryption and does not hide it from process inspection. Pass secrets through
named environment variables instead of embedding them in a script:

```console
$ spacedeck run --script - --on @queues <<'EOF'
for f in /opt/*/version; do printf '%s %s\n' "$f" "$(cat "$f")"; done
EOF
```

`run`'s own flags may be written before the host set or between the set and
the command, so `spacedeck run @queues --script -` is the same request.
Argv is preserved exactly from the first command word on: a flag written after
it — `run @queues uptime --plan` — is part of the remote command and runs, and
the command line says so on stderr. A command that itself starts with a dash
goes after `--`, as in `spacedeck run @queues -- --version`; without the `--`
it is refused rather than sent.

The ceiling is 64 KiB, because the wire carries the whole rendered script in one
argument. Nothing is copied to the target: a script that needs *files* there is
a `sync` profile followed by a `run`.

## What the fleet has been doing

Every `status`, `gpus` and cockpit refresh appends one point per host to a
telemetry ring under the state directory; nothing else samples, so the ring is
as dense as the sweeps that were run. Three readers, none of which contacts a
host:

```console
$ spacedeck --json gpus --idle 24h        # cards at or under 5% in every sample of the window
$ spacedeck --json ledger --by manifest   # slot-hours per manifest, as the drain client saw jobs end
$ spacedeck status --last                 # the last sweep in one line, or nothing when it is stale
```

`gpus --idle` reports how many samples each verdict rests on. The ledger has
a line for every job a client watched to its end and none for a job nobody
watched; hours are slot-hours, which are GPU-hours where a slot is a GPU.

## A card that will not report its memory

`gpus` prints `?/?` for memory on the Queues, and that is the card, not a bug
in the probe:

```console
$ spacedeck gpus --on queue6,queue7
HOST     #   GPU            MEMORY   UTIL  TEMP  PROCS
queue7   0   NVIDIA GB10    ?/?         0%   36C  0
queue6   0   NVIDIA GB10    ?/?         0%   35C  0
```

The GB10 has *unified* memory, and `nvidia-smi` answers `[N/A]` for both
`memory.total` and `memory.used` on it — the operator's field report measured
2026-09-08 on both hosts:

```
0, NVIDIA GB10, [N/A], [N/A], 0, 36
```

The sampler parses those cells to `None` rather than to zero, which is the
right reading and the reason nothing downstream invents a number. What follows
for you is that on such a host **memory is not a signal**: `memory_used_mb`,
`memory_total_mb` and `memory_used_pct` are absent from the JSON, and any rule
you write over them silently never fires.

Idleness on these hosts rests on the two things that do report:
`utilization.gpu`, which is what `gpus --idle` already uses, and
`--query-compute-apps`, which is what fills `PROCS` and names the processes.
Both were verified working on the same hosts. Prefer "no compute apps and 0%
across the window" over anything memory-shaped when the fleet includes a GB10.

## Exit codes classify spacedeck, never the payload

| Code | Meaning |
|------|---------|
| 0 | everything succeeded |
| 1 | partial failure — some hosts or jobs failed |
| 2 | usage or configuration error; nothing ran |
| 3 | total failure — every target failed or was unreachable |
| 4 | client operation cancelled; remote stopping is reported separately |

The distinction matters more for you than for a human. **A query that succeeded
exits 0 whatever it found**: `jobs`, `job`, `tail` and `logs` tell you a job
failed in a *field*, not in their own exit code. Otherwise you could not tell
"the query failed" from "the job failed", and a payload legitimately exiting 2
would collide with spacedeck's usage code.

**Asking for something that is not there is your error, not the fleet's.** A
job, manifest, profile or session that does not exist exits 2 with
`"code": "not_found"` in the `--json` error envelope, the same class the MCP
and HTTP faces give it; nothing ran, and retrying the same name will not help.
A host that could not be asked is `unreachable` (exit 3 or 1), never
`not_found`. A `jobs` or `sessions` listing that reached no host exits 3 with
`"ok": false`; one that reached some hosts is still `ok` and counts the rest in
`summary.unreachable`.

Per-host remote exit codes are always fields in the results.

Ctrl-C or a `--timeout` on a supervised `run` requests remote cancellation over
a separate connection. Read the reported confirmation count: an unconfirmed
payload may still be running. The launch-bound protocol refuses unsupported
supervision before starting the payload; it does not fall back to signalling
an unverified numeric process id. Exit 4 alone is not proof that every remote
process stopped.

**2 is a promise about the fleet, not only about the command.** It means
nothing was executed, which is exactly what you need before deciding a retry
is free. A failure after work started — a transport or remote error, a relay
`wake` could not use after the local packet went out — is 1 or 3, and the
`--json` envelope's `code` says which kind. A `submit` or `resume` that fails
after it has placed jobs therefore
exits 3, never 2, and says so; `spacedeck jobs` then tells you what is on the
fleet. A failure of a manifest's `sync_after` hooks is reported without
changing the drain's own code, because by then the jobs have run.

## Job ids: give the whole one

`jobs --json` hands you `job_id` in full, and that is what to pass back. The
shell face also accepts a *prefix* — `spacedeck job sd-01M1EG` — which is there
for a person retyping an id off a screen, and it costs a walk of every retained
job on every host in the set. You have the whole id already, so you never pay
that. The MCP and HTTP faces take whole ids only, for the same reason.

Ids sort chronologically and carry their own timestamp, so `jobs --json` can be
ordered newest-first without asking anything, and the age of a job is readable
from its name.

## Pay only for new bytes

`tail` and `logs` take `--offset` and return `next_offset`. Following a two-hour
training run costs you the new lines and nothing else:

```console
$ spacedeck --json logs <job> --offset 0
{"…","text":"epoch 1\nepoch 2\n","next_offset":16,"generation":0}
$ spacedeck --json logs <job> --offset 16
{"…","text":"epoch 3\n","next_offset":24,"generation":0}
```

Two rules about that loop:

- **Pass `next_offset` back, never your own count.** A slice that would end
  inside a multi-byte character holds the partial sequence back, so
  `next_offset` is not always `offset + len(text)`.
- **Watch `generation`.** If it changes, the log was trimmed at its size cap or
  the payload rotated its own file, and your offset means nothing. Start again
  from zero rather than reading garbage from the middle of a line.

## Folded results

`run` folds identical answers together, so ten Queues agreeing costs one string
and a rangeset rather than ten copies. Use `--no-fold` only when you genuinely
need per-host output.

`run --diff` goes one step further: the largest fold is the reference, ties
going to the one that exited 0, and every other fold is a unified diff against
it under its rangeset. `run --diff @work -- cat /etc/os-release` prints the
host that differs and the lines it differs on, and nothing else. Under
`--json` the envelope gains `reference` and `diffs[]`, each diff with its
`label`, `hosts`, `exit`, `hunks` and the `unified` text.

## Say what you mean about hosts

Host sets are an algebra, not a list:

| Form | Means |
|------|-------|
| `edge` | one host |
| `queue[1-10]` | a rangeset |
| `@queues` | a configured group |
| `%gpu` | every host with that tag |
| `@queues,edge` | union |
| `@queues!queue3` | exclusion |
| `@all` | every host not tagged `no-exec` |

Inside a *manifest*, tag constraints are bare names: `require = ["gpu"]`, not
`%gpu`. Two spellings so a reader can tell which is meant.

## Jobs, and why they are not `ssh … &`

```console
$ spacedeck --json submit sweep.toml --token my-unique-token
$ spacedeck --json jobs
$ spacedeck --json job <id>
$ spacedeck --json logs <id> --offset 0
$ spacedeck --json cancel <id>
```

- `submit` returns as soon as the jobs are placed. They keep running without
  you; the paper trail lives on the host that runs them, so a *different*
  machine can list, follow and cancel them.
- **Always pass `--token`.** Submitting twice with the same token submits once,
  and the second call tells you what the first produced. If you retry after a
  timeout — which is the ordinary case for you — this is what stops a second
  copy of the work from starting.
- `cancel` prints one row per target. `result` is `terminated`, `killed` or
  `already-gone` when the job definitely stopped, and those are the only rows
  with `"ok": true`. Every other `result` is `"ok": false`: `unkillable` (the
  group survived `SIGKILL`; its slot stays held), `indeterminate` (the stop was
  not confirmed), `stale-boot` (the host rebooted, nothing was signalled, the
  job is `lost`), `no-process-group` (nothing to signal), `no-such-job`, and
  `failed` (the host could not be asked to cancel). A row with an error carries
  `code` and `retryable` beside its `detail`. Rows are never dropped when a
  later target fails: the exit code is 4 when every row is `ok`, 3 when every
  target was `indeterminate` or `failed`, and 1 otherwise. A host that could
  not be asked which jobs the selector names adds a row with
  `"result": "unreachable"`, `"job_id": null`, `code` and `retryable`, and
  makes the cancel partial (exit 1) even if everything reached stopped; with
  nothing found and a host unanswered the error is `unreachable` (exit 3,
  `host` when exactly one, `retryable` only when every unanswered host's
  failure is), never `not_found`. `--plan` lists those hosts under
  `plan.unreachable` (each with a boolean `retryable`) and exits 1 when that
  list is not empty. MCP `job_cancel` and `POST /api/v1/jobs/{id}/cancel` use
  the same rule: each row has `stopped`, `summary.not_stopped` counts the rows
  that are not, and `ok` is true only when that count and `unreachable` are
  both zero.
- A job's status is one of `launching`, `running`, `exited:<code>`, `killing`,
  `killed`, `unkillable`, `lost`. `lost` means the process group vanished and
  nobody recorded why: a reboot, a host wipe, an OOM-killed supervisor. It is
  not a failure of the query.

Tokened submissions use the configured `[token_authority]`: one inventory
locator, its pinned machine identity, and a stable namespace shared by every
client. Choose those once for the fleet; changing the selected hosts must not
move the authority. An unavailable authority refuses new claims while existing
jobs keep running. Never invent a new namespace or token to bypass an uncertain
submission result. Legacy ownership requires a complete migration scan and
fencing old writers before cutover; see and the generated
[configuration reference](reference/configuration.md).

## Do that again

Every `run` and `submit` leaves a record with an `id`, and `history --json`
hands them back with the argv, the working directory, the environment variable
*names* (never values), the script's path and the manifest's digest:

```console
$ spacedeck --json history --limit 5
$ spacedeck history --replay <id> --plan
$ spacedeck history --replay <id> --on queue2
```

A replayed `run` re-runs with everything the record carried, against the same
set unless `--on` moves it; a replayed `submit` re-reads the manifest path it
recorded and is refused when the file has changed since. A record whose script
arrived as a body over MCP or HTTP is refused by name: the body was never
recorded. The new record's `replay_of` names the old one.

## Look before you act

Every mutating verb takes `--plan`, which expands exactly what would happen and
exits without doing it. Use it. `submit --plan` prints the whole job matrix and
the candidate hosts; `sync --plan` prints the exact `rsync` invocation per host.

Over MCP the same rail is compulsory rather than optional: a mutating tool that
would touch more hosts than the configured limit returns a plan and a one-shot
`plan_token` instead of acting, and you call again with the token to execute.

The token authorises **that plan**, not the verb. Call again with the same
arguments you were shown; change the command or the host set and the call is
refused *and* the token is spent, because a token you can retry with variations
is not a confirmation of anything. Valid once, and it expires.

Concretely: read the `summary`, then repeat the call verbatim with
`plan_token` added. That is the whole protocol.

A token you minted and decided against does not have to be waited out:
`spacedeck plans list` shows every one still confirmable, with its summary and
how long it has left, and `spacedeck plans revoke <token>` refuses it from then
on. The store is on disk beside the audit log, so this works across the process
that minted the token — including from a shell, against a token an agent holds.

## What spacedeck will not let you do

- **Operate on a host that is not in the inventory.** The inventory is the
  allowlist. The CLI has `--unsafe-any-host`; the MCP and HTTP faces
  deliberately have no equivalent, and no argument produces one.
- **Run anything on a host tagged `no-exec`.** `run` and `submit` refuse the
  whole call and name the host, rather than quietly dropping it — a run that
  looks complete and is not is the worse outcome. The tag is usually on a
  shared login node where fanning a command out is against the site's policy.
  Such a host is still a sync destination and still appears in `status`; there
  is no flag that overrides this, because the fix is to edit the inventory.
- **Exceed the configured caps.** `limits.max_hosts_per_op`,
  `max_jobs_per_manifest`, `max_running_per_manifest`. A call may ask for less
  than the configuration allows, never more.

Secret handling is a caller responsibility too: spacedeck cannot recognize
arbitrary secrets embedded in argv or script text. Managed job environments
travel as channel data into a mode-0600 file on the target. Command arguments
can be visible through process inspection and the audit trail. Reference
secrets by name through `env_passthrough`; never inline them.

## Reading a failure

Errors are typed and their messages name the fix. `docs/reference/errors.md` is
generated from the code, so it cannot drift: every variant, its message
template, and when it fires.

Every served refusal carries a `code` from that catalog. Over MCP an argument
that does not deserialize is a tool result with `isError: true` whose text
begins `invalid_arguments: ` and names the problem — read it and correct the
call — and every other refusal is a JSON-RPC error with
`data.code`; `unreachable` adds `host` and `retryable`. A `job_status` or
`list_sessions` listing no host answered is an `isError` result with
`ok: false` and `code: "unreachable"` beside its (empty) listing. Over HTTP
every refusal under `/api/v1` is the `{"ok": false, "code", "error"}` envelope,
framework refusals (404, 405, 413, 415, 422) included; a failed ping keeps its
row and adds `code`. A missing job, profile or replay record is `not_found`
with 404, and a host that did not answer is `unreachable` with 503. A
misspelled argument or query key is refused with the names that exist, never
ignored, and a `POST` refuses any query string: its arguments are the JSON
body. `on` is accepted as `hosts` in REST `GET` query strings and by the MCP
tools whose input schema lists it (the read tools and `sync`); request bodies
and the other MCP tools take only `hosts`. `/api/v1/free?require=` takes a
comma-separated list. A sync summary counts `unreachable` hosts. MCP `run` folds carry `status`, `error` (with `errors`
by host when the hosts' sentences differ) and `retryable`, so an unreachable
host is never an empty `stdout` with `exit: null`; sync, copy and fetch rows
carry the same `status`, `error` and `retryable`. An unknown-host refusal names
`--unsafe-any-host` only on the command line: the served faces have no
override.

## The MCP face

`spacedeck mcp --stdio` for a local agent, or `/mcp` on a running
`spacedeck serve` for a remote one. Same tools either way. `/mcp` answers at
whatever address the server is reached on — a tailnet IP or MagicDNS name
included — and every request needs `Authorization: Bearer <token>`. A request
without a valid token is refused before its body is read, and a body that has
not arrived within 30 s of the request head is answered `408` with the usual
`{"ok": false, "code": "timeout", "error": ...}` envelope and the connection
closed.

The complete tool catalog, schemas and read-only annotations are generated in
[`docs/reference/mcp.md`](reference/mcp.md). Mutating operations such as `run`,
`submit`, `job_cancel`, `sync` and `resume` use the shared plan gate when the
configured policy requires confirmation. `plans_revoke` removes an
authorization and requires a full-access grant without a second confirmation.

Three of those are worth knowing about before you need them:

- **`config_check`** answers "can this host run jobs, and can I put files on
  it" before you try. It reports `setsid`, `/proc`, the coreutils spellings,
  and whether `rsync`, `curl`, `git`, `sudo` and `chezmoi` are there. A host
  that cannot be synced to is named here rather than several minutes into a
  transfer.
- **`resume`** is how you get back to a drain you lost. The manifest's text and
  every job it produced live on the targets, so this works from a process that
  has never seen the file. It places what fits and returns rather than draining
  to completion — a tool call that blocked for the length of a sweep is not one
  you can use — so call it again for remaining matrix work, and poll `job_status`
  meanwhile. Gang resume only reports a complete stored rank set; it refuses a
  partial gang instead of adding workers to an existing admission. Reconcile
  target state before retrying the original gang submission. Resume reads the
  fleet completely or refuses: a host that could not be searched or read makes
  it `unreachable` (exit 3) naming the hosts, never "no stored manifest", so do
  not resubmit on that answer; narrow `--on` (MCP: `hosts`) only if you know the
  host is gone. A narrowing only selects among the hosts the stored manifest
  already names — it never widens, and one that leaves a job no host is
  `matched_nothing` — and it does not stop other hosts being read: an
  unanswered host it leaves out is named in `unread_excluded`, not refused, and
  whatever it still runs was not counted. A host that answered but holds a retained job directory whose
  `meta.json` cannot be read refuses as `internal` (exit 3, not retryable)
  naming the directory: repair or remove that record, since retrying will not
  help.
- **`history`** is the audit log read back: what was run, on which hosts, when.
  There is no second store. Environment *values* are not in it — those travel as
  channel data and never enter argv — but the command itself is recorded
  verbatim, because a trail that edited what ran would not be a trail. A secret
  typed as an argument (`mytool --password=…`) is therefore in the log and in
  every backup of it. That is what `env_passthrough` is for.

MCP exposes `watch_start`, `watch_status`, `watch_heartbeat`, and `watch_stop`
for bounded sync watches and gang supervision. Start uses the mutation grant
and confirmation rail; subsequent controls identify the operation with its
`operation_id` and caller-owned `control_id`. Keep heartbeats running while you
own the watch. Expiry or stopping a gang watch detaches supervision; it does not
cancel the ranks. A submitted gang is not automatically supervised. Inspect
watch status, and do not claim `on_worker_exit` enforcement after supervision
ends. The CLI alternative is `spacedeck watch <id>` on an always-on host.

## Sessions are not jobs

A job is detached work with a paper trail. A **session** is a person's
interactive presence on a machine — a zellij or tmux session they left running.
`list_sessions` and `peek_session` exist so you can tell the difference before
you act:

```console
$ spacedeck --json sessions --on @all
$ spacedeck --json peek edge/experiment --lines 50
```

Both are read-only and neither needs a plan token. A peek cannot move the focus
of whoever is at that keyboard and cannot send it a key — which is exactly why
it is safe to hand you, and why it is worth calling before you ask a host for
its GPUs. `attached: true` and a fresh `created_unix` mean somebody is there.

`peek` returns the session's **focused pane**, not its whole layout. Neither
multiplexer offers a version-independent way to ask for a specific pane, and
getting to one by sending focus commands would stop this being read-only.

`spacedeck attach <host>[/<session>]` prints the `ssh -t …` line rather than
running it. Attaching hands a terminal to an interactive client, which is the
one thing spacedeck does not own end to end.
With `--json` its `argv` is the array to hand to `exec` without a shell: the
address is followed by exactly **one** element holding the whole remote
multiplexer command with the session name already quoted, for example
`["ssh", "-t", "--", "edge", "tmux attach -t '=my run'"]`. ssh joins the words
after the address with spaces and the target's login shell splits them again,
so do not split that element or append further words to it. The quoting is
read identically by sh, bash, dash, zsh and fish. A tmux target carries
a leading `=`, tmux's exact-match form (tmux 2.1 or later on the target), so
`my` never attaches to `mysession`; a zellij name is passed as it is. The
object also carries `host`, `session`, `backend` and `executed`.

## The result line

A job's last non-empty stdout line is captured at exit and returned as
`result_line` by `job` and by the MCP `job_status`. spacedeck never parses it —
it is a convention, and the convention is yours to pick:

```console
$ spacedeck --json job <id> | jq -r .result_line
result: 0.9917 checkpoint=/runs/42/best.pt
```

Print whatever you want to read back on the last line and it will be there
without a log read.

The same `job` answer carries the lifecycle journal when the target wrote one
: `events` is the list of `{event, schema}` lines in file order and
`events_skipped` counts lines nothing could read (not JSON, not an event, or
written for another job); both are omitted when empty,
and neither overrides `status` or `result_line`.
