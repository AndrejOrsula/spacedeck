# Automate spacedeck

You are probably reaching a fleet today by writing `ssh host "…"` strings into a
shell tool. That works and it is expensive: every call re-establishes context,
every answer arrives as prose you have to parse, and nothing stops a typo in a
host name from becoming a command on the wrong machine.

This page is the shortest path to using spacedeck instead. It assumes nothing
about MCP — everything here works from a shell.

## The two shapes, and only two

Every command takes `--json`, and there are exactly two shapes to learn.

**Commands that finish** return one envelope:

```json
{"schema":"spacedeck/v1","ok":true,"command":"run",
 "results":[{"host":"queue1","exit":0,"stdout":"…","duration_ms":412}],
 "summary":{"total":8,"ok":7,"failed":1,"unreachable":0}}
```

**Commands that stream** (`run --stream`, `tail --follow`, `status --watch`,
`sync --watch`, `watch-session`, `watch`, and `submit`/`resume` whenever they
place a job) return NDJSON —
one object per line, each with a `type`, closed by a final `summary`:

```json
{"schema":"spacedeck/v1","type":"line","host":"queue1","stream":"stdout","text":"epoch 3"}
{"schema":"spacedeck/v1","type":"host_done","host":"queue1","exit":0,"duration_ms":412}
{"schema":"spacedeck/v1","type":"summary","ok":true,"summary":{"total":8,"ok":8}}
```

An envelope cannot express a stream without buffering it to completion, which
defeats the point of a stream; that is the whole reason there are two.

**A failure is the envelope with the results missing**, never a bare message and
never a non-JSON line:

```json
{"schema":"spacedeck/v1","ok":false,"command":"run",
 "error":"stranger is not in the inventory; the inventory is the allowlist"}
```

`ok` and `command` are always there, so the same two fields tell you what
happened and to what. The exit code says which class of failure it was; the
`error` string says the fix, and `docs/reference/errors.md` lists every one of
them. A per-host failure is *not* this shape — that is a field inside a
successful envelope, because the query worked.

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

## Exit codes classify spacedeck, never the payload

| Code | Meaning |
|------|---------|
| 0 | everything succeeded |
| 1 | partial failure — some hosts or jobs failed |
| 2 | usage or configuration error; nothing ran |
| 3 | total failure — every target failed or was unreachable |
| 4 | cancelled — and the remote process was signalled, not merely abandoned |

The distinction matters more for you than for a human. **A query that succeeded
exits 0 whatever it found**: `jobs`, `job`, `tail` and `logs` tell you a job
failed in a *field*, not in their own exit code. Otherwise you could not tell
"the query failed" from "the job failed", and a payload legitimately exiting 2
would collide with spacedeck's usage code.

Per-host remote exit codes are always fields in the results.

**4 is also a promise about the fleet.** A Ctrl-C or a `--timeout` on `run`
kills the remote process group over a second connection rather than only
closing the channel — closing a channel signals nothing, and this reported
`cancelled` over commands that ran to completion for a long time. The message
says on how many hosts the kill was confirmed; where a target has no `setsid`
the payload's process is signalled but a child it spawned may survive.

**2 is a promise about the fleet, not only about the command.** It means
nothing was executed, which is exactly what you need before deciding a retry
is free. A `submit` or `resume` that fails after it has placed jobs therefore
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
it under its rangeset. `run @work --diff -- cat /etc/os-release` prints the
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
- A job's status is one of `launching`, `running`, `exited:<code>`, `killing`,
  `killed`, `unkillable`, `lost`. `lost` means the process group vanished and
  nobody recorded why: a reboot, a host wipe, an OOM-killed supervisor. It is
  not a failure of the query.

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
- **Put a secret in a command line.** Job environments travel as channel data
  into a mode-0600 file on the target, because a command string becomes a
  world-readable `/proc/<pid>/cmdline` — and because the audit log records the
  command as it was written, so an inlined secret is in the trail as well.
  Reference secrets by name through `env_passthrough`; never inline them.

## Reading a failure

Errors are typed and their messages name the fix. `docs/reference/errors.md` is
generated from the code, so it cannot drift: every variant, its message
template, and when it fires.

## The MCP face

`spacedeck mcp --stdio` for a local agent, or `/mcp` on a running
`spacedeck serve` for a remote one. Same tools either way.

Read-only: `fleet_status`, `free_slots`, `job_status`, `job_logs`,
`list_sessions`, `peek_session`, `sync_plan`, `config_check`, `history`,
`plans_list`.

Behind plan-then-confirm: `run`, `submit`, `job_cancel`, `sync`, `resume`.
`plans_revoke` mutates and needs no gate, because it removes an
*authorisation* — the failure mode is that something does not happen.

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
  you can use — so call it again for the rest, and poll `job_status` meanwhile.
- **`history`** is the audit log read back: what was run, on which hosts, when.
  There is no second store. Environment *values* are not in it — those travel as
  channel data and never enter argv — but the command itself is recorded
  verbatim, because a trail that edited what ran would not be a trail. A secret
  typed as an argument (`mytool --password=…`) is therefore in the log and in
  every backup of it. That is what `env_passthrough` is for.

One tool named in the design is deliberately **absent**: `watch`, which would
attach supervision to a gang. Supervision is a property of a live client, and
over MCP that client is the conversation — it ends when you do. So a gang you
launch from here is `unsupervised`, `job_status` says so when you ask with a
`gang_id`, and `on_worker_exit` is not enforced for it. `spacedeck watch <id>`
from a shell on an always-on host is what supervises one.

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
