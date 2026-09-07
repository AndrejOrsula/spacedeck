# spacedeck

> Command deck for your personal compute fleet — parallel SSH execution, slot-based job queueing (GPU-aware where there are GPUs), live telemetry, and an agent-native interface, in one Rust binary. Nothing installed on your machines; an SSH key is the whole prerequisite.

`spacedeck` (shell alias: `sd`, defined user-side only — the `sd` binary name is taken by a popular find-and-replace tool) targets the gap between ad-hoc `for host in ...; do ssh ...` loops and full cluster schedulers like Slurm: the **personal fleet**. It is built for anyone operating a handful-to-dozens of machines without dedicated ops — ML researchers with lab workstations, homelabbers and self-hosters (GPUs optional, never required), robotics engineers, small trusted teams — and for the coding agents that increasingly drive those fleets on their behalf. 

## Install

Build from source:

```console
$ git clone git@github.com:AndrejOrsula/spacedeck.git && cd spacedeck
$ cargo build --release -p spacedeck_cli    # needs Rust 1.90 or newer
$ install -m755 target/release/spacedeck ~/.local/bin/
```

Once a `v*` tag exists, the release workflow attaches an `x86_64-unknown-linux-musl`
and an `aarch64-unknown-linux-musl` tarball, each with a `.sha256` beside it and
the browser cockpit bundle inside it (`serve --cockpit ./cockpit`). Both are
statically linked, so they carry no glibc floor and run on any kernel new enough
to load them.

## Getting started

Nothing is installed on the machines you operate. The whole prerequisite is an
SSH key you can already log in with, and hosts that `~/.ssh/config` knows how to
reach.

```console
$ spacedeck config init            # propose an inventory from ~/.ssh/config; read it
$ spacedeck config init --write    # ...or write it to ~/.config/spacedeck/config.toml
$ spacedeck ping @all --accept-new  # first contact; records host keys
$ spacedeck status                 # load, memory, disk, free capacity
$ spacedeck run @all uptime         # or `run --on @all -- uptime`, the same
$ spacedeck run --diff @all -- cat /etc/os-release   # the host that differs, and only it
$ spacedeck doctor                  # this machine, on one screen
$ spacedeck                        # the cockpit, on a terminal
```

Nothing above mentions a GPU, and nothing above needs one: a host with no GPU
gets one schedulable slot and is a first-class member of a fleet. If yours do
have GPUs, `status` grows columns for them and `submit` schedules against them.

Then teach your shell to type it for you:

```console
$ spacedeck completions fish > ~/.config/fish/completions/spacedeck.fish
$ spacedeck config sets       # every host name, @group and %tag `--on` accepts
$ spacedeck config profiles   # every sync profile name
```

Under fish the completion also offers your own host sets and sync profile names
where they go — the first word after `run`, `status` or `ping`, after `--on`,
and after `sync` — by asking the binary at completion time, so a host you add to
the inventory is completable immediately, without regenerating anything. What
follows the set on a `run` line completes as the command it is: `run @work git
che<Tab>` offers git's branches.
Bash and zsh get the commands and flags; the two config-driven arguments are
fish-only, because their generated scripts are a single dispatch function that a
second one cannot extend without breaking when the generator's output changes.

The inventory is also the **allowlist**: a host that is not named in
`config.toml` is a host spacedeck refuses to touch, so `config init` deliberately
leaves anything it could not vouch for commented out with the reason. Read it
before uncommenting — an uncurated import puts machines inside `@all`, which is
what fan-out expands to.

`--accept-new` is needed only on first contact, and only records keys that are
*absent*. A key that **changed** is refused whatever you pass, because a
reinstall and a machine-in-the-middle are indistinguishable from this side. A
key it cannot *write* is refused too, naming the file: recording it once is the
whole of what the flag promises, and a key that could not be recorded would be
re-accepted unchecked on every later connection.

## What this looks like for you

The primitives are the same four in every case: reach a set of machines, run
something, queue something longer, move files.

| You | The fleet | A first command |
|---|---|---|
| Homelabber, self-hoster | a NAS, two mini PCs, a Pi | `spacedeck run @all sudo apt list --upgradable` |
| Someone with one machine that is not this one | a VPS | `spacedeck run vps systemctl --failed` |
| Robotics or lab engineer | a few workstations and a robot | `spacedeck sync pull-bags --plan` |
| ML researcher | GPU workstations, a couple of Queues | `spacedeck submit sweep.toml --drain` |
| A coding agent, on your behalf | any of the above | `spacedeck mcp --stdio` |

The reference deployment is a mixed GPU fleet, because that is what the author
has. It is not the design boundary, and the GPU-free path is the one that gets
tested first.

## Status

What works today, verified against a real sshd rather than only compiled:

- **Exec** — `run`, `ping`, `status`, `gpus`, `config` over a russh transport
  with per-host connection pooling and one pooled bastion hop; host-set algebra
  (rangesets, groups, tags, unions, differences); the inventory as an allowlist
  with blast-radius caps; capability probing; telemetry; an audit log; and both
  `--json` shapes.
- **Jobs** — `submit`, `jobs`, `job`, `logs`, `tail`, `cancel`, `resume`. Jobs
  are detached, survive the client, and record their own outcome; slots are
  leased on the targets so two clients cannot double-book a GPU; idempotency
  tokens make an agent's retry safe; `resume` re-adopts a half-drained manifest
  from a machine that has never seen the file.
- **Gangs** — co-scheduled worker sets with quorum admission, per-rank
  overrides, rendezvous environment, an mpirun hostfile, and `watch` for the
  supervision `on_worker_exit` needs.
- **Sessions** — `sessions`, `peek`, `attach`, `watch-session` across tmux and
  zellij: what is running, whether anybody is attached, and a look at a pane
  without taking anyone's focus.
- **Sync** — named rsync profiles with `--plan` and `--watch`.
- **Faces** — `mcp --stdio` for local agents, `serve` for the REST/WebSocket API
  and MCP over HTTP, `tui` for the terminal cockpit, and the same cockpit
  compiled to WASM for a browser and for a phone. The browser face is no longer
  a viewer: it submits, resumes, syncs, cancels, peeks at sessions, reads the
  history and the ledger, wakes a host and revokes a plan — twenty-two
  operations over the HTTP API. What it does *not* do is read or write the
  inventory, and it says so where the panes would otherwise be empty: the
  inventory belongs to the machine holding the keys.
- **The cockpit** — seven views over one fleet, a help overlay on `?`, a filter
  on `/`, a command line on `:`, a confirmation before anything wide, and
  OSC 52 yank. Inside zellij it opens shells and editors in panes beside itself
  rather than taking the terminal; outside it, it suspends. `spacedeck shell
  <host>` is the same login from a shell prompt.

**What is not done**, stated rather than implied: `aarch64-unknown-linux-musl`
is built in CI but has never been *run*, because no machine of that class has
been reachable; macOS and Windows/WSL are neither built nor run.

### Reference, generated from the code

- [`docs/automation.md`](docs/automation.md) — the shortest path for a coding agent: the two JSON shapes, the exit-code contract, offset tailing, and what the tool will refuse to do
- [`docs/reference/cli.md`](docs/reference/cli.md) — every command and flag, walked out of `clap`
- [`docs/reference/errors.md`](docs/reference/errors.md) — every error variant, its message, and when it fires
- [`docs/reference/environment.md`](docs/reference/environment.md) — every environment variable read or set
- [`docs/reference/configuration.md`](docs/reference/configuration.md) — every `config.toml` key, and what an absent one defaults to
- [`docs/reference/mcp.md`](docs/reference/mcp.md) — every MCP tool and argument, from the router that serves them
- [`docs/reference/http.md`](docs/reference/http.md) — every route `serve` answers, from the axum router itself

These are written by `cargo dev generate-all` and checked in CI with
`--mode check`, so a page that disagrees with the code fails the build rather
than quietly misleading a reader.

## Elevator pitch

```console
$ spacedeck run @all sudo apt list --upgradable   # twelve boxes, one command
$ spacedeck run 'queue[1-10]' nvidia-smi --query-gpu=memory.used --format=csv
$ spacedeck sync pull-logs             # named rsync profiles, with a dry run
$ spacedeck submit train.toml          # matrix of jobs, queued against per-host capacity slots
$ spacedeck submit gang.toml           # co-scheduled worker set with rendezvous env
                                       # (rank / coordinator / peers) — distributed
                                       # HPO, actor-learner RL, mpirun — app owns the data plane
$ spacedeck jobs --json                # machine-readable state for agents
$ spacedeck tail <job> --follow        # byte-offset log tailing
$ spacedeck mcp                        # expose the fleet to coding agents over MCP
$ spacedeck shell nova                 # a login, resolved the way every other verb resolves
$ spacedeck history                    # what you ran, from the audit log
$ spacedeck usage                      # which verbs you use, if [usage] enabled = true
$ spacedeck tui                        # ratatui cockpit; same UI compiles to WASM for phones
```

A [zellij layout](docs/zellij/cockpit.kdl) for the shape this is meant to be
driven in — cockpit, a pane to drain a manifest, a pane following a log — ships
as documentation. spacedeck never applies it.

## License

Dual-licensed under either [`LICENSE-MIT`](LICENSE-MIT) or
[`LICENSE-APACHE`](LICENSE-APACHE) at your option — the Rust ecosystem's
convention, and what every crate's `license` field declares.

The repository is private for now; publication happens only after extensive
personal use. The licence files are here because a dual-licence claim
with no text is a claim a reader cannot check, and finding that out the week
before publishing is the one time it costs something.
