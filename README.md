# spacedeck

> Command deck for your personal compute fleet — parallel SSH execution, slot-based job queueing (GPU-aware where there are GPUs), live telemetry, and an agent-native interface, in one Rust binary. Nothing installed on your machines; an SSH key is the whole prerequisite.

`spacedeck` (shell alias: `sd`, defined user-side only — the `sd` binary name is taken by a popular find-and-replace tool) targets the gap between ad-hoc `for host in ...; do ssh ...` loops and full cluster schedulers like Slurm: the **personal fleet**. It is built for anyone operating a handful-to-dozens of machines without dedicated ops — ML researchers with lab workstations, homelabbers and self-hosters (GPUs optional, never required), robotics engineers, small trusted teams — and for the coding agents that increasingly drive those fleets on their behalf. 

## Status

What works today, verified against a real sshd
rather than only compiled:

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
- **Sync** — named rsync profiles with `--plan` and `--watch`.
- **Faces** — `mcp --stdio` for local agents, `serve` for the REST/WebSocket API
  and MCP over HTTP, `tui` for the terminal cockpit, and the same cockpit
  compiled to WASM for a browser.

**What is not done**, stated rather than implied: sessions (`sessions`,
`attach`, `peek`) wait on a zellij upgrade; nothing has been run on aarch64,
because the Queues are not reachable from here; and every claim above rests on
one reachable host, which is the machine that wrote them.

### Reference, generated from the code

- [`docs/automation.md`](docs/automation.md) — the shortest path for a coding agent: the two JSON shapes, the exit-code contract, offset tailing, and what the tool will refuse to do
- [`docs/reference/cli.md`](docs/reference/cli.md) — every command and flag, walked out of `clap`
- [`docs/reference/errors.md`](docs/reference/errors.md) — every error variant, its message, and when it fires
- [`docs/reference/environment.md`](docs/reference/environment.md) — every environment variable read or set
- [`docs/reference/configuration.md`](docs/reference/configuration.md) — every `config.toml` key, and what an absent one defaults to
- [`docs/reference/mcp.md`](docs/reference/mcp.md) — every MCP tool and argument, from the router that serves them

These five are written by `cargo dev generate-all` and checked in CI with
`--mode check`, so a page that disagrees with the code fails the build rather
than quietly misleading a reader.

## Elevator pitch

```console
$ spacedeck run --on 'queue[1-10]' -- nvidia-smi --query-gpu=memory.used --format=csv
$ spacedeck submit train.toml          # matrix of jobs, queued against per-host capacity slots
$ spacedeck submit gang.toml           # co-scheduled worker set with rendezvous env
                                       # (rank / coordinator / peers) — distributed
                                       # HPO, actor-learner RL, mpirun — app owns the data plane
$ spacedeck jobs --json                # machine-readable state for agents
$ spacedeck tail <job> --follow        # byte-offset log tailing
$ spacedeck mcp                        # expose the fleet to coding agents over MCP
$ spacedeck tui                        # ratatui cockpit; same UI compiles to WASM for phones
```

## License

Dual-licensed under either [`LICENSE-MIT`](LICENSE-MIT) or
[`LICENSE-APACHE`](LICENSE-APACHE) at your option — the Rust ecosystem's
convention, and what every crate's `license` field declares.

The repository is private for now; publication happens only after extensive
personal use. The licence files are here because a dual-licence claim
with no text is a claim a reader cannot check, and finding that out the week
before publishing is the one time it costs something.
