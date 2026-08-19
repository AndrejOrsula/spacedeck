# spacedeck

> Command deck for your personal compute fleet — parallel SSH execution, slot-based job queueing (GPU-aware where there are GPUs), live telemetry, and an agent-native interface, in one Rust binary. Nothing installed on your machines; an SSH key is the whole prerequisite.

`spacedeck` (shell alias: `sd`, defined user-side only — the `sd` binary name is taken by a popular find-and-replace tool) targets the gap between ad-hoc `for host in ...; do ssh ...` loops and full cluster schedulers like Slurm: the **personal fleet**. It is built for anyone operating a handful-to-dozens of machines without dedicated ops — ML researchers with lab workstations, homelabbers and self-hosters (GPUs optional, never required), robotics engineers, small trusted teams — and for the coding agents that increasingly drive those fleets on their behalf. 

## Status

What works today is
the exec half: `run`, `ping`, `status`, `gpus` and `config` over a russh transport
with a per-host connection pool and one pooled bastion hop, host-set algebra
(rangesets, groups, tags, unions and differences), the inventory-as-allowlist with
blast-radius caps, capability probing, telemetry, an audit log, and both `--json`
shapes. `submit`, `jobs`, `tail`, `mcp` and `tui` in the pitch below are designed
and not yet built.

### Reference

Generated from the code, never hand-maintained, and CI-checked for drift
(`cargo dev generate-all --mode check`):

- [`docs/reference/cli.md`](docs/reference/cli.md) — every command, flag and default
- [`docs/reference/environment.md`](docs/reference/environment.md) — every environment variable
- [`docs/reference/errors.md`](docs/reference/errors.md) — exit codes and the error catalog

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

MIT OR Apache-2.0.
