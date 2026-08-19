# CLI reference

Every command, flag and default of the `spacedeck` binary.

**This page is generated.** The region below is written by
`cargo dev generate-all --mode write` from `spacedeck_cli::Cli` itself, walked
through `clap::CommandFactory` — the same type the binary parses with. A flag
appears here because clap knows about it, not because anyone remembered. CI runs
`--mode check`, so a page that has drifted from the code is a red build.

Two things are deliberately absent: the `help` subcommand clap synthesises, which
is not one of spacedeck's, and anything marked `hide`, which `--help` does not
show either.

Editing anything between the pragmas is pointless — the next generation
overwrites it. Everything outside them is prose, and survives.

<!-- Begin auto-generated cli -->

## `spacedeck`

Command-line interface for spacedeck

```console
$ spacedeck [OPTIONS] <COMMAND>
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |
| `-V, --version` | Print version |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck status`](#spacedeck-status) | Fleet snapshot: reachability, load, capacity |
| [`spacedeck gpus`](#spacedeck-gpus) | GPU-focused view of the same data. GPU-less hosts are simply absent |
| [`spacedeck run`](#spacedeck-run) | Run a command on a set of hosts |
| [`spacedeck ping`](#spacedeck-ping) | Check transport-level reachability, and nothing else |
| [`spacedeck config`](#spacedeck-config) | Inspect and validate the configuration |

### `spacedeck status`

Fleet snapshot: reachability, load, capacity

```console
$ spacedeck status [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `--free` | Show only hosts that look like placement candidates<br><br>Default: `false` |
| `--watch` | Keep sampling, emitting NDJSON until interrupted.<br><br>An interval shorter than `defaults.sampler_ttl` is served from the sampler cache rather than re-probing, and each object carries how old its measurement is.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

### `spacedeck gpus`

GPU-focused view of the same data. GPU-less hosts are simply absent

```console
$ spacedeck gpus [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `--free` | Show only hosts that look like placement candidates<br><br>Default: `false` |
| `--watch` | Keep sampling, emitting NDJSON until interrupted.<br><br>An interval shorter than `defaults.sampler_ttl` is served from the sampler cache rather than re-probing, and each object carries how old its measurement is.<br><br>Default: `false` |
| `--interval <DURATION>` | How long to wait between ticks of `--watch`<br><br>Default: `5s` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

### `spacedeck run`

Run a command on a set of hosts

```console
$ spacedeck run [OPTIONS] --on <SET> -- <ARGV>...
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression, such as `@work`, `queue[1-10]` or `%gpu!edge`<br><br>Required. |
| `--stream` | Emit one NDJSON object per line as output arrives, rather than folding at the end<br><br>Default: `false` |
| `--collect` | Gather all output and fold identical answers together. The default<br><br>Default: `false` |
| `--no-fold` | Print every host's output separately instead of folding identical ones<br><br>Default: `false` |
| `--timeout <DURATION>` | Give up on a host after this long, e.g. `30s` |
| `--retries <RETRIES>` | Retry a host that was unreachable this many times<br><br>Default: `0` |
| `--max-concurrent <N>` | Most hosts to operate on at once |
| `--plan` | Show what would run, and exit<br><br>Default: `false` |
| `<ARGV>...` | The command, after `--`. Its argv is preserved exactly<br><br>Required. |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

### `spacedeck ping`

Check transport-level reachability, and nothing else

```console
$ spacedeck ping [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression. Defaults to `@all`<br><br>Default: `@all` |
| `--accept-new` | Accept and record the key of a host that has none yet.<br><br>A host whose key *changed* is still refused.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

### `spacedeck config`

Inspect and validate the configuration

```console
$ spacedeck config [OPTIONS] <COMMAND>
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

| Subcommand | Description |
|------------|-------------|
| [`spacedeck config check`](#spacedeck-config-check) | Validate the configuration and report what it describes |
| [`spacedeck config hosts`](#spacedeck-config-hosts) | List the inventory hosts |
| [`spacedeck config print`](#spacedeck-config-print) | Print the configuration as spacedeck understands it |
| [`spacedeck config init`](#spacedeck-config-init) | Propose an inventory from `~/.ssh/config` |

#### `spacedeck config check`

Validate the configuration and report what it describes

```console
$ spacedeck config check [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--no-probe` | Skip first-contact capability probing and only check the file.<br><br>Probing needs the hosts; this is what to use offline.<br><br>Default: `false` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

#### `spacedeck config hosts`

List the inventory hosts

```console
$ spacedeck config hosts [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--on <SET>` | Host-set expression to filter by<br><br>Default: `@all` |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

#### `spacedeck config print`

Print the configuration as spacedeck understands it

```console
$ spacedeck config print [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

#### `spacedeck config init`

Propose an inventory from `~/.ssh/config`

```console
$ spacedeck config init [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--ssh-config <PATH>` | Where to read SSH configuration from |
| `--config <PATH>` | Path to the configuration file.<br><br>Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`. |
| `--json` | Emit machine-readable output<br><br>Default: `false` |
| `--unsafe-any-host` | Operate on hosts that are not in the inventory.<br><br>The inventory is the allowlist, so this widens the blast radius past what the configuration sanctions. Deliberately absent from the MCP face.<br><br>Default: `false` |
| `-h, --help` | Print help (see a summary with '-h') |

<!-- End auto-generated cli -->

## Exit codes

`spacedeck`'s exit code classifies the fan-out, never a remote command's own
status. See [`errors.md`](errors.md) for the table.
