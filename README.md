# spacedeck

Run commands, queue jobs and transfer files over SSH using one inventory.
Use the CLI, terminal cockpit, browser or MCP with the tools on each host.

## Install

Public release is pending. From a Linux source checkout with Rust 1.92 and a
native C toolchain, install the CLI:

```console
$ cargo install --locked --path crates/spacedeck_cli --root "$HOME/.local"
$ "$HOME/.local/bin/spacedeck" --version
```

Add `$HOME/.local/bin` to `PATH` to run `spacedeck` anywhere.

<details>
<summary>Install from a release or rehearsal archive</summary>

The first release targets fresh x86_64 Linux installations. The aarch64 rehearsal
checked startup and `--help`. Place your archive and its matching `.sha256` file
in an empty directory. Verify it before installing:

```console
$ archive="spacedeck-0.2.0-$(uname -m)-unknown-linux-musl.tar.gz"
$ sha256sum --check "$archive.sha256" && tar -xzf "$archive"
$ cd "${archive%.tar.gz}"
$ install -d "$HOME/.local/bin"
$ install -m755 spacedeck "$HOME/.local/bin/spacedeck"
```

Keep `cockpit/` to serve the bundled browser interface. Set
`SPACEDECK_SERVE_TOKEN` to your bearer token and run
`spacedeck serve --cockpit ./cockpit` from the extracted directory.

</details>

## First host

Configure key-based SSH access and a reachable alias in `~/.ssh/config`.
Preview the host allowlist before saving it.

```console
$ spacedeck config init
```

After review, save the inventory and list its hosts.

```console
$ spacedeck config init --write
$ spacedeck config hosts
```

Replace `lab` with a listed host. `--accept-new` records new keys and refuses
changed keys or keys it cannot save.

```console
$ spacedeck ping lab --accept-new
$ spacedeck run lab -- uptime
```

## Next steps

- `spacedeck status` shows the fleet. `spacedeck doctor` diagnoses setup.
- `spacedeck run @all -- uptime` skips hosts tagged `no-exec`. Use `sh -c` for shell syntax.
- `spacedeck tui` opens the terminal cockpit. `spacedeck mcp --stdio` starts MCP. For browser monitoring, use HTTPS and a read-only token.

Transfers need rsync. Detached Linux jobs survive client loss. Queue draining
and gang supervision need a live client.

[CLI reference](docs/reference/cli.md) ·
[Configuration](docs/reference/configuration.md) ·
[Automation guide](docs/automation.md) ·
[Backup example](docs/manifests/backup-matrix.toml)

## License

Spacedeck is available under [MIT](LICENSE-MIT) OR
[Apache-2.0](LICENSE-APACHE).
