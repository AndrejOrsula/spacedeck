# spacedeck

<p align="center">
  <img src="docs/assets/spacedeck.svg"
    alt="Animation: spacedeck status, run, submit, tail and sync across four SSH machines, then the terminal dashboard that covers it all"
    width="960">
</p>

Run commands, queue jobs and transfer files across SSH hosts from one inventory.

`spacedeck run @build -- python3 -V` checks three workers.

```text
worker[1-2]: Python 3.12.12
worker3: Python 3.11.13
```

Identical output shares a line. Stderr reports `3 host(s): 3 ok, 0 failed, 0 unreachable`.

## Install

On Linux, build from the repository root with Rust 1.92 and a C toolchain.

```sh
cargo install --locked --path crates/spacedeck_cli --root "$HOME/.local"
```

<details>
<summary>Install from a Linux archive</summary>

The first release targets x86_64 Linux. The aarch64 archive is experimental.
Place the archive and its `.sha256` file in an empty directory.

```sh
cpu=$(uname -m)
target="$cpu-unknown-linux-musl"
name="spacedeck-0.2.0-$target"
sha256sum --check "$name.tar.gz.sha256" &&
  tar -xzf "$name.tar.gz" &&
  cd "$name" &&
  install -Dm755 spacedeck "$HOME/.local/bin/spacedeck"
```

</details>

Add `$HOME/.local/bin` to `PATH` and run `spacedeck --version`.

## First host

1. Add a key-based SSH alias to `~/.ssh/config`. Preview hosts with
   `spacedeck config init`.
2. `spacedeck config init --write` creates `~/.config/spacedeck/config.toml`
   by default. It refuses overwrites. List aliases with `spacedeck config hosts`.
3. Replace `lab` with your alias. `spacedeck ping lab --accept-new` saves new
   keys and rejects changed keys or keys it cannot save. Run
   `spacedeck run lab -- uptime`.

Define `@build` in the inventory.

```toml
[groups]
build = ["worker[1-3]"]
```

## Next steps

- Check reachability, load and capacity with `spacedeck status`. Diagnose setup
  with `spacedeck doctor`.
- `spacedeck run @all -- uptime` skips `no-exec` hosts. Use `sh -c` for remote
  pipes and redirection.
- `copy` sends files and `fetch` retrieves them. Both ends need rsync.
- Detached Linux jobs survive disconnects. Keep the client running to dispatch
  queued work and supervise multi-host gang jobs.
- Open `spacedeck tui` or start MCP with `spacedeck mcp --stdio`.

<details id="browser-cockpit">
<summary>Open the browser cockpit</summary>

1. Use the archive's `cockpit/` or run `cargo dev build-cockpit --out cockpit`
   from the repository root. Building needs the `wasm32-unknown-unknown` target
   and the `wasm-bindgen` CLI version in `Cargo.lock`.
2. Set `SPACEDECK_SERVE_TOKEN` for control and a distinct
   `SPACEDECK_SERVE_READONLY_TOKEN` for read-only access.
3. From the `cockpit/` parent, run `spacedeck serve --cockpit ./cockpit` and
   open its loopback URL. Use an HTTPS reverse proxy for remote access.
4. Enter the appropriate token under **Browser controls**.

</details>

## Documentation

- [CLI reference](docs/reference/cli.md) · [Configuration](docs/reference/configuration.md)
- [Automation guide](docs/automation.md) · [Backup manifest](docs/manifests/backup-matrix.toml)
- [Release notes](CHANGELOG.md)

The Rust library crate is `spacedeck`.

## License

[MIT](LICENSE-MIT) OR [Apache-2.0](LICENSE-APACHE). Linux archives include
`THIRD-PARTY-NOTICES.txt` and notices for Rust, musl and bundled certificate data.
