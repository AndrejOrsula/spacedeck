# spacedeck

<p align="center">
  <img src="docs/assets/spacedeck.svg"
    alt="Animation: spacedeck status, run, submit, tail and sync across four SSH machines, then the terminal dashboard that covers it all"
    width="960">
</p>

**One terminal for all your machines.** Check, use and share the computers you
reach over SSH, from the command line or a full-screen terminal dashboard. The
machines need only SSH and a shell, plus `rsync` to transfer files.

## Install

```sh
cargo install --locked spacedeck_cli
```

Or download the latest prebuilt Linux binary:

```sh
url=$(curl -fsSLo /dev/null -w '%{url_effective}' https://github.com/AndrejOrsula/spacedeck/releases/latest)
version=${url##*/v}
target="$(uname -m)-unknown-linux-musl"
curl -fsSL "https://github.com/AndrejOrsula/spacedeck/releases/download/v$version/spacedeck-$version-$target.tar.gz" | tar -xz
install -Dm755 "spacedeck-$version-$target/spacedeck" ~/.local/bin/spacedeck
```

## Get started

spacedeck uses the hosts in your `~/.ssh/config` that log in without a password.

```console
$ spacedeck config init --write        # create ~/.config/spacedeck/config.toml
$ spacedeck ping @all --accept-new     # connect once and save each host key
$ spacedeck status                     # see which machines are up and free
```

Name groups of machines in `~/.config/spacedeck/config.toml`:

```toml
[groups]
build = ["worker[1-3]"]
```

## Use

```console
$ spacedeck run @build -- python3 -V   # run one command on a group
$ spacedeck submit sweep.toml          # queue jobs on machines with free slots
$ spacedeck jobs                       # list jobs
$ spacedeck tail <id>                  # follow a job's output
$ spacedeck sync checkpoints           # run a saved file transfer
$ spacedeck tui                        # open the terminal dashboard
```

A job manifest such as `sweep.toml` runs one job per matrix entry:

```toml
[manifest]
name = "sweep"
on = "@all"

[matrix]
seed = [1, 2, 3, 4, 5]

[job]
cwd = "~/project"
tag = "seed-{seed}"
command = ["python3", "train.py", "--seed", "{seed}"]
```

A sync profile in `~/.config/spacedeck/config.toml` names a transfer you repeat:

```toml
[sync.checkpoints]
direction = "pull"
from = "@build:~/project/checkpoints"
into = "~/checkpoints/{host}"
```

Add `--plan` to `submit` or `sync` to preview without changing anything.
`spacedeck --help` lists every command, including file copies, terminal
sessions and a browser dashboard.

## Let your AI assistant drive

spacedeck is also an MCP server. Add it to any MCP client:

```json
{
  "mcpServers": {
    "spacedeck": { "command": "spacedeck", "args": ["mcp", "--stdio"] }
  }
}
```

Then just ask:

> Which machine has an idle GPU? Start `python3 train.py` there and show me the log.

The assistant finds a free GPU with `gpus_idle`, starts the job with `submit`
and reads its output with `job_logs`. It reaches only the machines in your
configuration, and broad operations come back as a plan for you to confirm.
