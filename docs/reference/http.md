# HTTP API

`spacedeck serve` exposes REST, WebSocket, and MCP APIs, plus the cockpit.

## Authentication

Set `$SPACEDECK_SERVE_TOKEN` or pass `--token`. Tokens use constant-time comparison.
In the cockpit, enter the token under *Browser controls* (`Alt+K` after the
first visit) or once as `?token=…`. The browser clears the URL and saves the
token after acceptance.

A public listener needs `--allow-public-bind` and can reach every inventory
host. For remote access, use a trusted tailnet frontend.

## Shapes

`GET /api/v1/schema` describes CLI output. The [CLI reference](cli.md) covers
output types and exit codes. See the [Automation guide](../automation.md) for
result interpretation.

## Routes

<!-- Begin auto-generated http -->

This table lists API routes with literal paths and named function handlers. Named routes inside loops are included. Closure handlers, static-file mounts, and the nested `/mcp` service are listed separately.

| Method | Path | Handler | What it is for |
|--------|------|---------|----------------|
| `GET` | `/api/v1/capabilities` | `capabilities` | Versions and safety semantics a remote client must understand before it posts a mutation. |
| `GET` | `/api/v1/config/check` | `config_check` | Check detached-job and transfer-tool support on selected hosts. |
| `POST` | `/api/v1/copy` | `copy` | Send files from the server machine to selected hosts, without a profile. |
| `GET` | `/api/v1/doctor` | `doctor` | Diagnose this machine and, unless disabled, probe its hosts. |
| `GET` | `/api/v1/events` | `events` | The event stream the cockpit subscribes to. |
| `POST` | `/api/v1/fetch` | `fetch` | Fetch a path from selected hosts, without a profile. |
| `GET` | `/api/v1/fleet` | `fleet` | Per-host reachability, load, memory, disk, GPU and detached-job support. GPU memory is `supported`, `unsupported` or `unknown`; job support is `supported`, `degraded` or `unsupported`; probe failures appear in `job_support_error`. |
| `GET` | `/api/v1/free` | `free` | List free capacity slots per host, with effective capacity policy. Failed recovery probes keep hosts reachable with an `unknown` policy. |
| `GET` | `/api/v1/gpus/idle` | `gpus_idle` | List GPUs that stayed below the utilization threshold for the full window. |
| `GET` | `/api/v1/history` | `history` | List fleet audit history, newest first. |
| `GET` | `/api/v1/hosts/{host}` | `host_detail` | Check one host's detached-job and transfer-tool support. |
| `GET` | `/api/v1/jobs` | `jobs` | List jobs on selected hosts, with state, placement and age. |
| `GET` | `/api/v1/jobs/{id}` | `job_detail` | Read one job's record from selected hosts. |
| `POST` | `/api/v1/jobs/{id}/cancel` | `cancel_job` | Stop a job, killing its whole process group. |
| `GET` | `/api/v1/jobs/{id}/logs` | `logs` | Read a job log slice by byte offset; returns `next_offset` and `generation` for polling and detecting rotation or truncation. |
| `GET` | `/api/v1/ledger` | `ledger` | List observed slot-hours by manifest, actor or host. |
| `GET` | `/api/v1/ping/{host}` | `ping` | Check reachability with one fresh round trip to the host. |
| `GET` | `/api/v1/plans` | `plans` | List this fleet's unconsumed confirmation tokens. |
| `POST` | `/api/v1/plans/{token}/revoke` | `revoke_plan` | Revoke a plan token before use or expiry. |
| `POST` | `/api/v1/replay` | `replay` | Replay a recorded run or submit with its original inputs. Runs with a script body are refused; submit records require their `idempotency_token`. |
| `POST` | `/api/v1/resume` | `resume` | Resume a coordinated run and place its remaining work. |
| `POST` | `/api/v1/run` | `run` | Fan-out exec over HTTP. Requests above `autoconfirm_max_hosts` receive a plan and token instead of running; the shared plan store accepts that token from any face. |
| `GET` | `/api/v1/schema` | `schema` | The `spacedeck schema` document: every verb, argument and exit code. |
| `GET` | `/api/v1/sessions` | `sessions` | List terminal sessions on selected hosts. |
| `GET` | `/api/v1/sessions/peek` | `peek_alias` | One session's visible pane through query identity components. |
| `GET` | `/api/v1/sessions/{host}/{session}` | `peek` | Read a session's visible pane without attaching. |
| `POST` | `/api/v1/submit` | `submit` | Queue a manifest's jobs on selected hosts. |
| `GET` | `/api/v1/sync` | `sync_profiles` | The sync profiles this server's own configuration declares. |
| `POST` | `/api/v1/sync` | `run_sync` | Run a named sync profile or preview its transfers. |
| `POST` | `/api/v1/wake` | `wake` | Send wake-on-LAN packets to selected hosts. |
| `POST` | `/api/v1/watch` | `start_watch` | Start an owned sync or gang watch. |
| `GET` | `/api/v1/watch/{id}` | `watch_status` | Read an owned watch's state and recent events. |
| `POST` | `/api/v1/watch/{id}/heartbeat` | `watch_heartbeat` | Renew an owned watch lease. |
| `POST` | `/api/v1/watch/{id}/stop` | `stop_watch` | Stop an owned watch; gang jobs continue without supervision. |
| `GET` | `/health` | `health` | Liveness, and the only endpoint that does not need the token. |

### Authentication and browser files

The bearer token is required on registered `/api/v1` routes and on the `/mcp` mount when MCP-over-HTTP is enabled. An unknown `/api/v1` path is not registered: it returns 404 with `not_found`, without a token challenge. `/health` and the browser files below are public. For HTTP routes, send `Authorization: Bearer <token>`; the scheme is case-insensitive. The full token authorizes reads and mutations. If a read-only token is configured, it authorizes read routes, while a mutation returns 403 with `refused`.

The compiled shell serves `/`, `/index.html`, `/manifest.webmanifest`, `/icon.svg`, `/icon-192.png`, `/icon-512.png`, `/icon-maskable-512.png`, `/apple-touch-icon.png` and `/sw.js` without a token. If a cockpit bundle directory is configured, `/cockpit.js` and `/cockpit_bg.wasm` are served from it; those two paths are absent otherwise. These files do not expose fleet data; API requests made by the cockpit still need a token.

### Query parameters

Routes accept only the query keys listed below; unknown keys get 400 `invalid_arguments`. A route without rows takes no query. `on` aliases `hosts` in queries. Request bodies use `hosts` and reject `on`, except the body of `POST /api/v1/sync`, whose key is `on` and which also accepts `hosts`.

| Method | Path | Key | Required | Meaning |
|--------|------|-----|----------|---------|
| `GET` | `/api/v1/config/check` | `hosts` (or `on`) | no | Host-set expression to check. Defaults to inventory hosts not tagged `no-exec`. |
| `GET` | `/api/v1/doctor` | `probe` | no | Probe selected hosts as well, one connection each. Defaults to true. |
| `GET` | `/api/v1/doctor` | `hosts` (or `on`) | no | Host-set expression to probe when `probe` is not false. Defaults to inventory hosts not tagged `no-exec`. |
| `GET` | `/api/v1/fleet` | `hosts` (or `on`) | no | Host-set expression to sweep. Defaults to `@all`. |
| `GET` | `/api/v1/free` | `hosts` (or `on`) | no | Host-set expression to read. Defaults to `@all`. |
| `GET` | `/api/v1/free` | `require` | no | Tags every free-slot candidate must carry. Each value may be comma-separated (`gpu,fast`), and repeated `require` keys are merged. |
| `GET` | `/api/v1/free` | `min_free_mem_mb` | no | Minimum free memory, in MiB, for every free-slot candidate. |
| `GET` | `/api/v1/gpus/idle` | `hosts` (or `on`) | no | Host-set expression to read. Defaults to `@all`. |
| `GET` | `/api/v1/gpus/idle` | `window` | no | How far back to look, such as `30m` or `2h`. Defaults to `1h`. |
| `GET` | `/api/v1/gpus/idle` | `threshold` | no | Utilisation percent a card stayed at or under. Defaults to 5. |
| `GET` | `/api/v1/history` | `limit` | no | How many records to return. Defaults to 20, capped at 200. |
| `GET` | `/api/v1/history` | `host` | no | Only records naming this host. |
| `GET` | `/api/v1/history` | `action` | no | Only this verb. |
| `GET` | `/api/v1/history` | `plans` | no | Include actions that were only planned. |
| `GET` | `/api/v1/history` | `all_actors` | no | Every actor, not only the one running this server. |
| `GET` | `/api/v1/jobs` | `hosts` (or `on`) | no | Host-set expression to list. Defaults to `@all`. |
| `GET` | `/api/v1/jobs` | `all` | no | Include jobs that have already finished. |
| `GET` | `/api/v1/jobs/{id}` | `hosts` (or `on`) | no | Host-set expression to search. Defaults to `@all`. |
| `GET` | `/api/v1/jobs/{id}/logs` | `hosts` (or `on`) | no | Host-set expression to search for the job. Defaults to `@all`. |
| `GET` | `/api/v1/jobs/{id}/logs` | `offset` | no | Byte offset to start reading from. Pass back `next_offset` to continue. Defaults to 0. |
| `GET` | `/api/v1/jobs/{id}/logs` | `max_bytes` | no | Maximum log bytes to return. Defaults to 65536; larger values are capped at 262144. Pass back `next_offset` to continue reading. |
| `GET` | `/api/v1/jobs/{id}/logs` | `stderr` | no | Read standard error instead of standard output. |
| `GET` | `/api/v1/ledger` | `days` | no | How many days back to total. Defaults to 30. |
| `GET` | `/api/v1/ledger` | `by` | no | `manifest`, `actor` or `host`. Defaults to `manifest`. |
| `GET` | `/api/v1/sessions` | `hosts` (or `on`) | no | Host-set expression to list. Defaults to `@all`. |
| `GET` | `/api/v1/sessions` | `include_exited` | no | Include sessions that have already exited. Defaults to false. |
| `GET` | `/api/v1/sessions/peek` | `host` | yes | Inventory name of the host. |
| `GET` | `/api/v1/sessions/peek` | `session` | yes | Literal session name. |
| `GET` | `/api/v1/sessions/peek` | `backend` | no | `tmux` or `zellij`, when one name exists in both. |
| `GET` | `/api/v1/sessions/peek` | `lines` | no | How many lines of the pane to return. Defaults to 200. |
| `GET` | `/api/v1/sessions/{host}/{session}` | `backend` | no | `tmux` or `zellij`, when one name exists in both. |
| `GET` | `/api/v1/sessions/{host}/{session}` | `lines` | no | How many lines of the pane to return. Defaults to 200. |
| `GET` | `/api/v1/watch/{id}` | `control_id` | yes | The caller-private identity the watch was started with. Required. |
| `GET` | `/api/v1/watch/{id}` | `after` | no | Return events after this sequence number. Defaults to 0. |

### Refusals

Every `/api/v1` refusal returns `{"schema", "ok": false, "code", "error"}`, whether raised by a handler, extractor or router. See `errors.md` for codes. `not_found` (404) covers unknown paths, jobs, profiles or records. `invalid_arguments` (400/405/413/415/422) covers unreadable requests, unknown query keys and any query on a non-`GET`; mutations take JSON bodies, so `POST /api/v1/run?plan=true` is refused. `unreachable` (503) means a read got no host response or a ping did not run; `retryable` is included when classifiable, and failed pings retain their row. Listener codes: `unauthorized` (401, invalid or missing bearer), `refused` (403, read-only token on a mutation) and `timeout` (408, body deadline). `GET /api/v1/jobs` and `/sessions` return 503 `unreachable` when no host answers, retaining listing fields; one host answering with no results is 200.

### The event stream's token

`/api/v1/events` accepts `Authorization: Bearer <token>` on the upgrade. If no valid bearer token is supplied in the header, the client must send the raw token — not `Bearer <token>` — as its first text frame within five seconds. The full or configured read-only token is accepted. Nothing is streamed until the token is accepted; a missing, wrong or late token closes the socket with code 1008 and a readable reason.

<!-- End auto-generated http -->

## The WebSocket

Connect to `/api/v1/events` for updates.
