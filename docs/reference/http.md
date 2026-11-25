# HTTP API

`spacedeck serve` provides REST, WebSocket, MCP-over-HTTP and cockpit files on one listener.

**Generated route table:** literal paths and named handlers in `crates/spacedeck_server/src/http.rs` supply routes and descriptions. Dynamic paths, closures and service mounts are documented separately below.

## Authentication

Registered `/api/v1` routes and enabled `/mcp` require a bearer token from `$SPACEDECK_SERVE_TOKEN` or `--token`, compared in constant time. Unknown API paths return 404 without a token challenge. `/health` reveals only that the listener responds. The public cockpit shell, assets and bundle are also unauthenticated so users can enter a token in *Browser controls* (`Alt+K` after first visit) or once in `?token=…`; the URL is then cleared. The browser keeps a token only after acceptance, and API data still requires it.

The listener refuses public addresses unless `--allow-public-bind` is set; it can reach every inventory host. For remote access, use a trusted tailnet frontend.

## Shapes

The route table does not define response bodies. See the [CLI reference](cli.md) for output shapes and exit codes and the [Automation guide](../automation.md) for interpreting results. `GET /api/v1/schema` describes CLI commands and outputs, not the full HTTP request/response contract.

## Routes

<!-- Begin auto-generated http -->

This table covers API routes registered with a literal path and a named function handler. Literal named routes inside loops are included. Closure handlers, static-file mounts, and the nested `/mcp` service are documented separately because they are outside this collector's boundary.

| Method | Path | Handler | What it is for |
|--------|------|---------|----------------|
| `GET` | `/api/v1/capabilities` | `capabilities` | Versions and safety semantics a remote client must understand before it posts a mutation. |
| `GET` | `/api/v1/config/check` | `config_check` | Whether each host can carry detached jobs, and what it is missing. |
| `POST` | `/api/v1/copy` | `copy` | Send local files to a host set, without a profile. |
| `GET` | `/api/v1/doctor` | `doctor` | Why this machine cannot do what it is being asked to do. |
| `GET` | `/api/v1/events` | `events` | The event stream the cockpit subscribes to. |
| `POST` | `/api/v1/fetch` | `fetch` | Bring a path back from each host, without a profile. |
| `GET` | `/api/v1/fleet` | `fleet` | Live per-host reachability, load, memory, disk, GPU and detached-job support. GPU memory is `supported`, `unsupported` or `unknown`; job support is `supported`, `degraded` or `unsupported`. Probe failures leave telemetry intact and report `job_support_error`. |
| `GET` | `/api/v1/free` | `free` | Free capacity slots per host, with effective capacity policy. A failed recovery probe remains a reachable candidate with an `unknown` policy; occupancy transport failure makes the row unreachable. |
| `GET` | `/api/v1/gpus/idle` | `gpus_idle` | The cards the telemetry ring saw idle for a whole window. |
| `GET` | `/api/v1/history` | `history` | What was run against this fleet, newest first. |
| `GET` | `/api/v1/hosts/{host}` | `host_detail` | What the capability probe says about one host. |
| `GET` | `/api/v1/jobs` | `jobs` | Every job the host set is carrying, with its state, placement and age. |
| `GET` | `/api/v1/jobs/{id}` | `job_detail` | One job's record, wherever on the fleet it is. |
| `POST` | `/api/v1/jobs/{id}/cancel` | `cancel_job` | Stop a job, killing its whole process group. |
| `GET` | `/api/v1/jobs/{id}/logs` | `logs` | A slice of one job's log, by byte offset. |
| `GET` | `/api/v1/ledger` | `ledger` | Slot-hours by manifest, actor or host. |
| `GET` | `/api/v1/ping/{host}` | `ping` | One fresh literal round trip to a host. |
| `GET` | `/api/v1/plans` | `plans` | The plan tokens this fleet has minted and not yet consumed. |
| `POST` | `/api/v1/plans/{token}/revoke` | `revoke_plan` | Withdraw a plan token before it is used or expires. |
| `POST` | `/api/v1/replay` | `replay` | Run an earlier record again, exactly as it ran. |
| `POST` | `/api/v1/resume` | `resume` | Re-adopt a half-drained manifest and place what fits. |
| `POST` | `/api/v1/run` | `run` | Fan-out exec over HTTP, behind the plan gate. |
| `GET` | `/api/v1/schema` | `schema` | The `spacedeck schema` document: every verb, argument and exit code. |
| `GET` | `/api/v1/sessions` | `sessions` | The terminal sessions on every host in the set. |
| `GET` | `/api/v1/sessions/peek` | `peek_alias` | One session's visible pane through query identity components. |
| `GET` | `/api/v1/sessions/{host}/{session}` | `peek` | One session's visible pane, without attaching to it. |
| `POST` | `/api/v1/submit` | `submit` | Queue a manifest's jobs onto the fleet. |
| `GET` | `/api/v1/sync` | `sync_profiles` | The sync profiles this server's own configuration declares. |
| `POST` | `/api/v1/sync` | `run_sync` | Execute a named sync profile, or plan it. |
| `POST` | `/api/v1/wake` | `wake` | Wake hosts that are off. |
| `POST` | `/api/v1/watch` | `start_watch` | Starts an owned, bounded sync or gang watch. |
| `GET` | `/api/v1/watch/{id}` | `watch_status` | Reads an owned watch's lifecycle and bounded event history. |
| `POST` | `/api/v1/watch/{id}/heartbeat` | `watch_heartbeat` | Renews an owned watch lease. |
| `POST` | `/api/v1/watch/{id}/stop` | `stop_watch` | Stops an owned watch, detaching gang supervision where applicable. |
| `GET` | `/health` | `health` | Liveness, and the only endpoint that does not need the token. |

### Authentication and browser files

The bearer token is required on registered `/api/v1` routes and on the `/mcp` mount when MCP-over-HTTP is enabled. An unknown `/api/v1` path is not registered: it returns 404 with `not_found`, without a token challenge. `/health` and the browser files below are public. For HTTP routes, send `Authorization: Bearer <token>`; the scheme is case-insensitive. The full token authorizes reads and mutations. If a read-only token is configured, it authorizes read routes, while a mutation returns 403 with `refused`.

The compiled shell serves `/`, `/index.html`, `/manifest.webmanifest`, `/icon.svg`, `/icon-192.png`, `/icon-512.png`, `/icon-maskable-512.png`, `/apple-touch-icon.png` and `/sw.js` without a token. If a cockpit bundle directory is configured, `/cockpit.js` and `/cockpit_bg.wasm` are served from it; those two paths are absent otherwise. These files do not expose fleet data; API requests made by the cockpit still need a token.

### Query parameters

A route reads only the keys listed for it and refuses any other with 400 and `invalid_arguments`; a route with no rows here takes no query at all. `on` is accepted wherever `hosts` is listed below. Where a request body takes a host set its key is `hosts` and `on` is refused, except the body of `POST /api/v1/sync`, whose key is `on` and which also accepts `hosts`.

| Method | Path | Key | Required | Meaning |
|--------|------|-----|----------|---------|
| `GET` | `/api/v1/config/check` | `hosts` (or `on`) | no | Host-set expression to sweep. Defaults to `@all`. |
| `GET` | `/api/v1/doctor` | `probe` | no | Probe every host as well, one connection each. Defaults to true. |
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
| `GET` | `/api/v1/jobs/{id}/logs` | `offset` | no | Byte offset to read from; pass back `next_offset`. Defaults to 0. |
| `GET` | `/api/v1/jobs/{id}/logs` | `max_bytes` | no | Most log bytes to read. Defaults to 65536; larger requests are capped at 262144. Pass back `next_offset` for subsequent slices. |
| `GET` | `/api/v1/jobs/{id}/logs` | `stderr` | no | Read the error stream instead of the output stream. |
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

Every refusal under `/api/v1` is a JSON body `{"schema", "ok": false, "code", "error"}`, whatever refused it — a handler, an extractor that could not read the body or query, or the router itself. `code` is one of the refusal codes in `errors.md`: `not_found` with 404 for an unknown `/api/v1` path, or a job, profile or record that is not there; `invalid_arguments` with 400, 405, 413, 415 or 422 for a request this API cannot read, including an unknown query key and any query string at all on a route that is not a `GET` — a mutation's arguments are its JSON body, and `POST /api/v1/run?plan=true` is refused rather than run; `unreachable` with 503 for a read no host answered or a ping that never ran, with `retryable` when the transport could classify the failure. A failed ping keeps its row beside the `code`. Three codes belong to the listener rather than the operation: `unauthorized` (401, no valid bearer token), `refused` (403, the read-only token on a route that changes something) and `timeout` (408, the body did not arrive within the body deadline). `GET /api/v1/jobs` and `GET /api/v1/sessions` answer 503 with `ok: false` and `code: unreachable` when no host answered, keeping the listing's own fields; one host answering with nothing is a 200.

### The event stream's token

`/api/v1/events` accepts `Authorization: Bearer <token>` on the upgrade. If no valid bearer token is supplied in the header, the client must send the raw token — not `Bearer <token>` — as its first text frame within five seconds. The full or configured read-only token is accepted. Nothing is streamed until the token is accepted; a missing, wrong or late token closes the socket with code 1008 and a readable reason.

<!-- End auto-generated http -->

## The WebSocket

`/api/v1/events` is a WebSocket rather than a request. It is listed above with
the rest because it is part of the same contract, and what it is for is the
same question the table answers.
