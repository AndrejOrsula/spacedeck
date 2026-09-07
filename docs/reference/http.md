# HTTP API

What `spacedeck serve` answers, on one listener: the REST endpoints, the
WebSocket, the MCP-over-HTTP mount and the browser cockpit's own files.

**This page is generated** from the axum router itself by
`cargo dev generate-all --mode write` — every `.route(…)` in
`crates/spacedeck_server/src/http.rs`, paired with the doc comment on the
handler it names. A route added without a doc comment fails the build, and a
route removed disappears from here the same day rather than the day somebody
notices.

## Authentication

Every path under `/api/v1` and the `/mcp` mount require the bearer token, which
comes from `$SPACEDECK_SERVE_TOKEN` or `--token` and is compared in constant
time. `/health` does not: it reveals only that something is listening, which
whoever reached the port already knows. Neither does the PWA shell — the
`index.html`, the manifest, the icon, the service worker and the compiled
cockpit bundle — because a login screen that needs a token to render is a login
screen nobody can use. The bundle's *data* still comes from the API and still
needs the token.

The listener refuses a public address without an explicit flag, and the
intended deployment is a tailnet address.

## Shapes

Bodies are not repeated here. A terminating endpoint answers the result
envelope and a streaming one the NDJSON shape, both described once in
`docs/automation.md`; `GET
/api/v1/schema` serves the machine-readable version of the whole surface.

## Routes

<!-- Begin auto-generated http -->

| Method | Path | Handler | What it is for |
|--------|------|---------|----------------|
| `POST` | `/api/v1/copy` | `copy` | Send local files to a host set, without a profile. |
| `GET` | `/api/v1/doctor` | `doctor` | Why this machine cannot do what it is being asked to do. |
| `GET` | `/api/v1/events` | `events` | The event stream the cockpit subscribes to. |
| `POST` | `/api/v1/fetch` | `fetch` | Bring a path back from each host, without a profile. |
| `GET` | `/api/v1/fleet` | `fleet` | A telemetry sweep of a host set: reachability, load, memory, disk and GPUs. |
| `GET` | `/api/v1/free` | `free` | Free capacity per host: a lease fact, not a telemetry one. |
| `GET` | `/api/v1/gpus/idle` | `gpus_idle` | The cards the telemetry ring saw idle for a whole window. |
| `GET` | `/api/v1/history` | `history` | What was run against this fleet, newest first. |
| `GET` | `/api/v1/hosts/{host}` | `host_detail` | What the capability probe says about one host. |
| `GET` | `/api/v1/jobs` | `jobs` | Every job the host set is carrying, with its state, placement and age. |
| `GET` | `/api/v1/jobs/{id}` | `job_detail` | One job's record, wherever on the fleet it is. |
| `POST` | `/api/v1/jobs/{id}/cancel` | `cancel_job` | Stop a job, killing its whole process group. |
| `GET` | `/api/v1/jobs/{id}/logs` | `logs` | A slice of one job's log, by byte offset. |
| `GET` | `/api/v1/ledger` | `ledger` | Slot-hours by manifest, actor or host. |
| `GET` | `/api/v1/ping/{host}` | `ping` | One host's reachability, as the fleet sweep sees it. |
| `GET` | `/api/v1/plans` | `plans` | The plan tokens this fleet has minted and not yet consumed. |
| `POST` | `/api/v1/plans/{token}/revoke` | `revoke_plan` | Withdraw a plan token before it is used or expires. |
| `POST` | `/api/v1/resume` | `resume` | Re-adopt a half-drained manifest and place what fits. |
| `POST` | `/api/v1/run` | `run` | Fan-out exec over HTTP, behind the plan gate. |
| `GET` | `/api/v1/schema` | `schema` | The `spacedeck schema` document: every verb, argument and exit code. |
| `GET` | `/api/v1/sessions` | `sessions` | The terminal sessions on every host in the set. |
| `GET` | `/api/v1/sessions/{host}/{session}` | `peek` | One session's visible pane, without attaching to it. |
| `POST` | `/api/v1/submit` | `submit` | Queue a manifest's jobs onto the fleet. |
| `GET` | `/api/v1/sync` | `sync_profiles` | The sync profiles this server's own configuration declares. |
| `POST` | `/api/v1/sync` | `run_sync` | Execute a named sync profile, or plan it. |
| `POST` | `/api/v1/wake` | `wake` | Wake hosts that are off. |
| `GET` | `/health` | `health` | Liveness, and the only endpoint that does not need the token. |

<!-- End auto-generated http -->

## The WebSocket

`/api/v1/events` is a WebSocket rather than a request. It is listed above with
the rest because it is part of the same contract, and what it is for is the
same question the table answers.
