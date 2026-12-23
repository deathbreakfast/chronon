# Chronon examples

Runnable proofs for embedded scheduling, coordinator–worker splits, and remote HTTP clients.
**Preferred job construction:** [`JobBuilder`](https://docs.rs/uf-chronon/latest/chronon/struct.JobBuilder.html)
from a typed `ScriptHandle` (see [`script_handle_job.rs`](script_handle_job.rs) and the other
schedule examples below). The canonical path matches the crate README; use secondary examples
when you need a specific backend, HTTP mount, or API surface.

Full multi-terminal runbooks: [`../README.md` — How to run examples](../README.md#how-to-run-examples).

## Canonical path

### 1. Embedded — [`sqlite_boot.rs`](sqlite_boot.rs)

One process, file-backed store — proves builder + SQLite adapter without external services.

```bash
cargo run -p uf-chronon --example sqlite_boot --features sqlite
```

Success: `Chronon booted with SQLite store (…)`.

### 2. Coordinator–worker — [`sqlite_coordinator_daemon.rs`](sqlite_coordinator_daemon.rs) · [`sqlite_worker_daemon.rs`](sqlite_worker_daemon.rs)

Shared `CHRONON_SQLITE_PATH`, coordinator first, unique `CHRONON_INSTANCE_ID` per worker — models production split on the cheapest local backend.

```bash
export CHRONON_SQLITE_PATH=/tmp/chronon-split.db
cargo run -p uf-chronon --example sqlite_coordinator_daemon --features sqlite
# CHRONON_INSTANCE_ID=worker-a cargo run -p uf-chronon --example sqlite_worker_daemon --features sqlite
```

Success: `sqlite_coordinator_daemon: running (…)` and `sqlite_worker_daemon: … pool=…`.

Production-shaped variant: `coordinator_daemon` + `worker_daemon` with `postgres,redis` — same pattern, different URLs (see crate README).

### 3. Remote HTTP client — [`remote_http_client.rs`](remote_http_client.rs)

App schedules through `RemoteCoordinatorClient` with no local tick loop — useful when only the coordinator host runs Chronon loops. Builds the job with `JobBuilder::manual()`.

```bash
cargo run -p uf-chronon --example remote_http_client --features mem,axum
```

Success: `RemoteCoordinatorClient upsert + run_now ok — run_id=…`.

## Other examples

| Example | When you'd open it | Command | Success signal |
|---------|-------------------|---------|----------------|
| [`script_handle_job.rs`](script_handle_job.rs) | Preferred `JobBuilder` + typed `ScriptHandle` | `cargo run -p uf-chronon --example script_handle_job --features mem` | `handle-built job; tick enqueued … run(s)` |
| [`script_macro.rs`](script_macro.rs) | `#[chronon::script]` + `JobBuilder` + tick enqueue | `cargo run -p uf-chronon --example script_macro --features mem` | `script registered; tick enqueued … run(s)` |
| [`run_now.rs`](run_now.rs) | Manual immediate run via `JobBuilder::manual` + `run_now` | `cargo run -p uf-chronon --example run_now --features mem` | `run_now enqueued run_id=…` |
| [`embedded_tick.rs`](embedded_tick.rs) | Tick loop enqueue with `JobBuilder::run_once_at` | `cargo run -p uf-chronon --example embedded_tick --features mem` | `tick enqueued … run(s)` |
| [`child_jobs.rs`](child_jobs.rs) | A parent spawns a set of children that bind `child.index` and `child.count`, three at a time | `cargo run -p uf-chronon --example child_jobs --features mem` | `reindex_part: part … of 12` lines, then `child set: 12 succeeded, 0 failed of 12` |
| [`sharded_backfill.rs`](sharded_backfill.rs) | A sharded job walks ids 1 to 2,300 in ranges of 500, checkpointing as it goes | `cargo run -p uf-chronon --example sharded_backfill --features mem` | `shard …: ids …` lines, then `5 of Some(5) shards done` |
| [`store_router_boot.rs`](store_router_boot.rs) | Global mem store router wiring | `cargo run -p uf-chronon --example store_router_boot --features mem` | `Chronon booted from global mem store` |
| [`telemetry_console.rs`](telemetry_console.rs) | Install `ConsoleSink` and see scheduler telemetry as `tracing` lines | `cargo run -p uf-chronon --example telemetry_console --features mem,telemetry-console` | `target="chronon_telemetry"` lines, then `tick enqueued … run(s)` |
| [`domain_context_factory.rs`](domain_context_factory.rs) | Custom `ContextFactory` injecting tenant/user/region provenance, fail-closed on missing fields | `cargo run -p uf-chronon --example domain_context_factory --features mem` | `allow ok, missing-tenant denied (fail closed)` |
| [`custom_store_stub.rs`](custom_store_stub.rs) | Decorator `SchedulerStore` wrapping `mem` to validate/audit a couple of calls | `cargo run -p uf-chronon --example custom_store_stub --features mem` | `blank job_name rejected; tick enqueued … run(s)` |
| [`postgres_boot.rs`](postgres_boot.rs) | Postgres store in one process | `cargo run -p uf-chronon --example postgres_boot --features postgres` | `Chronon booted with PostgreSQL store (…)` |
| [`postgres_redis_boot.rs`](postgres_redis_boot.rs) | Postgres + Redis composite in one process | `cargo run -p uf-chronon --example postgres_redis_boot --features postgres,redis` | `Chronon booted with Postgres + Redis composite (…)` |
| [`axum_host.rs`](axum_host.rs) | Mount unauthenticated `/api/chronon` on Axum | `cargo run -p uf-chronon --example axum_host --features mem,axum` | `Chronon API mounted at … — listed 1 script` |
| [`axum_auth_wrap.rs`](axum_auth_wrap.rs) | Bearer token gate before Chronon routes | `cargo run -p uf-chronon --example axum_auth_wrap --features mem,axum` | `… missing token → 401, x-chronon-admin-token → listed 1 script` |
| [`postgres_coordinator_daemon.rs`](postgres_coordinator_daemon.rs) | Postgres-only coordinator split | `cargo run -p uf-chronon --example postgres_coordinator_daemon --features postgres` | `postgres_coordinator_daemon: running (…)` |
| [`postgres_worker_daemon.rs`](postgres_worker_daemon.rs) | Postgres-only worker split | `cargo run -p uf-chronon --example postgres_worker_daemon --features postgres` | `postgres_worker_daemon: … pool=…` |
| [`authenticated_remote_postgres_redis.rs`](authenticated_remote_postgres_redis.rs) | Postgres+Redis store + Axum admin auth + `RemoteCoordinatorClient`, combined | `cargo run -p uf-chronon --example authenticated_remote_postgres_redis --features postgres,redis,axum` | `missing token denied, x-chronon-admin-token allowed` |

Topology reference: [Embedded](https://docs.rs/uf-chronon/latest/chronon/index.html#embedded-one-process) · [Coordinator–worker](https://docs.rs/uf-chronon/latest/chronon/index.html#coordinator-worker-split) · [Remote HTTP client](https://docs.rs/uf-chronon/latest/chronon/index.html#remote-http-client).
