[![CI](https://github.com/unified-field-dev/chronon/actions/workflows/ci.yml/badge.svg)](https://github.com/unified-field-dev/chronon/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/uf-chronon.svg)](https://crates.io/crates/uf-chronon)
[![Downloads](https://img.shields.io/crates/d/uf-chronon.svg)](https://crates.io/crates/uf-chronon)
[![Documentation](https://docs.rs/uf-chronon/badge.svg)](https://docs.rs/uf-chronon)
[![MSRV](https://img.shields.io/badge/MSRV-1.88-dea584.svg)](https://github.com/unified-field-dev/chronon/blob/main/Cargo.toml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[GitHub](https://github.com/unified-field-dev/chronon) · [crates.io](https://crates.io/crates/uf-chronon) · [docs.rs](https://docs.rs/uf-chronon) · [Benchmarks](chronon-bench/PERFORMANCE_STUDY.md)

# Chronon

The crates.io package is **`uf-chronon`** (`chronon` is taken). Imports stay `use chronon::…`:

```toml
[dependencies]
chronon = { package = "uf-chronon", version = "0.1", features = ["mem"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
serde_json = "1"
```

```rust
use std::sync::Arc;

use chronon::prelude::*;
use chronon::InMemorySchedulerStore;

#[chronon::script(name = "nightly_cleanup")]
async fn nightly_cleanup(
    ctx: Box<dyn ScriptContext>,
    retention_days: u32,
) -> chronon::Result<()> {
    println!("{}: retaining {retention_days} days", ctx.label());
    Ok(())
}

#[tokio::main]
async fn main() -> chronon::Result<()> {
    let chronon = Chronon::builder()
        .scheduler_store(Arc::new(InMemorySchedulerStore::new()))
        .context_factory(Arc::new(JsonScriptContextFactory))
        .embedded()
        .auto_registry()
        .build()?;

    // Recurring: run every day at 02:00 UTC (JobBuilder is the preferred schedule API).
    let nightly = JobBuilder::new(&nightly_cleanup())
        .name("nightly-schedule")
        .cron("0 2 * * *")?
        .timezone("UTC")
        .params(NightlyCleanupParams { retention_days: 7 })
        .build()?;
    chronon.coordinator_service().upsert_job(nightly).await?;

    // Manual: enqueue an immediate run of the same script.
    let manual = JobBuilder::new(&nightly_cleanup())
        .name("cleanup-now")
        .manual()
        .params(NightlyCleanupParams { retention_days: 30 })
        .build()?;
    let manual_id = manual.job_id.clone();
    chronon.coordinator_service().upsert_job(manual).await?;
    chronon.coordinator_service().run_now(&manual_id).await?;

    chronon.run().await
}
```

## About Chronon

Chronon is a Rust cron and run-once scheduler for services that need typed script handlers, durable job/run history, and an optional coordinator–worker split. Its thin [`SchedulerStore`](chronon-core/src/store.rs) port supports in-memory, SQLite, PostgreSQL, and PostgreSQL+Redis storage without locking an application into one database or a full workflow engine.

## Performance

Representative AWS in-VPC results (`aws-c6i.large` cells with an `aws-t3.medium` baseline):

| Surface | Result | Config |
|---------|--------|--------|
| Worker claim (hybrid) | **~1,000 claims/s** | postgres-redis, W=32, Q=10k (vs postgres ~296/s) |
| Multi-cell fleet | **7,742 claims/s** @ 16 cells (~470/s/cell, near-linear) | postgres-redis, W=1/host, Q=100k (D5 T5) |
| Cron evaluation | **~396k evals/s** (vs croner ~187k) | `CronExpr`, no store |
| Leader failover | *needs re-measurement* — see note below | postgres-redis (BM-CH4) |
| Empty-tick latency | **p50 ~252 ms** (tick-interval bound) | mem, 250 ms tick |

The sync-Postgres claim path scales **horizontally by cell** (~470/s each), not by workers or batching — ~21 cells project to 10k claims/s. Redis Cluster, larger instances, PgBouncer, and claim batching did not lift the per-cell ceiling (D5 T1–T4, T6).

BM-CH4 now boots two real `CoordinatorOnly` [`Chronon`](chronon-runtime/src/runtime.rs) instances and
measures wall-clock time from killing the leader to the survivor resuming ticking, instead of timing the
store-level lease CAS in isolation after externally waiting out the TTL. The prior **p95 331 ms** figure
was measured under that older, narrower methodology and understates real failover time, which is bound
below by `CHRONON_LEADER_TTL_S` (the dead leader's lease must actually lapse before a standby may take
over) rather than by the tick interval — a mem-storage run under the corrected methodology showed p95 in
the 1–2 s range against a 1 s TTL. Re-measure on `postgres-redis` before republishing this row.

Full methodology, caveats, and sizing guidance: [`PERFORMANCE_STUDY.md`](chronon-bench/PERFORMANCE_STUDY.md). Experiment registry: [`EXPERIMENTS.md`](chronon-bench/EXPERIMENTS.md).

## Why Chronon

| Pain | Chronon answer |
|------|----------------|
| Reinventing cron + job/run persistence per project | Thin async port — jobs, runs, revisions, leases |
| Tight coupling to one database | Feature-gated backends behind one trait |
| Monolith-only scheduled tasks | Embedded, coordinator, worker, and remote-client assembly via builder |
| Untyped script parameters | `#[chronon::script]` generates typed params + registry metadata |
| Identity at schedule time vs run time | Host `ContextFactory` reconstructs execution context from stored JSON |
| Fan-out work: one job that needs 50 pieces of work, a few at a time | [Child jobs](#child-jobs): a parent spawns a set of child runs, each told its place in the set |
| Backfills over millions of rows that must survive a crash | [Shards](#shards): walk a cursor in ranges, checkpoint as you go, pause and resume |
| Too many copies of one job running at once | [Runs at once](#runs-at-once): a job-wide limit, enforced when a worker claims a run |

A **job** references a stable **script** name and schedule config. Each **run** is one execution attempt with status, timings, and captured output. **Revisions** version job config changes.

## Architecture

```mermaid
flowchart TD
  HostApp["Your application / worker binary"] --> Builder["ChrononBuilder"]
  Builder --> Port["SchedulerStore port"]
  Port --> MemBackend["mem"]
  Port --> SqliteBackend["sqlite"]
  Port --> PostgresBackend["postgres"]
  Port --> RedisBackend["postgres + redis composite"]
  Port --> CustomBackend["custom adapter"]
  Builder --> Exec["Executor + ScriptRegistry"]
  Builder --> Sched["Scheduler tick loop"]
  HostApp -->|"ContextFactory"| Exec
  HostApp -->|"TelemetrySink"| Sched
```

Your application owns identity policy, routing, and business logic. Chronon owns scheduling semantics: due queries, claiming, cron evaluation, and script dispatch.

## Getting started

`#[chronon::script]` registers a callable; a [`Job`](chronon-core/src/models/job.rs) carries the schedule (`Cron` / `RunOnce` / `Manual`) and is persisted via `upsert_job`. Cron expressions use standard five-field syntax with an optional timezone; six-field expressions may include seconds. Runnable samples: `script_macro`, `script_handle_job`, `run_now`, and `embedded_tick`:

```bash
cargo run -p uf-chronon --example script_macro --features mem
```

Enable features explicitly — the public crate ships with **no default features** (`default = []`). See [Cargo features](#cargo-features) below.

### Examples (canonical path)

Full multi-worker runbooks: [`chronon/README.md` — How to run examples](chronon/README.md#how-to-run-examples) · navigational index: [`chronon/examples/README.md`](chronon/examples/README.md).

```bash
# 1. Embedded (SQLite file)
cargo run -p uf-chronon --example sqlite_boot --features sqlite

# 2. Coordinator–worker local (1 coordinator + 2 workers — separate terminals)
export CHRONON_SQLITE_PATH=/tmp/chronon-split.db
cargo run -p uf-chronon --example sqlite_coordinator_daemon --features sqlite
# CHRONON_INSTANCE_ID=worker-a cargo run -p uf-chronon --example sqlite_worker_daemon --features sqlite
# CHRONON_INSTANCE_ID=worker-b cargo run -p uf-chronon --example sqlite_worker_daemon --features sqlite

# 3. Remote HTTP client (no local loops)
cargo run -p uf-chronon --example remote_http_client --features mem,axum

# 4. Child jobs: a parent spawns 12 children, three at a time (in-memory)
cargo run -p uf-chronon --example child_jobs --features mem

# 5. Sharded backfill: a cursor walked in ranges of 500 with checkpoints (in-memory)
cargo run -p uf-chronon --example sharded_backfill --features mem
```

Production split uses Postgres + Redis (`coordinator_daemon` / `worker_daemon`) — see the chronon README runbook.

API details: [`chronon/README.md`](chronon/README.md) and `cargo doc -p uf-chronon --all-features --open`
([Embedded](https://docs.rs/uf-chronon/latest/chronon/index.html#embedded-one-process) /
[Coordinator–worker](https://docs.rs/uf-chronon/latest/chronon/index.html#coordinator-worker-split) /
[Remote HTTP client](https://docs.rs/uf-chronon/latest/chronon/index.html#remote-http-client)).

## Child jobs

A parent job can split its work into a set of child runs. Say a reindex has to touch 50 slices of a table, but only five should hit the database at once. The parent publishes what every child needs, then spawns the set. The child job says how many may run together and what a failed child means for the parent.

Declare the child job with `.child_of(parent_job_id)`. It has no schedule of its own: only a run of the parent can start it.

```rust
use chronon::prelude::*;

#[chronon::script(name = "reindex")]
async fn reindex(ctx: Box<dyn ScriptContext>) -> chronon::Result<()> {
    // Children read this as {parent.output.snapshot_at}.
    ctx.set_output("snapshot_at", "2026-11-24T00:00:00Z").await?;
    ctx.children("reindex-part").spawn(ChildSpec::count(50)).await?;
    Ok(())
}

#[chronon::script(name = "reindex_part")]
async fn reindex_part(
    ctx: Box<dyn ScriptContext>,
    #[bind("child.index")] part: u32,
    #[bind("child.count")] parts: u32,
) -> chronon::Result<()> {
    // SELECT ... WHERE id % parts = part
    let _ = (ctx, part, parts);
    Ok(())
}

async fn schedule(coordinator: &CoordinatorService) -> chronon::Result<()> {
    let parent = JobBuilder::new(&reindex()).name("reindex").manual().build()?;
    let parent_id = parent.job_id.clone();
    coordinator.upsert_job(parent).await?;

    let child = JobBuilder::new(&reindex_part())
        .name("reindex-part")
        .child_of(&parent_id)
        .concurrency(5) // five children at a time
        .children(ChildPolicy::default())
        .build()?;
    coordinator.upsert_job(child).await?;
    Ok(())
}
```

`ChildSpec::count(50)` makes 50 children told apart by `child.index`. To make one child per item instead, use `ChildSpec::keyed("f1").item(json!({"family_id": "f1"}))`; each child then sees `child.key` and `child.item.family_id`. One spawn takes up to 10,000 children, all written in one transaction, and a refused spawn writes nothing.

`ChildPolicy` decides what the set means for the parent:

| Field | Default | What it does |
|-------|---------|--------------|
| `parent_waits` | `ForAll` | The parent stays `Running` until every set it spawned has settled. `Never` ends it when its script returns. |
| `on_child_failure` | `Continue` | A child that fails after its last retry doesn't stop the rest. `StopSiblings` cancels queued children and fails the parent at once. `FailParent` lets the set finish, then fails the parent. |
| `on_parent_retry` | `SkipFinished` | When the parent is retried and spawns again, children that already succeeded are skipped. `RerunAll` spawns everything again. |
| `then` | none | A child or manual job to start once when the set settles. |
| `actor` | `Inherit` | Who each child runs as: the parent's actor, a field of each child's item, or a named service user. A System actor is never handed to a child unless the parent is System. |

Runnable: `cargo run -p uf-chronon --example child_jobs --features mem` prints each child's part.

## Run values

Every run carries a set of facts about itself, called run values. A script reads them from `ctx.run()`, binds them to parameters with `#[bind("name")]`, or has a job template them into its params. They're stored with the run, so a retry sees the same values as the first attempt.

| Name | Type | Set when |
|------|------|----------|
| `run.id` | string | Every run |
| `run.attempt` | integer | Every run; starts at 1, +1 per retry |
| `run.scheduled_for` | timestamp | Every run |
| `run.started_at` | timestamp | Once execution starts; code only, not available to templates |
| `run.trigger` | string | Every run: `cron`, `run_once`, `manual`, `child`, `shard` or `retry` |
| `job.id` | string | Every run |
| `job.name` | string | Every run |
| `job.revision` | integer | Every run; the revision when the run was created |
| `job.concurrency` | integer | Every run; the Runs at once limit when the run was created |
| `script.name` | string | Every run |
| `root.run_id` | string | Every run; the run itself when it has no parent |
| `root.job_name` | string | Every run |
| `depth` | integer | Every run; 0 for a top-level run |
| `parent.run_id` | string | Child and shard runs |
| `parent.job_id` | string | Child and shard runs |
| `parent.job_name` | string | Child and shard runs |
| `parent.attempt` | integer | Child and shard runs |
| `parent.scheduled_for` | timestamp | Child and shard runs |
| `parent.params.<name>` | any | Child and shard runs; a param of the parent run |
| `parent.output.<key>` | any | Child and shard runs; a value the parent published with `set_output` |
| `child.index` | integer | Child runs; zero-based |
| `child.number` | integer | Child runs; one-based |
| `child.count` | integer | Child runs; size of the set |
| `child.key` | string | Child runs of a keyed spawn |
| `child.item` | any | Child runs of a keyed spawn with an item |
| `child.item.<field>` | any | Child runs; a field of the item |
| `child.set_id` | string | Child runs |
| `shard.index` | integer | Shard runs; zero-based |
| `shard.number` | integer | Shard runs; one-based |
| `shard.count` | integer | Shard runs, when the end of the walk is known |
| `shard.cursor_field` | string | Shard runs; the field being walked |
| `shard.start` | cursor value | Shard runs; first value in the range, inclusive |
| `shard.end` | cursor value | Shard runs; end of the range, exclusive |
| `shard.size` | integer | Shard runs; rows the range covers |
| `shard.resume_from` | cursor value | Shard runs; the last checkpoint, or `shard.start` on a first attempt |

Asking for a name the run has no value for fails the run with `ChrononError::Template`. The full list lives in `chronon_core::RUN_VALUE_NAMES`.

A job's params can use these names as placeholders. Chronon fills them in when it creates the run:

| Rule | Template | Becomes |
|------|----------|---------|
| A string that is only a placeholder keeps the value's type | `"{child.index}"` | `6` (a number, not `"6"`) |
| A placeholder inside longer text is written as text | `"{job.name}-{run.attempt}"` | `"nightly-2"` |
| `{{` and `}}` are literal braces | `"{{x}}"` | `"{x}"` |
| `parent.params.`, `parent.output.` and `child.item.` take any key path | `"{child.item.user.id}"` | the field's value |

```rust
use chronon::prelude::*;
use serde_json::json;

fn export_job(handle: &ScriptHandle<serde_json::Value>) -> chronon::Result<Job> {
    JobBuilder::new(handle)
        .name("export")
        .manual()
        .params_template(json!({"tag": "{job.name}-{run.attempt}"}))
        .build()
}
```

There is no default syntax: a placeholder with no value is an error, and the error names the param and the run value, never the value itself.

There is also no slot or worker number. Those change between retries and between workers, so a script that depended on one couldn't be retried safely. Use `child.index` or `shard.index` to tell pieces of work apart: they belong to the work, not to where it ran.

## Shards

A sharded job walks a field in ranges. Use it for a backfill over a table too big to hash in one run: Chronon cuts the field's span into ranges, runs each range as its own shard, and remembers where each one got to.

The host tells Chronon about the field by registering a `CursorSource` with `ChrononBuilder::cursor_source`. It reports the lowest and highest value (both integers), and says whether the field is indexed. A sharded job over a field with no source, or an unindexed one, is refused when it's saved.

```rust
use chronon::prelude::*;

#[chronon::script(name = "hash_photos")]
async fn hash_photos(
    ctx: Box<dyn ScriptContext>,
    #[bind("shard.start")] start: i64,
    #[bind("shard.end")] end: i64,
    #[bind("shard.resume_from")] resume_from: i64,
) -> chronon::Result<()> {
    let mut next = resume_from;
    while next < end {
        let batch_end = (next + 100).min(end);
        // ... hash the photos with ids in [next, batch_end) ...
        next = batch_end;
        ctx.checkpoint(next).await?;
    }
    let _ = start;
    Ok(())
}

fn backfill_job() -> chronon::Result<Job> {
    JobBuilder::new(&hash_photos())
        .name("backfill-photo-hashes")
        .manual()
        .concurrency(4) // four shards at a time
        .sharded(Sharding {
            cursor: Cursor { field: "Photo.id".into(), order: CursorOrder::Ascending },
            rows_per_shard: 5_000,
            checkpoint_every: 500,
            on_shard_failure: OnShardFailure::PauseAfterRetries,
        })
        .build()
}
```

A run of this job doesn't execute the script itself. It becomes the parent of a shard set, and Chronon hands out ranges of `rows_per_shard` ids, keeping at most `concurrency` shards queued or running. Each shard binds its range and starts at `shard.resume_from`.

`ctx.checkpoint(value)` saves the shard's position. If the shard is retried or the set is resumed, the next run starts with `shard.resume_from` at the last saved value, so a crash at row 4,900 of 5,000 doesn't redo the first 4,900. Calling `checkpoint` outside a shard is an error.

`on_shard_failure` says what happens once a shard has used up its retries:

| Value | What happens |
|-------|--------------|
| `PauseAfterRetries` (default) | Chronon stops handing out ranges; shards already running finish. Resume the set to retry the failed shards from their checkpoints. |
| `Continue` | The failure is recorded and the walk goes on. The parent ends `Failed`. |
| `Stop` | The parent fails and queued shards are canceled. |

Pause and resume go through the coordinator service:

```rust,ignore
let summary = coordinator.get_shard_set(&parent_run_id).await?.expect("a shard set");
coordinator.pause_set(&summary.set.set_id).await?;   // no new ranges; running shards finish
coordinator.resume_set(&summary.set.set_id).await?;  // failed shards rerun from their checkpoints
```

Runnable: `cargo run -p uf-chronon --example sharded_backfill --features mem` prints each shard's range.

## Runs at once

A job's **Runs at once** limit is how many of its runs can be claimed or running together. It's the builder's `.concurrency(n)` and part of the job definition, stored with the job's other settings. Change it by upserting the job again.

Chronon enforces it when a worker claims a run, for every kind of run: cron ticks, manual runs, children, shards and retries. Ad hoc runs that belong to no job aren't limited. The check and the claim happen in one step in the store, so two workers claiming at the same moment can't both take the last slot. A run of a full job waits in the queue until another run of that job finishes.

What happens to a run that arrives while every slot is busy depends on `.on_busy(..)`:

| `OnBusy` | When all slots are busy |
|----------|-------------------------|
| `Skip` (default) | The new run is dropped. A Run now on a full job returns `ChrononError::Busy`. |
| `QueueOne` | One run waits; any more are dropped. |
| `Queue` | Every run waits its turn. |

Child jobs and sharded jobs always use `Queue`, whatever you set, so a spawned child or a handed-out range is never dropped.

```rust
use chronon::core::OnBusy;
use chronon::prelude::*;

fn sync_job(handle: &ScriptHandle<()>) -> chronon::Result<Job> {
    JobBuilder::new(handle)
        .name("sync")
        .manual()
        .concurrency(2)
        .on_busy(OnBusy::Queue)
        .build()
}
```

## Loops

Some work is a loop: poll a queue, tail a stream, keep a connection warm. Chronon has no separate feature for it. Write the loop in the script and let Runs at once keep one copy alive:

```rust
use std::time::Duration;

use chronon::core::OnBusy;
use chronon::prelude::*;

#[chronon::script(name = "poll_inbox")]
async fn poll_inbox(ctx: Box<dyn ScriptContext>) -> chronon::Result<()> {
    let _ = ctx;
    loop {
        // ... fetch and handle what arrived ...
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn inbox_job() -> chronon::Result<Job> {
    JobBuilder::new(&poll_inbox())
        .name("poll-inbox")
        .cron("* * * * * *")? // a tick every second
        .concurrency(1) // at most one loop at a time
        .on_busy(OnBusy::Skip) // ticks while it runs are dropped
        .build()
}
```

The first tick starts the loop. Every later tick finds the one slot busy and is skipped, so only one loop runs. If the script returns or fails, the next tick starts a new one. If its worker dies, the run's lease expires, reclaim puts the run back in the queue (it checks every 15 seconds), and another worker starts the script from the top. Write the loop so that starting over is safe.

## Cargo features

| Feature | Backend / module | Status |
|---------|------------------|--------|
| `mem` | In-memory store | Ready — tests and local dev |
| `sqlite` | `SqliteSchedulerStore` | Ready — embedded file-backed, PR CI |
| `postgres` | `PostgresSchedulerStore` | Ready — shared durable production |
| `redis` | `PostgresRedisSchedulerStore` | Ready — Postgres + Redis claim overlay (**requires `postgres`**) |
| `axum` | HTTP API router | Ready — mount on host Axum server (**host must authenticate**; see [`SECURITY.md`](SECURITY.md)) |
| `telemetry-console` | Console telemetry sink | Optional marker |
| *(none)* | Port + DTOs + builder only | `default-features = false` |

Shipped adapters implement [`SchedulerStore`](chronon-core/src/store.rs) and plug into [`ChrononBuilder`](chronon-runtime/src/builder.rs). Connect snippets and env vars live in the per-crate READMEs under `chronon-backend-*`; runnable boots: `sqlite_boot`, `postgres_boot`, `postgres_redis_boot`.

## Deployment shapes

Selected via **`ChrononBuilder`** methods (embedded, coordinator, worker, remote-client):

| Shape | Builder | Use when |
|-------|---------|----------|
| **Embedded** | `.embedded()` | Scheduler tick + worker in one process |
| **Coordinator** | `.coordinator_only()` | Enqueue / tick only (split binary) |
| **Worker** | `.worker(pool_id)` | Claim + execute only |
| **Remote client** | `.remote_coordinator(url)` | HTTP proxy to a remote coordinator API |

## When to use it

**Good fit**

- Cron, run-once, and manual job triggers for Rust functions
- Coordinator–worker split with leases and partitions
- Systems that need a pluggable storage port for scheduled Rust handlers

**Not a fit**

- Canonical system-of-record for all app data (use your ORM above the port)
- Cross-language script execution (Chronon runs Rust handlers)
- Built-in ops UI (build admin UI above the HTTP API)
- Full BPM / multi-step workflow suites

## Workspace

| Crate | Role |
|-------|------|
| `chronon` | Public crate (re-exports) |
| `chronon-core` | Port, DTOs, router, identity ports |
| `chronon-telemetry` | `TelemetrySink`, console instrumentation |
| `chronon-backend-mem` | In-memory `SchedulerStore` |
| `chronon-backend-sql-common` | Shared SQL implementation |
| `chronon-backend-sqlite` | SQLite adapter |
| `chronon-backend-postgres` | PostgreSQL adapter |
| `chronon-backend-redis` | Postgres + Redis claim composite |
| `chronon-runtime` | `Chronon`, `ChrononBuilder`, runtime loops |
| `chronon-scheduler` | Tick loop, due query, partitions |
| `chronon-executor` | Script registry and invoke |
| `chronon-axum` | HTTP API |
| `chronon-macros` | `#[chronon::script]` |
| `chronon-testkit` / `chronon-e2e` / `chronon-bench` | Verification matrix and BM-CH* / BM-CH7-D hyperscale campaigns |

## Benchmarks

Runs write JSON to `profiling/chronon-bench/reports/` as local scratch (gitignored). Decision-grade AWS results aren't committed to this repo. Run locally or on AWS:

```bash
# List experiments and run a smoke cell
cargo run -p chronon-bench -- experiments
./chronon-bench/scripts/run-ch7-multibench-smoke.sh

# AWS hyperscale campaign (D5 ladder T0–T7) runs on AWS EC2 (operator campaign).
```

Registry and sweep phases: [`chronon-bench/EXPERIMENTS.md`](chronon-bench/EXPERIMENTS.md). Interpretation and sizing: [`chronon-bench/PERFORMANCE_STUDY.md`](chronon-bench/PERFORMANCE_STUDY.md).

## Verify

```bash
cargo test --workspace
cargo check -p uf-chronon --no-default-features
cargo check -p uf-chronon --features mem,telemetry-console
cargo check -p uf-chronon --features sqlite,postgres,redis,axum
cargo clippy --workspace --all-targets -- -D warnings
```

## Documentation

Architecture and quick start live in this README. API contracts, configuration, and examples live in rustdoc — start with `cargo doc -p uf-chronon --all-features --open`.

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md), [`SECURITY.md`](SECURITY.md), and [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md).
