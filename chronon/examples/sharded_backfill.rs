//! A sharded job walks a cursor in ranges, with a checkpoint after every batch.
//!
//! The host registers a `CursorSource` that reports the lowest and highest `Photo.id`. A run of
//! the job becomes the parent of a shard set: Chronon cuts ids `1..=2300` into ranges of 500 and
//! runs them two at a time. Each shard binds its range, starts from `shard.resume_from` and
//! saves its position with `ctx.checkpoint`, so a retry or a resumed set picks up where it
//! stopped instead of starting the range over.
//!
//! Run: `cargo run -p uf-chronon --example sharded_backfill --features mem`

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronon::core::CursorSources;
use chronon::prelude::*;
use chronon::InMemorySchedulerStore;
use serde_json::{json, Value};

/// Photo ids 1 to 2,300. A real source asks the product's own storage.
struct PhotoIds;

#[async_trait]
impl CursorSource for PhotoIds {
    async fn bounds(&self, _field: &str) -> chronon::Result<Option<(Value, Value)>> {
        Ok(Some((json!(1), json!(2_300))))
    }

    fn is_indexed(&self, field: &str) -> bool {
        field == "Photo.id"
    }
}

/// One shard: handles `[start, end)`, 100 ids at a time, resuming from the last checkpoint.
#[chronon::script(name = "hash_photos")]
async fn hash_photos(
    ctx: Box<dyn ScriptContext>,
    #[bind("shard.index")] index: u32,
    #[bind("shard.start")] start: i64,
    #[bind("shard.end")] end: i64,
    #[bind("shard.resume_from")] resume_from: i64,
) -> chronon::Result<()> {
    println!("shard {index}: ids {start}..{end}, resuming from {resume_from}");
    let mut next = resume_from;
    while next < end {
        let batch_end = (next + 100).min(end);
        // ... hash the photos with ids in [next, batch_end) ...
        next = batch_end;
        ctx.checkpoint(next).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> chronon::Result<()> {
    let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
    let photos: Arc<dyn CursorSource> = Arc::new(PhotoIds);
    let mut chronon = ChrononBuilder::new()
        .scheduler_store(Arc::clone(&store))
        .context_factory(Arc::new(JsonScriptContextFactory))
        .cursor_source("Photo.id", Arc::clone(&photos))
        .embedded()
        .auto_registry()
        .build()?;
    let mut sources = CursorSources::new();
    sources.insert("Photo.id", Arc::clone(&photos));
    let coordinator =
        CoordinatorService::new(Arc::clone(&store)).with_cursor_sources(Arc::new(sources));

    let job = JobBuilder::new(&hash_photos())
        .name("backfill-photo-hashes")
        .manual()
        .concurrency(2)
        .sharded(Sharding {
            cursor: Cursor {
                field: "Photo.id".into(),
                order: CursorOrder::Ascending,
            },
            rows_per_shard: 500,
            checkpoint_every: 100,
            on_shard_failure: OnShardFailure::PauseAfterRetries,
        })
        .build()?;
    let job_id = job.job_id.clone();
    coordinator.upsert_job(job).await?;

    chronon.scheduler.init_partitions().await;
    let shutdown = chronon.shutdown_handle();
    let host = tokio::spawn(async move { chronon.run().await });

    let run_id = coordinator.run_now(&job_id).await?;
    let started = tokio::time::Instant::now();
    loop {
        let run = store.get_run(&run_id).await?.expect("parent run exists");
        if run.status.is_terminal() {
            println!("backfill: parent run finished {:?}", run.status);
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if let Some(summary) = coordinator.get_shard_set(&run_id).await? {
        println!(
            "backfill: {} of {:?} shards done",
            summary.done, summary.total
        );
    }

    shutdown.notify_waiters();
    let _ = host.await;
    Ok(())
}
