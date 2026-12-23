//! A parent run spawns a set of child runs, each of which binds its place in the set.
//!
//! The `reindex` parent publishes a snapshot time with `set_output`, then spawns 12 children of
//! `reindex_part`, three at a time. Each child binds `child.index` and `child.count` and says
//! which slice of the table it owns (`WHERE id % parts = part`), as of the parent's snapshot.
//! The parent stays open until every child has finished.
//!
//! Run: `cargo run -p uf-chronon --example child_jobs --features mem`

use std::sync::Arc;
use std::time::Duration;

use chronon::prelude::*;
use chronon::InMemorySchedulerStore;

/// Parent: fixes the snapshot every child reads, then spawns 12 children.
#[chronon::script(name = "reindex")]
async fn reindex(ctx: Box<dyn ScriptContext>) -> chronon::Result<()> {
    ctx.set_output("snapshot_at", "2026-11-24T00:00:00Z")
        .await?;
    let set = ctx
        .children("reindex-part")
        .spawn(ChildSpec::count(12))
        .await?;
    println!("reindex: spawned {} children", set.count());
    Ok(())
}

/// Child: `part`, `parts` and `snapshot` come from the run's values, not from the job's params.
#[chronon::script(name = "reindex_part")]
async fn reindex_part(
    ctx: Box<dyn ScriptContext>,
    #[bind("child.index")] part: u32,
    #[bind("child.count")] parts: u32,
    #[bind("parent.output.snapshot_at")] snapshot: String,
) -> chronon::Result<()> {
    let _ = ctx;
    println!("reindex_part: part {part} of {parts}, WHERE id % {parts} = {part}, as of {snapshot}");
    Ok(())
}

#[tokio::main]
async fn main() -> chronon::Result<()> {
    let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
    let mut chronon = ChrononBuilder::new()
        .scheduler_store(Arc::clone(&store))
        .context_factory(Arc::new(JsonScriptContextFactory))
        .embedded()
        .auto_registry()
        .build()?;
    let coordinator = CoordinatorService::new(Arc::clone(&store));

    let parent = JobBuilder::new(&reindex())
        .name("reindex")
        .manual()
        .build()?;
    let parent_id = parent.job_id.clone();
    coordinator.upsert_job(parent).await?;

    // Runs at once 3: only three children run at a time; the rest wait their turn.
    let child = JobBuilder::new(&reindex_part())
        .name("reindex-part")
        .child_of(&parent_id)
        .concurrency(3)
        .children(ChildPolicy::default())
        .build()?;
    coordinator.upsert_job(child).await?;

    chronon.scheduler.init_partitions().await;
    let shutdown = chronon.shutdown_handle();
    let host = tokio::spawn(async move { chronon.run().await });

    let run_id = coordinator.run_now(&parent_id).await?;
    let started = tokio::time::Instant::now();
    loop {
        let run = store.get_run(&run_id).await?.expect("parent run exists");
        if run.status.is_terminal() {
            println!("reindex: parent run finished {:?}", run.status);
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for set in coordinator.list_child_sets(&run_id).await? {
        println!(
            "child set: {} succeeded, {} failed of {}",
            set.succeeded, set.failed, set.count
        );
    }

    shutdown.notify_waiters();
    let _ = host.await;
    Ok(())
}
