//! [`SchedulerStore`] contract for Runs at once: the claim-time concurrency check.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use chrono::{Duration, Utc};
use chronon_core::models::{Job, Run, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::Result;
use uuid::Uuid;

/// Port contract: a worker claims a queued run only while the run's job has fewer Claimed +
/// Running runs than its [`Job::concurrency`]. Every adapter must satisfy it.
///
/// Each check uses its own pool and jobs, so the store may hold other data.
pub async fn run_claim_concurrency_contract(store: Arc<dyn SchedulerStore>) -> Result<()> {
    claim_stops_at_limit_and_resumes_when_a_slot_frees(store.as_ref()).await?;
    full_job_does_not_block_other_jobs(store.as_ref()).await?;
    claim_by_id_respects_limit(store.as_ref()).await?;
    ad_hoc_runs_are_not_limited(store.as_ref()).await?;
    raised_limit_applies_to_the_next_claim(store.as_ref()).await?;
    two_workers_never_exceed_limit(store).await?;
    Ok(())
}

fn pool() -> String {
    format!("contract-slots-{}", Uuid::new_v4().simple())
}

async fn job_with_limit(store: &dyn SchedulerStore, limit: i32) -> Result<Job> {
    let mut job = Job::new(
        format!("contract-slots-{}", Uuid::new_v4().simple()),
        "slot-script",
    );
    job.schedule_kind = ScheduleKind::Manual;
    job.concurrency = limit;
    store.upsert_job(&job).await?;
    Ok(job)
}

/// Queue `n` due runs of `job` in `pool`, oldest first.
async fn queue_runs(
    store: &dyn SchedulerStore,
    job: &Job,
    pool: &str,
    n: i64,
) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    for i in 0..n {
        let mut run = Run::for_job(
            &job.job_id,
            &job.script_name,
            Utc::now() - Duration::seconds(60 - i),
        );
        run.pool_id = Some(pool.to_string());
        ids.push(run.run_id.clone());
        store.create_run(&run).await?;
    }
    Ok(ids)
}

async fn claim(store: &dyn SchedulerStore, pool: &str, worker: &str) -> Result<Option<Run>> {
    store.claim_next_queued(pool, worker, Utc::now(), 60).await
}

async fn finish(store: &dyn SchedulerStore, mut run: Run) -> Result<()> {
    run.complete();
    store.update_run(&run).await
}

async fn claim_stops_at_limit_and_resumes_when_a_slot_frees(
    store: &dyn SchedulerStore,
) -> Result<()> {
    let pool = pool();
    let job = job_with_limit(store, 2).await?;
    queue_runs(store, &job, &pool, 5).await?;

    let first = claim(store, &pool, "w1").await?.expect("first slot");
    let second = claim(store, &pool, "w2").await?.expect("second slot");
    assert!(
        claim(store, &pool, "w1").await?.is_none(),
        "a third run must wait while both slots are taken"
    );
    assert_eq!(store.count_active_runs_for_job(&job.job_id).await?, 2);

    finish(store, first).await?;
    let third = claim(store, &pool, "w1").await?.expect("a slot freed");
    assert_eq!(third.status, RunStatus::Claimed);
    assert!(claim(store, &pool, "w2").await?.is_none());

    // A running run still holds its slot.
    let mut running = second;
    running.start();
    store.update_run(&running).await?;
    assert!(claim(store, &pool, "w2").await?.is_none());
    Ok(())
}

async fn full_job_does_not_block_other_jobs(store: &dyn SchedulerStore) -> Result<()> {
    let pool = pool();
    let full = job_with_limit(store, 1).await?;
    let other = job_with_limit(store, 1).await?;
    // The full job's runs are older, so they come first in claim order.
    queue_runs(store, &full, &pool, 3).await?;
    claim(store, &pool, "w1")
        .await?
        .expect("full job's first run");

    let mut later = Run::for_job(&other.job_id, &other.script_name, Utc::now());
    later.pool_id = Some(pool.clone());
    store.create_run(&later).await?;

    let claimed = claim(store, &pool, "w2").await?.expect("other job's run");
    assert_eq!(claimed.run_id, later.run_id);
    Ok(())
}

async fn claim_by_id_respects_limit(store: &dyn SchedulerStore) -> Result<()> {
    let pool = pool();
    let job = job_with_limit(store, 1).await?;
    let ids = queue_runs(store, &job, &pool, 2).await?;
    let now = Utc::now();
    assert!(store
        .claim_run_by_id(&ids[0], &pool, "w1", now, 60)
        .await?
        .is_some());
    assert!(
        store
            .claim_run_by_id(&ids[1], &pool, "w2", now, 60)
            .await?
            .is_none(),
        "claim by id must wait for a slot too"
    );
    let batch = store
        .claim_runs_by_ids(&[ids[1].as_str()], &pool, "w2", now, 60)
        .await?;
    assert!(batch.is_empty());
    Ok(())
}

async fn ad_hoc_runs_are_not_limited(store: &dyn SchedulerStore) -> Result<()> {
    let pool = pool();
    for _ in 0..3 {
        let mut run = Run::new("ad-hoc-script", Utc::now() - Duration::seconds(1));
        run.pool_id = Some(pool.clone());
        store.create_run(&run).await?;
    }
    for worker in ["w1", "w2", "w3"] {
        let run = claim(store, &pool, worker).await?.expect("ad hoc run");
        assert!(run.job_id.is_none());
    }
    Ok(())
}

async fn raised_limit_applies_to_the_next_claim(store: &dyn SchedulerStore) -> Result<()> {
    let pool = pool();
    let mut job = job_with_limit(store, 1).await?;
    queue_runs(store, &job, &pool, 3).await?;
    claim(store, &pool, "w1").await?.expect("first slot");
    assert!(claim(store, &pool, "w2").await?.is_none());

    job.concurrency = 3;
    store.upsert_job(&job).await?;
    claim(store, &pool, "w2")
        .await?
        .expect("second slot after raising the limit");
    claim(store, &pool, "w3")
        .await?
        .expect("third slot after raising the limit");
    Ok(())
}

/// Two workers claim and finish in a loop. At no point may the job hold more than its limit.
async fn two_workers_never_exceed_limit(store: Arc<dyn SchedulerStore>) -> Result<()> {
    const LIMIT: i64 = 2;
    const RUNS: i64 = 5;
    let pool = pool();
    let job = job_with_limit(store.as_ref(), LIMIT as i32).await?;
    queue_runs(store.as_ref(), &job, &pool, RUNS).await?;

    let active = Arc::new(AtomicI64::new(0));
    let peak = Arc::new(AtomicI64::new(0));
    let done = Arc::new(AtomicI64::new(0));
    let mut workers = Vec::new();
    for worker in ["w1", "w2", "w3"] {
        let store = Arc::clone(&store);
        let pool = pool.clone();
        let job_id = job.job_id.clone();
        let (active, peak, done) = (Arc::clone(&active), Arc::clone(&peak), Arc::clone(&done));
        workers.push(tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
            while done.load(Ordering::SeqCst) < RUNS {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "workers stalled with {} of {RUNS} runs done",
                    done.load(Ordering::SeqCst)
                );
                let Some(run) = store
                    .claim_next_queued(&pool, worker, Utc::now(), 60)
                    .await?
                else {
                    tokio::task::yield_now().await;
                    continue;
                };
                let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now_active, Ordering::SeqCst);
                let stored = store.count_active_runs_for_job(&job_id).await?;
                assert!(stored <= LIMIT, "{stored} active runs with limit {LIMIT}");
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                finish(store.as_ref(), run).await?;
                done.fetch_add(1, Ordering::SeqCst);
            }
            Ok::<_, chronon_core::ChrononError>(())
        }));
    }
    for worker in workers {
        worker.await.expect("worker task")?;
    }
    assert_eq!(done.load(Ordering::SeqCst), RUNS);
    assert!(peak.load(Ordering::SeqCst) <= LIMIT);
    let finished = store.list_runs_for_job(&job.job_id, 100).await?;
    assert!(finished.iter().all(|r| r.status == RunStatus::Success));
    Ok(())
}
