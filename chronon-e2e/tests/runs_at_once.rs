//! E2E: Runs at once is enforced when workers claim, for runs queued by Run now.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use chronon_core::models::{OnBusy, RunStatus};
use chronon_core::ChrononError;
use chronon_testkit::{
    smoke_actor_json, upsert_manual_job, BootstrapSession, MatrixSpec, SLEEP_SCRIPT,
};
use tokio::time::{sleep, Instant};

const LIMIT: i64 = 2;
const RUNS: usize = 5;

#[tokio::test]
async fn queued_runs_never_exceed_the_job_limit() {
    let mut session = BootstrapSession::new(MatrixSpec::ci_mem_embedded());
    session.install().await.expect("bootstrap");
    session.spawn_embedded().await.expect("spawn");
    let store = session.store_dyn().expect("store");

    let mut job = upsert_manual_job(store.as_ref(), "e2e-runs-at-once", SLEEP_SCRIPT)
        .await
        .expect("upsert");
    job.actor_json = smoke_actor_json();
    job.params_json = serde_json::json!({ "sleep_ms": 300 });
    job.concurrency = LIMIT as i32;
    job.on_busy = OnBusy::Queue;
    store.upsert_job(&job).await.expect("upsert limit");

    let coordinator = &session.ensure_chronon().expect("chronon").coordinator;
    for _ in 0..RUNS {
        coordinator
            .run_now(&job.job_id)
            .await
            .expect("run now queues");
    }

    // The embedded worker has more slots than the job's limit, so only the claim check keeps
    // it at two.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut peak = 0;
    loop {
        let active = store.count_active_runs_for_job(&job.job_id).await.unwrap();
        assert!(active <= LIMIT, "{active} runs going with limit {LIMIT}");
        peak = peak.max(active);
        let runs = store.list_runs_for_job(&job.job_id, 20).await.unwrap();
        if runs.len() == RUNS && runs.iter().all(|r| r.status == RunStatus::Success) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "runs did not finish: {:?}",
            runs.iter().map(|r| r.status).collect::<Vec<_>>()
        );
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(peak, LIMIT, "both slots should have been used");

    session.shutdown_embedded().await.expect("shutdown");
}

#[tokio::test]
async fn run_now_on_a_full_skip_job_is_busy() {
    let mut session = BootstrapSession::new(MatrixSpec::ci_mem_embedded());
    session.install().await.expect("bootstrap");
    session.spawn_embedded().await.expect("spawn");
    let store = session.store_dyn().expect("store");

    let mut job = upsert_manual_job(store.as_ref(), "e2e-runs-at-once-skip", SLEEP_SCRIPT)
        .await
        .expect("upsert");
    job.actor_json = smoke_actor_json();
    job.params_json = serde_json::json!({ "sleep_ms": 2000 });
    store.upsert_job(&job).await.expect("upsert params");

    let coordinator = &session.ensure_chronon().expect("chronon").coordinator;
    coordinator.run_now(&job.job_id).await.expect("first run");

    let deadline = Instant::now() + Duration::from_secs(10);
    while store.count_active_runs_for_job(&job.job_id).await.unwrap() < 1 {
        assert!(Instant::now() < deadline, "first run was never claimed");
        sleep(Duration::from_millis(10)).await;
    }
    let err = coordinator.run_now(&job.job_id).await.unwrap_err();
    assert!(
        matches!(
            err,
            ChrononError::Busy {
                active: 1,
                limit: 1,
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        store
            .list_runs_for_job(&job.job_id, 10)
            .await
            .unwrap()
            .len(),
        1
    );

    session.shutdown_embedded().await.expect("shutdown");
}
