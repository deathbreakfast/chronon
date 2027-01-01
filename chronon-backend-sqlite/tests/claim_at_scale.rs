//! Claim, reclaim and retention stay on their indexes with a large run history.
//!
//! An embedded host's `chronon_run` table grows by every finished run. These checks seed
//! 200,000 finished runs and assert, through `EXPLAIN QUERY PLAN`, that each hot query reads its
//! partial index instead of walking the history, and that a claim stays under 5 ms.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use chrono::Utc;
use chronon_backend_sql_common::{
    sqlite_claim_next_sql, PICK_FINISHED_RUNS_SQL, RECLAIM_EXPIRED_LEASES_SQL,
};
use chronon_backend_sqlite::SqliteSchedulerStore;
use chronon_core::models::Run;
use chronon_core::store::SchedulerStore;
use sqlx::sqlite::SqlitePoolOptions;
use sqlx::{Row, SqlitePool};

const HISTORY_RUNS: i64 = 200_000;
const CLAIM_BUDGET: Duration = Duration::from_millis(5);

/// One in-memory database: a single connection, so every query sees the same rows.
async fn store_with_history() -> SqliteSchedulerStore {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .expect("sqlite pool");
    let store = SqliteSchedulerStore::from_pool(pool).await.expect("schema");
    // Half with no pool (the `general` pool), half in a named pool; all finished long ago.
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
         INSERT INTO chronon_run (
             run_id, job_id, script_name, scheduled_for, finished_at, status, attempt,
             pool_id, actor_json, params_json
         )
         SELECT 'history-' || i, 'job-history', 'script-a',
                '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00',
                CASE i % 4 WHEN 0 THEN 'failed' ELSE 'success' END, 1,
                CASE i % 2 WHEN 0 THEN NULL ELSE 'history' END, '{}', '{}'
         FROM n",
    )
    .bind(HISTORY_RUNS)
    .execute(store.pool())
    .await
    .expect("seed history");
    store
}

async fn plan(pool: &SqlitePool, sql: &str, binds: &[String]) -> Vec<String> {
    let explain = format!("EXPLAIN QUERY PLAN {sql}");
    let mut q = sqlx::query(&explain);
    for value in binds {
        q = q.bind(value);
    }
    q.fetch_all(pool)
        .await
        .expect("explain")
        .iter()
        .map(|row| row.get::<String, _>("detail"))
        .collect()
}

fn assert_uses(plan: &[String], index: &str) {
    assert!(
        plan.iter().any(|line| line.contains(index)),
        "expected {index} in plan {plan:#?}"
    );
    assert!(
        !plan.iter().any(|line| {
            (line.starts_with("SCAN r") || line.starts_with("SCAN chronon_run"))
                && !line.contains("INDEX")
        }),
        "no full scan of chronon_run expected: {plan:#?}"
    );
}

#[tokio::test]
async fn claim_reclaim_and_retention_use_their_indexes() {
    let store = store_with_history().await;
    let pool = store.pool();
    let now = Utc::now().to_rfc3339();

    // Binds: worker_id, lease_until, now, now, pool_id, pool_id.
    let claim_binds = |pool_id: &str| {
        vec![
            "worker-scale".to_string(),
            now.clone(),
            now.clone(),
            now.clone(),
            pool_id.to_string(),
            pool_id.to_string(),
        ]
    };
    let general = plan(pool, &sqlite_claim_next_sql(), &claim_binds("general")).await;
    assert_uses(&general, "chronon_run_queued_scheduled");

    let named = plan(pool, &sqlite_claim_next_sql(), &claim_binds("history")).await;
    assert_uses(&named, "chronon_run_queued_scheduled");

    let reclaim = plan(pool, RECLAIM_EXPIRED_LEASES_SQL, std::slice::from_ref(&now)).await;
    assert_uses(&reclaim, "chronon_run_active_lease");

    let retention = plan(pool, PICK_FINISHED_RUNS_SQL, &[now, "5000".into()]).await;
    assert_uses(&retention, "chronon_run_finished");
}

async fn timed_claim(store: &SqliteSchedulerStore, pool_id: &str) -> (Option<Run>, Duration) {
    let started = Instant::now();
    let run = store
        .claim_next_queued(pool_id, "worker-scale", Utc::now(), 30)
        .await
        .expect("claim");
    (run, started.elapsed())
}

#[tokio::test]
async fn claim_behind_200k_finished_runs_is_fast() {
    let store = store_with_history().await;

    // First calls prepare and cache each statement; an idle claim must already be cheap after.
    for pool_id in ["general", "history"] {
        let _ = timed_claim(&store, pool_id).await;
        let (run, took) = timed_claim(&store, pool_id).await;
        assert!(run.is_none());
        assert!(took < CLAIM_BUDGET, "idle claim on {pool_id} took {took:?}");
    }

    let mut unset_pool = Run::new("script-a", Utc::now() - chrono::Duration::minutes(1));
    unset_pool.pool_id = None;
    let mut named_pool = Run::new("script-a", Utc::now() - chrono::Duration::minutes(1));
    named_pool.pool_id = Some("history".into());
    store.create_run(&unset_pool).await.expect("queued general");
    store.create_run(&named_pool).await.expect("queued named");

    let (run, took) = timed_claim(&store, "general").await;
    assert_eq!(run.expect("general claim").run_id, unset_pool.run_id);
    assert!(took < CLAIM_BUDGET, "general claim took {took:?}");

    let (run, took) = timed_claim(&store, "history").await;
    assert_eq!(run.expect("named claim").run_id, named_pool.run_id);
    assert!(took < CLAIM_BUDGET, "named claim took {took:?}");
}

#[tokio::test]
async fn retention_deletes_history_in_batches() {
    let store = store_with_history().await;
    let cutoff = Utc::now();
    let deleted = store
        .delete_finished_runs_before(cutoff, 5_000)
        .await
        .expect("delete batch");
    assert_eq!(deleted, 5_000);
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM chronon_run")
        .fetch_one(store.pool())
        .await
        .expect("count");
    assert_eq!(left, HISTORY_RUNS - 5_000);
}
