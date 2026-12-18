//! Redis-backed run claim loop for the composite store.

use std::collections::HashSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};

use chronon_backend_sql_common::run_pool_key;
use chronon_core::models::{Run, RunStatus};
use chronon_core::store::SchedulerStore;
use chronon_core::Result;

use crate::queue::RedisQueueLayer;

fn claim_batch_size() -> usize {
    std::env::var("CHRONON_CLAIM_BATCH")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1)
        .clamp(1, 64)
}

/// A run popped from Redis that SQL refused because its job has no free slot. It goes back
/// on the queue when the claim call returns, so the loop doesn't pop it again straight away.
struct HeldForSlot {
    run_id: String,
    scheduled_for: DateTime<Utc>,
}

/// Put an unclaimed run back where it belongs. Returns the run when it is still due in this
/// pool with no lease, which means SQL held it back for a slot.
async fn requeue_mismatch(
    sql: &Arc<dyn SchedulerStore>,
    redis: &RedisQueueLayer,
    run_id: &str,
    pool_id: &str,
    now: DateTime<Utc>,
) -> Result<Option<HeldForSlot>> {
    let Some(run) = sql.get_run(run_id).await? else {
        return Ok(None);
    };
    if run.status != RunStatus::Queued {
        return Ok(None);
    }
    // Future-dated runs must stay in Redis until due; never drop them after a pop.
    if run.scheduled_for > now {
        redis
            .enqueue_run(
                run_pool_key(run.pool_id.as_deref()),
                &run.run_id,
                run.scheduled_for,
            )
            .await?;
        return Ok(None);
    }
    let actual_pool = run_pool_key(run.pool_id.as_deref());
    if actual_pool != pool_id {
        redis
            .enqueue_run(actual_pool, &run.run_id, run.scheduled_for)
            .await?;
    } else if run.claim_lease_until.is_some_and(|u| u > now) {
        redis
            .enqueue_run(pool_id, &run.run_id, run.scheduled_for)
            .await?;
    } else {
        return Ok(Some(HeldForSlot {
            run_id: run.run_id,
            scheduled_for: run.scheduled_for,
        }));
    }
    Ok(None)
}

/// One `claim_next_queued` call: its inputs plus the runs SQL held back for a slot.
struct ClaimCall<'a> {
    sql: &'a Arc<dyn SchedulerStore>,
    redis: &'a RedisQueueLayer,
    pool_id: &'a str,
    worker_id: &'a str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
    held: Vec<HeldForSlot>,
}

impl ClaimCall<'_> {
    async fn requeue(&mut self, run_id: &str) -> Result<()> {
        let held = requeue_mismatch(self.sql, self.redis, run_id, self.pool_id, self.now).await?;
        self.held.extend(held);
        Ok(())
    }

    async fn claim_one(&mut self, run_id: &str) -> Result<Option<Run>> {
        if let Some(run) = self
            .sql
            .claim_run_by_id(
                run_id,
                self.pool_id,
                self.worker_id,
                self.now,
                self.lease_ttl_secs,
            )
            .await?
        {
            return Ok(Some(run));
        }
        self.requeue(run_id).await?;
        Ok(None)
    }

    async fn reconcile_unclaimed(&mut self, run_ids: &[String], claimed: &[Run]) -> Result<()> {
        let claimed_ids: HashSet<&str> = claimed.iter().map(|r| r.run_id.as_str()).collect();
        for run_id in run_ids {
            if !claimed_ids.contains(run_id.as_str()) {
                self.requeue(run_id).await?;
            }
        }
        Ok(())
    }

    async fn claim_loop(&mut self) -> Result<Option<Run>> {
        // Cap spin attempts so a persistent SQL/Redis mismatch cannot hang the worker.
        const MAX_ATTEMPTS: usize = 64;
        let batch = claim_batch_size();
        if batch <= 1 {
            for _ in 0..MAX_ATTEMPTS {
                let Some(run_id) = self.redis.claim_next_run_id(self.pool_id, self.now).await?
                else {
                    return Ok(None);
                };
                if let Some(run) = self.claim_one(&run_id).await? {
                    return Ok(Some(run));
                }
            }
            return Ok(None);
        }

        for _ in 0..MAX_ATTEMPTS {
            let run_ids = self
                .redis
                .claim_next_run_ids(self.pool_id, batch, self.now)
                .await?;
            if run_ids.is_empty() {
                return Ok(None);
            }
            let id_refs: Vec<&str> = run_ids.iter().map(String::as_str).collect();
            let claimed = self
                .sql
                .claim_runs_by_ids(
                    &id_refs,
                    self.pool_id,
                    self.worker_id,
                    self.now,
                    self.lease_ttl_secs,
                )
                .await?;
            self.reconcile_unclaimed(&run_ids, &claimed).await?;
            if let Some(run) = claimed.into_iter().next() {
                return Ok(Some(run));
            }
        }
        Ok(None)
    }
}

/// Claim the next queued run via Redis ordering, validating against SQL state.
///
/// SQL's claim enforces each job's concurrency. Runs it holds back for a slot are re-enqueued
/// once this call is done, so they keep their place without blocking the runs behind them.
pub async fn claim_next_queued(
    sql: &Arc<dyn SchedulerStore>,
    redis: &RedisQueueLayer,
    pool_id: &str,
    worker_id: &str,
    now: DateTime<Utc>,
    lease_ttl_secs: i64,
) -> Result<Option<Run>> {
    let mut call = ClaimCall {
        sql,
        redis,
        pool_id,
        worker_id,
        now,
        lease_ttl_secs,
        held: Vec::new(),
    };
    let claimed = call.claim_loop().await;
    for run in call.held {
        redis
            .enqueue_run(pool_id, &run.run_id, run.scheduled_for)
            .await?;
    }
    claimed
}
