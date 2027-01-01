//! Scheduler persistence port for jobs, runs, revisions, and coordinator metadata.

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::error::{ChrononError, Result};
use crate::models::{
    ChildOutcome, ChildSet, Job, JobRevision, PartitionAssignment, Run, RunKey, RunStatus,
    SchedulerLeader, Script, ShardSet, Worker,
};
use serde_json::Value;

fn unsupported<T>(method: &str) -> Result<T> {
    Err(ChrononError::Internal(format!(
        "{method} is not supported by this store"
    )))
}

/// Async persistence port for jobs, runs, revisions, and coordinator metadata.
///
/// Hosts provide one implementation per storage substrate. The scheduler, executor, and
/// HTTP API call these methods; implementations must be `Send + Sync` for shared use across
/// Tokio tasks.
///
/// | Adapter | Public crate feature | Topology fit |
/// |---------|----------------|--------------|
/// | `InMemorySchedulerStore` | `mem` | Embedded local / tests (not multi-process) |
/// | `SqliteSchedulerStore` | `sqlite` | Embedded single-host durable |
/// | `PostgresSchedulerStore` | `postgres` | Coordinator–worker shared durable |
/// | `PostgresRedisSchedulerStore` | `postgres,redis` | Coordinator–worker production claim path |
///
/// Inject via `ChrononBuilder::scheduler_store` (or [`crate::StoreRouter`] +
/// `scheduler_store_from_global`). Custom adapters implement this trait in a separate crate.
///
/// # Contract
///
/// - Job rows are keyed by [`Job::job_id`]; [`Job::job_name`] is unique per deployment.
/// - Run claims must be atomic: at most one worker holds a claimed run at a time.
/// - Tick claims prevent duplicate enqueue when coordinators race on the same job.
/// - Leader election uses a singleton row with TTL renewal semantics.
///
/// # Examples
///
/// Trait-object usage (pass any adapter that implements the port):
///
/// ```
/// use std::sync::Arc;
/// use chronon_core::{Job, SchedulerStore};
///
/// async fn seed(store: Arc<dyn SchedulerStore>) -> chronon_core::Result<()> {
///     store.upsert_job(&Job::new("demo", "noop")).await?;
///     assert_eq!(store.list_jobs().await?.len(), 1);
///     Ok(())
/// }
/// ```
///
/// Concrete adapters and runnable boots live in `chronon-backend-mem` / `-sqlite` /
/// `-postgres` / `-redis` and the `uf-chronon` examples (`sqlite_boot`, `postgres_boot`, …).
#[async_trait]
pub trait SchedulerStore: Send + Sync {
    // --- Jobs ---

    /// Insert or replace a job row keyed by [`Job::job_id`].
    ///
    /// # Contract
    ///
    /// Replaces the full row; callers must send complete job state on update. Returns
    /// [`ChrononError::JobNameTaken`] when another `job_id` already holds [`Job::job_name`];
    /// look the job up with [`Self::get_job_by_name`] and update it under its existing id.
    async fn upsert_job(&self, job: &Job) -> Result<()>;

    /// Look up a job by primary key.
    async fn get_job(&self, job_id: &str) -> Result<Option<Job>>;

    /// Look up a job by unique [`Job::job_name`].
    async fn get_job_by_name(&self, job_name: &str) -> Result<Option<Job>>;

    /// Return all jobs (admin / list API).
    async fn list_jobs(&self) -> Result<Vec<Job>>;

    /// Jobs with `next_run_at <= before` and enabled scheduling (tick discovery).
    ///
    /// # Contract
    ///
    /// Returns only enabled jobs whose `next_run_at` is set and `<= before`.
    async fn list_due_jobs(&self, before: DateTime<Utc>) -> Result<Vec<Job>>;

    /// Disable automatic scheduling without deleting the job.
    async fn pause_job(&self, job_id: &str) -> Result<()>;

    /// Re-enable automatic scheduling after [`Self::pause_job`].
    async fn resume_job(&self, job_id: &str) -> Result<()>;

    /// Delete a job row and its revisions. Returns `false` when no job has `job_id`.
    ///
    /// # Contract
    ///
    /// Frees [`Job::job_name`] for reuse. Runs already recorded for the job stay as history.
    /// The default body returns [`ChrononError::Internal`] so custom stores written before this
    /// method existed keep compiling; every bundled adapter overrides it.
    async fn delete_job(&self, job_id: &str) -> Result<bool> {
        Err(ChrononError::Internal(format!(
            "delete_job is not supported by this store (job '{job_id}')"
        )))
    }

    // --- Runs ---

    /// Persist a new run row (typically `RunStatus::Queued`).
    ///
    /// # Contract
    ///
    /// `run_id` must be unique; duplicate inserts are a backend error.
    async fn create_run(&self, run: &Run) -> Result<()>;

    /// Replace an existing run row (status transitions, lease renewal, completion).
    ///
    /// Leaves [`Run::outputs_json`] unchanged, so a worker holding an older copy of the run
    /// can't erase outputs saved through [`Self::set_run_outputs`].
    async fn update_run(&self, run: &Run) -> Result<()>;

    /// Look up a run by [`Run::run_id`].
    async fn get_run(&self, run_id: &str) -> Result<Option<Run>>;

    /// Recent runs for one job, newest first, capped by `limit`.
    async fn list_runs_for_job(&self, job_id: &str, limit: usize) -> Result<Vec<Run>>;

    /// Paginated run listing with optional job and status filters (HTTP list API).
    ///
    /// Ordered by `scheduled_for` descending, then `run_id` descending, so a given set of rows
    /// always comes back in the same order. Offset pages can still skip or repeat rows when runs
    /// are inserted between reads; use [`Self::list_runs_after`] for stable paging.
    async fn list_runs_filtered(
        &self,
        job_id: Option<&str>,
        status: Option<RunStatus>,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Run>>;

    /// Keyset run listing: up to `limit` runs that sort strictly after `after`.
    ///
    /// # Contract
    ///
    /// - Order is `scheduled_for` descending, then `run_id` descending as the tie-break.
    /// - With `after = None` the first page starts at the newest run. With `Some(key)` only runs
    ///   whose `(scheduled_for, run_id)` is lower than `(key.scheduled_for, key.run_id)` are
    ///   returned; the run at `key` itself is excluded, and it does not need to still exist.
    /// - `job_id` and `status` filter rows before the limit is applied.
    /// - Paging with the [`RunKey`] of the last row of each page visits every matching run
    ///   exactly once. A run inserted during the scan is returned only if its key sorts after
    ///   the current `after` (older than the last row read); one with a newer key is not
    ///   returned by later pages and shows up when the caller starts again from `None`.
    ///
    /// The default body returns [`ChrononError::Internal`] so custom stores written before this
    /// method existed keep compiling; every bundled adapter overrides it.
    async fn list_runs_after(
        &self,
        job_id: Option<&str>,
        status: Option<RunStatus>,
        after: Option<&RunKey>,
        limit: usize,
    ) -> Result<Vec<Run>> {
        let _ = (job_id, status, after, limit);
        Err(ChrononError::Internal(
            "list_runs_after is not supported by this store".to_string(),
        ))
    }

    /// Claim the next queued run for a worker pool.
    ///
    /// # Contract
    ///
    /// Atomically selects a `Queued` run matching `pool_id`, sets `claimed_by`, and writes
    /// `claim_lease_until = now + lease_ttl_secs`. Returns `None` when the pool queue is empty.
    /// At most one worker may hold a given run claim at a time.
    async fn claim_next_queued(
        &self,
        pool_id: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_ttl_secs: i64,
    ) -> Result<Option<Run>>;

    /// Claim a specific queued run by id (postgres-redis hybrid hot path).
    ///
    /// Returns `None` when the run is not queued, pool/lease checks fail, or the row
    /// does not exist.
    async fn claim_run_by_id(
        &self,
        run_id: &str,
        pool_id: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_ttl_secs: i64,
    ) -> Result<Option<Run>>;

    /// Claim multiple queued runs by id in one round trip when the backend supports it.
    ///
    /// Default implementation claims each id sequentially via [`Self::claim_run_by_id`].
    async fn claim_runs_by_ids(
        &self,
        run_ids: &[&str],
        pool_id: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_ttl_secs: i64,
    ) -> Result<Vec<Run>> {
        let mut claimed = Vec::new();
        for run_id in run_ids {
            if let Some(run) = self
                .claim_run_by_id(run_id, pool_id, worker_id, now, lease_ttl_secs)
                .await?
            {
                claimed.push(run);
            }
        }
        Ok(claimed)
    }

    /// Extend the worker lease on a claimed run if `worker_id` still holds the claim.
    ///
    /// Returns `false` when the run is not claimed by this worker or the lease expired.
    async fn renew_run_lease(
        &self,
        run_id: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_ttl_secs: i64,
    ) -> Result<bool>;

    /// Reset `claimed` / `running` runs whose `claim_lease_until` is at or before `now` to
    /// [`RunStatus::Queued`].
    ///
    /// Clears `claimed_by`, `claim_lease_until`, and `started_at`. Returns the reclaimed
    /// `run_id` values so hybrid backends can re-enqueue claim queues.
    async fn reclaim_expired_run_leases(&self, now: DateTime<Utc>) -> Result<Vec<String>>;

    /// Delete up to `limit` finished runs that ended before `cutoff`, for run-history retention.
    ///
    /// # Contract
    ///
    /// A run is deleted only when all of these hold:
    ///
    /// - its status is terminal ([`RunStatus::is_terminal`]);
    /// - its `finished_at`, or `scheduled_for` when `finished_at` is unset, is before `cutoff`;
    /// - its run tree is settled: the tree root (`root_run_id`, or the run itself when that is
    ///   unset) and every run whose `root_run_id` is that root are terminal. A child of a parent
    ///   that is still running, or a parent with a queued retry or child, stays.
    ///
    /// Child sets and shard sets whose parent run is deleted are deleted with it. Returns the
    /// number of runs deleted, at most `limit`; callers repeat until it returns less than
    /// `limit`. Queued, claimed and running runs are never touched.
    async fn delete_finished_runs_before(&self, cutoff: DateTime<Utc>, limit: usize)
        -> Result<u64>;

    /// Save the values a run published for its children ([`Run::outputs_json`]).
    ///
    /// # Contract
    ///
    /// Replaces `outputs_json` only; other columns are untouched. Returns
    /// [`ChrononError::RunNotFound`] when no run has `run_id`. The default body returns
    /// [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn set_run_outputs(&self, run_id: &str, outputs: &Value) -> Result<()> {
        let _ = (run_id, outputs);
        unsupported("set_run_outputs")
    }

    /// Number of runs of `job_id` that hold a slot: [`RunStatus::Claimed`] or
    /// [`RunStatus::Running`]. Queued runs and the parent run of a shard set (which stays
    /// Running while its shards go) are not counted.
    ///
    /// The default body returns [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn count_active_runs_for_job(&self, job_id: &str) -> Result<i64> {
        let _ = job_id;
        unsupported("count_active_runs_for_job")
    }

    // --- Child and shard sets ---

    /// Persist a [`ChildSet`] and all of its child runs in one transaction.
    ///
    /// # Contract
    ///
    /// All or nothing: when the set or any run fails to insert (for example a duplicate
    /// `run_id`), nothing is written. Queued runs become claimable once this returns.
    /// The default body returns [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn create_child_set_with_runs(&self, set: &ChildSet, runs: &[Run]) -> Result<()> {
        let _ = (set, runs);
        unsupported("create_child_set_with_runs")
    }

    /// Look up a child set by [`ChildSet::set_id`].
    async fn get_child_set(&self, set_id: &str) -> Result<Option<ChildSet>> {
        let _ = set_id;
        unsupported("get_child_set")
    }

    /// Child sets spawned by `parent_run_id`, oldest first.
    async fn list_child_sets_for_run(&self, parent_run_id: &str) -> Result<Vec<ChildSet>> {
        let _ = parent_run_id;
        unsupported("list_child_sets_for_run")
    }

    /// Add one to the counter for `outcome` and return the updated set.
    ///
    /// # Contract
    ///
    /// The increment is atomic: concurrent calls never lose a count. Returns a storage error
    /// when no set has `set_id`. Does not settle the set; callers check
    /// [`ChildSet::finished`] against [`ChildSet::count`] and call [`Self::settle_child_set`].
    async fn record_child_result(&self, set_id: &str, outcome: ChildOutcome) -> Result<ChildSet> {
        let _ = (set_id, outcome);
        unsupported("record_child_result")
    }

    /// Set [`ChildSet::settled_at`] to `at`. A no-op when the set is already settled or missing.
    async fn settle_child_set(&self, set_id: &str, at: DateTime<Utc>) -> Result<()> {
        let _ = (set_id, at);
        unsupported("settle_child_set")
    }

    /// Runs of a child set (every attempt), ordered by `child_index` then `attempt`, paged by
    /// `offset` and `limit`.
    ///
    /// The default body returns [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn list_runs_in_set(
        &self,
        set_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Run>> {
        let _ = (set_id, offset, limit);
        unsupported("list_runs_in_set")
    }

    /// Cancel every run of the set that is still [`RunStatus::Queued`] and return their ids.
    ///
    /// # Contract
    ///
    /// One atomic update: a run a worker claimed first is left alone and not returned. Canceled
    /// runs get `status = canceled` and `finished_at = at`.
    /// The default body returns [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn cancel_queued_runs_in_set(
        &self,
        set_id: &str,
        at: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        let _ = (set_id, at);
        unsupported("cancel_queued_runs_in_set")
    }

    /// Runs of `job_id` whose [`Run::root_run_id`] is `root_run_id`, optionally only those in
    /// `status`. Used to find children that already succeeded under a root when a parent is
    /// retried.
    ///
    /// The default body returns [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn list_runs_for_root(
        &self,
        root_run_id: &str,
        job_id: &str,
        status: Option<RunStatus>,
    ) -> Result<Vec<Run>> {
        let _ = (root_run_id, job_id, status);
        unsupported("list_runs_for_root")
    }

    /// Take a parent run that is waiting on its children, so exactly one caller finishes it.
    ///
    /// # Contract
    ///
    /// A waiting parent is [`RunStatus::Running`] with no `claimed_by`. When `run_id` is one,
    /// sets `claimed_by = by` and returns `true`; otherwise changes nothing and returns `false`.
    /// The check and the write are one atomic step.
    /// The default body returns [`ChrononError::Internal`]; every bundled adapter overrides it.
    async fn take_waiting_run(&self, run_id: &str, by: &str) -> Result<bool> {
        let _ = (run_id, by);
        unsupported("take_waiting_run")
    }

    /// Persist a new [`ShardSet`]. `set_id` must be unique.
    async fn create_shard_set(&self, set: &ShardSet) -> Result<()> {
        let _ = set;
        unsupported("create_shard_set")
    }

    /// Look up a shard set by [`ShardSet::set_id`].
    async fn get_shard_set(&self, set_id: &str) -> Result<Option<ShardSet>> {
        let _ = set_id;
        unsupported("get_shard_set")
    }

    /// The shard set started by `parent_run_id`, if any.
    async fn get_shard_set_for_run(&self, parent_run_id: &str) -> Result<Option<ShardSet>> {
        let _ = parent_run_id;
        unsupported("get_shard_set_for_run")
    }

    /// Keyset listing of the runs whose [`Run::child_set_id`] is `set_id` (a child or shard set).
    ///
    /// # Contract
    ///
    /// Same order and paging rules as [`Self::list_runs_after`]: `scheduled_for` descending, then
    /// `run_id` descending, and only runs that sort strictly after `after`.
    async fn list_runs_for_set(
        &self,
        set_id: &str,
        after: Option<&RunKey>,
        limit: usize,
    ) -> Result<Vec<Run>> {
        let _ = (set_id, after, limit);
        unsupported("list_runs_for_set")
    }

    /// Replace a shard set's `next_start`, `end`, `rows_per_shard` and `paused`, but only if
    /// its stored `next_start` still equals `expected_next_start`.
    ///
    /// # Contract
    ///
    /// Returns `true` when the row was updated and `false` when `next_start` had moved (or the
    /// set is missing). `checkpoints_json` is left alone; use [`Self::set_shard_checkpoint`].
    async fn update_shard_set(&self, set: &ShardSet, expected_next_start: &Value) -> Result<bool> {
        let _ = (set, expected_next_start);
        unsupported("update_shard_set")
    }

    /// Claim the range starting at `expected_next_start` by moving the set's `next_start` to
    /// `next_start`.
    ///
    /// # Contract
    ///
    /// Writes only `next_start`, and only when the stored `next_start` still equals
    /// `expected_next_start` **and** the set isn't paused. Returns `true` when the range was
    /// claimed, `false` when another writer moved `next_start`, the set is paused, or the set is
    /// missing. `paused` is changed only through [`Self::update_shard_set`], so a pause that
    /// lands while a worker decides on a range is never undone by the claim.
    async fn advance_shard_set(
        &self,
        set_id: &str,
        expected_next_start: &Value,
        next_start: &Value,
    ) -> Result<bool> {
        let _ = (set_id, expected_next_start, next_start);
        unsupported("advance_shard_set")
    }

    /// Record `value` as the checkpoint of shard `shard_index`
    /// (`checkpoints_json["<shard_index>"]`).
    ///
    /// # Contract
    ///
    /// Concurrent checkpoints for different shards of one set are all kept. Returns a storage
    /// error when no set has `set_id`.
    async fn set_shard_checkpoint(
        &self,
        set_id: &str,
        shard_index: u32,
        value: &Value,
    ) -> Result<()> {
        let _ = (set_id, shard_index, value);
        unsupported("set_shard_checkpoint")
    }

    // --- Revisions ---

    /// Append an immutable job revision snapshot (audit / rollback).
    async fn append_revision(&self, revision: &JobRevision) -> Result<()>;

    /// All revisions for a job, typically oldest-first.
    async fn list_revisions(&self, job_id: &str) -> Result<Vec<JobRevision>>;

    // --- Scripts ---

    /// Insert or replace script metadata (name, signature hash).
    async fn upsert_script(&self, script: &Script) -> Result<()>;

    /// Look up persisted script metadata by name.
    async fn get_script(&self, script_name: &str) -> Result<Option<Script>>;

    // --- Run-once coordinator safety ---

    /// Attempt exclusive claim for a run-once job before enqueueing its single run.
    ///
    /// Returns `true` when this `claimed_by` instance acquired the claim; `false` when another
    /// coordinator already holds it or the job already completed.
    async fn try_claim_run_once(
        &self,
        job_id: &str,
        claimed_by: &str,
        now: DateTime<Utc>,
        claim_ttl_secs: i64,
    ) -> Result<bool>;

    /// Mark a run-once job as finished so future ticks skip it.
    async fn mark_run_once_completed(
        &self,
        job_id: &str,
        completed_at: DateTime<Utc>,
    ) -> Result<()>;

    /// Release a run-once claim when enqueue failed or the coordinator shut down cleanly.
    async fn release_run_once_claim(
        &self,
        job_id: &str,
        claimed_by: &str,
        now: DateTime<Utc>,
    ) -> Result<()>;

    // --- Tick / partition coordinator ---

    /// Due job ids owned by this coordinator's partition slice (distributed tick).
    async fn find_due_job_ids_in_partitions(
        &self,
        owned_partitions: &[u32],
        due_until: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<String>>;

    /// Earliest `next_run_at` among jobs in the owned partitions (sleep hint for tick loop).
    async fn min_next_run_at_in_partitions(
        &self,
        owned_partitions: &[u32],
    ) -> Result<Option<DateTime<Utc>>>;

    /// Exclusive short-lived lease on a job row during tick processing.
    ///
    /// Prevents duplicate enqueue when multiple scheduler instances race on the same job.
    async fn claim_job_for_tick(
        &self,
        job_id: &str,
        claim_id: &str,
        now: DateTime<Utc>,
        lease_ttl_secs: i64,
    ) -> Result<bool>;

    /// Release tick claim after enqueue succeeds or the tick aborts.
    async fn release_job_tick_claim(&self, job_id: &str) -> Result<()>;

    /// Persist `next_run_at` (and related job fields) after a successful tick.
    async fn persist_post_tick_job_state(
        &self,
        job_id: &str,
        next_run_at: Option<DateTime<Utc>>,
    ) -> Result<()>;

    // --- Scheduler leader ---

    /// Attempt to become the active scheduler leader (singleton row + TTL).
    async fn try_acquire_leader(&self, instance_id: &str, ttl_secs: i64) -> Result<bool>;

    /// Renew the leader lease while this instance remains leader.
    async fn renew_leader_lease(&self, instance_id: &str, ttl_secs: i64) -> Result<()>;

    /// Current leader row, if any (expired leases may still be returned for diagnostics).
    async fn get_leader(&self) -> Result<Option<SchedulerLeader>>;

    // --- Partitions / workers ---

    /// Upsert partition ownership for coordinator sharding.
    async fn upsert_partition_assignment(&self, assignment: &PartitionAssignment) -> Result<()>;

    /// All partition assignments (rebalance / diagnostics).
    async fn list_partition_assignments(&self) -> Result<Vec<PartitionAssignment>>;

    /// Register or update a worker heartbeat row.
    async fn register_worker(&self, worker: &Worker) -> Result<()>;

    /// Update `last_heartbeat_at` for an existing worker.
    async fn heartbeat_worker(&self, worker_id: &str, at: DateTime<Utc>) -> Result<()>;
}
