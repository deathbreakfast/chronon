//! Job and run CRUD for HTTP handlers and host integration.

use std::sync::Arc;

use chrono::Utc;
use chronon_core::models::{ChildSet, Job, JobRevision, Run, RunKey, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::{
    fill_new_run, ChrononError, CursorFieldInfo, CursorSources, JobShape, Result, RunTrigger,
    Template,
};
use chronon_scheduler::{job_execution_pool_id, partition_hash_i64_for_job_id, CronExpr};
use serde_json::Value;

use crate::sharding::{self, ShardSetSummary};

/// Job and run CRUD backed by [`SchedulerStore`] — no background loops.
///
/// Use this when the host (or Axum handlers) needs to upsert jobs, pause/resume, list runs,
/// or trigger [`Self::run_now`] without owning scheduler ticks. Obtained from
/// [`crate::Chronon::coordinator_service`] or constructed with [`Self::new`] for HTTP /
/// remote-client API hosts.
///
/// | Method | Role |
/// |--------|------|
/// | [`Self::upsert_job`] | Insert/update; computes partition hash and cron `next_run_at` |
/// | [`Self::run_now`] | Enqueue an immediate run (required for [`ScheduleKind::Manual`](chronon_core::ScheduleKind::Manual)) |
/// | [`Self::list_jobs`] / [`Self::list_runs`] | Admin / HTTP list |
/// | [`Self::get_shard_set`] / [`Self::list_shard_runs`] | A sharded run's progress and shards |
/// | [`Self::pause_set`] / [`Self::resume_set`] | Stop and restart a shard set's hand-out |
/// | [`Self::cursor_fields`] | Cursor fields a sharded job can walk |
///
/// For remote processes that cannot share the store, use [`crate::RemoteCoordinatorClient`]
/// against a host that mounts `chronon_router` (remote HTTP client topology).
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use chronon_backend_mem::InMemorySchedulerStore;
/// use chronon_core::{Job, ScheduleKind, SchedulerStore};
/// use chronon_runtime::CoordinatorService;
///
/// # #[tokio::main]
/// # async fn main() -> chronon_core::Result<()> {
/// let store = Arc::new(InMemorySchedulerStore::new());
/// let coordinator = CoordinatorService::new(store.clone());
///
/// let mut job = Job::new("manual-job", "noop");
/// job.schedule_kind = ScheduleKind::Manual;
/// coordinator.upsert_job(job.clone()).await?;
///
/// let run_id = coordinator.run_now(&job.job_id).await?;
/// let run = store.get_run(&run_id).await?.expect("queued");
/// assert_eq!(run.status, chronon_core::RunStatus::Queued);
/// # Ok(())
/// # }
/// ```
pub struct CoordinatorService {
    store: Arc<dyn SchedulerStore>,
    cursor_sources: Arc<CursorSources>,
}

impl CoordinatorService {
    /// Wraps an existing store; does not start background tasks.
    ///
    /// Has no cursor sources, so it refuses sharded jobs until [`Self::with_cursor_sources`]
    /// gives it some. [`crate::Chronon::coordinator_service`] already carries the sources
    /// registered on the builder.
    pub fn new(store: Arc<dyn SchedulerStore>) -> Self {
        Self {
            store,
            cursor_sources: Arc::new(CursorSources::new()),
        }
    }

    /// Check sharded jobs against `sources` when they're saved.
    pub fn with_cursor_sources(mut self, sources: Arc<CursorSources>) -> Self {
        self.cursor_sources = sources;
        self
    }

    /// Underlying store for advanced host queries.
    pub fn store(&self) -> Arc<dyn SchedulerStore> {
        Arc::clone(&self.store)
    }

    /// Insert or update a job, computing partition hash and next cron fire time when needed.
    ///
    /// Appends a [`JobRevision`] when `current_revision` changes. The job's params are checked
    /// as a [`Template`]: a malformed placeholder, an unknown run value, or one the job's
    /// [`JobShape`] can't have fails the save with [`ChrononError::Template`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use chronon_backend_mem::InMemorySchedulerStore;
    /// use chronon_core::{Job, ScheduleKind};
    /// use chronon_runtime::CoordinatorService;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> chronon_core::Result<()> {
    /// let store = Arc::new(InMemorySchedulerStore::new());
    /// let coordinator = CoordinatorService::new(store);
    /// let mut job = Job::new("nightly", "noop");
    /// job.schedule_kind = ScheduleKind::Manual;
    /// coordinator.upsert_job(job).await?;
    /// assert_eq!(coordinator.list_jobs().await?.len(), 1);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// End-to-end with a real script: `cargo run -p uf-chronon --example script_macro --features mem`
    /// (stringly job) or `script_handle_job` (typed `ScriptHandle` defaults).
    ///
    /// # Errors
    ///
    /// [`ChrononError::Cursor`] for a sharded job whose cursor field has no registered
    /// [`CursorSource`](chronon_core::CursorSource), or isn't indexed.
    pub async fn upsert_job(&self, mut job: Job) -> Result<()> {
        self.cursor_sources.validate(&job)?;
        if job.partition_hash.is_none() {
            job.partition_hash = Some(partition_hash_i64_for_job_id(&job.job_id));
        }
        if job.schedule_kind == ScheduleKind::Cron {
            if let Some(ref cron_expr) = job.cron_expr {
                let cron = CronExpr::parse(cron_expr, job.timezone.as_deref())?;
                job.next_run_at = cron.next_from_now();
            }
        }
        job.updated_at = Utc::now();
        Template::for_job(&job)?.check(JobShape::of(&job))?;

        if let Some(existing) = self.store.get_job(&job.job_id).await? {
            if existing.script_name != job.script_name {
                return Err(ChrononError::ScriptMismatch {
                    expected: existing.script_name,
                    actual: job.script_name,
                    job_name: job.job_name,
                });
            }
            if existing.current_revision != job.current_revision {
                let revision = JobRevision::new(
                    &job.job_id,
                    job.current_revision,
                    job.actor_json.clone(),
                    serde_json::to_value(&job)?,
                );
                self.store.append_revision(&revision).await?;
            }
        } else {
            // Reject a taken name before writing revision 1, so a refused upsert leaves no
            // revision behind for a job that was never stored.
            if let Some(holder) = self.store.get_job_by_name(&job.job_name).await? {
                return Err(ChrononError::JobNameTaken {
                    job_name: job.job_name,
                    existing_job_id: holder.job_id,
                });
            }
            let revision = JobRevision::new(
                &job.job_id,
                1,
                job.actor_json.clone(),
                serde_json::to_value(&job)?,
            );
            self.store.append_revision(&revision).await?;
        }

        self.store.upsert_job(&job).await
    }

    /// Delete a job and its revisions. Returns `false` when no job has `job_id`.
    ///
    /// The job's name becomes free for a new job. Runs already recorded stay as history;
    /// queued runs are not canceled.
    pub async fn delete_job(&self, job_id: &str) -> Result<bool> {
        self.store.delete_job(job_id).await
    }

    /// Load a job by stable `job_id`.
    pub async fn get_job(&self, job_id: &str) -> Option<Job> {
        self.store.get_job(job_id).await.ok().flatten()
    }

    /// Load a job by human-readable `job_name`.
    pub async fn get_job_by_name(&self, job_name: &str) -> Option<Job> {
        self.store.get_job_by_name(job_name).await.ok().flatten()
    }

    /// All jobs in the store.
    ///
    /// # Errors
    ///
    /// Returns a storage error when the underlying store fails.
    pub async fn list_jobs(&self) -> Result<Vec<Job>> {
        self.store.list_jobs().await
    }

    /// Disable scheduling for `job_id` without deleting the row.
    pub async fn pause_job(&self, job_id: &str) -> Result<()> {
        self.store.pause_job(job_id).await
    }

    /// Re-enable scheduling for `job_id`.
    pub async fn resume_job(&self, job_id: &str) -> Result<()> {
        self.store.resume_job(job_id).await
    }

    /// Paginated run listing with optional `job_id` and status string filters.
    ///
    /// Newest first (`scheduled_for`, then `run_id`, both descending). Unrecognized status
    /// strings are ignored (no filter).
    pub async fn list_runs(
        &self,
        job_id: Option<&str>,
        status: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Run>> {
        let status_filter = status.and_then(parse_run_status);
        self.store
            .list_runs_filtered(job_id, status_filter, offset, limit)
            .await
    }

    /// Keyset run listing: up to `limit` runs that sort after `after`, newest first.
    ///
    /// Pass the [`RunKey`] of the last run on a page to get the next one; `None` starts at the
    /// newest run. Ordering, tie-break, and behavior under concurrent inserts follow
    /// [`SchedulerStore::list_runs_after`]. Unrecognized status strings are ignored (no
    /// filter), as in [`Self::list_runs`].
    ///
    /// # Errors
    ///
    /// Returns a storage error when the underlying store fails.
    pub async fn list_runs_after(
        &self,
        job_id: Option<&str>,
        status: Option<&str>,
        after: Option<&RunKey>,
        limit: usize,
    ) -> Result<Vec<Run>> {
        let status_filter = status.and_then(parse_run_status);
        self.store
            .list_runs_after(job_id, status_filter, after, limit)
            .await
    }

    /// Load a single run by `run_id`.
    pub async fn get_run(&self, run_id: &str) -> Result<Option<Run>> {
        self.store.get_run(run_id).await
    }

    /// Child sets spawned by `run_id`, oldest first, with their settle counters.
    ///
    /// # Errors
    ///
    /// Returns a storage error when the underlying store fails.
    pub async fn list_child_sets(&self, run_id: &str) -> Result<Vec<ChildSet>> {
        self.store.list_child_sets_for_run(run_id).await
    }

    /// One page of a child set's runs (every attempt), ordered by place in the set, then
    /// attempt.
    ///
    /// # Errors
    ///
    /// Returns a storage error when the underlying store fails.
    pub async fn list_set_runs(
        &self,
        set_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Run>> {
        self.store.list_runs_in_set(set_id, offset, limit).await
    }

    /// Revision history for `job_id`, oldest first per store ordering.
    pub async fn list_revisions(&self, job_id: &str) -> Result<Vec<JobRevision>> {
        self.store.list_revisions(job_id).await
    }

    /// Enqueue an immediate run using the job's stored `params_json`.
    ///
    /// Returns the new `run_id`. The run waits as `Queued` until the job has a free slot
    /// ([`Job::concurrency`](chronon_core::Job::concurrency)).
    ///
    /// Manual jobs ([`ScheduleKind::Manual`]) are never due for the tick loop; use this
    /// (or HTTP `POST /jobs/run_now`) to trigger them. Works for any schedule kind.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use chronon_backend_mem::InMemorySchedulerStore;
    /// use chronon_core::{Job, ScheduleKind};
    /// use chronon_runtime::CoordinatorService;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> chronon_core::Result<()> {
    /// let coordinator = CoordinatorService::new(Arc::new(InMemorySchedulerStore::new()));
    /// let mut job = Job::new("probe", "noop");
    /// job.schedule_kind = ScheduleKind::Manual;
    /// coordinator.upsert_job(job.clone()).await?;
    /// let run_id = coordinator.run_now(&job.job_id).await?;
    /// assert!(!run_id.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Runnable sample: `cargo run -p uf-chronon --example run_now --features mem`.
    ///
    /// # Errors
    ///
    /// - [`ChrononError::JobNotFound`] when no job has `job_id`.
    /// - [`ChrononError::Busy`] when every slot of the job is taken and its
    ///   [`Job::on_busy`](chronon_core::Job::on_busy) is
    ///   [`OnBusy::Skip`](chronon_core::OnBusy::Skip). With `QueueOne` or `Queue` the run is
    ///   enqueued and waits for a slot.
    /// - Store errors from reading the job, counting its runs, or creating the run.
    pub async fn run_now(&self, job_id: &str) -> Result<String> {
        self.run_now_with_params(job_id, None).await
    }

    /// Enqueue an immediate run, optionally overriding params JSON.
    ///
    /// # Errors
    ///
    /// Same as [`Self::run_now`].
    pub async fn run_now_with_params(
        &self,
        job_id: &str,
        params_override: Option<Value>,
    ) -> Result<String> {
        self.run_now_with_params_and_actor(job_id, params_override, None)
            .await
    }

    /// Enqueue an immediate run with optional params and actor snapshot overrides.
    ///
    /// The run's values are filled ([`RunTrigger::Manual`]) and stored, and the params (the
    /// override or the job's) are resolved against them as a [`Template`]. A params template
    /// naming a value the run doesn't have fails with [`ChrononError::Template`].
    ///
    /// When `actor_override` is `Some`, it is written onto the run (user-triggered
    /// enqueue). When `None`, the job's stored `actor_json` is used (autonomous /
    /// default jobs typically System).
    ///
    /// # Errors
    ///
    /// Same as [`Self::run_now`].
    pub async fn run_now_with_params_and_actor(
        &self,
        job_id: &str,
        params_override: Option<Value>,
        actor_override: Option<Value>,
    ) -> Result<String> {
        let Some(job) = self.store.get_job(job_id).await? else {
            return Err(ChrononError::JobNotFound(job_id.to_string()));
        };
        crate::claim::check_run_now(&self.store, &job).await?;
        let now = Utc::now();
        let mut run = Run::for_job(&job.job_id, &job.script_name, now);
        run.actor_json = actor_override.unwrap_or_else(|| job.actor_json.clone());
        let params = params_override.unwrap_or_else(|| job.params_json.clone());
        fill_new_run(&mut run, &job, RunTrigger::Manual, &params)?;
        run.pool_id = Some(job_execution_pool_id(&job));
        let run_id = run.run_id.clone();
        self.store.create_run(&run).await?;
        Ok(run_id)
    }
}

impl CoordinatorService {
    /// Progress of the shard set a run belongs to: pass the sharded parent run's id or one of
    /// its shard runs' ids. `None` when the run has no shard set.
    pub async fn get_shard_set(&self, run_id: &str) -> Result<Option<ShardSetSummary>> {
        sharding::summary_for_run(&self.store, run_id).await
    }

    /// One page of a shard set's runs, newest first, retries included. Pass the
    /// [`RunKey`] of the last run of a page to get the next one.
    pub async fn list_shard_runs(
        &self,
        set_id: &str,
        after: Option<&RunKey>,
        limit: usize,
    ) -> Result<Vec<Run>> {
        self.store.list_runs_for_set(set_id, after, limit).await
    }

    /// Pause a shard set: shards already running finish, and no new range is handed out.
    ///
    /// # Errors
    ///
    /// [`ChrononError::ParamError`] when no set has `set_id`.
    pub async fn pause_set(&self, set_id: &str) -> Result<()> {
        sharding::pause_set(&self.store, set_id).await
    }

    /// Resume a paused shard set. Every shard that failed is queued again and starts from its
    /// last checkpoint; then ranges are handed out as slots free up.
    ///
    /// # Errors
    ///
    /// [`ChrononError::ParamError`] when no set has `set_id`, or its parent run has already
    /// ended (for example after `OnShardFailure::Stop`).
    pub async fn resume_set(&self, set_id: &str) -> Result<()> {
        sharding::resume_set(&self.store, set_id).await
    }

    /// The cursor fields a sharded job can walk, with whether each is indexed and its bounds
    /// today, sorted by field. Empty when no sources were given (see
    /// [`Self::with_cursor_sources`]).
    ///
    /// # Errors
    ///
    /// The first error a [`CursorSource`](chronon_core::CursorSource) returns for its bounds.
    pub async fn cursor_fields(&self) -> Result<Vec<CursorFieldInfo>> {
        self.cursor_sources.describe().await
    }
}

fn parse_run_status(s: &str) -> Option<RunStatus> {
    match s.to_ascii_lowercase().as_str() {
        "queued" => Some(RunStatus::Queued),
        "claimed" => Some(RunStatus::Claimed),
        "running" => Some(RunStatus::Running),
        "success" => Some(RunStatus::Success),
        "failed" => Some(RunStatus::Failed),
        "canceled" => Some(RunStatus::Canceled),
        "timeout" => Some(RunStatus::Timeout),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronon_backend_mem::InMemorySchedulerStore;

    #[tokio::test]
    async fn upsert_and_run_now() {
        let store = Arc::new(InMemorySchedulerStore::new());
        let svc = CoordinatorService::new(store);
        let job = Job::new("j1", "script_a");
        svc.upsert_job(job.clone()).await.unwrap();
        let run_id = svc.run_now(&job.job_id).await.unwrap();
        assert_ne!(run_id, "");
    }

    struct Ids;

    #[async_trait::async_trait]
    impl chronon_core::CursorSource for Ids {
        async fn bounds(
            &self,
            _field: &str,
        ) -> Result<Option<(serde_json::Value, serde_json::Value)>> {
            Ok(Some((serde_json::json!(1), serde_json::json!(600_000))))
        }
        fn is_indexed(&self, field: &str) -> bool {
            field == "Photo.id"
        }
    }

    #[tokio::test]
    async fn cursor_fields_lists_registered_sources() {
        let svc = CoordinatorService::new(Arc::new(InMemorySchedulerStore::new()));
        assert_eq!(svc.cursor_fields().await.unwrap(), Vec::new());
        let mut sources = CursorSources::new();
        sources.insert("Photo.id", Arc::new(Ids));
        sources.insert("Photo.uploaded_at", Arc::new(Ids));
        let svc = svc.with_cursor_sources(Arc::new(sources));
        let fields = svc.cursor_fields().await.unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].field, "Photo.id");
        assert!(fields[0].indexed);
        assert!(!fields[1].indexed);
        assert_eq!(
            fields[0].bounds,
            Some((serde_json::json!(1), serde_json::json!(600_000)))
        );
    }

    /// A manual job with `concurrency` 1 and one run already claimed by `w1`.
    async fn full_job(svc: &CoordinatorService, on_busy: chronon_core::OnBusy) -> Job {
        let mut job = Job::new(format!("full-{on_busy:?}"), "noop");
        job.schedule_kind = chronon_core::ScheduleKind::Manual;
        job.on_busy = on_busy;
        svc.upsert_job(job.clone()).await.unwrap();
        svc.run_now(&job.job_id).await.unwrap();
        let claimed = svc
            .store()
            .claim_next_queued("general", "w1", Utc::now(), 60)
            .await
            .unwrap();
        assert!(claimed.is_some());
        job
    }

    #[tokio::test]
    async fn run_now_on_full_skip_job_is_busy_sad() {
        let svc = CoordinatorService::new(Arc::new(InMemorySchedulerStore::new()));
        let job = full_job(&svc, chronon_core::OnBusy::Skip).await;
        let err = svc.run_now(&job.job_id).await.unwrap_err();
        assert!(
            matches!(err, ChrononError::Busy { ref job_id, active: 1, limit: 1 } if *job_id == job.job_id),
            "{err:?}"
        );
        assert_eq!(
            svc.store()
                .list_runs_for_job(&job.job_id, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn run_now_on_full_queue_job_waits_for_slot_happy() {
        for on_busy in [chronon_core::OnBusy::Queue, chronon_core::OnBusy::QueueOne] {
            let svc = CoordinatorService::new(Arc::new(InMemorySchedulerStore::new()));
            let job = full_job(&svc, on_busy).await;
            let store = svc.store();
            let waiting = svc.run_now(&job.job_id).await.unwrap();
            assert!(
                store
                    .claim_next_queued("general", "w2", Utc::now(), 60)
                    .await
                    .unwrap()
                    .is_none(),
                "the queued run must wait while the slot is taken"
            );
            let mut first = store
                .list_runs_for_job(&job.job_id, 10)
                .await
                .unwrap()
                .into_iter()
                .find(|r| r.status == RunStatus::Claimed)
                .unwrap();
            first.complete();
            store.update_run(&first).await.unwrap();
            let claimed = store
                .claim_next_queued("general", "w2", Utc::now(), 60)
                .await
                .unwrap()
                .expect("slot freed");
            assert_eq!(claimed.run_id, waiting);
        }
    }

    #[tokio::test]
    async fn upsert_rejects_taken_name_without_revision_sad() {
        let store = Arc::new(InMemorySchedulerStore::new());
        let svc = CoordinatorService::new(store.clone());
        let first = Job::new("feed-sync", "script_a");
        svc.upsert_job(first.clone()).await.unwrap();

        let second = Job::new("feed-sync", "script_a");
        let err = svc.upsert_job(second.clone()).await.unwrap_err();
        assert!(matches!(
            err,
            ChrononError::JobNameTaken { ref existing_job_id, .. } if *existing_job_id == first.job_id
        ));
        assert_eq!(svc.list_jobs().await.unwrap().len(), 1);
        assert!(store
            .list_revisions(&second.job_id)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn delete_job_frees_name_happy() {
        let store = Arc::new(InMemorySchedulerStore::new());
        let svc = CoordinatorService::new(store);
        let first = Job::new("feed-sync", "script_a");
        svc.upsert_job(first.clone()).await.unwrap();

        assert!(svc.delete_job(&first.job_id).await.unwrap());
        assert!(!svc.delete_job(&first.job_id).await.unwrap());

        let second = Job::new("feed-sync", "script_a");
        svc.upsert_job(second.clone()).await.unwrap();
        let by_name = svc.get_job_by_name("feed-sync").await.unwrap();
        assert_eq!(by_name.job_id, second.job_id);
    }
}
