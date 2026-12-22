//! Fluent builder for constructing [`Job`](chronon_core::Job) rows (preferred schedule entry point).
//!
//! Owns cron/run-once/manual scheduling, params, pool/region, retry/misfire policy, and optional
//! opaque [`Job::actor_json`](chronon_core::Job::actor_json). Does **not** own Valence identity or
//! persistence — hosts snapshot actors and upsert via `CoordinatorService`,
//! `RemoteCoordinatorClient`, or an L1 coordinator backend.
//!
//! Prefer this over seeding with [`ScriptHandle::job`](chronon_core::ScriptHandle::job) /
//! [`job_with_params`](chronon_core::ScriptHandle::job_with_params) and mutating schedule fields
//! by hand.
//!
//! # Examples
//!
//! ```
//! use chronon_core::ScriptHandle;
//! use chronon_scheduler::JobBuilder;
//! use serde::Serialize;
//!
//! #[derive(Serialize)]
//! struct NightlyParams {
//!     retention_days: u32,
//! }
//!
//! let handle = ScriptHandle::<NightlyParams>::new("nightly_cleanup");
//! let job = JobBuilder::new(&handle)
//!     .name("nightly-cleanup")
//!     .cron("0 0 * * * *")?
//!     .timezone("UTC")
//!     .params(NightlyParams {
//!         retention_days: 7,
//!     })
//!     .with_actor_json(serde_json::json!({ "Service": { "name": "ops" } }))
//!     .build()?;
//!
//! assert_eq!(job.script_name, "nightly_cleanup");
//! assert!(job.next_run_at.is_some());
//! # Ok::<(), chronon_core::ChrononError>(())
//! ```

use chrono::{DateTime, Utc};
use chronon_core::{
    ChildPolicy, ChrononError, Job, JobShape, MisfirePolicy, OnBusy, Result, RetryPolicy,
    ScheduleKind, ScriptHandle, Sharding, Template,
};
use serde::Serialize;
use serde_json::Value;

use crate::CronExpr;

/// Fluent builder for a scheduled [`Job`].
///
/// Requires [`Self::name`] before [`Self::build`]. Identity is optional via
/// [`Self::with_actor_json`] (default remains [`Job::new`](chronon_core::Job::new)'s `Null`).
///
/// # Errors
///
/// Fallible setters and [`Self::build`] return [`ChrononError`] variants documented on each method.
/// Error messages must not embed full `actor_json` or `params_json` payloads.
#[must_use = "build the Job with JobBuilder::build"]
pub struct JobBuilder<P> {
    script_name: &'static str,
    job_name: Option<String>,
    actor_json: Option<Value>,
    params: Option<P>,
    params_template: Option<Value>,
    cron_expr: Option<String>,
    timezone: Option<String>,
    run_once_at: Option<DateTime<Utc>>,
    schedule_kind: ScheduleKind,
    enabled: bool,
    pool: Option<String>,
    region: Option<String>,
    concurrency: i32,
    on_busy: OnBusy,
    timeout_ms: Option<i64>,
    retry_policy: RetryPolicy,
    misfire_policy: MisfirePolicy,
    sharding: Option<Sharding>,
    child_policy: Option<ChildPolicy>,
}

impl<P> JobBuilder<P>
where
    P: Serialize,
{
    /// Create a new job builder for the given script handle.
    pub fn new(handle: &ScriptHandle<P>) -> Self {
        Self {
            script_name: handle.name(),
            job_name: None,
            actor_json: None,
            params: None,
            params_template: None,
            cron_expr: None,
            timezone: None,
            run_once_at: None,
            schedule_kind: ScheduleKind::Cron,
            enabled: true,
            pool: None,
            region: None,
            concurrency: 1,
            on_busy: OnBusy::default(),
            timeout_ms: None,
            retry_policy: RetryPolicy::default(),
            misfire_policy: MisfirePolicy::default(),
            sharding: None,
            child_policy: None,
        }
    }

    /// Set the job name (unique per deployment).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.job_name = Some(name.into());
        self
    }

    /// Set opaque identity JSON persisted on [`Job::actor_json`](chronon_core::Job::actor_json).
    ///
    /// Use an identity snapshot only — do not store secrets. Unified Field hosts with Valence
    /// should prefer L1 `chronon_coordinator::JobBuilder::with_valence` instead.
    pub fn with_actor_json(mut self, actor_json: Value) -> Self {
        self.actor_json = Some(actor_json);
        self
    }

    /// Set the job's params as raw JSON with `{name}` run-value placeholders.
    ///
    /// Sets the same [`Job::params_json`](chronon_core::Job::params_json) as `params`, and wins
    /// over it when both are set. Each run resolves the placeholders when it's created; see
    /// [`chronon_core::template`]. [`Self::build`] checks the template against the job's shape.
    ///
    /// ```
    /// use chronon_core::ScriptHandle;
    /// use chronon_scheduler::JobBuilder;
    /// use serde_json::json;
    ///
    /// let handle = ScriptHandle::<serde_json::Value>::new("export");
    /// let job = JobBuilder::new(&handle)
    ///     .name("nightly-export")
    ///     .manual()
    ///     .params_template(json!({"tag": "{job.name}-{run.attempt}"}))
    ///     .build()?;
    /// assert_eq!(job.params_json["tag"], "{job.name}-{run.attempt}");
    /// # Ok::<(), chronon_core::ChrononError>(())
    /// ```
    pub fn params_template(mut self, template: Value) -> Self {
        self.params_template = Some(template);
        self
    }

    /// Set the cron schedule.
    ///
    /// # Errors
    ///
    /// Returns [`ChrononError::InvalidCron`] when `expr` is not a valid cron expression.
    pub fn cron(mut self, expr: &str) -> Result<Self> {
        CronExpr::parse(expr, None)?;
        self.cron_expr = Some(expr.to_string());
        self.schedule_kind = ScheduleKind::Cron;
        Ok(self)
    }

    /// Set the timezone for cron evaluation.
    pub fn timezone(mut self, tz: impl Into<String>) -> Self {
        self.timezone = Some(tz.into());
        self
    }

    /// Schedule a one-time execution at the specified time.
    pub fn run_once_at(mut self, at: DateTime<Utc>) -> Self {
        self.run_once_at = Some(at);
        self.schedule_kind = ScheduleKind::RunOnce;
        self
    }

    /// Set the job to manual-only (no automatic scheduling).
    pub fn manual(mut self) -> Self {
        self.schedule_kind = ScheduleKind::Manual;
        self
    }

    /// Make this a child job of `parent_job_id`: never due on its own, runs are spawned by
    /// runs of the parent job (`ctx.children(name).spawn(..)`).
    ///
    /// A child job always queues when its Runs at once is full: [`Self::build`] sets
    /// [`OnBusy::Queue`] whatever [`Self::on_busy`] said, so no spawned child is dropped.
    pub fn child_of(mut self, parent_job_id: impl Into<String>) -> Self {
        self.schedule_kind = ScheduleKind::Child {
            parent_job_id: parent_job_id.into(),
        };
        self
    }

    /// Set how this child job's sets relate to the parent run that spawns them: whether the
    /// parent waits, what a failed child does, what a parent retry does, the `then` job, and
    /// who each child runs as. Only valid with [`Self::child_of`].
    ///
    /// ```
    /// use chronon_core::{ChildPolicy, OnBusy, OnChildFailure, ScriptHandle};
    /// use chronon_scheduler::JobBuilder;
    ///
    /// let handle = ScriptHandle::<()>::new("reindex_part");
    /// let job = JobBuilder::new(&handle)
    ///     .name("reindex-part")
    ///     .child_of("reindex-job-id")
    ///     .concurrency(5)
    ///     .children(ChildPolicy {
    ///         on_child_failure: OnChildFailure::FailParent,
    ///         ..ChildPolicy::default()
    ///     })
    ///     .build()
    ///     .unwrap();
    /// assert_eq!(job.on_busy, OnBusy::Queue);
    /// assert_eq!(job.child_policy().on_child_failure, OnChildFailure::FailParent);
    /// ```
    pub fn children(mut self, policy: ChildPolicy) -> Self {
        self.child_policy = Some(policy);
        self
    }

    /// Set the script parameters.
    pub fn params(mut self, params: P) -> Self {
        self.params = Some(params);
        self
    }

    /// Set the execution pool (for distributed mode).
    pub fn pool(mut self, pool: impl Into<String>) -> Self {
        self.pool = Some(pool.into());
        self
    }

    /// Set the target region (for distributed mode).
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    /// Set maximum concurrent runs.
    ///
    /// Enforced when a worker claims a run: a queued run of a full job waits until a run
    /// of the same job finishes.
    pub const fn concurrency(mut self, max: i32) -> Self {
        self.concurrency = max;
        self
    }

    /// Set what happens when every slot is busy: a tick or Run now finds
    /// [`Self::concurrency`] runs already going. Defaults to [`OnBusy::Skip`].
    ///
    /// ```
    /// use chronon_core::{OnBusy, ScriptHandle};
    /// use chronon_scheduler::JobBuilder;
    ///
    /// let handle = ScriptHandle::<()>::new("sync");
    /// let job = JobBuilder::new(&handle)
    ///     .name("sync")
    ///     .manual()
    ///     .concurrency(2)
    ///     .on_busy(OnBusy::Queue)
    ///     .build()
    ///     .unwrap();
    /// assert_eq!(job.on_busy, OnBusy::Queue);
    /// ```
    pub const fn on_busy(mut self, on_busy: OnBusy) -> Self {
        self.on_busy = on_busy;
        self
    }

    /// Set execution timeout in milliseconds.
    pub const fn timeout_ms(mut self, ms: i64) -> Self {
        self.timeout_ms = Some(ms);
        self
    }

    /// Set the retry policy for failed runs.
    pub const fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Set the misfire policy for missed runs.
    pub const fn misfire_policy(mut self, policy: MisfirePolicy) -> Self {
        self.misfire_policy = policy;
        self
    }

    /// Make this a sharded job: each run walks `sharding.cursor` in ranges of
    /// `rows_per_shard`, one shard run per range, with at most [`Self::concurrency`] shards
    /// queued or running at once. Sharded jobs always queue when their slots are busy
    /// ([`OnBusy::Queue`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use chronon_core::{Cursor, CursorOrder, OnBusy, OnShardFailure, ScriptHandle, Sharding};
    /// use chronon_scheduler::JobBuilder;
    ///
    /// let handle = ScriptHandle::<()>::new("hash_photos");
    /// let job = JobBuilder::new(&handle)
    ///     .name("backfill-photo-hashes")
    ///     .manual()
    ///     .concurrency(4)
    ///     .sharded(Sharding {
    ///         cursor: Cursor { field: "Photo.id".into(), order: CursorOrder::Ascending },
    ///         rows_per_shard: 5_000,
    ///         checkpoint_every: 500,
    ///         on_shard_failure: OnShardFailure::PauseAfterRetries,
    ///     })
    ///     .build()?;
    /// assert_eq!(job.on_busy, OnBusy::Queue);
    /// assert_eq!(job.sharding()?.unwrap().rows_per_shard, 5_000);
    /// # Ok::<(), chronon_core::ChrononError>(())
    /// ```
    pub fn sharded(mut self, sharding: Sharding) -> Self {
        self.sharding = Some(sharding);
        self
    }

    /// Disable the job (it won't run until enabled).
    pub const fn disabled(mut self) -> Self {
        self.enabled = false;
        self
    }

    /// Build the final [`Job`] payload.
    ///
    /// # Errors
    ///
    /// - [`ChrononError::ParamError`] when [`Self::name`] was not set
    /// - [`ChrononError::InvalidCron`] / [`ChrononError::InvalidTimezone`] when cron fields are invalid
    /// - [`ChrononError::ParamError`] when params fail to serialize
    /// - [`ChrononError::Template`] when the params hold a malformed `{name}` placeholder, an
    ///   unknown run value, or one the job's shape can't have
    /// - [`ChrononError::ParamError`] when a [`Sharding`] has `rows_per_shard` of 0
    /// - [`ChrononError::ParamError`] when [`Self::children`] is set on a job that isn't a
    ///   [`Self::child_of`] job
    pub fn build(self) -> Result<Job> {
        let job_name = self
            .job_name
            .ok_or_else(|| ChrononError::ParamError("job name is required".to_string()))?;

        let params_json = match (self.params_template, self.params) {
            (Some(template), _) => template,
            (None, Some(p)) => serde_json::to_value(&p)?,
            (None, None) => Value::Object(serde_json::Map::default()),
        };

        let actor_json = self.actor_json.unwrap_or(Value::Null);

        let cron_expr = match self.schedule_kind {
            ScheduleKind::Cron => self
                .cron_expr
                .as_deref()
                .map(|expr| CronExpr::parse(expr, self.timezone.as_deref()))
                .transpose()?,
            ScheduleKind::Manual | ScheduleKind::RunOnce | ScheduleKind::Child { .. } => None,
        };

        let next_run_at = match self.schedule_kind {
            ScheduleKind::Cron => cron_expr.as_ref().and_then(CronExpr::next_from_now),
            ScheduleKind::RunOnce => self.run_once_at,
            ScheduleKind::Manual | ScheduleKind::Child { .. } => None,
        };

        let mut job = Job::new(&job_name, self.script_name);
        job.enabled = self.enabled;
        job.schedule_kind = self.schedule_kind;
        job.cron_expr = cron_expr.map(|cron| cron.expression().to_string());
        job.timezone = self.timezone;
        job.run_once_at = self.run_once_at;
        job.pool = self.pool;
        job.region = self.region;
        job.actor_json = actor_json;
        job.params_json = params_json;
        job.concurrency = self.concurrency;
        job.on_busy = self.on_busy;
        if let ScheduleKind::Child { .. } = job.schedule_kind {
            job.on_busy = OnBusy::Queue;
            job.set_child_policy(&self.child_policy.unwrap_or_default());
        } else if self.child_policy.is_some() {
            return Err(ChrononError::ParamError(
                "a child policy needs a child job (child_of)".to_string(),
            ));
        }
        job.timeout_ms = self.timeout_ms;
        job.retry_policy_json = serde_json::to_value(&self.retry_policy)?;
        job.misfire_policy_json = serde_json::to_value(&self.misfire_policy)?;
        job.next_run_at = next_run_at;
        job.current_revision = 1;
        if let Some(sharding) = &self.sharding {
            if sharding.rows_per_shard == 0 {
                return Err(ChrononError::ParamError(
                    "rows_per_shard must be at least 1".to_string(),
                ));
            }
            job.set_sharding(sharding);
            job.on_busy = OnBusy::Queue;
        }
        Template::for_job(&job)?.check(JobShape::of(&job))?;

        Ok(job)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use chronon_core::{ChildActor, OnChildFailure, ParentWaits};

    #[test]
    fn child_of_forces_queue_and_stores_the_policy() {
        let handle = ScriptHandle::<()>::new("part");
        let policy = ChildPolicy {
            parent_waits: ParentWaits::Never,
            on_child_failure: OnChildFailure::StopSiblings,
            then: Some("report".into()),
            actor: ChildActor::ServiceUser("svc".into()),
            ..ChildPolicy::default()
        };
        let job = JobBuilder::new(&handle)
            .name("part")
            .on_busy(OnBusy::Skip)
            .child_of("parent-id")
            .children(policy.clone())
            .build()
            .expect("build");
        assert_eq!(job.on_busy, OnBusy::Queue);
        assert_eq!(job.child_policy(), policy);

        let plain = JobBuilder::new(&handle)
            .name("part")
            .child_of("parent-id")
            .build()
            .expect("build");
        assert_eq!(plain.child_policy(), ChildPolicy::default());
        assert!(plain.parent_limits_json.is_some());
    }

    #[test]
    fn children_without_child_of_is_refused() {
        let handle = ScriptHandle::<()>::new("part");
        let err = JobBuilder::new(&handle)
            .name("part")
            .manual()
            .children(ChildPolicy::default())
            .build()
            .unwrap_err();
        assert!(matches!(err, ChrononError::ParamError(_)));
    }

    #[test]
    fn build_cron_sets_schedule_and_next_run() {
        let handle = ScriptHandle::<()>::new("nightly_cleanup");
        let job = JobBuilder::new(&handle)
            .name("nightly-cleanup")
            .cron("0 0 * * * *")
            .expect("cron")
            .timezone("UTC")
            .build()
            .expect("build");
        assert_eq!(job.script_name, "nightly_cleanup");
        assert_eq!(job.job_name, "nightly-cleanup");
        assert_eq!(job.schedule_kind, ScheduleKind::Cron);
        assert_eq!(job.cron_expr.as_deref(), Some("0 0 * * * *"));
        assert!(job.next_run_at.is_some());
        assert!(job.actor_json.is_null());
    }

    #[test]
    fn build_on_busy_round_trips() {
        let handle = ScriptHandle::<()>::new("busy");
        let default = JobBuilder::new(&handle)
            .name("busy-default")
            .manual()
            .build()
            .expect("build");
        assert_eq!(default.on_busy, OnBusy::Skip);
        for on_busy in [OnBusy::Skip, OnBusy::QueueOne, OnBusy::Queue] {
            let job = JobBuilder::new(&handle)
                .name("busy")
                .manual()
                .on_busy(on_busy)
                .build()
                .expect("build");
            assert_eq!(job.on_busy, on_busy);
        }
    }

    #[test]
    fn build_run_once_sets_next_run_at() {
        let at = Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();
        let handle = ScriptHandle::<()>::new("once");
        let job = JobBuilder::new(&handle)
            .name("once-job")
            .run_once_at(at)
            .build()
            .expect("build");
        assert_eq!(job.schedule_kind, ScheduleKind::RunOnce);
        assert_eq!(job.next_run_at, Some(at));
        assert!(job.cron_expr.is_none());
    }

    #[test]
    fn build_child_of_sets_parent_and_no_schedule() {
        let handle = ScriptHandle::<()>::new("part");
        let job = JobBuilder::new(&handle)
            .name("part-job")
            .child_of("parent-job-id")
            .build()
            .expect("build");
        assert_eq!(
            job.schedule_kind,
            ScheduleKind::Child {
                parent_job_id: "parent-job-id".into()
            }
        );
        assert!(job.next_run_at.is_none());
        assert!(job.cron_expr.is_none());
    }

    #[test]
    fn build_manual_clears_automatic_schedule() {
        let handle = ScriptHandle::<()>::new("manual");
        let job = JobBuilder::new(&handle)
            .name("manual-job")
            .manual()
            .build()
            .expect("build");
        assert_eq!(job.schedule_kind, ScheduleKind::Manual);
        assert!(job.next_run_at.is_none());
        assert!(job.cron_expr.is_none());
    }

    #[test]
    fn build_params_serialized() {
        #[derive(Serialize)]
        struct Params {
            n: u32,
        }
        let handle = ScriptHandle::<Params>::new("demo");
        let job = JobBuilder::new(&handle)
            .name("demo-job")
            .manual()
            .params(Params { n: 3 })
            .build()
            .expect("build");
        assert_eq!(job.params_json["n"], 3);
    }

    #[test]
    fn params_template_is_checked_at_build() {
        let handle = ScriptHandle::<Value>::new("demo");
        let job = JobBuilder::new(&handle)
            .name("demo-job")
            .cron("0 0 * * * *")
            .expect("cron")
            .params_template(serde_json::json!({"tag": "{job.name}-{run.attempt}"}))
            .build()
            .expect("build");
        assert_eq!(job.params_json["tag"], "{job.name}-{run.attempt}");

        for bad in ["{child.index}", "{nope}", "{run.attempt"] {
            let err = JobBuilder::new(&handle)
                .name("demo-job")
                .manual()
                .params_template(serde_json::json!({"i": bad}))
                .build()
                .unwrap_err();
            assert!(
                matches!(err, ChrononError::Template { ref param, .. } if param == "i"),
                "{bad}: {err}"
            );
        }
    }

    #[test]
    fn build_with_actor_json_round_trip() {
        let actor = serde_json::json!({ "Service": { "name": "ops" } });
        let handle = ScriptHandle::<()>::new("probe");
        let job = JobBuilder::new(&handle)
            .name("probe")
            .manual()
            .with_actor_json(actor.clone())
            .build()
            .expect("build");
        assert_eq!(job.actor_json, actor);
    }

    #[test]
    fn build_missing_name_is_param_error() {
        let handle = ScriptHandle::<()>::new("probe");
        let err = JobBuilder::new(&handle).manual().build().unwrap_err();
        match err {
            ChrononError::ParamError(msg) => assert!(msg.contains("job name")),
            other => panic!("expected ParamError, got {other}"),
        }
    }

    #[test]
    fn cron_invalid_expr_is_invalid_cron() {
        let handle = ScriptHandle::<()>::new("probe");
        let Err(err) = JobBuilder::new(&handle).cron("not-a-cron") else {
            panic!("expected InvalidCron");
        };
        assert!(matches!(err, ChrononError::InvalidCron(_)));
    }

    fn photo_sharding(rows_per_shard: u32) -> Sharding {
        Sharding {
            cursor: chronon_core::Cursor {
                field: "Photo.id".into(),
                order: chronon_core::CursorOrder::Descending,
            },
            rows_per_shard,
            checkpoint_every: 100,
            on_shard_failure: chronon_core::OnShardFailure::Stop,
        }
    }

    #[test]
    fn sharded_stores_settings_and_queues() {
        let handle = ScriptHandle::<()>::new("hash_photos");
        let job = JobBuilder::new(&handle)
            .name("backfill")
            .manual()
            .sharded(photo_sharding(5_000))
            .build()
            .unwrap();
        assert_eq!(job.on_busy, OnBusy::Queue);
        assert_eq!(job.sharding().unwrap(), Some(photo_sharding(5_000)));
    }

    #[test]
    fn sharded_rejects_zero_rows_per_shard() {
        let handle = ScriptHandle::<()>::new("hash_photos");
        let err = JobBuilder::new(&handle)
            .name("backfill")
            .manual()
            .sharded(photo_sharding(0))
            .build()
            .unwrap_err();
        assert!(matches!(err, ChrononError::ParamError(_)));
    }
}
