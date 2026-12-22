//! Job model - represents a scheduled job configuration.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How a [`Job`] becomes due for enqueue.
///
/// | Variant | Due via tick? | Required fields | Typical trigger |
/// |---------|---------------|-----------------|-----------------|
/// | [`Self::Cron`] | Yes | `cron_expr` (+ optional `timezone`) | Recurring schedules |
/// | [`Self::RunOnce`] | Yes | `next_run_at` or `run_once_at` | One-shot deferred work |
/// | [`Self::Manual`] | **No** | — | `CoordinatorService::run_now` or HTTP `POST /jobs/run_now` |
/// | [`Self::Child`] | **No** | `parent_job_id` | Spawned by a run of the parent job |
///
/// Prefer Chronon `JobBuilder` (`chronon_scheduler::JobBuilder`, re-exported from the
/// `chronon` / `uf-chronon` facade) to set schedule kind — `.cron` / `.run_once_at` /
/// `.manual` — rather than assigning these variants by hand. Persist via coordinator upsert;
/// cron next-fire is computed there when `schedule_kind == Cron`. See the `chronon` crate
/// getting-started §5.
///
/// # Examples
///
/// Persisted shape after a builder (or low-level field assignment):
///
/// ```
/// use chronon_core::ScheduleKind;
///
/// assert_eq!(ScheduleKind::Cron, ScheduleKind::default());
/// assert_ne!(ScheduleKind::Manual, ScheduleKind::RunOnce);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    /// Recurring cron schedule — set [`Job::cron_expr`] and optional [`Job::timezone`].
    #[default]
    Cron,
    /// One-time execution when [`Job::next_run_at`] / [`Job::run_once_at`] is due.
    RunOnce,
    /// Never due for the tick loop — enqueue only via `run_now` (in-process or HTTP).
    Manual,
    /// Never due for the tick loop — runs are spawned by a run of the parent job.
    Child {
        /// [`Job::job_id`] of the job whose runs spawn this job's runs.
        parent_job_id: String,
    },
}

/// What a run does when its job already has [`Job::concurrency`] runs claimed or running.
///
/// Stored on [`Job::on_busy`]. Rows written before this field existed load as [`Self::Skip`].
///
/// # Examples
///
/// ```
/// use chronon_core::OnBusy;
///
/// assert_eq!(OnBusy::default(), OnBusy::Skip);
/// assert_eq!(serde_json::to_value(OnBusy::QueueOne).unwrap(), "queue_one");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OnBusy {
    /// Drop the new run while every slot is busy.
    #[default]
    Skip,
    /// Keep at most one run waiting; drop further ones.
    QueueOne,
    /// Keep every run waiting until a slot frees up.
    Queue,
}

/// Direction a sharded job walks its cursor field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CursorOrder {
    /// From the lowest value up.
    #[default]
    Ascending,
    /// From the highest value down.
    Descending,
}

/// The field a sharded job walks, such as `Photo.id`, and the direction it walks it.
///
/// The field must be indexed and its values must never change; Chronon checks
/// [`CursorSource::is_indexed`](crate::CursorSource::is_indexed) when the job is saved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    /// Name a host registered a [`CursorSource`](crate::CursorSource) under.
    pub field: String,
    /// Walk direction.
    #[serde(default)]
    pub order: CursorOrder,
}

/// What a sharded job does once a shard has spent all its retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OnShardFailure {
    /// Record the failure and keep handing out ranges. The parent ends Failed.
    Continue,
    /// Stop handing out ranges; running shards finish. Resume the set to retry the failed
    /// shards from their checkpoints.
    #[default]
    PauseAfterRetries,
    /// Fail the parent and cancel the shards still queued.
    Stop,
}

/// Sharding settings for a job, stored in [`Job::sharding_json`].
///
/// A run of a sharded job doesn't run the script itself. It becomes the parent of a
/// [`ShardSet`](crate::ShardSet) and Chronon hands out ranges of `rows_per_shard` cursor values
/// as shard runs, keeping at most [`Job::concurrency`] of them queued or running.
///
/// # Examples
///
/// ```
/// use chronon_core::{Cursor, CursorOrder, Job, OnShardFailure, Sharding};
///
/// let mut job = Job::new("backfill-photo-hashes", "hash_photos");
/// job.set_sharding(&Sharding {
///     cursor: Cursor { field: "Photo.id".into(), order: CursorOrder::Ascending },
///     rows_per_shard: 5_000,
///     checkpoint_every: 500,
///     on_shard_failure: OnShardFailure::PauseAfterRetries,
/// });
/// assert_eq!(job.sharding().unwrap().unwrap().rows_per_shard, 5_000);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sharding {
    /// Field to walk.
    pub cursor: Cursor,
    /// Cursor values per shard. Must be at least 1.
    pub rows_per_shard: u32,
    /// How often a shard is expected to call `checkpoint`, in rows. Advisory.
    #[serde(default)]
    pub checkpoint_every: u32,
    /// What happens once a shard has spent its retries.
    #[serde(default)]
    pub on_shard_failure: OnShardFailure,
}

/// Maximum concurrent runs accepted for a single job (API / model clamp).
pub const MAX_JOB_CONCURRENCY: i32 = 1_000;

/// Maximum per-run timeout in milliseconds (24 hours).
pub const MAX_TIMEOUT_MS: i64 = 86_400_000;

/// Maximum additional retry attempts after the first execution.
pub const MAX_RETRY_ATTEMPTS: u32 = 100;

/// Maximum retry delay (base or cap) in milliseconds (24 hours).
pub const MAX_RETRY_DELAY_MS: u64 = 86_400_000;

/// Maximum page size for list APIs (jobs and runs).
pub const MAX_LIST_LIMIT: usize = 1_000;

/// Retry policy for failed or timed-out runs.
///
/// `max_attempts` is the number of **additional** retries after the first attempt
/// (attempt 1). `0` means no retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// Maximum number of retry attempts after the first execution.
    pub max_attempts: u32,

    /// Base delay between retries in milliseconds.
    pub base_delay_ms: u64,

    /// Exponential backoff multiplier (`1.0` = no backoff).
    pub backoff_multiplier: f64,

    /// Cap on delay in milliseconds; `0` means uncapped.
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 0,
            base_delay_ms: 0,
            backoff_multiplier: 1.0,
            max_delay_ms: 0,
        }
    }
}

impl RetryPolicy {
    /// Whether a failed attempt with this `attempt` number should schedule another run.
    pub fn should_retry(&self, attempt: i32) -> bool {
        attempt > 0 && (attempt as u32) <= self.max_attempts
    }

    /// Delay before the next attempt after `failed_attempt` finishes.
    pub fn delay_ms_after(&self, failed_attempt: i32) -> u64 {
        let exp = failed_attempt.saturating_sub(1).max(0);
        let raw = (self.base_delay_ms as f64) * self.backoff_multiplier.powi(exp);
        let ms = if raw.is_finite() && raw > 0.0 {
            raw.min(u64::MAX as f64) as u64
        } else {
            0
        };
        if self.max_delay_ms == 0 {
            ms
        } else {
            ms.min(self.max_delay_ms)
        }
    }

    /// Clamp retry knobs to production-safe ceilings ([`MAX_RETRY_ATTEMPTS`], [`MAX_RETRY_DELAY_MS`]).
    #[must_use]
    pub fn clamp_security_bounds(mut self) -> Self {
        self.max_attempts = self.max_attempts.min(MAX_RETRY_ATTEMPTS);
        self.base_delay_ms = self.base_delay_ms.min(MAX_RETRY_DELAY_MS);
        if self.max_delay_ms != 0 {
            self.max_delay_ms = self.max_delay_ms.min(MAX_RETRY_DELAY_MS);
        }
        if !self.backoff_multiplier.is_finite() || self.backoff_multiplier < 1.0 {
            self.backoff_multiplier = 1.0;
        }
        self
    }
}

/// Policy for handling missed scheduled fires at tick time.
///
/// When `max_misfire_window_secs == 0`, misfire gating is disabled (legacy: always enqueue).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MisfirePolicy {
    /// When true and within the misfire window, enqueue one coalesced run for the miss.
    pub run_immediately: bool,

    /// Max lateness (seconds) that still qualifies for misfire recovery; `0` disables gating.
    pub max_misfire_window_secs: u64,
}

/// Scheduled work unit: binds a **script name** to a [`ScheduleKind`] and params.
///
/// **Preferred construction:** Chronon `JobBuilder` (`chronon_scheduler::JobBuilder`,
/// re-exported from the `chronon` / `uf-chronon` facade) from a [`crate::ScriptHandle`],
/// then persist with `CoordinatorService::upsert_job` (or HTTP upsert /
/// `RemoteCoordinatorClient`).
///
/// [`Job::new`] / [`crate::ScriptHandle::job`] / [`crate::ScriptHandle::job_with_params`]
/// only seed baseline rows — a low-level alternate to the fluent builder.
///
/// | Field group | Purpose |
/// |-------------|---------|
/// | `script_name` / `params_json` | What to run and with which args |
/// | `schedule_kind` + cron / run-once fields | When it becomes due |
/// | `actor_json` | Identity snapshotted onto each run at enqueue; dispatch uses the **run** snapshot |
/// | `pool` / placement | Worker pool targeting in split deployments |
///
/// # Examples
///
/// Baseline row (no schedule yet). Prefer `JobBuilder` for cron / run-once / manual:
///
/// ```
/// use chronon_core::Job;
///
/// let job = Job::new("nightly-cleanup", "nightly_cleanup");
/// assert!(job.enabled);
/// assert_eq!(job.script_name, "nightly_cleanup");
/// assert_eq!(job.schedule_kind, chronon_core::ScheduleKind::Cron);
/// ```
///
/// Runnable: `cargo run -p uf-chronon --example script_handle_job --features mem`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    /// Unique identifier (UUID).
    pub job_id: String,

    /// Human-readable name, unique in the deployment.
    pub job_name: String,

    /// Name of the script to execute.
    pub script_name: String,

    /// Signature hash at job creation (for validation).
    pub script_sig_hash: String,

    /// Whether the job is enabled.
    pub enabled: bool,

    /// How the job is scheduled.
    pub schedule_kind: ScheduleKind,

    /// Cron expression (when schedule_kind is Cron).
    pub cron_expr: Option<String>,

    /// Timezone for cron evaluation (e.g., "America/New_York").
    pub timezone: Option<String>,

    /// One-time execution timestamp (when schedule_kind is RunOnce).
    pub run_once_at: Option<DateTime<Utc>>,

    /// When a coordinator claimed this run-once job for enqueue (distributed safety).
    pub run_once_claimed_at: Option<DateTime<Utc>>,

    /// Coordinator instance id that holds the claim (`coordinator_instance_id`).
    pub run_once_claimed_by: Option<String>,

    /// Set after a scheduled run-once execution is successfully enqueued (persisted run row).
    pub run_once_completed_at: Option<DateTime<Utc>>,

    /// Claim lease expiry; after this, another coordinator may reclaim if not completed.
    pub run_once_claim_expires_at: Option<DateTime<Utc>>,

    /// Partition hash for coordinator sharding (distributed mode).
    pub partition_hash: Option<i64>,

    /// Coordinator tick-claim holder id.
    pub claim_lease_id: Option<String>,

    /// Coordinator tick-claim lease expiry.
    pub claim_lease_until: Option<DateTime<Utc>>,

    // Distributed-mode fields (stored but ignored in local mode)
    /// Execution pool (e.g., "global", "region/us-west").
    pub pool: Option<String>,

    /// Target region for execution.
    pub region: Option<String>,

    /// Additional placement constraints as JSON.
    pub placement_json: Option<Value>,

    // Identity for permission reconstruction
    /// Serialized actor identity. Copied onto each run at enqueue; workers rebuild context
    /// from the **run** snapshot so later job updates cannot change queued identity.
    pub actor_json: Value,

    /// Parameters to pass to the script.
    pub params_json: Value,

    /// Maximum concurrent runs allowed.
    pub concurrency: i32,

    /// Execution timeout in milliseconds.
    pub timeout_ms: Option<i64>,

    /// Retry policy JSON ([`RetryPolicy`]).
    pub retry_policy_json: Value,

    /// Misfire policy JSON ([`MisfirePolicy`]).
    pub misfire_policy_json: Value,

    /// Limits for parent/child runs, including the child policy of a parent job.
    pub parent_limits_json: Option<Value>,

    /// What to do with a new run when every concurrency slot is busy.
    #[serde(default)]
    pub on_busy: OnBusy,

    /// Sharding settings for a sharded job (opaque at the store layer).
    #[serde(default)]
    pub sharding_json: Option<Value>,

    /// When the job should next run.
    pub next_run_at: Option<DateTime<Utc>>,

    /// Current revision number.
    pub current_revision: i32,

    /// Last modification timestamp.
    pub updated_at: DateTime<Utc>,

    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
}

impl Job {
    /// Baseline job with generated `job_id`, `enabled = true`, and
    /// [`ScheduleKind::Cron`] (no expression yet).
    ///
    /// Populate schedule fields via Chronon `JobBuilder` (`chronon_scheduler::JobBuilder`,
    /// preferred), or set `schedule_kind`, cron / run-once fields, `params_json`, and
    /// `actor_json` before upsert. [`crate::ScriptHandle::job`] /
    /// [`crate::ScriptHandle::job_with_params`] only seed baseline rows.
    ///
    /// # Examples
    ///
    /// ```
    /// use chronon_core::Job;
    ///
    /// let job = Job::new("demo", "noop");
    /// assert!(!job.job_id.is_empty());
    /// assert_eq!(job.job_name, "demo");
    /// assert_eq!(job.script_name, "noop");
    /// ```
    pub fn new(job_name: impl Into<String>, script_name: impl Into<String>) -> Self {
        let now = Utc::now();
        Self {
            job_id: uuid::Uuid::new_v4().to_string(),
            job_name: job_name.into(),
            script_name: script_name.into(),
            script_sig_hash: String::new(),
            enabled: true,
            schedule_kind: ScheduleKind::default(),
            cron_expr: None,
            timezone: None,
            run_once_at: None,
            run_once_claimed_at: None,
            run_once_claimed_by: None,
            run_once_completed_at: None,
            run_once_claim_expires_at: None,
            partition_hash: None,
            claim_lease_id: None,
            claim_lease_until: None,
            pool: None,
            region: None,
            placement_json: None,
            actor_json: Value::Null,
            params_json: Value::Object(serde_json::Map::default()),
            concurrency: 1,
            timeout_ms: None,
            retry_policy_json: serde_json::to_value(RetryPolicy::default()).unwrap_or_default(),
            misfire_policy_json: serde_json::to_value(MisfirePolicy::default()).unwrap_or_default(),
            parent_limits_json: None,
            on_busy: OnBusy::default(),
            sharding_json: None,
            next_run_at: None,
            current_revision: 1,
            updated_at: now,
            created_at: now,
        }
    }

    /// Decode [`RetryPolicy`] from [`Self::retry_policy_json`], or default on null/invalid.
    pub fn retry_policy(&self) -> RetryPolicy {
        serde_json::from_value(self.retry_policy_json.clone()).unwrap_or_default()
    }

    /// Decode [`MisfirePolicy`] from [`Self::misfire_policy_json`], or default on null/invalid.
    pub fn misfire_policy(&self) -> MisfirePolicy {
        serde_json::from_value(self.misfire_policy_json.clone()).unwrap_or_default()
    }

    /// Persist a typed retry policy into [`Self::retry_policy_json`].
    pub fn set_retry_policy(&mut self, policy: &RetryPolicy) {
        self.retry_policy_json = serde_json::to_value(policy).unwrap_or_default();
    }

    /// Decode the [`ChildPolicy`](crate::ChildPolicy) from [`Self::parent_limits_json`], or the
    /// default when it is unset or invalid.
    pub fn child_policy(&self) -> crate::ChildPolicy {
        self.parent_limits_json
            .clone()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default()
    }

    /// Store `policy` in [`Self::parent_limits_json`].
    pub fn set_child_policy(&mut self, policy: &crate::ChildPolicy) {
        self.parent_limits_json = serde_json::to_value(policy).ok();
    }

    /// Persist a typed misfire policy into [`Self::misfire_policy_json`].
    pub fn set_misfire_policy(&mut self, policy: &MisfirePolicy) {
        self.misfire_policy_json = serde_json::to_value(policy).unwrap_or_default();
    }

    /// Decode [`Sharding`] from [`Self::sharding_json`]. `Ok(None)` for a job that isn't sharded.
    ///
    /// # Errors
    ///
    /// [`ChrononError::ParamError`](crate::ChrononError::ParamError) when the stored JSON doesn't
    /// decode.
    pub fn sharding(&self) -> crate::Result<Option<Sharding>> {
        match &self.sharding_json {
            None | Some(Value::Null) => Ok(None),
            Some(value) => serde_json::from_value(value.clone())
                .map(Some)
                .map_err(|e| {
                    crate::ChrononError::ParamError(format!(
                        "job {} has invalid sharding_json: {e}",
                        self.job_id
                    ))
                }),
        }
    }

    /// Store `sharding` in [`Self::sharding_json`].
    pub fn set_sharding(&mut self, sharding: &Sharding) {
        self.sharding_json = serde_json::to_value(sharding).ok();
    }

    /// Clamp concurrency, timeout, and retry policy to production-safe ceilings.
    ///
    /// Applied by the HTTP upsert path and available to hosts before persist.
    pub fn clamp_security_bounds(&mut self) {
        self.concurrency = self.concurrency.clamp(1, MAX_JOB_CONCURRENCY);
        if let Some(ms) = self.timeout_ms {
            if ms <= 0 {
                self.timeout_ms = None;
            } else {
                self.timeout_ms = Some(ms.min(MAX_TIMEOUT_MS));
            }
        }
        let clamped = self.retry_policy().clamp_security_bounds();
        self.set_retry_policy(&clamped);
    }
}

#[cfg(test)]
mod policy_tests {
    use super::*;

    #[test]
    fn retry_default_does_not_retry() {
        let p = RetryPolicy::default();
        assert!(!p.should_retry(1));
        assert_eq!(p.delay_ms_after(1), 0);
    }

    #[test]
    fn retry_backoff_and_cap() {
        let p = RetryPolicy {
            max_attempts: 3,
            base_delay_ms: 100,
            backoff_multiplier: 2.0,
            max_delay_ms: 250,
        };
        assert!(p.should_retry(1));
        assert!(p.should_retry(3));
        assert!(!p.should_retry(4));
        assert_eq!(p.delay_ms_after(1), 100);
        assert_eq!(p.delay_ms_after(2), 200);
        assert_eq!(p.delay_ms_after(3), 250);
    }

    #[test]
    fn job_policy_roundtrip() {
        let mut job = Job::new("n", "s");
        let retry = RetryPolicy {
            max_attempts: 2,
            base_delay_ms: 50,
            backoff_multiplier: 1.5,
            max_delay_ms: 500,
        };
        let misfire = MisfirePolicy {
            run_immediately: true,
            max_misfire_window_secs: 3600,
        };
        job.set_retry_policy(&retry);
        job.set_misfire_policy(&misfire);
        assert_eq!(job.retry_policy().max_attempts, 2);
        assert!(job.misfire_policy().run_immediately);
        assert_eq!(job.misfire_policy().max_misfire_window_secs, 3600);
    }

    #[test]
    fn clamp_security_bounds_caps_extremes() {
        let mut job = Job::new("n", "s");
        job.concurrency = i32::MAX;
        job.timeout_ms = Some(i64::MAX);
        job.set_retry_policy(&RetryPolicy {
            max_attempts: MAX_RETRY_ATTEMPTS.saturating_mul(10),
            base_delay_ms: MAX_RETRY_DELAY_MS.saturating_mul(2),
            backoff_multiplier: 0.5,
            max_delay_ms: MAX_RETRY_DELAY_MS.saturating_mul(2),
        });
        job.clamp_security_bounds();
        assert_eq!(job.concurrency, MAX_JOB_CONCURRENCY);
        assert_eq!(job.timeout_ms, Some(MAX_TIMEOUT_MS));
        let retry = job.retry_policy();
        assert_eq!(retry.max_attempts, MAX_RETRY_ATTEMPTS);
        assert_eq!(retry.base_delay_ms, MAX_RETRY_DELAY_MS);
        assert_eq!(retry.max_delay_ms, MAX_RETRY_DELAY_MS);
        assert!((retry.backoff_multiplier - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn clamp_security_bounds_keeps_child_kind_and_on_busy() {
        let mut job = Job::new("n", "s");
        job.schedule_kind = ScheduleKind::Child {
            parent_job_id: "p1".into(),
        };
        job.on_busy = OnBusy::Queue;
        job.clamp_security_bounds();
        assert_eq!(
            job.schedule_kind,
            ScheduleKind::Child {
                parent_job_id: "p1".into()
            }
        );
        assert_eq!(job.on_busy, OnBusy::Queue);
    }

    #[test]
    fn child_kind_serde_roundtrip() {
        let kind = ScheduleKind::Child {
            parent_job_id: "p1".into(),
        };
        let value = serde_json::to_value(&kind).unwrap();
        assert_eq!(value, serde_json::json!({"child": {"parent_job_id": "p1"}}));
        let back: ScheduleKind = serde_json::from_value(value).unwrap();
        assert_eq!(back, kind);
        assert_eq!(
            serde_json::to_value(ScheduleKind::Manual).unwrap(),
            "manual"
        );
    }

    #[test]
    fn job_json_without_new_fields_loads_defaults() {
        let mut value = serde_json::to_value(Job::new("n", "s")).unwrap();
        let obj = value.as_object_mut().unwrap();
        obj.remove("on_busy");
        obj.remove("sharding_json");
        let job: Job = serde_json::from_value(value).unwrap();
        assert_eq!(job.on_busy, OnBusy::Skip);
        assert!(job.sharding_json.is_none());
    }

    #[test]
    fn clamp_security_bounds_clears_non_positive_timeout() {
        let mut job = Job::new("n", "s");
        job.timeout_ms = Some(0);
        job.clamp_security_bounds();
        assert_eq!(job.timeout_ms, None);
    }

    #[test]
    fn clamp_security_bounds_on_raw_extreme_json() {
        let mut job = Job::new("n", "s");
        job.retry_policy_json = serde_json::json!({
            "max_attempts": 9_999_999_u64,
            "base_delay_ms": 9_999_999_999_u64,
            "backoff_multiplier": 2.0,
            "max_delay_ms": 9_999_999_999_u64
        });
        job.clamp_security_bounds();
        let retry = job.retry_policy();
        assert_eq!(retry.max_attempts, MAX_RETRY_ATTEMPTS);
        assert_eq!(retry.base_delay_ms, MAX_RETRY_DELAY_MS);
        assert_eq!(retry.max_delay_ms, MAX_RETRY_DELAY_MS);
    }
}
