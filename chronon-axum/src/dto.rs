//! JSON request and response types for the Chronon HTTP API.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use chrono::{DateTime, Utc};
use chronon_core::{ChildPolicy, ChildSet, Job, OnBusy, Run, ScheduleKind};
use chronon_runtime::ShardSetSummary;

/// Body for `POST /jobs/upsert`.
///
/// Creates a new job or updates fields on an existing job matched by `job_name`.
#[derive(Debug, Deserialize, Serialize)]
pub struct UpsertJobRequest {
    /// Unique display name; used to locate an existing job on upsert.
    pub job_name: String,
    /// Registered script name; must exist in the host [`ScriptRegistry`](chronon_executor::ScriptRegistry).
    pub script_name: String,
    /// Cron expression when `schedule_kind` is [`ScheduleKindDto::Cron`].
    pub cron_expr: Option<String>,
    /// IANA timezone for cron evaluation; defaults to UTC when omitted.
    pub timezone: Option<String>,
    /// Scheduling mode; defaults to [`ScheduleKindDto::Cron`].
    #[serde(default)]
    pub schedule_kind: ScheduleKindDto,
    /// Parent job id; required when `schedule_kind` is `child`, refused otherwise.
    #[serde(default)]
    pub parent_job_id: Option<String>,
    /// Child policy for a `child` job; omitted keeps the stored policy (or the default).
    #[serde(default)]
    pub child_policy: Option<ChildPolicy>,
    /// Script parameters JSON; defaults to `{}`.
    #[serde(default)]
    pub params: Value,
    /// Whether the scheduler should enqueue runs; defaults to `true`.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Max concurrent runs for this job; defaults to `1`.
    #[serde(default = "default_concurrency")]
    pub concurrency: i32,
    /// What a tick or Run now does when every slot is busy (`skip`, `queue_one`, `queue`);
    /// defaults to `skip`.
    #[serde(default)]
    pub on_busy: OnBusy,
    /// Per-run timeout in milliseconds; `None` uses executor defaults.
    pub timeout_ms: Option<i64>,
    /// Actor/session JSON passed to [`ScriptContext`](chronon_core::ScriptContext); omitted fields are ignored.
    #[serde(default)]
    pub actor_json: Option<Value>,
    /// Optional [`chronon_core::RetryPolicy`] JSON object.
    #[serde(default)]
    pub retry_policy: Option<Value>,
    /// Optional [`chronon_core::MisfirePolicy`] JSON object.
    #[serde(default)]
    pub misfire_policy: Option<Value>,
    /// Worker pool the job's runs are claimed from. Omitted keeps the stored pool;
    /// an empty string clears it back to the scheduler default (`general`).
    #[serde(default)]
    pub pool: Option<String>,
}

fn default_true() -> bool {
    true
}

fn default_concurrency() -> i32 {
    1
}

/// Wire format for [`ScheduleKind`](chronon_core::ScheduleKind) in JSON (`snake_case`).
#[derive(Debug, Default, Deserialize, Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKindDto {
    /// Recurring cron schedule (default).
    #[default]
    Cron,
    /// Fire once on next tick after upsert.
    RunOnce,
    /// Only runs triggered via API (`run_now`).
    Manual,
    /// Spawned by runs of a parent job; needs `parent_job_id` on upsert.
    Child,
}

impl ScheduleKindDto {
    /// The [`ScheduleKind`] for this wire value; `child` takes `parent_job_id`.
    ///
    /// # Errors
    ///
    /// [`ChrononError::ParamError`](chronon_core::ChrononError::ParamError) when `child` has no
    /// `parent_job_id`, or another kind has one.
    pub fn into_kind(
        self,
        parent_job_id: Option<String>,
    ) -> Result<ScheduleKind, chronon_core::ChrononError> {
        let parent = parent_job_id.filter(|id| !id.trim().is_empty());
        match (self, parent) {
            (Self::Cron, None) => Ok(ScheduleKind::Cron),
            (Self::RunOnce, None) => Ok(ScheduleKind::RunOnce),
            (Self::Manual, None) => Ok(ScheduleKind::Manual),
            (Self::Child, Some(parent_job_id)) => Ok(ScheduleKind::Child { parent_job_id }),
            (Self::Child, None) => Err(chronon_core::ChrononError::ParamError(
                "schedule_kind 'child' needs parent_job_id".to_string(),
            )),
            (_, Some(_)) => Err(chronon_core::ChrononError::ParamError(
                "parent_job_id is only valid with schedule_kind 'child'".to_string(),
            )),
        }
    }
}

impl From<ScheduleKind> for ScheduleKindDto {
    fn from(kind: ScheduleKind) -> Self {
        match kind {
            ScheduleKind::Cron => Self::Cron,
            ScheduleKind::RunOnce => Self::RunOnce,
            ScheduleKind::Manual => Self::Manual,
            ScheduleKind::Child { .. } => Self::Child,
        }
    }
}

/// Job summary returned by list/get/upsert endpoints.
#[derive(Debug, Serialize, Deserialize)]
pub struct JobResponse {
    /// Stable job identifier (UUID).
    pub job_id: String,
    /// Human-readable name from upsert.
    pub job_name: String,
    /// Bound script name.
    pub script_name: String,
    /// Whether scheduling is active.
    pub enabled: bool,
    /// Current schedule mode.
    pub schedule_kind: ScheduleKindDto,
    /// Cron string when applicable.
    pub cron_expr: Option<String>,
    /// Timezone used for cron.
    pub timezone: Option<String>,
    /// Next scheduled fire time (RFC3339) when known.
    pub next_run_at: Option<String>,
    /// Monotonic revision counter bumped on material changes.
    pub current_revision: i32,
    /// Creation timestamp (RFC3339).
    pub created_at: String,
    /// Last upsert timestamp (RFC3339).
    pub updated_at: String,
    /// Worker pool runs are claimed from; `None` means the scheduler default (`general`).
    #[serde(default)]
    pub pool: Option<String>,
    /// What a tick or Run now does when every slot is busy.
    #[serde(default)]
    pub on_busy: OnBusy,
    /// Parent job id when `schedule_kind` is `child`.
    #[serde(default)]
    pub parent_job_id: Option<String>,
    /// Child policy when `schedule_kind` is `child`.
    #[serde(default)]
    pub child_policy: Option<ChildPolicy>,
}

impl From<Job> for JobResponse {
    fn from(job: Job) -> Self {
        let child_policy =
            matches!(job.schedule_kind, ScheduleKind::Child { .. }).then(|| job.child_policy());
        Self {
            job_id: job.job_id,
            job_name: job.job_name,
            script_name: job.script_name,
            enabled: job.enabled,
            parent_job_id: match &job.schedule_kind {
                ScheduleKind::Child { parent_job_id } => Some(parent_job_id.clone()),
                _ => None,
            },
            child_policy,
            schedule_kind: job.schedule_kind.into(),
            cron_expr: job.cron_expr,
            timezone: job.timezone,
            next_run_at: job.next_run_at.map(|t| t.to_rfc3339()),
            current_revision: job.current_revision,
            created_at: job.created_at.to_rfc3339(),
            updated_at: job.updated_at.to_rfc3339(),
            pool: job.pool,
            on_busy: job.on_busy,
        }
    }
}

/// Body for job actions: pause, resume, and run-now.
#[derive(Debug, Deserialize)]
pub struct JobActionRequest {
    /// Target job id (not job name).
    pub job_id: String,
    /// Optional params override for `run_now`; omitted uses the job's stored params.
    #[serde(default)]
    pub params: Option<Value>,
}

/// Run summary for list/get run endpoints.
#[derive(Debug, Serialize, Deserialize)]
pub struct RunResponse {
    /// Unique run identifier.
    pub run_id: String,
    /// Parent job id when linked.
    pub job_id: Option<String>,
    /// Script executed for this run.
    pub script_name: String,
    /// Lowercase status string (`queued`, `running`, `success`, etc.).
    pub status: String,
    /// When the run was scheduled (RFC3339).
    pub scheduled_for: String,
    /// Execution start (RFC3339) when started.
    pub started_at: Option<String>,
    /// Completion time (RFC3339) when terminal.
    pub finished_at: Option<String>,
    /// Wall-clock duration in milliseconds when finished.
    pub duration_ms: Option<i64>,
    /// Attempt number for retries.
    pub attempt: i32,
    /// Pool the run was queued in.
    #[serde(default)]
    pub pool_id: Option<String>,
    /// Worker that claimed the run (`{instance}:{pool}:{slot}`).
    #[serde(default)]
    pub claimed_by: Option<String>,
    /// Run that spawned this one, for child runs.
    #[serde(default)]
    pub parent_run_id: Option<String>,
    /// Child set this run belongs to.
    #[serde(default)]
    pub child_set_id: Option<String>,
    /// The run's values (`run`, `job`, `root`, `parent`, `child`, ...).
    ///
    /// Unlike the rest of this response, this can hold caller data: the parent's params
    /// (`parent.params`) and each child's item (`child.item`), which for a `FromItem` child
    /// set includes the child's actor JSON. Admin routes only; revision snapshots redact
    /// actor and params, these values are returned as stored.
    #[serde(default)]
    pub run_values: Value,
    /// Values the run published with `set_output` (script-chosen, returned as stored).
    #[serde(default)]
    pub outputs: Value,
}

impl From<Run> for RunResponse {
    fn from(run: Run) -> Self {
        Self {
            run_id: run.run_id,
            job_id: run.job_id,
            script_name: run.script_name,
            status: run.status.to_string(),
            scheduled_for: run.scheduled_for.to_rfc3339(),
            started_at: run.started_at.map(|t| t.to_rfc3339()),
            finished_at: run.finished_at.map(|t| t.to_rfc3339()),
            duration_ms: run.duration_ms,
            attempt: run.attempt,
            pool_id: run.pool_id,
            claimed_by: run.claimed_by,
            parent_run_id: run.parent_run_id,
            child_set_id: run.child_set_id,
            run_values: run.run_values_json,
            outputs: run.outputs_json,
        }
    }
}

/// A child set from `GET /runs/{id}/child-sets`.
#[derive(Debug, Serialize, Deserialize)]
pub struct ChildSetResponse {
    /// Set id.
    pub set_id: String,
    /// Run that spawned the set.
    pub parent_run_id: String,
    /// Job whose runs make up the set.
    pub child_job_id: String,
    /// Children in the set.
    pub count: u32,
    /// Children that succeeded.
    pub succeeded: u32,
    /// Children that failed after their last attempt.
    pub failed: u32,
    /// Children that never ran (skipped on a parent retry, or canceled).
    pub skipped: u32,
    /// When the last child finished (RFC3339).
    pub settled_at: Option<String>,
    /// When the set was spawned (RFC3339).
    pub created_at: String,
}

impl From<ChildSet> for ChildSetResponse {
    fn from(set: ChildSet) -> Self {
        Self {
            set_id: set.set_id,
            parent_run_id: set.parent_run_id,
            child_job_id: set.child_job_id,
            count: set.count,
            succeeded: set.succeeded,
            failed: set.failed,
            skipped: set.skipped,
            settled_at: set.settled_at.map(|t| t.to_rfc3339()),
            created_at: set.created_at.to_rfc3339(),
        }
    }
}

/// Query params for `GET /child-sets/{id}/runs`.
#[derive(Debug, Default, Deserialize)]
pub struct PageQuery {
    /// Pagination offset; defaults to 0.
    pub offset: Option<usize>,
    /// Page size; defaults to 100, capped at [`chronon_core::MAX_LIST_LIMIT`] (1000).
    pub limit: Option<usize>,
}

/// Registered script metadata from `GET /scripts`.
#[derive(Debug, Serialize, Deserialize)]
pub struct ScriptResponse {
    /// Script name used in job definitions.
    pub name: String,
    /// JSON description of handler parameters.
    pub signature_json: String,
    /// Stable hash of `signature_json` for change detection.
    pub signature_hash: u64,
    /// One-line summary from the script's doc comment (empty when it has none).
    #[serde(default)]
    pub description: String,
}

/// Query params for `GET /jobs`.
#[derive(Debug, Default, Deserialize)]
pub struct ListJobsQuery {
    /// Exact job name match.
    pub job_name: Option<String>,
    /// Exact script name match.
    pub script_name: Option<String>,
    /// Filter by enabled flag (`true` / `false`).
    pub enabled: Option<bool>,
    /// Filter by schedule kind (`cron`, `run_once`, `manual`).
    pub schedule_kind: Option<String>,
    /// Pagination offset; defaults to 0.
    pub offset: Option<usize>,
    /// Page size; defaults to 100, capped at 1000.
    pub limit: Option<usize>,
}

/// Query params for `GET /runs`.
#[derive(Debug, Default, Deserialize)]
pub struct ListRunsQuery {
    /// Filter by parent job id.
    pub job_id: Option<String>,
    /// Filter by status string (case-insensitive).
    pub status: Option<String>,
    /// Pagination offset; defaults to 0 in handlers.
    pub offset: Option<usize>,
    /// Page size; defaults to 100, capped at [`chronon_core::MAX_LIST_LIMIT`] (1000).
    pub limit: Option<usize>,
}

/// Progress of a shard set, from `GET /runs/{id}/shard-set`.
#[derive(Debug, Serialize, Deserialize)]
pub struct ShardSetResponse {
    /// Shard set id; pass it to `GET /shard-sets/{id}/runs`.
    pub set_id: String,
    /// The sharded run that hands out the ranges.
    pub parent_run_id: String,
    /// Sharded job.
    pub job_id: String,
    /// Field the set walks, such as `Photo.id`.
    pub cursor_field: String,
    /// Start of the next range to hand out.
    pub next_start: Value,
    /// Last value of the walk (included).
    pub end: Option<Value>,
    /// Cursor values per shard.
    pub rows_per_shard: u32,
    /// Whether hand-out is paused.
    pub paused: bool,
    /// Number of shards when the end is known.
    pub total: Option<u32>,
    /// Shards that succeeded.
    pub done: u32,
    /// Shards claimed or running.
    pub running: u32,
    /// Shards queued, or waiting on a retry.
    pub queued: u32,
    /// Shards that failed with no retry left, or were canceled.
    pub failed: u32,
    /// The checkpoint furthest along the cursor.
    pub furthest_checkpoint: Option<Value>,
    /// Every saved checkpoint, keyed by shard index.
    pub checkpoints: Value,
}

impl From<ShardSetSummary> for ShardSetResponse {
    fn from(summary: ShardSetSummary) -> Self {
        let set = summary.set;
        Self {
            set_id: set.set_id,
            parent_run_id: set.parent_run_id,
            job_id: set.job_id,
            cursor_field: set.cursor_field,
            next_start: set.next_start,
            end: set.end,
            rows_per_shard: set.rows_per_shard,
            paused: set.paused,
            total: summary.total,
            done: summary.done,
            running: summary.running,
            queued: summary.queued,
            failed: summary.failed,
            furthest_checkpoint: summary.furthest_checkpoint,
            checkpoints: set.checkpoints_json,
        }
    }
}

/// One run of a shard set, from `GET /shard-sets/{id}/runs`.
#[derive(Debug, Serialize, Deserialize)]
pub struct ShardRunResponse {
    /// The run.
    #[serde(flatten)]
    pub run: RunResponse,
    /// 0-based shard index.
    pub shard_index: Option<i32>,
}

impl From<Run> for ShardRunResponse {
    fn from(run: Run) -> Self {
        let shard_index = run.child_index;
        Self {
            run: run.into(),
            shard_index,
        }
    }
}

/// Query params for `GET /shard-sets/{id}/runs`.
///
/// Pages are newest first. To get the next page, pass the last row's `scheduled_for` and
/// `run_id` as `after_scheduled_for` and `after_run_id`; give both or neither.
#[derive(Debug, Default, Deserialize)]
pub struct ListShardRunsQuery {
    /// `scheduled_for` of the last run of the previous page (RFC3339).
    pub after_scheduled_for: Option<DateTime<Utc>>,
    /// `run_id` of the last run of the previous page.
    pub after_run_id: Option<String>,
    /// Page size; defaults to 100, capped at [`chronon_core::MAX_LIST_LIMIT`] (1000).
    pub limit: Option<usize>,
}
