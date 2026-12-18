//! Shard hand-out for sharded jobs.
//!
//! A run of a sharded job doesn't run its script. When a worker claims it, [`start_set`] asks
//! the job's [`CursorSource`](chronon_core::CursorSource) for the field's bounds, creates a
//! [`ShardSet`] with this run as its parent, and hands out the first ranges. The parent stays
//! `Running` with no lease (so lease reclaim leaves it alone) until the set settles.
//!
//! Ranges are cut by value: shard `i` covers `[first + i * rows, first + (i + 1) * rows)` for an
//! ascending cursor (`first - ...` for a descending one), clipped to the last value. A new range
//! is taken with a compare-and-set on [`ShardSet::next_start`], so two workers never hand out the
//! same range.
//!
//! How many shards are in flight is worked out from the stored `next_start` (ranges handed out)
//! and the set's runs (ranges settled). Every finishing shard saves its own terminal status
//! before it calls [`fill`], and a range whose run isn't visible yet counts as in flight, so
//! concurrent finishers can't hand out more than the job's Runs at once between them.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use chronon_core::models::{
    CursorOrder, Job, OnShardFailure, RetryPolicy, Run, RunStatus, ShardSet,
};
use chronon_core::store::SchedulerStore;
use chronon_core::{
    ChrononError, CursorSources, ParentValues, Result, RunControl, RunTrigger, RunValues,
    ShardValues,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{debug, warn};

/// Runs read per page when a set's runs are listed.
const SET_PAGE: usize = 500;

/// Compare-and-set attempts before a hand-out gives up and leaves it to the next finisher.
const MAX_CAS_ATTEMPTS: usize = 64;

/// Progress of one shard set, as shown on a sharded run's page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSetSummary {
    /// The stored set.
    pub set: ShardSet,
    /// Total number of shards when the cursor's end is known.
    pub total: Option<u32>,
    /// Shards whose latest run succeeded.
    pub done: u32,
    /// Shards whose latest run is claimed or running.
    pub running: u32,
    /// Shards whose latest run is queued, or that wait on a retry.
    pub queued: u32,
    /// Shards whose latest run failed with no retry left, or was canceled.
    pub failed: u32,
    /// The checkpoint furthest along the cursor, if any shard saved one.
    pub furthest_checkpoint: Option<Value>,
}

/// Where one shard stands, from its latest run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShardState {
    Queued,
    Running,
    Done,
    Failed,
}

impl ShardState {
    fn in_flight(self) -> bool {
        matches!(self, Self::Queued | Self::Running)
    }
}

/// Integer geometry of a set: where it starts, where it ends, which way it walks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Walk {
    first: i64,
    last: i64,
    rows: i64,
    descending: bool,
}

impl Walk {
    fn of(set: &ShardSet) -> Result<Self> {
        let cursor_err = |reason: &str| ChrononError::Cursor {
            job_id: set.job_id.clone(),
            field: set.cursor_field.clone(),
            reason: reason.to_string(),
        };
        let first = set
            .first
            .as_i64()
            .ok_or_else(|| cursor_err("the set's first value isn't an integer"))?;
        let last = set
            .end
            .as_ref()
            .and_then(Value::as_i64)
            .ok_or_else(|| cursor_err("the set's end isn't an integer"))?;
        Ok(Self {
            first,
            last,
            rows: i64::from(set.rows_per_shard.max(1)),
            descending: last < first,
        })
    }

    fn span(self) -> i64 {
        (self.last - self.first).abs() + 1
    }

    /// Number of shards in the whole walk.
    fn total(self) -> u32 {
        u32::try_from(div_ceil(self.span(), self.rows)).unwrap_or(u32::MAX)
    }

    /// Ranges handed out so far, given the stored `next_start`.
    fn handed(self, next_start: i64) -> u32 {
        let walked = (next_start - self.first).abs().min(self.span());
        u32::try_from(div_ceil(walked, self.rows)).unwrap_or(u32::MAX)
    }

    /// The range starting at `start`, as `(index, start, end)` with `end` excluded, or `None`
    /// when the walk is done.
    fn cut(self, start: i64) -> Option<(u32, i64, i64)> {
        let index = u32::try_from((start - self.first).abs() / self.rows).ok()?;
        if self.descending {
            if start < self.last {
                return None;
            }
            Some((index, start, (start - self.rows).max(self.last - 1)))
        } else {
            if start > self.last {
                return None;
            }
            Some((index, start, (start + self.rows).min(self.last + 1)))
        }
    }

    /// Whether `a` is further along the walk than `b`.
    fn further(self, a: i64, b: i64) -> bool {
        if self.descending {
            a < b
        } else {
            a > b
        }
    }
}

fn div_ceil(a: i64, b: i64) -> i64 {
    (a + b - 1) / b
}

/// Writes checkpoints for the shard a script is running.
pub(crate) struct ShardControl {
    store: Arc<dyn SchedulerStore>,
    set_id: String,
    index: u32,
    run_id: String,
}

impl ShardControl {
    /// The control for `run`, when it's a shard run.
    pub(crate) fn for_run(
        store: &Arc<dyn SchedulerStore>,
        run: &Run,
        values: &RunValues,
    ) -> Option<Arc<dyn RunControl>> {
        let shard = values.shard.as_ref()?;
        let set_id = run.child_set_id.clone()?;
        Some(Arc::new(Self {
            store: Arc::clone(store),
            set_id,
            index: shard.index,
            run_id: run.run_id.clone(),
        }))
    }
}

#[async_trait]
impl RunControl for ShardControl {
    async fn checkpoint(&self, value: Value) -> Result<()> {
        self.store
            .set_shard_checkpoint(&self.set_id, self.index, &value)
            .await?;
        debug!(
            target: "chronon.shard.checkpoint",
            run_id = %self.run_id,
            shard_index = self.index,
            "shard checkpoint saved"
        );
        Ok(())
    }
}

/// Start the shard set for a freshly claimed run of a sharded job. Never returns an error: a
/// failure is recorded on the parent run.
pub(crate) async fn start_set(
    store: &Arc<dyn SchedulerStore>,
    sources: &CursorSources,
    parent: &mut Run,
    job: &Job,
) {
    if let Err(e) = try_start_set(store, sources, parent, job).await {
        warn!(run_id = %parent.run_id, error = %e, "could not start shard set");
        parent.fail(e.to_string());
        if let Err(e) = store.update_run(parent).await {
            warn!(run_id = %parent.run_id, error = %e, "failed to persist shard set failure");
        }
    }
}

async fn try_start_set(
    store: &Arc<dyn SchedulerStore>,
    sources: &CursorSources,
    parent: &mut Run,
    job: &Job,
) -> Result<()> {
    let Some(sharding) = job.sharding()? else {
        return Err(ChrononError::Internal(format!(
            "job {} is not sharded",
            job.job_id
        )));
    };

    // A reclaimed parent already has its set: carry on handing out.
    if let Some(set) = store.get_shard_set_for_run(&parent.run_id).await? {
        release_parent_lease(store, parent).await?;
        return fill(store, &set.set_id).await;
    }

    let field = &sharding.cursor.field;
    let cursor_err = |reason: String| ChrononError::Cursor {
        job_id: job.job_id.clone(),
        field: field.clone(),
        reason,
    };
    let source = sources
        .get(field)
        .ok_or_else(|| cursor_err("no cursor source is registered for this field".into()))?;
    let Some((low, high)) = source.bounds(field).await? else {
        parent.complete();
        store.update_run(parent).await?;
        return Ok(());
    };
    let (Some(low), Some(high)) = (low.as_i64(), high.as_i64()) else {
        return Err(cursor_err(format!(
            "bounds must be integers, got {low} and {high}"
        )));
    };
    if low > high {
        return Err(cursor_err(format!(
            "lowest value {low} is above highest value {high}"
        )));
    }
    let (first, last) = match sharding.cursor.order {
        CursorOrder::Ascending => (low, high),
        CursorOrder::Descending => (high, low),
    };

    let mut set = ShardSet::new(
        &parent.run_id,
        &job.job_id,
        field,
        json!(first),
        sharding.rows_per_shard.max(1),
    );
    set.end = Some(json!(last));
    store.create_shard_set(&set).await?;
    release_parent_lease(store, parent).await?;
    fill(store, &set.set_id).await
}

/// Keep the parent `Running` but drop its lease, so reclaim doesn't hand it out again while
/// its shards run.
async fn release_parent_lease(store: &Arc<dyn SchedulerStore>, parent: &mut Run) -> Result<()> {
    parent.claim_lease_until = None;
    store.update_run(parent).await
}

/// Everything a hand-out decision needs, read fresh.
struct SetView {
    set: ShardSet,
    job: Job,
    parent: Run,
    walk: Walk,
    next_start: i64,
    /// Latest run of each shard index, by index.
    latest: BTreeMap<u32, Run>,
}

impl SetView {
    async fn load(store: &Arc<dyn SchedulerStore>, set_id: &str) -> Result<Option<Self>> {
        let Some(set) = store.get_shard_set(set_id).await? else {
            return Ok(None);
        };
        let Some(parent) = store.get_run(&set.parent_run_id).await? else {
            return Ok(None);
        };
        let Some(job) = store.get_job(&set.job_id).await? else {
            return Ok(None);
        };
        if job.sharding()?.is_none() {
            return Ok(None);
        }
        let walk = Walk::of(&set)?;
        let next_start = set
            .next_start
            .as_i64()
            .ok_or_else(|| ChrononError::Cursor {
                job_id: set.job_id.clone(),
                field: set.cursor_field.clone(),
                reason: "next_start isn't an integer".into(),
            })?;
        let latest = latest_runs(store, set_id).await?;
        Ok(Some(Self {
            set,
            job,
            parent,
            walk,
            next_start,
            latest,
        }))
    }

    fn state(&self, index: u32, policy: &RetryPolicy) -> ShardState {
        let Some(run) = self.latest.get(&index) else {
            // Handed out, run not visible yet.
            return ShardState::Queued;
        };
        match run.status {
            RunStatus::Queued => ShardState::Queued,
            RunStatus::Claimed | RunStatus::Running => ShardState::Running,
            RunStatus::Success => ShardState::Done,
            // A retry is on its way.
            RunStatus::Failed | RunStatus::Timeout if policy.should_retry(run.attempt) => {
                ShardState::Queued
            }
            RunStatus::Failed | RunStatus::Timeout | RunStatus::Canceled => ShardState::Failed,
        }
    }

    fn states(&self) -> Vec<ShardState> {
        let policy = self.job.retry_policy();
        (0..self.walk.handed(self.next_start))
            .map(|i| self.state(i, &policy))
            .collect()
    }

    fn exhausted(&self) -> bool {
        self.walk.cut(self.next_start).is_none()
    }
}

/// Latest run (by `scheduled_for`, then `run_id`) of each shard index in the set.
async fn latest_runs(store: &Arc<dyn SchedulerStore>, set_id: &str) -> Result<BTreeMap<u32, Run>> {
    let mut latest: BTreeMap<u32, Run> = BTreeMap::new();
    let mut after = None;
    loop {
        let page = store
            .list_runs_for_set(set_id, after.as_ref(), SET_PAGE)
            .await?;
        let Some(last) = page.last() else {
            break;
        };
        after = Some(last.into());
        let short = page.len() < SET_PAGE;
        for run in page {
            let Some(index) = run.child_index.and_then(|i| u32::try_from(i).ok()) else {
                continue;
            };
            let newer = latest.get(&index).is_none_or(|seen| {
                (run.scheduled_for, run.run_id.as_str())
                    > (seen.scheduled_for, seen.run_id.as_str())
            });
            if newer {
                latest.insert(index, run);
            }
        }
        if short {
            break;
        }
    }
    Ok(latest)
}

/// Hand out ranges until the job's Runs at once are in flight, then settle the parent when
/// the walk is done. Does nothing while the set is paused or after the parent has ended.
pub(crate) async fn fill(store: &Arc<dyn SchedulerStore>, set_id: &str) -> Result<()> {
    for _ in 0..MAX_CAS_ATTEMPTS {
        let Some(view) = SetView::load(store, set_id).await? else {
            return Ok(());
        };
        if view.parent.status.is_terminal() || view.set.paused {
            return Ok(());
        }
        let states = view.states();
        let in_flight = states.iter().filter(|s| s.in_flight()).count();
        let limit = usize::try_from(view.job.concurrency.max(1)).unwrap_or(1);

        if view.exhausted() {
            if in_flight == 0 {
                settle(store, &view, &states).await?;
            }
            return Ok(());
        }
        if in_flight >= limit {
            return Ok(());
        }

        let Some((index, start, end)) = view.walk.cut(view.next_start) else {
            return Ok(());
        };
        // Moves only next_start, and only while the set is unpaused, so a pause that landed
        // since the load isn't undone.
        if !store
            .advance_shard_set(set_id, &view.set.next_start, &json!(end))
            .await?
        {
            // Another worker took this range, or the set was paused; look again.
            continue;
        }
        let run = shard_run(&view, index, start, end)?;
        store.create_run(&run).await?;
        debug!(set_id, shard_index = index, start, end, "handed out shard");
    }
    warn!(
        set_id,
        "shard hand-out kept losing the compare-and-set; leaving it to the next finisher"
    );
    Ok(())
}

/// The run for shard `index`, covering `[start, end)`.
fn shard_run(view: &SetView, index: u32, start: i64, end: i64) -> Result<Run> {
    let parent = &view.parent;
    let job = &view.job;
    let mut run = Run::for_job(&job.job_id, &job.script_name, Utc::now());
    run.parent_run_id = Some(parent.run_id.clone());
    run.root_run_id = Some(
        parent
            .root_run_id
            .clone()
            .unwrap_or_else(|| parent.run_id.clone()),
    );
    run.child_set_id = Some(view.set.set_id.clone());
    run.child_index =
        Some(i32::try_from(index).map_err(|e| ChrononError::Internal(e.to_string()))?);
    run.actor_json = parent.actor_json.clone();
    run.params_json = parent.params_json.clone();
    run.pool_id.clone_from(&parent.pool_id);
    run.placement_json.clone_from(&parent.placement_json);

    let mut values = RunValues::from_run(&run, job);
    values.run.trigger = RunTrigger::Shard;
    let parent_values = RunValues::for_run(parent, job).ok();
    values.depth = parent_values.as_ref().map_or(0, |v| v.depth) + 1;
    values.root.run_id = run.root_run_id.clone().unwrap_or_default();
    values.parent = Some(ParentValues {
        run_id: parent.run_id.clone(),
        job_id: job.job_id.clone(),
        job_name: job.job_name.clone(),
        attempt: u32::try_from(parent.attempt).unwrap_or(1),
        scheduled_for: parent.scheduled_for,
        params: parent.params_json.as_object().cloned().unwrap_or_default(),
        output: parent.outputs_json.as_object().cloned().unwrap_or_default(),
    });
    values.shard = Some(ShardValues {
        index,
        number: index + 1,
        count: Some(view.walk.total()),
        cursor_field: view.set.cursor_field.clone(),
        start: json!(start),
        end: json!(end),
        size: view.set.rows_per_shard,
        resume_from: json!(start),
    });
    run.run_values_json = serde_json::to_value(&values)?;
    Ok(run)
}

/// End the parent once the walk is done and nothing is in flight: Success when every shard
/// succeeded, Failed otherwise.
async fn settle(
    store: &Arc<dyn SchedulerStore>,
    view: &SetView,
    states: &[ShardState],
) -> Result<()> {
    let Some(mut parent) = store.get_run(&view.parent.run_id).await? else {
        return Ok(());
    };
    if parent.status.is_terminal() {
        return Ok(());
    }
    let failed: Vec<usize> = states
        .iter()
        .enumerate()
        .filter(|(_, s)| **s == ShardState::Failed)
        .map(|(i, _)| i)
        .collect();
    if failed.is_empty() {
        parent.complete();
    } else {
        parent.fail(format!(
            "{} of {} shards failed (indexes {:?})",
            failed.len(),
            states.len(),
            failed
        ));
    }
    store.update_run(&parent).await
}

/// Set or clear `paused` on a set. Returns the set as it was before, or `None` when the set
/// doesn't exist.
async fn set_paused(
    store: &Arc<dyn SchedulerStore>,
    set_id: &str,
    paused: bool,
) -> Result<Option<ShardSet>> {
    for _ in 0..MAX_CAS_ATTEMPTS {
        let Some(set) = store.get_shard_set(set_id).await? else {
            return Ok(None);
        };
        if set.paused == paused {
            return Ok(Some(set));
        }
        let mut next = set.clone();
        next.paused = paused;
        if store.update_shard_set(&next, &set.next_start).await? {
            return Ok(Some(set));
        }
    }
    Err(ChrononError::storage(format!(
        "shard set {set_id}: pause flag kept conflicting"
    )))
}

/// Called before a shard's last failure is saved. With `PauseAfterRetries` or `Stop` the set
/// is paused first, so no other finisher hands out a range in between.
pub(crate) async fn before_final_failure(store: &Arc<dyn SchedulerStore>, run: &Run, job: &Job) {
    let Some(set_id) = run.child_set_id.as_deref() else {
        return;
    };
    let Ok(Some(sharding)) = job.sharding() else {
        return;
    };
    if sharding.on_shard_failure == OnShardFailure::Continue {
        return;
    }
    if let Err(e) = set_paused(store, set_id, true).await {
        warn!(set_id, run_id = %run.run_id, error = %e, "could not pause shard set");
    }
}

/// Called after a shard run has ended for good: it succeeded, or it failed with no retry left.
pub(crate) async fn on_shard_done(store: &Arc<dyn SchedulerStore>, run: &Run, job: &Job) {
    let Some(set_id) = run.child_set_id.clone() else {
        return;
    };
    if let Err(e) = shard_done(store, &set_id, run, job).await {
        warn!(set_id, run_id = %run.run_id, error = %e, "shard hand-out failed");
    }
}

async fn shard_done(
    store: &Arc<dyn SchedulerStore>,
    set_id: &str,
    run: &Run,
    job: &Job,
) -> Result<()> {
    if run.status != RunStatus::Success {
        let policy = job
            .sharding()?
            .map_or(OnShardFailure::Continue, |s| s.on_shard_failure);
        match policy {
            OnShardFailure::Continue => {}
            OnShardFailure::PauseAfterRetries => {
                set_paused(store, set_id, true).await?;
                return Ok(());
            }
            OnShardFailure::Stop => {
                set_paused(store, set_id, true).await?;
                return stop_set(store, set_id, run).await;
            }
        }
    }
    fill(store, set_id).await
}

/// Cancel the set's queued shards and fail the parent.
async fn stop_set(store: &Arc<dyn SchedulerStore>, set_id: &str, failed: &Run) -> Result<()> {
    let latest = latest_runs(store, set_id).await?;
    for mut run in latest.into_values() {
        if run.status == RunStatus::Queued {
            run.status = RunStatus::Canceled;
            run.finished_at = Some(Utc::now());
            store.update_run(&run).await?;
        }
    }
    let Some(set) = store.get_shard_set(set_id).await? else {
        return Ok(());
    };
    let Some(mut parent) = store.get_run(&set.parent_run_id).await? else {
        return Ok(());
    };
    if parent.status.is_terminal() {
        return Ok(());
    }
    parent.fail(format!(
        "shard {} failed; the set stopped",
        failed.child_index.unwrap_or_default()
    ));
    store.update_run(&parent).await
}

/// Pause a set: running shards finish, no new range is handed out.
pub(crate) async fn pause_set(store: &Arc<dyn SchedulerStore>, set_id: &str) -> Result<()> {
    set_paused(store, set_id, true)
        .await?
        .map(|_| ())
        .ok_or_else(|| set_not_found(set_id))
}

/// Resume a paused set: queue every failed shard again (it resumes from its checkpoint), then
/// hand out ranges as slots free up.
pub(crate) async fn resume_set(store: &Arc<dyn SchedulerStore>, set_id: &str) -> Result<()> {
    let Some(set) = store.get_shard_set(set_id).await? else {
        return Err(set_not_found(set_id));
    };
    if let Some(parent) = store.get_run(&set.parent_run_id).await? {
        if parent.status.is_terminal() {
            return Err(ChrononError::ParamError(format!(
                "shard set {set_id} can't resume: its parent run already ended {}",
                parent.status
            )));
        }
    }
    // Queue the failed shards while the set is still paused: once it isn't, a finishing shard
    // could settle the parent as Failed before they're back in flight.
    if set.paused {
        requeue_failed(store, set_id).await?;
    }
    set_paused(store, set_id, false)
        .await?
        .ok_or_else(|| set_not_found(set_id))?;
    fill(store, set_id).await
}

async fn requeue_failed(store: &Arc<dyn SchedulerStore>, set_id: &str) -> Result<()> {
    let Some(view) = SetView::load(store, set_id).await? else {
        return Ok(());
    };
    let states = view.states();
    for (index, state) in states.iter().enumerate() {
        if *state != ShardState::Failed {
            continue;
        }
        let Some(failed) = u32::try_from(index).ok().and_then(|i| view.latest.get(&i)) else {
            continue;
        };
        let mut run = Run::for_job(&view.job.job_id, &view.job.script_name, Utc::now());
        run.parent_run_id.clone_from(&failed.parent_run_id);
        run.root_run_id.clone_from(&failed.root_run_id);
        run.child_set_id.clone_from(&failed.child_set_id);
        run.child_index = failed.child_index;
        run.actor_json = failed.actor_json.clone();
        run.params_json = failed.params_json.clone();
        run.pool_id.clone_from(&failed.pool_id);
        run.placement_json.clone_from(&failed.placement_json);
        run.run_values_json = failed.run_values_json.clone();
        store.create_run(&run).await?;
        debug!(set_id, shard_index = index, "queued failed shard again");
    }
    Ok(())
}

fn set_not_found(set_id: &str) -> ChrononError {
    ChrononError::ParamError(format!("shard set not found: {set_id}"))
}

/// Point a shard run's values at its latest checkpoint before the script runs.
pub(crate) async fn refresh_resume_from(
    store: &Arc<dyn SchedulerStore>,
    run: &Run,
    values: &mut RunValues,
) -> Result<()> {
    let (Some(set_id), Some(shard)) = (run.child_set_id.as_deref(), values.shard.as_mut()) else {
        return Ok(());
    };
    let Some(set) = store.get_shard_set(set_id).await? else {
        return Ok(());
    };
    shard.resume_from = set
        .checkpoints_json
        .get(shard.index.to_string())
        .cloned()
        .unwrap_or_else(|| shard.start.clone());
    Ok(())
}

/// Counts and the furthest checkpoint for the set started by `parent_run_id` (or the set a
/// shard run belongs to).
pub(crate) async fn summary_for_run(
    store: &Arc<dyn SchedulerStore>,
    run_id: &str,
) -> Result<Option<ShardSetSummary>> {
    let set = if let Some(set) = store.get_shard_set_for_run(run_id).await? {
        set
    } else {
        let Some(run) = store.get_run(run_id).await? else {
            return Ok(None);
        };
        let Some(set_id) = run.child_set_id else {
            return Ok(None);
        };
        let Some(set) = store.get_shard_set(&set_id).await? else {
            return Ok(None);
        };
        set
    };
    let Some(view) = SetView::load(store, &set.set_id).await? else {
        return Ok(None);
    };
    let states = view.states();
    let count = |state: ShardState| {
        u32::try_from(states.iter().filter(|s| **s == state).count()).unwrap_or(u32::MAX)
    };
    let furthest_checkpoint = view
        .set
        .checkpoints_json
        .as_object()
        .into_iter()
        .flat_map(|map| map.values())
        .filter_map(|v| v.as_i64().map(|n| (n, v)))
        .reduce(|best, cur| {
            if view.walk.further(cur.0, best.0) {
                cur
            } else {
                best
            }
        })
        .map(|(_, v)| v.clone());
    Ok(Some(ShardSetSummary {
        total: Some(view.walk.total()),
        done: count(ShardState::Done),
        running: count(ShardState::Running),
        queued: count(ShardState::Queued),
        failed: count(ShardState::Failed),
        furthest_checkpoint,
        set: view.set,
    }))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use chronon_backend_mem::InMemorySchedulerStore;
    use chronon_core::{Cursor, CursorSource, Sharding};

    struct Range(Option<(i64, i64)>);

    #[async_trait]
    impl CursorSource for Range {
        async fn bounds(&self, _field: &str) -> Result<Option<(Value, Value)>> {
            Ok(self.0.map(|(lo, hi)| (json!(lo), json!(hi))))
        }
        fn is_indexed(&self, _field: &str) -> bool {
            true
        }
    }

    struct Fixture {
        store: Arc<dyn SchedulerStore>,
        job: Job,
        parent: Run,
        sources: CursorSources,
    }

    async fn fixture(
        bounds: Option<(i64, i64)>,
        rows: u32,
        concurrency: i32,
        on_shard_failure: OnShardFailure,
    ) -> Fixture {
        let store: Arc<dyn SchedulerStore> = Arc::new(InMemorySchedulerStore::new());
        let mut job = Job::new("sharded", "walk");
        job.concurrency = concurrency;
        job.set_sharding(&Sharding {
            cursor: Cursor {
                field: "Photo.id".into(),
                order: CursorOrder::Ascending,
            },
            rows_per_shard: rows,
            checkpoint_every: 0,
            on_shard_failure,
        });
        store.upsert_job(&job).await.unwrap();
        let mut parent = Run::for_job(&job.job_id, "walk", Utc::now());
        parent.start();
        parent.status = RunStatus::Running;
        store.create_run(&parent).await.unwrap();
        let mut sources = CursorSources::new();
        sources.insert("Photo.id", Arc::new(Range(bounds)));
        Fixture {
            store,
            job,
            parent,
            sources,
        }
    }

    impl Fixture {
        async fn start(&mut self) -> Option<ShardSet> {
            start_set(&self.store, &self.sources, &mut self.parent, &self.job).await;
            self.store
                .get_shard_set_for_run(&self.parent.run_id)
                .await
                .unwrap()
        }

        async fn runs(&self, set: &ShardSet) -> Vec<Run> {
            let mut runs = self
                .store
                .list_runs_for_set(&set.set_id, None, 1_000)
                .await
                .unwrap();
            runs.sort_by_key(|r| (r.child_index, r.scheduled_for));
            runs
        }

        async fn queued(&self, set: &ShardSet) -> Vec<Run> {
            self.runs(set)
                .await
                .into_iter()
                .filter(|r| r.status == RunStatus::Queued)
                .collect()
        }

        async fn parent_status(&self) -> RunStatus {
            self.store
                .get_run(&self.parent.run_id)
                .await
                .unwrap()
                .unwrap()
                .status
        }

        /// Finish `run` the way a worker does.
        async fn finish(&self, mut run: Run, ok: bool) {
            if ok {
                run.complete();
            } else {
                run.fail("boom");
                before_final_failure(&self.store, &run, &self.job).await;
            }
            self.store.update_run(&run).await.unwrap();
            on_shard_done(&self.store, &run, &self.job).await;
        }
    }

    fn shard(run: &Run) -> ShardValues {
        serde_json::from_value::<RunValues>(run.run_values_json.clone())
            .unwrap()
            .shard
            .unwrap()
    }

    #[tokio::test]
    async fn hands_out_up_to_concurrency_and_settles_success() {
        let mut f = fixture(Some((1, 35)), 10, 2, OnShardFailure::Continue).await;
        let set = f.start().await.expect("set");
        let mut seen = Vec::new();
        loop {
            let queued = f.queued(&set).await;
            assert!(queued.len() <= 2, "at most Runs at once queued");
            let Some(run) = queued.into_iter().next() else {
                break;
            };
            let values = shard(&run);
            assert_eq!(values.count, Some(4));
            assert_eq!(values.resume_from, values.start);
            seen.push((values.index, values.start.clone(), values.end.clone()));
            f.finish(run, true).await;
        }
        assert_eq!(
            seen,
            vec![
                (0, json!(1), json!(11)),
                (1, json!(11), json!(21)),
                (2, json!(21), json!(31)),
                (3, json!(31), json!(36)),
            ]
        );
        assert_eq!(f.parent_status().await, RunStatus::Success);
        let parent = f.store.get_run(&f.parent.run_id).await.unwrap().unwrap();
        assert!(parent.claim_lease_until.is_none());
    }

    #[tokio::test]
    async fn shard_values_point_at_parent() {
        let mut f = fixture(Some((1, 5)), 10, 1, OnShardFailure::Continue).await;
        let set = f.start().await.expect("set");
        let run = f.queued(&set).await.remove(0);
        let values: RunValues = serde_json::from_value(run.run_values_json.clone()).unwrap();
        assert_eq!(values.run.trigger, RunTrigger::Shard);
        assert_eq!(values.parent.unwrap().run_id, f.parent.run_id);
        assert_eq!(values.root.run_id, f.parent.run_id);
        assert_eq!(run.child_set_id.as_deref(), Some(set.set_id.as_str()));
    }

    #[tokio::test]
    async fn continue_moves_on_and_fails_parent_at_the_end() {
        let mut f = fixture(Some((1, 20)), 10, 1, OnShardFailure::Continue).await;
        let set = f.start().await.expect("set");
        let first = f.queued(&set).await.remove(0);
        f.finish(first, false).await;
        let second = f.queued(&set).await.remove(0);
        assert_eq!(second.child_index, Some(1));
        f.finish(second, true).await;
        assert_eq!(f.parent_status().await, RunStatus::Failed);
    }

    #[tokio::test]
    async fn stop_cancels_queued_shards_and_fails_parent() {
        let mut f = fixture(Some((1, 100)), 10, 2, OnShardFailure::Stop).await;
        let set = f.start().await.expect("set");
        let mut queued = f.queued(&set).await;
        assert_eq!(queued.len(), 2);
        let first = queued.remove(0);
        f.finish(first, false).await;
        let runs = f.runs(&set).await;
        assert_eq!(runs.len(), 2, "nothing new handed out");
        assert_eq!(runs[1].status, RunStatus::Canceled);
        assert_eq!(f.parent_status().await, RunStatus::Failed);
        assert!(
            f.store
                .get_shard_set(&set.set_id)
                .await
                .unwrap()
                .unwrap()
                .paused
        );
        assert!(resume_set(&f.store, &set.set_id).await.is_err());
    }

    #[tokio::test]
    async fn pause_after_retries_then_resume_from_checkpoint() {
        let mut f = fixture(Some((1, 20)), 10, 1, OnShardFailure::PauseAfterRetries).await;
        let set = f.start().await.expect("set");
        let first = f.queued(&set).await.remove(0);
        f.store
            .set_shard_checkpoint(&set.set_id, 0, &json!(5))
            .await
            .unwrap();
        f.finish(first, false).await;

        let paused = f.store.get_shard_set(&set.set_id).await.unwrap().unwrap();
        assert!(paused.paused);
        assert!(f.queued(&set).await.is_empty(), "no hand-out while paused");
        assert_eq!(f.parent_status().await, RunStatus::Running);
        let summary = summary_for_run(&f.store, &f.parent.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((summary.failed, summary.done), (1, 0));
        assert_eq!(summary.furthest_checkpoint, Some(json!(5)));

        resume_set(&f.store, &set.set_id).await.unwrap();
        let again = f.queued(&set).await.remove(0);
        assert_eq!(again.child_index, Some(0));
        let mut values: RunValues = serde_json::from_value(again.run_values_json.clone()).unwrap();
        refresh_resume_from(&f.store, &again, &mut values)
            .await
            .unwrap();
        assert_eq!(values.shard.unwrap().resume_from, json!(5));

        f.finish(again, true).await;
        let second = f.queued(&set).await.remove(0);
        assert_eq!(second.child_index, Some(1));
        f.finish(second, true).await;
        assert_eq!(f.parent_status().await, RunStatus::Success);
    }

    #[tokio::test]
    async fn claim_after_a_pause_is_refused_and_keeps_the_pause() {
        let mut f = fixture(Some((1, 100)), 10, 1, OnShardFailure::Continue).await;
        let set = f.start().await.expect("set");
        // A worker loaded the set unpaused, then a pause landed before its claim.
        let stale = SetView::load(&f.store, &set.set_id).await.unwrap().unwrap();
        assert!(!stale.set.paused);
        pause_set(&f.store, &set.set_id).await.unwrap();
        let claimed = f
            .store
            .advance_shard_set(&set.set_id, &stale.set.next_start, &json!(21))
            .await
            .unwrap();
        assert!(!claimed);
        let after = f.store.get_shard_set(&set.set_id).await.unwrap().unwrap();
        assert!(after.paused);
        assert_eq!(after.next_start, stale.set.next_start);
        // And the hand-out itself stays put while paused.
        fill(&f.store, &set.set_id).await.unwrap();
        assert_eq!(f.runs(&set).await.len(), 1);
    }

    #[tokio::test]
    async fn pause_set_stops_hand_out_until_resume() {
        let mut f = fixture(Some((1, 30)), 10, 1, OnShardFailure::Continue).await;
        let set = f.start().await.expect("set");
        pause_set(&f.store, &set.set_id).await.unwrap();
        let first = f.queued(&set).await.remove(0);
        f.finish(first, true).await;
        assert!(f.queued(&set).await.is_empty());
        resume_set(&f.store, &set.set_id).await.unwrap();
        assert_eq!(f.queued(&set).await.len(), 1);
        assert!(pause_set(&f.store, "missing").await.is_err());
    }

    #[tokio::test]
    async fn empty_cursor_completes_parent() {
        let mut f = fixture(None, 10, 1, OnShardFailure::Continue).await;
        assert!(f.start().await.is_none());
        assert_eq!(f.parent_status().await, RunStatus::Success);
    }

    #[tokio::test]
    async fn missing_source_fails_parent() {
        let mut f = fixture(Some((1, 10)), 10, 1, OnShardFailure::Continue).await;
        f.sources = CursorSources::new();
        assert!(f.start().await.is_none());
        assert_eq!(f.parent_status().await, RunStatus::Failed);
    }

    fn walk(first: i64, last: i64, rows: i64) -> Walk {
        Walk {
            first,
            last,
            rows,
            descending: last < first,
        }
    }

    #[test]
    fn ascending_cuts_cover_every_value_once() {
        let w = walk(1, 23_000, 5_000);
        assert_eq!(w.total(), 5);
        let mut start = w.first;
        let mut covered = 0;
        let mut ranges = Vec::new();
        while let Some((index, s, e)) = w.cut(start) {
            ranges.push((index, s, e));
            covered += e - s;
            start = e;
        }
        assert_eq!(
            ranges,
            vec![
                (0, 1, 5_001),
                (1, 5_001, 10_001),
                (2, 10_001, 15_001),
                (3, 15_001, 20_001),
                (4, 20_001, 23_001),
            ]
        );
        assert_eq!(covered, 23_000);
        assert_eq!(w.handed(start), 5);
    }

    #[test]
    fn descending_cuts_walk_down() {
        let w = walk(10, 1, 4);
        assert_eq!(w.total(), 3);
        assert_eq!(w.cut(10), Some((0, 10, 6)));
        assert_eq!(w.cut(6), Some((1, 6, 2)));
        assert_eq!(w.cut(2), Some((2, 2, 0)));
        assert_eq!(w.cut(0), None);
        assert_eq!(w.handed(6), 1);
        assert_eq!(w.handed(0), 3);
    }

    #[test]
    fn single_value_is_one_shard() {
        let w = walk(7, 7, 100);
        assert_eq!(w.total(), 1);
        assert_eq!(w.cut(7), Some((0, 7, 8)));
        assert_eq!(w.cut(8), None);
    }

    #[test]
    fn handed_counts_partial_last_range() {
        let w = walk(0, 9, 4);
        assert_eq!(w.handed(0), 0);
        assert_eq!(w.handed(4), 1);
        assert_eq!(w.handed(8), 2);
        assert_eq!(w.handed(10), 3);
    }

    #[test]
    fn further_follows_direction() {
        assert!(walk(0, 10, 1).further(5, 3));
        assert!(walk(10, 0, 1).further(3, 5));
    }
}
