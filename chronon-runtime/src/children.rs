//! Settling child sets: recording each child's final result, settling a set, starting its
//! `then` job, and finishing a parent that waits for its children.
//!
//! A parent whose child policy is [`ParentWaits::ForAll`] stays [`RunStatus::Running`] after
//! its script returns, with no `claimed_by` and no lease, so lease reclaim leaves it alone and
//! its worker slot is free. The child whose result completes the last open set finishes it.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::Utc;
use chronon_core::models::{ChildOutcome, ChildSet, Run, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::{
    is_system_shaped_actor, ChildPolicy, OnChildFailure, ParentValues, ParentWaits, RunTrigger,
    RunValues, Template,
};
use chronon_scheduler::job_execution_pool_id;
use serde_json::Value;
use tracing::{info, warn};

use crate::retry::finalize_failed_run;

/// `claimed_by` written while a waiting parent is being finished, so only one caller does it.
const SETTLER: &str = "chronon:settle";

/// Persist a run whose script returned `Ok`.
///
/// When the run spawned a set whose child job's policy is [`ParentWaits::ForAll`] and that set
/// hasn't settled, the run stays `Running` with its claim and lease cleared. Otherwise it is
/// marked [`RunStatus::Success`], and when it is itself a child, its set is told.
///
/// `spawned` is whether the run's script spawned a set; when it didn't, no set is looked up.
pub(crate) async fn complete_run(store: &Arc<dyn SchedulerStore>, mut run: Run, spawned: bool) {
    if spawned && waits_for_children(store, &run.run_id).await {
        run.claimed_by = None;
        run.claim_lease_until = None;
        if let Err(e) = store.update_run(&run).await {
            warn!(run_id = %run.run_id, error = %e, "failed to persist parent waiting on children");
            return;
        }
        info!(run_id = %run.run_id, "parent run waiting on its children");
        // Its children may all have finished before it started waiting.
        finish_parent_if_waiting(store, &run.run_id).await;
        return;
    }
    let script_duration = run.duration_ms;
    run.complete();
    if script_duration.is_some() {
        run.duration_ms = script_duration;
    }
    if let Err(e) = store.update_run(&run).await {
        warn!(run_id = %run.run_id, error = %e, "failed to persist successful run");
        return;
    }
    on_child_final(store, &run, ChildOutcome::Succeeded).await;
}

/// Boxed future for the settle path, which recurses (a parent can itself be a child).
pub(crate) type SettleFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Record the final result of `run` (after its last attempt) on its child set, if it has one.
///
/// Under [`OnChildFailure::StopSiblings`] a failure also cancels the set's queued children
/// (recorded as skipped) and fails a waiting parent right away. The call that brings the set's
/// count to its size settles it.
pub(crate) fn on_child_final<'a>(
    store: &'a Arc<dyn SchedulerStore>,
    run: &'a Run,
    outcome: ChildOutcome,
) -> SettleFuture<'a> {
    Box::pin(async move {
        let Some(set_id) = run.child_set_id.as_deref() else {
            return;
        };
        // Shard runs carry their shard set's id in the same field; only child sets count here.
        match store.get_child_set(set_id).await {
            Ok(Some(_)) => {}
            Ok(None) => return,
            Err(e) => {
                warn!(set_id, error = %e, "failed to load child set");
                return;
            }
        }
        let Some(set) = record(store, set_id, outcome).await else {
            return;
        };
        if outcome != ChildOutcome::Failed {
            return;
        }
        let policy = child_policy(store, &set.child_job_id).await;
        if policy.on_child_failure != OnChildFailure::StopSiblings {
            return;
        }
        match store.cancel_queued_runs_in_set(set_id, Utc::now()).await {
            Ok(canceled) => {
                info!(
                    set_id,
                    canceled = canceled.len(),
                    "stopped siblings after a child failed"
                );
                for _ in canceled {
                    record(store, set_id, ChildOutcome::Skipped).await;
                }
            }
            Err(e) => warn!(set_id, error = %e, "failed to cancel queued siblings"),
        }
        finish_parent_if_waiting(store, &set.parent_run_id).await;
    })
}

/// Add one result to the set; settle it when this result is the last one.
async fn record(
    store: &Arc<dyn SchedulerStore>,
    set_id: &str,
    outcome: ChildOutcome,
) -> Option<ChildSet> {
    match store.record_child_result(set_id, outcome).await {
        Ok(set) => {
            // Each increment is atomic, so exactly one call sees the count reached.
            if set.finished() == set.count {
                settle(store, &set).await;
            }
            Some(set)
        }
        Err(e) => {
            warn!(set_id, error = %e, "failed to record child result");
            None
        }
    }
}

/// Settle `set`: stamp it, start its `then` job once, and finish its parent if it waits.
pub(crate) async fn settle(store: &Arc<dyn SchedulerStore>, set: &ChildSet) {
    if let Err(e) = store.settle_child_set(&set.set_id, Utc::now()).await {
        warn!(set_id = %set.set_id, error = %e, "failed to settle child set");
    }
    info!(
        set_id = %set.set_id,
        succeeded = set.succeeded,
        failed = set.failed,
        skipped = set.skipped,
        "child set settled"
    );
    let policy = child_policy(store, &set.child_job_id).await;
    if let Some(then) = policy.then.as_deref() {
        enqueue_then(store, then, &set.parent_run_id).await;
    }
    finish_parent_if_waiting(store, &set.parent_run_id).await;
}

/// The child job's policy; the default when the job is gone.
async fn child_policy(store: &Arc<dyn SchedulerStore>, child_job_id: &str) -> ChildPolicy {
    match store.get_job(child_job_id).await {
        Ok(Some(job)) => job.child_policy(),
        Ok(None) => ChildPolicy::default(),
        Err(e) => {
            warn!(child_job_id, error = %e, "failed to load child job policy");
            ChildPolicy::default()
        }
    }
}

/// Where a parent stands with its sets.
enum ParentState {
    /// A `ForAll` set is still open.
    Waiting,
    /// Every `ForAll` set settled (or a `StopSiblings` set failed); `failed` children count
    /// against the parent.
    Done { failed: u32 },
}

async fn parent_state(store: &Arc<dyn SchedulerStore>, parent_run_id: &str) -> ParentState {
    let sets = match store.list_child_sets_for_run(parent_run_id).await {
        Ok(sets) => sets,
        Err(e) => {
            // Keep waiting: the next child result tries again. Treating an error as done
            // could end the parent while children are open, or hide failed ones.
            warn!(parent_run_id, error = %e, "failed to list child sets; parent keeps waiting");
            return ParentState::Waiting;
        }
    };
    let mut policies: HashMap<String, ChildPolicy> = HashMap::new();
    let mut open = false;
    let mut failed = 0u32;
    let mut stopped = false;
    for set in sets {
        if !policies.contains_key(&set.child_job_id) {
            let policy = child_policy(store, &set.child_job_id).await;
            policies.insert(set.child_job_id.clone(), policy);
        }
        let Some(policy) = policies.get(&set.child_job_id) else {
            continue;
        };
        if policy.parent_waits == ParentWaits::Never {
            continue;
        }
        if set.settled_at.is_none() && set.finished() < set.count {
            open = true;
        }
        match policy.on_child_failure {
            OnChildFailure::Continue => {}
            OnChildFailure::FailParent => failed = failed.saturating_add(set.failed),
            OnChildFailure::StopSiblings => {
                failed = failed.saturating_add(set.failed);
                stopped |= set.failed > 0;
            }
        }
    }
    if open && !stopped {
        ParentState::Waiting
    } else {
        ParentState::Done { failed }
    }
}

/// Whether a parent that just returned `Ok` must wait for an open `ForAll` set.
async fn waits_for_children(store: &Arc<dyn SchedulerStore>, run_id: &str) -> bool {
    matches!(parent_state(store, run_id).await, ParentState::Waiting)
}

/// Finish `parent_run_id` when it is waiting on its children and they are done.
///
/// [`SchedulerStore::take_waiting_run`] makes sure only one caller does it. A failed parent goes
/// through [`finalize_failed_run`], so its own retry policy applies.
async fn finish_parent_if_waiting(store: &Arc<dyn SchedulerStore>, parent_run_id: &str) {
    let mut parent = match store.get_run(parent_run_id).await {
        Ok(Some(run)) => run,
        Ok(None) => return,
        Err(e) => {
            warn!(parent_run_id, error = %e, "failed to load parent run");
            return;
        }
    };
    if parent.status != RunStatus::Running || parent.claimed_by.is_some() {
        return;
    }
    let ParentState::Done { failed } = parent_state(store, parent_run_id).await else {
        return;
    };
    match store.take_waiting_run(parent_run_id, SETTLER).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(e) => {
            warn!(parent_run_id, error = %e, "failed to take waiting parent");
            return;
        }
    }
    // `parent` was read just before the take, and a waiting parent's script has returned, so
    // only `claimed_by` changed since; finishing from this copy needs no second read that could
    // fail and leave the parent claimed by the settler.
    parent.claimed_by = None;
    if failed > 0 {
        let message = format!("{failed} child runs failed");
        let job = match parent.job_id.as_deref() {
            Some(id) => store.get_job(id).await.ok().flatten(),
            None => None,
        };
        if let Some(job) = job {
            finalize_failed_run(store, parent, &job, RunStatus::Failed, message, None).await;
        } else {
            parent.fail(message);
            if let Err(e) = store.update_run(&parent).await {
                warn!(parent_run_id, error = %e, "failed to persist failed parent");
                return;
            }
            on_child_final(store, &parent, ChildOutcome::Failed).await;
        }
        return;
    }
    parent.complete();
    if let Err(e) = store.update_run(&parent).await {
        warn!(parent_run_id, error = %e, "failed to persist finished parent");
        return;
    }
    info!(parent_run_id, "parent run finished after its children");
    on_child_final(store, &parent, ChildOutcome::Succeeded).await;
}

/// The actor a `then` run uses: the `then` job's own stored actor, or the parent's when the job
/// has none. Like child actors, a System actor is never started from a parent that isn't
/// System; `None` means refuse.
fn then_actor(job_actor: &Value, parent_actor: &Value) -> Option<Value> {
    if job_actor.is_null() {
        return Some(parent_actor.clone());
    }
    if is_system_shaped_actor(job_actor) && !is_system_shaped_actor(parent_actor) {
        return None;
    }
    Some(job_actor.clone())
}

/// Enqueue one run of `then_job_id` with `parent.*` pointing at the parent run.
async fn enqueue_then(store: &Arc<dyn SchedulerStore>, then_job_id: &str, parent_run_id: &str) {
    let job = match store.get_job(then_job_id).await {
        Ok(Some(job)) => job,
        Ok(None) => {
            warn!(then_job_id, "`then` job not found; skipping");
            return;
        }
        Err(e) => {
            warn!(then_job_id, error = %e, "failed to load `then` job");
            return;
        }
    };
    if !matches!(
        job.schedule_kind,
        ScheduleKind::Manual | ScheduleKind::Child { .. }
    ) {
        warn!(
            then_job_id,
            "`then` job must be a child or manual job; skipping"
        );
        return;
    }
    let Ok(Some(parent)) = store.get_run(parent_run_id).await else {
        warn!(parent_run_id, "parent run not found for `then`; skipping");
        return;
    };
    let parent_job = match parent.job_id.as_deref() {
        Some(id) => store.get_job(id).await.ok().flatten(),
        None => None,
    };
    let parent_values = parent_job.as_ref().map(|pj| {
        RunValues::for_run(&parent, pj).unwrap_or_else(|_| RunValues::from_run(&parent, pj))
    });

    let mut run = Run::for_job(&job.job_id, &job.script_name, Utc::now());
    run.parent_run_id = Some(parent.run_id.clone());
    run.pool_id = Some(job_execution_pool_id(&job));
    let Some(actor) = then_actor(&job.actor_json, &parent.actor_json) else {
        warn!(
            then_job_id,
            "`then` job runs as System but the parent doesn't; skipping"
        );
        return;
    };
    run.actor_json = actor;
    let mut values = RunValues::from_run(&run, &job);
    values.run.trigger = RunTrigger::Child;
    if let Some(pv) = &parent_values {
        values.root = pv.root.clone();
        values.depth = pv.depth + 1;
    }
    run.root_run_id = Some(values.root.run_id.clone());
    values.parent = Some(ParentValues {
        run_id: parent.run_id.clone(),
        job_id: parent.job_id.clone().unwrap_or_default(),
        job_name: parent_job.map(|j| j.job_name).unwrap_or_default(),
        attempt: u32::try_from(parent.attempt).unwrap_or(1),
        scheduled_for: parent.scheduled_for,
        params: parent.params_json.as_object().cloned().unwrap_or_default(),
        output: parent.outputs_json.as_object().cloned().unwrap_or_default(),
    });
    let params = Template::for_job(&job).and_then(|t| t.resolve(&values));
    let encoded = serde_json::to_value(&values);
    match (params, encoded) {
        (Ok(params), Ok(encoded)) => {
            run.params_json = params;
            run.run_values_json = encoded;
        }
        (Err(e), _) => {
            warn!(then_job_id, error = %e, "`then` job params did not resolve; skipping");
            return;
        }
        (_, Err(e)) => {
            warn!(then_job_id, error = %e, "failed to encode `then` run values; skipping");
            return;
        }
    }
    match store.create_run(&run).await {
        Ok(()) => info!(then_job_id, run_id = %run.run_id, "enqueued `then` run"),
        Err(e) => warn!(then_job_id, error = %e, "failed to enqueue `then` run"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn then_actor_never_hands_system_to_a_non_system_parent() {
        let user = json!({"User": "u1"});
        let system = json!({"System": {}});
        let service = json!({"ServiceUser": "svc"});
        assert_eq!(then_actor(&Value::Null, &user), Some(user.clone()));
        assert_eq!(then_actor(&service, &user), Some(service.clone()));
        assert_eq!(then_actor(&system, &user), None);
        assert_eq!(then_actor(&system, &system), Some(system.clone()));
    }
}
