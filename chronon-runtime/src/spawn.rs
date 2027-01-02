//! Spawning child sets from a running parent: [`ChildSpawner`] and the spawn itself.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use chronon_core::models::{Job, Run, RunStatus, ScheduleKind};
use chronon_core::store::SchedulerStore;
use chronon_core::{
    is_system_shaped_actor, ChildActor, ChildSet, ChildSetHandle, ChildSpec, ChildValues,
    ChrononError, ContextFactory, IntoChildSpecs, OnParentRetry, ParentValues, Result, RunControl,
    RunTrigger, RunValues, SpawnRefusal, Template, MAX_CHILDREN,
};
use chronon_scheduler::job_execution_pool_id;
use serde_json::{json, Map, Value};
use tracing::{info, Instrument};

/// A spawn of runs of one child job, started with
/// [`RunControlExt::children`](crate::RunControlExt::children).
///
/// # Examples
///
/// ```
/// use chronon_core::{ChildSpec, Result, ScriptContext};
/// use chronon_runtime::RunControlExt;
/// use serde_json::json;
///
/// async fn reindex(ctx: Box<dyn ScriptContext>) -> Result<()> {
///     ctx.set_output("snapshot_at", "2026-11-24T00:00:00Z").await?;
///     // 50 children, told apart by {child.index}.
///     let set = ctx.children("reindex-part").spawn(ChildSpec::count(50)).await?;
///     assert_eq!(set.count(), 50);
///
///     // Or one child per item, each with its own {child.key} and {child.item.*}.
///     ctx.children("family-digest")
///         .spawn(["f1", "f2"].map(|id| ChildSpec::keyed(id).item(json!({ "family_id": id }))))
///         .await?;
///     Ok(())
/// }
/// ```
#[must_use = "a spawner does nothing until `spawn` is awaited"]
pub struct ChildSpawner {
    control: Option<Arc<dyn RunControl>>,
    child_job: String,
}

impl ChildSpawner {
    pub(crate) fn new(control: Option<Arc<dyn RunControl>>, child_job: String) -> Self {
        Self { control, child_job }
    }

    /// Spawn one child per entry of `specs` (a [`ChildSpec::count`] counts as `n`), all
    /// `Queued`, in one store transaction.
    ///
    /// Each child's run values hold this run as `parent.*` (with its outputs as they are now)
    /// and its place in the set as `child.*`; the child job's params template is resolved
    /// against them. The child job's [`ChildPolicy`](chronon_core::ChildPolicy) then decides
    /// whether this run waits for the set, what a failed child does, and who each child runs
    /// as.
    ///
    /// # Errors
    ///
    /// Nothing is written on any error.
    ///
    /// - [`ChrononError::SpawnRefused`] when the child job is missing, paused, not a child of
    ///   this run's job, asked for more than [`MAX_CHILDREN`] children, the specs mix counts
    ///   with keys or repeat a key, a template value is missing, or a `FromItem` actor field is
    ///   missing.
    /// - [`ChrononError::ActorNotAllowed`] when a child actor isn't the parent's own and the host
    ///   factory's [`ContextFactory::may_act_as`] says no, or it is System and the parent isn't.
    /// - [`ChrononError::RunControlUnavailable`] outside a Chronon worker run.
    /// - The store's error when reading jobs or writing the set fails.
    pub async fn spawn(self, specs: impl IntoChildSpecs) -> Result<ChildSetHandle> {
        let Some(control) = self.control else {
            return Err(ChrononError::RunControlUnavailable);
        };
        control
            .spawn_children(self.child_job, specs.into_child_specs())
            .await
    }
}

/// The spawning run, as its worker sees it.
pub(crate) struct SpawnParent<'a> {
    pub(crate) run: &'a Run,
    pub(crate) values: &'a RunValues,
    pub(crate) outputs: Map<String, Value>,
}

/// One child before it becomes a run.
struct Entry {
    index: u32,
    key: Option<String>,
    item: Option<Value>,
}

pub(crate) async fn spawn_children(
    store: &Arc<dyn SchedulerStore>,
    factory: Option<&dyn ContextFactory>,
    parent: &SpawnParent<'_>,
    child_job: &str,
    specs: Vec<ChildSpec>,
) -> Result<ChildSetHandle> {
    let span = tracing::info_span!(
        "chronon.spawn",
        parent_run_id = %parent.run.run_id,
        child_job = %child_job,
        set_id = tracing::field::Empty,
        count = tracing::field::Empty,
    );
    async {
        let refuse = |reason| ChrononError::SpawnRefused {
            parent_run_id: parent.run.run_id.clone(),
            child_job: child_job.to_string(),
            reason,
        };
        let job = load_child_job(store, parent.run, child_job)
            .await?
            .map_err(&refuse)?;
        let entries = expand(specs).map_err(&refuse)?;
        let count = u32::try_from(entries.len()).map_err(|_| refuse(SpawnRefusal::OverCap))?;
        let policy = job.child_policy();

        let finished = if policy.on_parent_retry == OnParentRetry::SkipFinished {
            finished_children(store, parent, &job).await?
        } else {
            FinishedChildren::default()
        };

        let mut set = ChildSet::new(&parent.run.run_id, &job.job_id, count);
        let template =
            Template::for_job(&job).map_err(|e| refuse(SpawnRefusal::Template(e.to_string())))?;
        let parent_values = parent_values(parent);
        let mut runs = Vec::with_capacity(entries.len());
        for entry in entries {
            let actor = child_actor(factory, parent.run, &policy.actor, entry.item.as_ref())
                .await
                .map_err(|e| match e {
                    ActorError::Missing => refuse(SpawnRefusal::ActorMissing),
                    ActorError::NotAllowed => ChrononError::ActorNotAllowed {
                        parent_run_id: parent.run.run_id.clone(),
                        child_job: child_job.to_string(),
                    },
                })?;
            if finished.contains(&entry) {
                set.skipped += 1;
                continue;
            }
            let run = child_run(&job, parent, &parent_values, &set, entry, actor, &template)
                .map_err(|e| refuse(SpawnRefusal::Template(e.to_string())))?;
            runs.push(run);
        }

        tracing::Span::current().record("set_id", set.set_id.as_str());
        tracing::Span::current().record("count", count);
        store.create_child_set_with_runs(&set, &runs).await?;
        info!(skipped = set.skipped, "spawned child set");
        if set.finished() == set.count {
            crate::children::settle(store, &set).await;
        }
        Ok(ChildSetHandle {
            id: set.set_id,
            count,
        })
    }
    .instrument(span)
    .await
}

/// The child job, or why it can't be spawned from this run.
async fn load_child_job(
    store: &Arc<dyn SchedulerStore>,
    parent: &Run,
    child_job: &str,
) -> Result<std::result::Result<Job, SpawnRefusal>> {
    let Some(job) = store.get_job_by_name(child_job).await? else {
        return Ok(Err(SpawnRefusal::ChildJobMissing));
    };
    let is_child = matches!(
        &job.schedule_kind,
        ScheduleKind::Child { parent_job_id } if Some(parent_job_id) == parent.job_id.as_ref()
    );
    if !is_child {
        return Ok(Err(SpawnRefusal::NotAChildOfThisJob));
    }
    if !job.enabled {
        return Ok(Err(SpawnRefusal::ChildJobDisabled));
    }
    Ok(Ok(job))
}

fn expand(specs: Vec<ChildSpec>) -> std::result::Result<Vec<Entry>, SpawnRefusal> {
    if let [ChildSpec::Count(n)] = specs.as_slice() {
        if *n > MAX_CHILDREN {
            return Err(SpawnRefusal::OverCap);
        }
        return Ok((0..*n)
            .map(|index| Entry {
                index,
                key: None,
                item: None,
            })
            .collect());
    }
    if specs.len() > MAX_CHILDREN as usize {
        return Err(SpawnRefusal::OverCap);
    }
    let mut keys = HashSet::with_capacity(specs.len());
    let mut entries = Vec::with_capacity(specs.len());
    for (index, spec) in (0u32..).zip(specs) {
        let ChildSpec::Keyed { key, item } = spec else {
            return Err(SpawnRefusal::BadSpecs);
        };
        if !keys.insert(key.clone()) {
            return Err(SpawnRefusal::BadSpecs);
        }
        entries.push(Entry {
            index,
            key: Some(key),
            item,
        });
    }
    Ok(entries)
}

/// Keys (keyed sets) and indexes (count sets) of children that already succeeded for an earlier
/// attempt of this parent.
#[derive(Default)]
struct FinishedChildren {
    keys: HashSet<String>,
    indexes: HashSet<u32>,
}

impl FinishedChildren {
    fn contains(&self, entry: &Entry) -> bool {
        match &entry.key {
            Some(key) => self.keys.contains(key),
            None => self.indexes.contains(&entry.index),
        }
    }
}

/// Children of `job` that succeeded under this run's root for an earlier attempt of this same
/// parent. Only retries look: a first attempt has no earlier children of its own.
async fn finished_children(
    store: &Arc<dyn SchedulerStore>,
    parent: &SpawnParent<'_>,
    job: &Job,
) -> Result<FinishedChildren> {
    let mut finished = FinishedChildren::default();
    if parent.values.run.attempt <= 1 {
        return Ok(finished);
    }
    let succeeded = store
        .list_runs_for_root(
            &parent.values.root.run_id,
            &job.job_id,
            Some(RunStatus::Success),
        )
        .await?;
    // Another run under the same root (a sibling of this parent) may spawn the same child job;
    // only children whose parent is an earlier attempt of this run count.
    let mut same_parent: HashMap<String, bool> = HashMap::new();
    for run in succeeded {
        let Some(parent_id) = run.parent_run_id.clone() else {
            continue;
        };
        let is_ours = if let Some(known) = same_parent.get(&parent_id) {
            *known
        } else {
            let ours = store
                .get_run(&parent_id)
                .await?
                .is_some_and(|earlier| same_attempt_chain(&earlier, parent.run));
            same_parent.insert(parent_id, ours);
            ours
        };
        if !is_ours {
            continue;
        }
        let Some(child) = serde_json::from_value::<RunValues>(run.run_values_json)
            .ok()
            .and_then(|v| v.child)
        else {
            continue;
        };
        match child.key {
            Some(key) => {
                finished.keys.insert(key);
            }
            None => {
                finished.indexes.insert(child.index);
            }
        }
    }
    Ok(finished)
}

/// Whether `earlier` and `current` are attempts of the same run: retries copy the job, lineage
/// and set position.
fn same_attempt_chain(earlier: &Run, current: &Run) -> bool {
    earlier.run_id != current.run_id
        && earlier.job_id == current.job_id
        && earlier.parent_run_id == current.parent_run_id
        && earlier.child_set_id == current.child_set_id
        && earlier.child_index == current.child_index
}

fn parent_values(parent: &SpawnParent<'_>) -> ParentValues {
    ParentValues {
        run_id: parent.run.run_id.clone(),
        job_id: parent.values.job.id.clone(),
        job_name: parent.values.job.name.clone(),
        attempt: parent.values.run.attempt,
        scheduled_for: parent.values.run.scheduled_for,
        params: parent
            .run
            .params_json
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output: parent.outputs.clone(),
    }
}

enum ActorError {
    Missing,
    NotAllowed,
}

/// The actor one child runs as, per the child job's [`ChildActor`].
///
/// The parent's own actor is always allowed. Any other needs the host's `may_act_as`, and a
/// System actor is never handed to a child of a parent that isn't System.
async fn child_actor(
    factory: Option<&dyn ContextFactory>,
    parent: &Run,
    rule: &ChildActor,
    item: Option<&Value>,
) -> std::result::Result<Value, ActorError> {
    let actor = match rule {
        ChildActor::Inherit => return Ok(parent.actor_json.clone()),
        ChildActor::FromItem(field) => item
            .and_then(|item| item.get(field))
            .filter(|v| !v.is_null())
            .cloned()
            .ok_or(ActorError::Missing)?,
        ChildActor::ServiceUser(id) => json!({ "ServiceUser": id }),
    };
    if actor == parent.actor_json {
        return Ok(actor);
    }
    if is_system_shaped_actor(&actor) && !is_system_shaped_actor(&parent.actor_json) {
        return Err(ActorError::NotAllowed);
    }
    match factory {
        Some(factory) if factory.may_act_as(&parent.actor_json, &actor).await => Ok(actor),
        _ => Err(ActorError::NotAllowed),
    }
}

fn child_run(
    job: &Job,
    parent: &SpawnParent<'_>,
    parent_values: &ParentValues,
    set: &ChildSet,
    entry: Entry,
    actor: Value,
    template: &Template,
) -> Result<Run> {
    let mut run = Run::for_job(&job.job_id, &job.script_name, Utc::now());
    run.parent_run_id = Some(parent.run.run_id.clone());
    run.root_run_id = Some(parent.values.root.run_id.clone());
    run.child_index = i32::try_from(entry.index).ok();
    run.child_set_id = Some(set.set_id.clone());
    run.pool_id = Some(job_execution_pool_id(job));
    run.actor_json = actor;

    let mut values = RunValues::from_run(&run, job);
    values.run.trigger = RunTrigger::Child;
    values.root = parent.values.root.clone();
    values.depth = parent.values.depth + 1;
    values.parent = Some(parent_values.clone());
    values.child = Some(ChildValues {
        index: entry.index,
        number: entry.index + 1,
        count: set.count,
        key: entry.key,
        item: entry.item,
        set_id: set.set_id.clone(),
    });
    run.params_json = template.resolve(&values)?;
    run.run_values_json = serde_json::to_value(&values)?;
    Ok(run)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronon_core::ActAsFuture;

    #[test]
    fn count_expands_to_indexes() {
        let entries = expand(vec![ChildSpec::count(3)]).unwrap_or_default();
        let idx: Vec<_> = entries.iter().map(|e| e.index).collect();
        assert_eq!(idx, vec![0, 1, 2]);
        assert!(entries.iter().all(|e| e.key.is_none()));
    }

    #[test]
    fn over_cap_and_bad_specs_are_refused() {
        assert_eq!(
            expand(vec![ChildSpec::count(MAX_CHILDREN + 1)]).err(),
            Some(SpawnRefusal::OverCap)
        );
        assert_eq!(
            expand(vec![ChildSpec::count(1), ChildSpec::keyed("a")]).err(),
            Some(SpawnRefusal::BadSpecs)
        );
        assert_eq!(
            expand(vec![ChildSpec::keyed("a"), ChildSpec::keyed("a")]).err(),
            Some(SpawnRefusal::BadSpecs)
        );
        assert!(expand(Vec::new()).is_ok_and(|e| e.is_empty()));
    }

    struct Allow;
    impl ContextFactory for Allow {
        fn build(&self, _: &Value) -> Result<Box<dyn chronon_core::ScriptContext>> {
            Err(ChrononError::Identity("unused".into()))
        }
        fn may_act_as<'a>(&'a self, _: &'a Value, _: &'a Value) -> ActAsFuture<'a> {
            Box::pin(async {
                tokio::task::yield_now().await;
                true
            })
        }
    }

    struct Deny;
    impl ContextFactory for Deny {
        fn build(&self, _: &Value) -> Result<Box<dyn chronon_core::ScriptContext>> {
            Err(ChrononError::Identity("unused".into()))
        }
        fn may_act_as<'a>(&'a self, _: &'a Value, _: &'a Value) -> ActAsFuture<'a> {
            Box::pin(async {
                tokio::task::yield_now().await;
                false
            })
        }
    }

    #[tokio::test]
    async fn awaited_refusal_is_not_allowed() {
        let mut parent = Run::new("s", Utc::now());
        parent.actor_json = json!({"User": "u1"});
        let item = json!({"actor": {"User": "u2"}});
        assert!(matches!(
            child_actor(
                Some(&Deny),
                &parent,
                &ChildActor::FromItem("actor".into()),
                Some(&item)
            )
            .await,
            Err(ActorError::NotAllowed)
        ));
    }

    #[tokio::test]
    async fn child_actor_rules() {
        let mut parent = Run::new("s", Utc::now());
        parent.actor_json = json!({"User": "u1"});
        let item = json!({"actor": {"User": "u2"}});
        assert_eq!(
            child_actor(None, &parent, &ChildActor::Inherit, None)
                .await
                .ok(),
            Some(json!({"User": "u1"}))
        );
        let from_item = ChildActor::FromItem("actor".into());
        assert!(matches!(
            child_actor(None, &parent, &from_item, Some(&item)).await,
            Err(ActorError::NotAllowed)
        ));
        assert!(matches!(
            child_actor(None, &parent, &from_item, Some(&json!({}))).await,
            Err(ActorError::Missing)
        ));
        assert_eq!(
            child_actor(Some(&Allow), &parent, &from_item, Some(&item))
                .await
                .ok(),
            Some(json!({"User": "u2"}))
        );
        // Even an allowing host can't hand a child System when the parent isn't System.
        let system = json!({"actor": {"System": {}}});
        assert!(matches!(
            child_actor(Some(&Allow), &parent, &from_item, Some(&system)).await,
            Err(ActorError::NotAllowed)
        ));
        assert_eq!(
            child_actor(
                Some(&Allow),
                &parent,
                &ChildActor::ServiceUser("svc".into()),
                None
            )
            .await
            .ok(),
            Some(json!({"ServiceUser": "svc"}))
        );
    }
}
