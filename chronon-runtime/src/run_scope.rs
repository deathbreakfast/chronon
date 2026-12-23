//! Per-run script context: the host's context plus the run's [`RunValues`] and run control.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use chronon_core::store::SchedulerStore;
use chronon_core::{
    ChildSpec, ChrononError, ContextFactory, Result, Run, RunControl, RunControlFuture, RunValues,
    ScriptContext, SpawnFuture,
};
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::sync::Mutex;
use tracing::debug;

use crate::spawn::{ChildSpawner, SpawnParent};

/// Most keys a run can publish with [`RunControlExt::set_output`].
pub const MAX_OUTPUT_KEYS: usize = 64;

/// Most bytes a run's outputs can take, serialized as JSON.
pub const MAX_OUTPUT_BYTES: usize = 16 * 1024;

/// Wraps the host's [`ScriptContext`] and answers [`ScriptContext::run`] with the values of the
/// run being executed.
///
/// The worker builds one per dispatched run: it calls the host's [`ContextFactory`] as before,
/// then wraps the result. `label` and `actor_json` come from the host context unchanged.
///
/// # Examples
///
/// ```
/// use chrono::Utc;
/// use chronon_core::{ContextFactory, Job, JsonScriptContextFactory, Run, RunValues, ScriptContext};
/// use chronon_runtime::RunScope;
/// use serde_json::json;
///
/// let job = Job::new("nightly", "cleanup");
/// let run = Run::for_job(&job.job_id, "cleanup", Utc::now());
/// let host = JsonScriptContextFactory.build(&json!({"user": "alice"})).unwrap();
/// let ctx = RunScope::new(host, RunValues::from_run(&run, &job));
/// assert_eq!(ctx.run().run.id, run.run_id);
/// assert_eq!(ctx.actor_json()["user"], "alice");
/// ```
pub struct RunScope {
    inner: Box<dyn ScriptContext>,
    values: RunValues,
    outputs: Option<OutputSink>,
}

impl RunScope {
    /// Wrap `inner` so it reports `values` from [`ScriptContext::run`].
    ///
    /// There is no coordinator behind this scope, so [`RunControlExt::set_output`] returns
    /// [`ChrononError::RunControlUnavailable`]. Use [`Self::with_store`] for that.
    pub fn new(inner: Box<dyn ScriptContext>, values: RunValues) -> Self {
        Self {
            inner,
            values,
            outputs: None,
        }
    }

    /// Wrap `inner` for `run`, publishing [`RunControlExt::set_output`] values to `store`.
    ///
    /// Outputs start from the run's stored [`Run::outputs_json`]. Spawns made through this
    /// scope can only give children the parent's own actor, since no host factory is there
    /// to ask [`ContextFactory::may_act_as`].
    pub fn with_store(
        inner: Box<dyn ScriptContext>,
        values: RunValues,
        store: Arc<dyn SchedulerStore>,
        run: &Run,
    ) -> Self {
        Self {
            inner,
            outputs: Some(OutputSink::new(store, None, run, values.clone())),
            values,
        }
    }
}

/// Writes a run's outputs through [`SchedulerStore::set_run_outputs`], enforcing
/// [`MAX_OUTPUT_KEYS`] and [`MAX_OUTPUT_BYTES`], and a shard run's checkpoints through
/// [`SchedulerStore::set_shard_checkpoint`]. It also spawns the run's child sets.
#[derive(Clone)]
pub(crate) struct OutputSink(Arc<OutputSinkInner>);

struct OutputSinkInner {
    store: Arc<dyn SchedulerStore>,
    run_id: String,
    outputs: Mutex<Map<String, Value>>,
    /// Set id and index when the run is a shard of a sharded job.
    shard: Option<(String, u32)>,
    /// Host factory, asked [`ContextFactory::may_act_as`] for child actors. `None` refuses
    /// every child actor other than the parent's own.
    factory: Option<Arc<dyn ContextFactory>>,
    run: Run,
    values: RunValues,
    /// Whether a spawn by this run wrote a child set.
    spawned: AtomicBool,
}

impl OutputSink {
    pub(crate) fn new(
        store: Arc<dyn SchedulerStore>,
        factory: Option<Arc<dyn ContextFactory>>,
        run: &Run,
        values: RunValues,
    ) -> Self {
        let outputs = run.outputs_json.as_object().cloned().unwrap_or_default();
        // Child runs carry a set id and index too; only shard runs have shard values.
        let shard = run
            .child_set_id
            .clone()
            .zip(run.child_index.and_then(|i| u32::try_from(i).ok()))
            .filter(|_| values.shard.is_some() || values.child.is_none());
        Self(Arc::new(OutputSinkInner {
            store,
            run_id: run.run_id.clone(),
            outputs: Mutex::new(outputs),
            shard,
            factory,
            run: run.clone(),
            values,
            spawned: AtomicBool::new(false),
        }))
    }

    /// Whether a spawn by this run wrote a child set.
    pub(crate) fn spawned(&self) -> bool {
        self.0.spawned.load(Ordering::Acquire)
    }
}

impl RunControl for OutputSink {
    fn set_output(&self, key: String, value: Value) -> RunControlFuture {
        let inner = Arc::clone(&self.0);
        Box::pin(async move {
            let mut outputs = inner.outputs.lock().await;
            let mut next = outputs.clone();
            next.insert(key, value);
            if next.len() > MAX_OUTPUT_KEYS {
                return Err(ChrononError::OutputTooLarge {
                    run_id: inner.run_id.clone(),
                    limit: format!("{MAX_OUTPUT_KEYS} keys"),
                });
            }
            let next = Value::Object(next);
            if serde_json::to_vec(&next)?.len() > MAX_OUTPUT_BYTES {
                return Err(ChrononError::OutputTooLarge {
                    run_id: inner.run_id.clone(),
                    limit: format!("{MAX_OUTPUT_BYTES} bytes"),
                });
            }
            inner.store.set_run_outputs(&inner.run_id, &next).await?;
            if let Value::Object(map) = next {
                *outputs = map;
            }
            Ok(())
        })
    }

    fn checkpoint(&self, value: Value) -> RunControlFuture {
        let inner = Arc::clone(&self.0);
        Box::pin(async move {
            let Some((set_id, index)) = &inner.shard else {
                return Err(ChrononError::ParamError(
                    "checkpoint is only available to shard runs".to_string(),
                ));
            };
            inner
                .store
                .set_shard_checkpoint(set_id, *index, &value)
                .await?;
            debug!(
                target: "chronon.shard.checkpoint",
                run_id = %inner.run_id,
                shard_index = index,
                "shard checkpoint saved"
            );
            Ok(())
        })
    }

    fn spawn_children(&self, child_job: String, specs: Vec<ChildSpec>) -> SpawnFuture {
        let inner = Arc::clone(&self.0);
        Box::pin(async move {
            // Children see the outputs as they are now; later writes don't reach this set.
            let outputs = inner.outputs.lock().await.clone();
            let parent = SpawnParent {
                run: &inner.run,
                values: &inner.values,
                outputs,
            };
            let handle = crate::spawn::spawn_children(
                &inner.store,
                inner.factory.as_deref(),
                &parent,
                &child_job,
                specs,
            )
            .await?;
            inner.spawned.store(true, Ordering::Release);
            Ok(handle)
        })
    }
}

/// What a script can do to its own run, called on its context.
///
/// ```
/// use chronon_core::{Result, ScriptContext};
/// use chronon_runtime::RunControlExt;
///
/// async fn parent(ctx: Box<dyn ScriptContext>) -> Result<()> {
///     // Children read this as `{parent.output.batch}`.
///     ctx.set_output("batch", "b-7").await?;
///     Ok(())
/// }
/// ```
///
/// A shard of a sharded job saves its progress with [`checkpoint`](Self::checkpoint):
///
/// ```
/// use chronon_core::{Result, ScriptContext};
/// use chronon_runtime::RunControlExt;
///
/// async fn backfill(ctx: Box<dyn ScriptContext>) -> Result<()> {
///     let Some(shard) = ctx.run().shard.clone() else {
///         return Ok(());
///     };
///     let mut cursor = shard.resume_from.as_i64().unwrap_or_default();
///     let end = shard.end.as_i64().unwrap_or_default();
///     while cursor < end {
///         let batch_end = (cursor + 500).min(end);
///         // ... process [cursor, batch_end) ...
///         cursor = batch_end;
///         ctx.checkpoint(cursor).await?;
///     }
///     Ok(())
/// }
/// ```
pub trait RunControlExt {
    /// Publish `value` under `key` in the run's outputs, for its children to read as
    /// `{parent.output.<key>}`.
    ///
    /// A run can publish at most [`MAX_OUTPUT_KEYS`] keys and [`MAX_OUTPUT_BYTES`] of JSON;
    /// setting a key again replaces it. The returned future doesn't borrow the context.
    ///
    /// # Errors
    ///
    /// - [`ChrononError::OutputTooLarge`] past either limit (nothing is written)
    /// - [`ChrononError::RunControlUnavailable`] when no coordinator is behind the context
    /// - [`ChrononError::ParamError`] when `value` doesn't serialize
    /// - the store's error when the write fails
    fn set_output(&self, key: impl Into<String>, value: impl Serialize) -> RunControlFuture;

    /// Save `value` as the current shard's checkpoint. When the shard is retried or its set is
    /// resumed, the next run starts with `shard.resume_from` set to the last saved value.
    ///
    /// # Errors
    ///
    /// - [`ChrononError::ParamError`] when the run isn't a shard, or `value` doesn't serialize
    /// - [`ChrononError::RunControlUnavailable`] when no coordinator is behind the context
    /// - the store's error when the write fails
    fn checkpoint(&self, value: impl Serialize) -> RunControlFuture;

    /// Start a spawn of runs of the child job named `child_job`.
    ///
    /// The child job must be [`ScheduleKind::Child`](chronon_core::ScheduleKind::Child) of this
    /// run's job. Finish with [`ChildSpawner::spawn`].
    fn children(&self, child_job: impl Into<String>) -> ChildSpawner;
}

impl RunControlExt for dyn ScriptContext + '_ {
    fn set_output(&self, key: impl Into<String>, value: impl Serialize) -> RunControlFuture {
        let Some(control) = self.run_control() else {
            return Box::pin(async { Err(ChrononError::RunControlUnavailable) });
        };
        let key = key.into();
        match serde_json::to_value(value) {
            Ok(value) => control.set_output(key, value),
            Err(e) => Box::pin(async move { Err(e.into()) }),
        }
    }

    fn checkpoint(&self, value: impl Serialize) -> RunControlFuture {
        let Some(control) = self.run_control() else {
            return Box::pin(async { Err(ChrononError::RunControlUnavailable) });
        };
        match serde_json::to_value(value) {
            Ok(value) => control.checkpoint(value),
            Err(e) => Box::pin(async move { Err(e.into()) }),
        }
    }

    fn children(&self, child_job: impl Into<String>) -> ChildSpawner {
        ChildSpawner::new(self.run_control(), child_job.into())
    }
}

impl ScriptContext for RunScope {
    fn label(&self) -> &str {
        self.inner.label()
    }

    fn actor_json(&self) -> &Value {
        self.inner.actor_json()
    }

    fn run(&self) -> &RunValues {
        &self.values
    }

    fn run_control(&self) -> Option<Arc<dyn RunControl>> {
        self.outputs
            .clone()
            .map(|sink| Arc::new(sink) as Arc<dyn RunControl>)
    }
}

/// [`ContextFactory`] for one run: builds the host context and wraps it in a [`RunScope`].
pub(crate) struct RunScopeFactory {
    inner: Arc<dyn ContextFactory>,
    values: RunValues,
    outputs: Option<OutputSink>,
}

impl RunScopeFactory {
    pub(crate) fn new(
        inner: Arc<dyn ContextFactory>,
        values: RunValues,
        outputs: Option<OutputSink>,
    ) -> Self {
        Self {
            inner,
            values,
            outputs,
        }
    }
}

impl ContextFactory for RunScopeFactory {
    fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
        let inner = self.inner.build(actor_json)?;
        Ok(Box::new(RunScope {
            inner,
            values: self.values.clone(),
            outputs: self.outputs.clone(),
        }))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use chrono::Utc;
    use chronon_core::{ChrononError, Job, JsonScriptContextFactory, Run};
    use serde_json::json;

    struct RejectingFactory;

    impl ContextFactory for RejectingFactory {
        fn build(&self, _actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
            Err(ChrononError::Identity("no".into()))
        }
    }

    fn values() -> (Run, RunValues) {
        let job = Job::new("j", "s");
        let run = Run::for_job(&job.job_id, "s", Utc::now());
        let values = RunValues::from_run(&run, &job);
        (run, values)
    }

    #[test]
    fn factory_wraps_host_context() {
        let (run, values) = values();
        let factory = RunScopeFactory::new(Arc::new(JsonScriptContextFactory), values, None);
        let ctx = factory.build(&json!({"user": "bob"})).unwrap();
        assert_eq!(ctx.run().run.id, run.run_id);
        assert_eq!(ctx.actor_json(), &json!({"user": "bob"}));
        assert!(ctx.label().contains("bob"));
    }

    #[test]
    fn factory_keeps_host_identity_errors() {
        let (_run, values) = values();
        let factory = RunScopeFactory::new(Arc::new(RejectingFactory), values, None);
        assert!(matches!(
            factory.build(&json!({})),
            Err(ChrononError::Identity(_))
        ));
    }

    async fn scope_with_store() -> (Arc<dyn SchedulerStore>, Run, Box<dyn ScriptContext>) {
        let store: Arc<dyn SchedulerStore> =
            Arc::new(chronon_backend_mem::InMemorySchedulerStore::new());
        let job = Job::new("j", "s");
        store.upsert_job(&job).await.unwrap();
        let run = Run::for_job(&job.job_id, "s", Utc::now());
        store.create_run(&run).await.unwrap();
        let host = JsonScriptContextFactory.build(&json!({})).unwrap();
        let values = RunValues::from_run(&run, &job);
        let ctx: Box<dyn ScriptContext> =
            Box::new(RunScope::with_store(host, values, Arc::clone(&store), &run));
        (store, run, ctx)
    }

    #[tokio::test]
    async fn set_output_writes_through_the_store() {
        let (store, run, ctx) = scope_with_store().await;
        ctx.set_output("batch", "b-7").await.unwrap();
        ctx.set_output("count", 3).await.unwrap();
        let stored = store.get_run(&run.run_id).await.unwrap().unwrap();
        assert_eq!(stored.outputs_json, json!({"batch": "b-7", "count": 3}));
    }

    #[tokio::test]
    async fn set_output_refuses_the_65th_key() {
        let (store, run, ctx) = scope_with_store().await;
        for i in 0..MAX_OUTPUT_KEYS {
            ctx.set_output(format!("k{i}"), i).await.unwrap();
        }
        ctx.set_output("k0", "replaced").await.unwrap();
        let err = ctx.set_output("k64", 64).await.unwrap_err();
        assert!(
            matches!(err, ChrononError::OutputTooLarge { ref run_id, .. } if *run_id == run.run_id)
        );
        let stored = store.get_run(&run.run_id).await.unwrap().unwrap();
        let outputs = stored.outputs_json.as_object().unwrap();
        assert_eq!(outputs.len(), MAX_OUTPUT_KEYS);
        assert_eq!(outputs["k0"], json!("replaced"));
    }

    #[tokio::test]
    async fn set_output_refuses_oversized_values() {
        let (_store, _run, ctx) = scope_with_store().await;
        let err = ctx
            .set_output("big", "x".repeat(MAX_OUTPUT_BYTES))
            .await
            .unwrap_err();
        assert!(matches!(err, ChrononError::OutputTooLarge { .. }));
    }

    #[tokio::test]
    async fn checkpoint_outside_a_shard_is_param_error() {
        let (_store, _run, ctx) = scope_with_store().await;
        assert!(matches!(
            ctx.checkpoint(5).await,
            Err(ChrononError::ParamError(_))
        ));
    }

    #[tokio::test]
    async fn checkpoint_saves_the_shard_position() {
        let store: Arc<dyn SchedulerStore> =
            Arc::new(chronon_backend_mem::InMemorySchedulerStore::new());
        let job = Job::new("j", "s");
        store.upsert_job(&job).await.unwrap();
        let parent = Run::for_job(&job.job_id, "s", Utc::now());
        store.create_run(&parent).await.unwrap();
        let set = chronon_core::models::ShardSet::new(
            &parent.run_id,
            &job.job_id,
            "Photo.id",
            json!(1),
            10,
        );
        store.create_shard_set(&set).await.unwrap();
        let mut run = Run::for_job(&job.job_id, "s", Utc::now());
        run.child_set_id = Some(set.set_id.clone());
        run.child_index = Some(2);
        store.create_run(&run).await.unwrap();
        let host = JsonScriptContextFactory.build(&json!({})).unwrap();
        let values = RunValues::from_run(&run, &job);
        let ctx: Box<dyn ScriptContext> =
            Box::new(RunScope::with_store(host, values, Arc::clone(&store), &run));

        ctx.checkpoint(2_500).await.unwrap();

        let stored = store.get_shard_set(&set.set_id).await.unwrap().unwrap();
        assert_eq!(stored.checkpoints_json["2"], json!(2_500));
    }

    #[tokio::test]
    async fn set_output_without_a_coordinator_is_unavailable() {
        let (_run, values) = values();
        let host = JsonScriptContextFactory.build(&json!({})).unwrap();
        let ctx: Box<dyn ScriptContext> = Box::new(RunScope::new(host, values));
        assert!(matches!(
            ctx.set_output("k", 1).await,
            Err(ChrononError::RunControlUnavailable)
        ));
        let plain = JsonScriptContextFactory.build(&json!({})).unwrap();
        assert!(matches!(
            plain.set_output("k", 1).await,
            Err(ChrononError::RunControlUnavailable)
        ));
    }
}
