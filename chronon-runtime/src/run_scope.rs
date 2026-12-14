//! Per-run script context: the host's context plus the run's [`RunValues`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chronon_core::{ChrononError, ContextFactory, Result, RunControl, RunValues, ScriptContext};
use serde_json::Value;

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
    control: Option<Arc<dyn RunControl>>,
}

impl RunScope {
    /// Wrap `inner` so it reports `values` from [`ScriptContext::run`].
    pub fn new(inner: Box<dyn ScriptContext>, values: RunValues) -> Self {
        Self {
            inner,
            values,
            control: None,
        }
    }

    /// Answer [`ScriptContext::run_control`] with `control`.
    pub fn with_control(mut self, control: Arc<dyn RunControl>) -> Self {
        self.control = Some(control);
        self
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
        self.control.clone()
    }
}

/// Future returned by [`RunControlExt`] methods.
pub type RunControlFuture = Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>>;

/// Run-level actions on a script's context.
///
/// Implemented for every [`ScriptContext`], including the `Box<dyn ScriptContext>` a script
/// receives. The returned future doesn't borrow the context, so it can be held across other
/// awaits.
///
/// # Examples
///
/// ```
/// use chronon_core::{Result, ScriptContext};
/// use chronon_runtime::RunControlExt;
///
/// async fn backfill(ctx: Box<dyn ScriptContext>, _params: serde_json::Value) -> Result<()> {
///     let Some(shard) = ctx.run().shard.clone() else {
///         return Ok(());
///     };
///     let mut cursor = shard.resume_from.as_i64().unwrap_or_default();
///     let end = shard.end.as_i64().unwrap_or_default();
///     while cursor < end {
///         let batch_end = (cursor + 500).min(end);
///         // ... process [cursor, batch_end) ...
///         cursor = batch_end;
///         ctx.checkpoint(serde_json::json!(cursor)).await?;
///     }
///     Ok(())
/// }
/// ```
pub trait RunControlExt {
    /// Save `value` as the current shard's checkpoint. When the shard is retried or its set is
    /// resumed, the next run starts with `shard.resume_from` set to the last saved value.
    ///
    /// # Errors
    ///
    /// [`ChrononError::ParamError`] when the context isn't running a shard; a storage error
    /// when the checkpoint can't be saved.
    fn checkpoint(&self, value: Value) -> RunControlFuture;
}

impl<T: ScriptContext + ?Sized> RunControlExt for T {
    fn checkpoint(&self, value: Value) -> RunControlFuture {
        let control = self.run_control();
        Box::pin(async move {
            match control {
                Some(control) => control.checkpoint(value).await,
                None => Err(ChrononError::ParamError(
                    "checkpoint is only available to shard runs".into(),
                )),
            }
        })
    }
}

/// [`ContextFactory`] for one run: builds the host context and wraps it in a [`RunScope`].
pub(crate) struct RunScopeFactory {
    inner: Arc<dyn ContextFactory>,
    values: RunValues,
    control: Option<Arc<dyn RunControl>>,
}

impl RunScopeFactory {
    pub(crate) fn new(
        inner: Arc<dyn ContextFactory>,
        values: RunValues,
        control: Option<Arc<dyn RunControl>>,
    ) -> Self {
        Self {
            inner,
            values,
            control,
        }
    }
}

impl ContextFactory for RunScopeFactory {
    fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
        let inner = self.inner.build(actor_json)?;
        let scope = RunScope::new(inner, self.values.clone());
        Ok(Box::new(match &self.control {
            Some(control) => scope.with_control(Arc::clone(control)),
            None => scope,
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

    struct Recorder(std::sync::Mutex<Vec<Value>>);

    #[async_trait::async_trait]
    impl RunControl for Recorder {
        async fn checkpoint(&self, value: Value) -> Result<()> {
            self.0.lock().unwrap().push(value);
            Ok(())
        }
    }

    #[tokio::test]
    async fn checkpoint_outside_a_shard_is_param_error() {
        let (_run, values) = values();
        let factory = RunScopeFactory::new(Arc::new(JsonScriptContextFactory), values, None);
        let ctx = factory.build(&json!({})).unwrap();
        assert!(matches!(
            ctx.checkpoint(json!(5)).await,
            Err(ChrononError::ParamError(_))
        ));
    }

    #[tokio::test]
    async fn checkpoint_reaches_the_run_control() {
        let (_run, values) = values();
        let recorder = Arc::new(Recorder(std::sync::Mutex::new(Vec::new())));
        let control: Arc<dyn RunControl> = recorder.clone();
        let factory =
            RunScopeFactory::new(Arc::new(JsonScriptContextFactory), values, Some(control));
        let ctx = factory.build(&json!({})).unwrap();
        ctx.checkpoint(json!(2_500)).await.unwrap();
        assert_eq!(*recorder.0.lock().unwrap(), vec![json!(2_500)]);
    }
}
