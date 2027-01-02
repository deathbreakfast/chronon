//! Script execution context ports.
//!
//! When a job is scheduled, Chronon stores `actor_json` on the job record and copies it onto
//! each run at enqueue. When a worker dispatches the script, it calls [`ContextFactory::build`]
//! with the **run's** snapshotted `actor_json` (not the live job row), so identity cannot change
//! under a queued run.
//!
//! # Choosing a factory
//!
//! | Approach | When to use |
//! |----------|-------------|
//! | [`JsonScriptContextFactory`] | Examples, smoke tests, and handlers that only need [`ScriptContext::label`] and [`ScriptContext::actor_json`] |
//! | Custom [`ContextFactory`] | Production apps that map actor JSON to sessions, permissions, database access, or other application identity |
//!
//! Install the factory at runtime boot on `ChrononBuilder` (see `chronon-runtime`).
//! On external HTTP APIs, Chronon rejects System- and ServiceUser-shaped
//! `actor_json` ([`RejectExternalPrivilegedActor`](crate::RejectExternalPrivilegedActor)). Hosts should still
//! implement factories that **fail closed** on other untrusted payloads.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use crate::error::{ChrononError, Result};
use crate::run_values::RunValues;
use crate::spawn::{ChildSetHandle, ChildSpec};

/// Future returned by [`ContextFactory::may_act_as`].
pub type ActAsFuture<'a> = Pin<Box<dyn Future<Output = bool> + Send + 'a>>;

/// Opaque execution context for script handlers.
///
/// The runtime passes this as the first argument to `#[chronon::script]` handlers and to
/// registered invoke functions. Use [`Self::label`] for logs and [`Self::actor_json`] when the
/// handler only needs the captured actor payload from [`crate::models::Job::actor_json`].
///
/// # Examples
///
/// ```
/// use chronon_core::{ContextFactory, JsonScriptContextFactory, ScriptContext};
/// use serde_json::json;
///
/// let ctx = JsonScriptContextFactory
///     .build(&json!({"user": "alice"}))
///     .unwrap();
/// assert!(ctx.label().contains("alice"));
/// assert_eq!(ctx.actor_json()["user"], "alice");
/// ```
pub trait ScriptContext: Send {
    /// Debug label for logs and tests.
    fn label(&self) -> &str;

    /// Actor JSON captured at schedule time and restored at dispatch.
    fn actor_json(&self) -> &Value;

    /// Values for the run being executed: ids, attempt, parent, child and shard position.
    ///
    /// The worker wraps the host context so scripts it dispatches see their own run's values.
    /// The default returns [`RunValues::detached`], so host contexts don't need to implement it.
    fn run(&self) -> &RunValues {
        RunValues::detached()
    }

    /// Run control for the run being executed (publishing outputs, shard checkpoints), when a
    /// coordinator is behind this context.
    ///
    /// Scripts call this through `chronon_runtime::RunControlExt`, not directly. The default
    /// returns `None`, which `RunControlExt` reports as
    /// [`ChrononError::RunControlUnavailable`].
    #[doc(hidden)]
    fn run_control(&self) -> Option<Arc<dyn RunControl>> {
        None
    }
}

/// Boxed future returned by [`RunControl`] methods.
pub type RunControlFuture = Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>>;

/// Port behind `chronon_runtime::RunControlExt`: what a run can do to its own run record.
///
/// The worker installs one per run; host contexts never implement it.
pub trait RunControl: Send + Sync {
    /// Publish `value` under `key` in the run's outputs (`Run::outputs_json`).
    fn set_output(&self, key: String, value: Value) -> RunControlFuture;

    /// Save `value` as the current shard's checkpoint. A retry of the shard starts with
    /// `shard.resume_from` set to the last saved value.
    ///
    /// The default fails with [`ChrononError::ParamError`]: only shard runs have checkpoints.
    fn checkpoint(&self, _value: Value) -> RunControlFuture {
        Box::pin(async {
            Err(ChrononError::ParamError(
                "checkpoint is only available to shard runs".to_string(),
            ))
        })
    }

    /// Spawn a set of runs of `child_job` (by name), one per child in `specs`.
    ///
    /// The default returns [`ChrononError::RunControlUnavailable`].
    fn spawn_children(&self, child_job: String, specs: Vec<ChildSpec>) -> SpawnFuture {
        let _ = (child_job, specs);
        Box::pin(async { Err(ChrononError::RunControlUnavailable) })
    }
}

/// Boxed future returned by [`RunControl::spawn_children`].
pub type SpawnFuture = Pin<Box<dyn Future<Output = Result<ChildSetHandle>> + Send + 'static>>;

/// Builds a [`ScriptContext`] from JSON captured at enqueue time on the run.
///
/// Install on `ChrononBuilder::context_factory` at boot. The executor/worker call [`Self::build`]
/// for every dispatched run using the run's snapshotted `actor_json`.
///
/// | Implementation | When to use |
/// |----------------|-------------|
/// | [`JsonScriptContextFactory`] | Examples / handlers that only need label + actor JSON |
/// | [`NoOpContextFactory`] | Tests and benches |
/// | Custom | Production identity, sessions, permissions — prefer **fail closed** on invalid payloads |
///
/// # Examples
///
/// Custom factory sketch:
///
/// ```
/// use chronon_core::{ContextFactory, ChrononError, Result, ScriptContext};
/// use serde_json::Value;
///
/// struct AppCtx { label: String, actor_json: Value }
/// impl ScriptContext for AppCtx {
///     fn label(&self) -> &str { &self.label }
///     fn actor_json(&self) -> &Value { &self.actor_json }
/// }
///
/// struct AppFactory;
/// impl ContextFactory for AppFactory {
///     fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
///         let Some(user) = actor_json.get("user").and_then(|v| v.as_str()) else {
///             return Err(ChrononError::Identity("missing user".into()));
///         };
///         Ok(Box::new(AppCtx {
///             label: user.into(),
///             actor_json: actor_json.clone(),
///         }))
///     }
/// }
///
/// let ctx = AppFactory.build(&serde_json::json!({"user": "bob"})).unwrap();
/// assert_eq!(ctx.label(), "bob");
/// assert!(AppFactory.build(&serde_json::json!({})).is_err());
/// ```
pub trait ContextFactory: Send + Sync {
    /// Reconstruct handler context from actor JSON snapshotted on the run at enqueue.
    ///
    /// # Errors
    ///
    /// Returns [`IdentityError`] (mapped to [`ChrononError::Identity`]) when the payload
    /// cannot be decoded into application identity. Hosts should fail closed on untrusted
    /// or incomplete payloads.
    fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>>;

    /// Whether a run acting as `parent_actor` may start child runs acting as `child_actor`.
    ///
    /// Asked when a child job's policy picks each child's actor with
    /// [`ChildActor::FromItem`](crate::ChildActor::FromItem) or
    /// [`ChildActor::ServiceUser`](crate::ChildActor::ServiceUser). The default refuses; hosts
    /// opt in by checking their own permissions. The check is async so a host can ask a
    /// permission store (for example Gauge) without blocking a worker thread.
    fn may_act_as<'a>(
        &'a self,
        parent_actor: &'a Value,
        child_actor: &'a Value,
    ) -> ActAsFuture<'a> {
        let _ = (parent_actor, child_actor);
        Box::pin(std::future::ready(false))
    }
}

/// Identity reconstruction failure.
#[derive(Debug, thiserror::Error)]
#[error("identity error: {0}")]
pub struct IdentityError(pub String);

impl From<IdentityError> for ChrononError {
    fn from(value: IdentityError) -> Self {
        Self::Identity(value.0)
    }
}

/// No-op context for tests and benchmarks.
#[derive(Debug, Default)]
pub struct NoOpScriptContext {
    actor_json: Value,
}

impl ScriptContext for NoOpScriptContext {
    fn label(&self) -> &'static str {
        "noop"
    }

    fn actor_json(&self) -> &Value {
        &self.actor_json
    }
}

/// Factory that always returns [`NoOpScriptContext`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpContextFactory;

impl ContextFactory for NoOpContextFactory {
    fn build(&self, _actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
        Ok(Box::new(NoOpScriptContext::default()))
    }
}

/// Default factory that wraps actor JSON in a labeled [`ScriptContext`].
///
/// Suitable for examples and handlers that only need [`ScriptContext::label`] and
/// [`ScriptContext::actor_json`]. For application-specific identity (database sessions,
/// permission checks, typed actors), implement [`ContextFactory`] instead.
///
/// # Examples
///
/// ```
/// use chronon_core::{ContextFactory, JsonScriptContextFactory};
/// use serde_json::json;
///
/// let factory = JsonScriptContextFactory;
/// let ctx = factory.build(&json!({"user": "alice"})).unwrap();
/// assert!(ctx.label().contains("alice"));
/// assert_eq!(ctx.actor_json()["user"], "alice");
/// ```
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonScriptContextFactory;

struct JsonContext {
    actor_json: Value,
    label: String,
}

impl ScriptContext for JsonContext {
    fn label(&self) -> &str {
        &self.label
    }

    fn actor_json(&self) -> &Value {
        &self.actor_json
    }
}

impl ContextFactory for JsonScriptContextFactory {
    fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
        Ok(Box::new(JsonContext {
            actor_json: actor_json.clone(),
            label: actor_json.to_string(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct TestContext {
        label: String,
        actor_json: Value,
    }

    impl ScriptContext for TestContext {
        fn label(&self) -> &str {
            &self.label
        }

        fn actor_json(&self) -> &Value {
            &self.actor_json
        }
    }

    struct TestFactory;

    impl ContextFactory for TestFactory {
        fn build(&self, actor_json: &Value) -> Result<Box<dyn ScriptContext>> {
            if actor_json.get("System").is_some() {
                Ok(Box::new(TestContext {
                    label: "system".into(),
                    actor_json: actor_json.clone(),
                }))
            } else {
                Err(IdentityError("missing System".into()).into())
            }
        }
    }

    #[test]
    fn factory_builds_context() {
        let factory = TestFactory;
        let actor = json!({"System": {"operation": "t"}});
        let ctx = factory.build(&actor).expect("ok");
        assert_eq!(ctx.label(), "system");
        assert_eq!(ctx.actor_json(), &actor);
    }

    #[test]
    fn default_run_values_are_detached() {
        let ctx = NoOpContextFactory.build(&Value::Null).expect("ok");
        assert!(std::ptr::eq(ctx.run(), RunValues::detached()));
    }

    #[test]
    fn json_factory_stores_actor_json() {
        let factory = JsonScriptContextFactory;
        let actor = json!({"user": "alice"});
        let ctx = factory.build(&actor).expect("ok");
        assert_eq!(ctx.actor_json(), &actor);
        assert!(ctx.label().contains("alice"));
    }
}
