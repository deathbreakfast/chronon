//! Chronon core — portable types and the [`SchedulerStore`] persistence port.
//!
//! This crate defines domain models, error types, script identity ports, and the async storage
//! trait that backends implement. It has no runtime, scheduler, or HTTP dependencies.
//!
//! # Goals
//!
//! - Stable DTOs ([`Job`], [`Run`], [`Script`]) shared by scheduler, executor, and adapters
//! - A single [`SchedulerStore`] port for jobs, runs, leases, and coordinator metadata
//! - Host-injectable script identity via [`ScriptContext`] and [`ContextFactory`]
//!
//! # Non-goals
//!
//! - Running tick loops or executing scripts (see `chronon-runtime` and `chronon-executor`)
//! - Choosing a storage backend (hosts register implementations at boot)
//!
//! # Modules
//!
//! - [`store`] — [`SchedulerStore`] trait and persistence contract
//! - [`models`] — jobs, runs, revisions, workers, schedule enums
//! - [`context`] — [`ScriptContext`] and [`ContextFactory`] for script dispatch
//! - [`cursor`] — [`CursorSource`], the host's view of a sharded job's cursor field
//! - [`run_values`] — [`RunValues`], the per-run values a script reads through [`ScriptContext::run`]
//! - [`router`] — named store registration via [`StoreRouter`]
//! - [`error`] — [`ChrononError`] and [`Result`]
//!
//! # Getting started
//!
//! Implement [`SchedulerStore`] for your storage substrate, then register it on
//! [`StoreRouter::register_global`] or pass the store directly to `ChrononBuilder` in `chronon-runtime`.
//!
//! See also: [`DEFAULT_STORE_NAME`], [`ScriptHandle`].

pub mod actor_policy;
pub mod context;
pub mod cursor;
pub mod error;
pub mod handle;
pub mod models;
pub mod redact;
pub mod router;
pub mod run_values;
pub mod sanitize;
pub mod spawn;
pub mod store;
pub mod template;

#[cfg(test)]
mod unit_tests;

#[allow(deprecated)]
pub use actor_policy::RejectExternalSystemActor;
pub use actor_policy::{
    default_http_enqueue_actor, is_service_user_shaped_actor, is_system_shaped_actor,
    ActorJsonPolicy, EnqueueTrust, RejectExternalPrivilegedActor,
};
pub use context::{
    ActAsFuture, ContextFactory, IdentityError, JsonScriptContextFactory, NoOpContextFactory,
    NoOpScriptContext, RunControl, RunControlFuture, ScriptContext, SpawnFuture,
};
pub use cursor::{CursorFieldInfo, CursorSource, CursorSources};
pub use error::{ChrononError, Result, TemplateErrorReason};
pub use handle::ScriptHandle;
pub use models::{
    ChildActor, ChildOutcome, ChildPolicy, ChildSet, Cursor, CursorOrder, Job, JobRevision, Lease,
    MisfirePolicy, OnBusy, OnChildFailure, OnParentRetry, OnShardFailure, ParentWaits,
    PartitionAssignment, RetryPolicy, Run, RunKey, RunStatus, ScheduleKind, SchedulerLeader,
    Script, ShardSet, ShardSetSummary, Sharding, Worker, WorkerStatus, MAX_JOB_CONCURRENCY,
    MAX_LIST_LIMIT, MAX_RETRY_ATTEMPTS, MAX_RETRY_DELAY_MS, MAX_TIMEOUT_MS,
};
pub use redact::{redact_credentials_in_text, redact_endpoint};
pub use router::{default_store_from_global, StoreRouter, DEFAULT_STORE_NAME};
pub use run_values::{
    ChildValues, JobInfo, ParentValues, RootInfo, RunInfo, RunTrigger, RunValues, ScriptInfo,
    ShardValues,
};
pub use sanitize::{sanitize_error_message, MAX_ERROR_MESSAGE_CHARS};
pub use spawn::{ChildSetHandle, ChildSpec, IntoChildSpecs, SpawnRefusal, MAX_CHILDREN};
pub use store::SchedulerStore;
pub use template::{fill_new_run, JobShape, Template, RUN_VALUE_NAMES};
